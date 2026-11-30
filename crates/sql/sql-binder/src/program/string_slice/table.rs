//! Project slices over table columns and reduce inputs fixed by predicates.
use super::{Length, SliceSyntax, evaluate, has_overload, slice_operand};
use crate::{
    Failure,
    program::{graph, source::DeclarationTokens},
    unsupported,
};
use feldera_sql_rel_model::{
    TypeTable, expression_objects::ObjectPosition, literals::LiteralValue, operators::StringSlice,
};

impl SliceSyntax<'_> {
    pub(in crate::program) fn over_table(
        &self,
        program: &mut feldera_sql_rel_model::program::Program,
        references: crate::program::table::ColumnReferences,
        tokens: &DeclarationTokens,
        enclosing: usize,
        fold: bool,
    ) -> Result<(graph::ProjectValue, String, String), Failure> {
        let function = StringSlice::named(self.name)
            .ok_or_else(|| unsupported("SUBSTR requires its CASE conversion"))?;
        let mut arguments: Vec<graph::TableOperand> = Vec::new();
        let mut pretty = Vec::new();
        let mut diagnostic = Vec::new();
        let mut has_column = false;
        let mut wrapped = false;
        for (index, arg) in self.args.iter().enumerate() {
            let expr = crate::program::without_parentheses(arg).0;
            let (operand, sql, diagnostic_sql) = if let Ok(cell) = slice_operand(expr, index) {
                wrapped |= cell.needs_non_bmp_wrapper();
                let (value, sql, diagnostic) =
                    cell.into_projection(&mut program.table.type_table, tokens, arg)?;
                (value.into(), sql, diagnostic)
            } else {
                has_column |= !crate::program::table::closed::is_closed(expr);
                let (value, sql, diagnostic) =
                    crate::program::table::bind_operand(program, arg, references, tokens)?
                        .expression;
                (value.into(), sql, diagnostic)
            };
            arguments.push(operand);
            pretty.push(sql);
            diagnostic.push(diagnostic_sql);
        }
        if !has_column && fold && !wrapped {
            return Err(unsupported(
                "constant slice over a table requires projection folding",
            ));
        }
        let types = &mut program.table.type_table;
        let inputs = arguments
            .iter()
            .map(|arg| &types.types[arg.ty().0 as usize])
            .collect::<Vec<_>>();
        let result = function
            .result(&inputs)
            .ok_or_else(|| unsupported(format!("invalid {} signature", self.name)))?;
        let call = graph::ProjectValue::Call {
            registry: crate::frel::CALCITE,
            key: function.key(),
            arguments,
            ty: graph::insert_type(types, result),
            position: ObjectPosition::user(self.position(tokens, enclosing)?),
        };
        let wrapped = wrapped && function != StringSlice::Substring;
        let render = |args: &[String], quoted| {
            let name = crate::program::text_function::display_name(self.name, wrapped, quoted);
            format!("{name}({})", args.join(", "))
        };
        Ok((call, render(&pretty, true), render(&diagnostic, false)))
    }
}

/// None means at least one operand is still variable. An evaluation failure
/// keeps all reducible expressions in the project for runtime evaluation.
pub(in crate::program) fn evaluate_known(
    function: StringSlice,
    args: &[graph::TableOperand],
    types: &TypeTable,
) -> Option<Result<LiteralValue, Failure>> {
    use graph::{ProjectValue, TableOperand};
    let (input, indices) = args.split_first()?;
    let value = match input {
        TableOperand::Computed(value) => match value.as_ref() {
            ProjectValue::Literal { value, .. } => value,
            _ => return None,
        },
        TableOperand::Null(_) => &LiteralValue::Null {},
        _ => return None,
    };
    let index = |arg: &TableOperand| match arg {
        TableOperand::Integer { value, .. } => Some(Some(*value)),
        TableOperand::Null(_) => Some(None),
        _ => None,
    };
    let start = index(indices.first()?)?;
    let length = match indices.get(1) {
        None => Length::Omitted,
        Some(arg) => index(arg)?.map_or(Length::Null, Length::Count),
    };
    let kind = |arg: &TableOperand| &types.types[arg.ty().0 as usize].kind;
    if !has_overload(function.name(), kind(input), indices.iter().map(kind)) {
        return Some(Err(unsupported("slice has no constant executor overload")));
    }
    Some(
        evaluate(function.name(), value, start, length, false)
            .map(|value| value.unwrap_or(LiteralValue::Null {})),
    )
}
