use super::{Computed, Operand};
use crate::{
    closure::ExpressionInputs,
    projection::interval_count::cast,
    source_table::{ColumnLayout, Ids},
    Error,
};
use feldera_sql_rel_model::{
    expression_objects::ObjectKind,
    expressions::ExprId,
    literals::LiteralValue,
    operators::FloatPredicate,
    program::Program,
    types::{FloatFlavor, SqlType, TypeKind},
};
use serde_json::Value;

/// The runtime has separate functions for REAL and DOUBLE. Other numeric types convert to DOUBLE.
pub(super) struct FloatTest {
    predicate: FloatPredicate,
    argument: Operand,
    function: String,
    input_cast: Option<ColumnLayout>,
    null_literal: bool,
}

impl FloatTest {
    pub(super) fn resolve(
        program: &Program,
        predicate: FloatPredicate,
        id: ExprId,
        result: &SqlType,
        budget: &mut usize,
        depth: usize,
    ) -> Result<Self, Error> {
        let expr = &program.expressions.expressions[id.0 as usize];
        let input = &program.table.type_table.types[expr.ty.0 as usize];
        if FloatPredicate::result(input).as_ref() != Some(result) {
            return Err(Error(
                "floating-point predicate result differs from its inferred boolean type".into(),
            ));
        }
        let suffix = if matches!(
            input.kind,
            TypeKind::Float {
                flavor: FloatFlavor::Real
            }
        ) {
            "f"
        } else {
            "d"
        };
        let function = format!(
            "{}_{suffix}{}",
            predicate.name().to_ascii_lowercase(),
            if input.nullable { "N" } else { "" }
        );
        let input_cast = if matches!(input.kind, TypeKind::Float { .. }) {
            None
        } else {
            Some(ColumnLayout::scalar(&SqlType {
                kind: TypeKind::Float {
                    flavor: FloatFlavor::Double,
                },
                ..input.clone()
            })?)
        };
        Ok(Self {
            predicate,
            function,
            input_cast,
            argument: Operand::resolve(program, id, budget, depth)?,
            null_literal: matches!(&expr.kind, ObjectKind::Literal { literal } if matches!(literal.value, LiteralValue::Null {})),
        })
    }

    pub(super) fn digest(&self) -> String {
        format!("{}({})", self.predicate.name(), self.argument.digest())
    }
    pub(super) fn sql(
        &self,
        column: &impl Fn(usize, u8) -> Result<String, Error>,
    ) -> Result<String, Error> {
        Ok(format!(
            "{}({})",
            self.predicate.name(),
            self.argument.sql(column, 0)?
        ))
    }
    pub(super) fn lower(
        &self,
        ids: &mut Ids,
        call: &Computed,
        row: &mut dyn ExpressionInputs,
    ) -> Result<Value, Error> {
        if self.null_literal {
            let mut literal = ids.generated("DBSPBoolLiteral");
            literal["type"] = call.result.type_node_with_origin(ids, true);
            return Ok(literal);
        }
        let mut arg = self.argument.lower(ids, row)?;
        if let Some(layout) = &self.input_cast {
            let ty =
                layout.type_node_with_origin(ids, matches!(self.argument, Operand::Integer(_)));
            arg = cast(ids, &call.position, arg, ty);
        }
        Ok(call.apply(ids, &self.function, vec![arg]))
    }
}
