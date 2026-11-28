//! Bind literal operands of text functions evaluated by the runtime.

use super::{
    ConstantOperand, graph,
    literal::{Cell, temporal},
    source::{DeclarationTokens, SqlDisplay},
};
use crate::{Expr, Failure, unsupported};
use feldera_sql_rel_model::{
    expression_objects::ObjectPosition, literals::LiteralValue, operators::TextFunction,
    program::Program, relation_metadata::Coordinates, types::TypeKind,
};

pub(super) fn bind(
    program: &mut Program,
    function: &TextFunction,
    arguments: &[&Expr],
    tokens: &DeclarationTokens<'_>,
    position: Coordinates,
    fold: bool,
) -> Result<ConstantOperand, Failure> {
    let mut cells = arguments
        .iter()
        .map(|arg| Cell::parse(arg))
        .collect::<Result<Vec<_>, _>>()?;
    let wrapped = cells.iter().any(Cell::needs_non_bmp_wrapper);
    let mut cast = None;
    let mut reduction_changed = false;
    if let [_, value] = cells.as_mut_slice()
        && let Some((kind, name)) = function.format_input()
        && matches!(value.kind, TypeKind::Character { .. })
    {
        value.value = match &value.value {
            LiteralValue::Null {} => LiteralValue::Null {},
            LiteralValue::Character { value: text } => {
                // A failed sibling reduction keeps the DATE cast in the project.
                reduction_changed = matches!(kind, TypeKind::Date {});
                if reduction_changed && !fold {
                    return Err(unsupported("unreduced character-to-DATE cast"));
                }
                temporal::coerce_text(&kind, text)
                    .ok_or_else(|| unsupported("datetime text argument requires a runtime cast"))?
            }
            _ => return Err(unsupported("expected a character literal")),
        };
        value.kind = kind;
        cast = Some(name);
    }
    let mut operands = Vec::with_capacity(arguments.len());
    let mut types = Vec::with_capacity(arguments.len());
    for (cell, expr) in cells.iter().zip(arguments) {
        let (root, ty) = cell.emit(program, tokens, expr)?;
        operands.push(root);
        types.push(ty);
    }
    let types = types
        .iter()
        .map(|ty| &program.table.type_table.types[ty.0 as usize])
        .collect::<Vec<_>>();
    let result = function
        .result(&types)
        .ok_or_else(|| unsupported(format!("unsupported {} signature", function.sql_name)))?;
    let ty = graph::insert_type(&mut program.table.type_table, result);
    let root = graph::append_constant_call(
        program,
        function.operator(),
        operands,
        ty,
        ObjectPosition::user(position),
    );
    let render = |quoted| {
        let name = if wrapped {
            let name = function.sql_name.to_ascii_lowercase();
            if quoted { format!("`{name}`") } else { name }
        } else {
            function.sql_name.to_owned()
        };
        let operands = cells
            .iter()
            .enumerate()
            .map(|(index, cell)| {
                let text = cell.text.render(quoted);
                match (cast.filter(|_| !wrapped), index) {
                    (Some(target), 1) => format!("CAST({text} AS {target})"),
                    (Some(_), 0) if matches!(cell.kind, TypeKind::Null {}) => {
                        if quoted {
                            "CAST(NULL AS VARCHAR CHARACTER SET `UTF-8`)".into()
                        } else {
                            "CAST(NULL AS VARCHAR)".into()
                        }
                    }
                    _ => text.into_owned(),
                }
            })
            .collect::<Vec<_>>();
        format!("{name}({})", operands.join(", "))
    };
    let mut display = SqlDisplay::atom(render(true));
    display.diagnostic = if function.sql_name == "RLIKE" && !wrapped {
        format!("({})", render(false))
    } else {
        render(false)
    };
    Ok(ConstantOperand {
        root,
        ty,
        folded: false,
        reduction_changed,
        display,
    })
}
