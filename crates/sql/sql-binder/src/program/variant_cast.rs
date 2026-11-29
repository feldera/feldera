//! Resolve explicit casts between VARIANT and scalar values in constant queries.

use super::{
    ConstantOperand, graph,
    source::{DeclarationTokens, SqlDisplay},
    table, without_parentheses,
};
use crate::{Expr, Failure, unsupported};
use feldera_sql_rel_model::{
    expression_objects::{ObjectKind, ObjectPosition},
    literals::LiteralValue,
    operators::{JsonFunction, RuntimeFunction},
    program::Program,
    source::Origin,
    types::{SqlType, TypeKind},
};
use sqlparser_064::ast::CastKind;

fn produces_variant(expr: &Expr) -> bool {
    match without_parentheses(expr).0 {
        Expr::Cast { data_type, .. } => matches!(
            table::null_cast_type(data_type),
            Ok((TypeKind::Variant {}, _))
        ),
        Expr::Function(call) => crate::scalar_args(call).is_ok_and(|(name, _)| {
            matches!(
                RuntimeFunction::named(&name.to_ascii_uppercase()),
                Some(RuntimeFunction::Json(
                    JsonFunction::Parse
                        | JsonFunction::TryParse
                        | JsonFunction::Merge
                        | JsonFunction::VariantNull
                ))
            )
        }),
        _ => false,
    }
}

pub(super) fn operand_of_cast(expression: &Expr) -> Option<&Expr> {
    let Expr::Cast {
        expr, format: None, ..
    } = without_parentheses(expression).0
    else {
        return None;
    };
    (produces_variant(expression) || produces_variant(expr)).then_some(expr)
}

pub(super) fn bind(
    program: &mut Program,
    tokens: &DeclarationTokens<'_>,
    expression: &Expr,
    fold: bool,
    operand: impl FnOnce(&mut Program, &Expr) -> Result<ConstantOperand, Failure>,
) -> Result<Option<ConstantOperand>, Failure> {
    let (inner, enclosing) = without_parentheses(expression);
    let Expr::Cast {
        kind: syntax,
        expr,
        data_type,
        format: None,
    } = inner
    else {
        return Ok(None);
    };
    let variant_target = produces_variant(inner);
    if !variant_target && !produces_variant(expr) {
        return Ok(None);
    }

    let (target, spelling) =
        table::located_null_cast_type(program, data_type, || tokens.cast_type_position(expr))?;
    let input = operand(program, expr)?;
    let source = &program.table.type_table.types[input.ty.0 as usize];
    if !source.kind.is_scalar_variant_cast_to(&target) {
        return Err(unsupported(
            "expected a scalar conversion to or from VARIANT",
        ));
    }
    let safe = *syntax == CastKind::SafeCast;
    let postfix = *syntax == CastKind::DoubleColon;
    let show = |text: &str, quoted| {
        if safe {
            spelling.safe_cast(text, quoted)
        } else {
            spelling.cast(text, quoted, postfix)
        }
    };
    let mut display = SqlDisplay::atom(show(&input.display.pretty, true));
    display.diagnostic = show(&input.display.diagnostic, false);
    let decimal = matches!(target, TypeKind::Decimal { .. });
    let nullable = source.cast_result_nullable(&target, safe);
    let ty = graph::insert_type(
        &mut program.table.type_table,
        SqlType {
            kind: target,
            nullable,
            origin: Origin::Absent {},
        },
    );
    let graph = &mut program.expressions.expressions;
    let input_node = &mut graph[input.root.0 as usize];
    if let ObjectKind::Literal { literal } = &mut input_node.kind
        && matches!(literal.value, LiteralValue::Null {})
    {
        literal.ty = ty;
        input_node.ty = ty;
        return Ok(Some(ConstantOperand {
            ty,
            folded: true,
            display,
            ..input
        }));
    }
    let root = if fold && input.ty == ty {
        // Calcite rebuilds a reduced cast of a literal without its SQL
        // position. A supplementary character is a runtime call at this point.
        if matches!(without_parentheses(expr).0, Expr::Cast { .. })
            && let ObjectKind::Call { arguments, .. } = &graph[input.root.0 as usize].kind
            && let [arg] = arguments.as_slice()
            && matches!(graph[arg.0 as usize].kind, ObjectKind::Literal { .. })
        {
            program.expressions.expressions[input.root.0 as usize].position =
                ObjectPosition::Absent {};
        }
        input.root
    } else {
        let position = if postfix {
            tokens.postfix_cast_position(expr, enclosing)?
        } else {
            tokens.cast_position(tokens.literal_span(expr)?, enclosing)?
        };
        if safe && !nullable {
            return Err(tokens.compilation_error(position, REQUIRED_VARIANT.into()));
        }
        let cast = |program: &mut Program, arg, key: &str| {
            graph::append_calcite_call(
                program,
                key,
                vec![arg],
                ty,
                ObjectPosition::user(position.clone()),
            )
        };
        let root = cast(
            program,
            input.root,
            if safe {
                "SqlLibraryOperators.SAFE_CAST"
            } else {
                "SqlStdOperatorTable.CAST"
            },
        );
        if decimal {
            cast(program, root, "SqlStdOperatorTable.CAST")
        } else {
            root
        }
    };
    Ok(Some(ConstantOperand {
        root,
        ty,
        folded: false,
        reduction_changed: input.reduction_changed,
        display,
    }))
}

pub(super) const REQUIRED_VARIANT: &str = "SAFE_CAST cannot convert to a non-nullable VARIANT";
