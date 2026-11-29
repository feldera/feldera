//! Result-type inference and casts for searched CASE expressions.
use super::super::constants::as_output;
use super::{
    DeclarationTokens, Expr, Failure, ObjectPosition, ProjectValue, ProjectionExpression, SqlType,
    TypeId, TypeKind, TypeTable, call, graph, unsupported,
};
use crate::program::{
    implicit_cast::{ArgumentReduction, ImplicitCast},
    literal_type::common_type,
};
use feldera_sql_rel_model::{
    literals::{DecimalRounding, ExactDecimal, LiteralValue},
    relation_metadata::Coordinates,
};

pub(super) fn arm(
    types: &mut TypeTable,
    mut value: ProjectValue,
    result: TypeId,
    position: &ObjectPosition,
    optimize: bool,
) -> Result<ProjectValue, Failure> {
    let source = &types.types[value.ty().0 as usize];
    let output = &types.types[result.0 as usize];
    if value.ty() == result {
        return Ok(value);
    }
    if matches!(value, ProjectValue::Null(_)) {
        return Ok(ProjectValue::Null(result));
    }
    if optimize && source.kind == output.kind {
        value.simplify_literal_casts();
        return Ok(value);
    }
    let required = SqlType {
        nullable: false,
        ..output.clone()
    };
    let literal = match (&value, &output.kind) {
        (ProjectValue::Integer { value, .. }, TypeKind::Integer { .. }) => {
            return Ok(ProjectValue::Integer {
                ty: graph::insert_type(types, required),
                value: *value,
            });
        }
        (value, TypeKind::Decimal { scale, .. }) => {
            let number = match value {
                ProjectValue::Integer { value, .. } => Some(ExactDecimal {
                    coefficient: value.to_string(),
                    scale: 0,
                }),
                ProjectValue::Literal { value, .. } => value.as_exact_decimal(),
                _ => None,
            };
            number
                .map(|number| {
                    number
                        .at_sql_scale(*scale, DecimalRounding::HalfUp)
                        .map(|value| LiteralValue::Decimal { value })
                        .ok_or_else(|| {
                            unsupported("CASE literal exceeds the inferred decimal precision")
                        })
                })
                .transpose()?
        }
        (ProjectValue::Literal { value, .. }, _)
            if source.kind == output.kind
                || matches!(
                    (&source.kind, &output.kind),
                    (TypeKind::Character { .. }, TypeKind::Character { .. })
                ) =>
        {
            Some(value.clone())
        }
        _ => None,
    };
    Ok(match literal {
        Some(value) => ProjectValue::Literal {
            ty: graph::insert_type(types, required),
            value,
        },
        None => call("SqlStdOperatorTable.CAST", [value], result, position),
    })
}

/// A character arm causes validation to cast scalar siblings to VARCHAR before
/// CASE infers its common result type. The validated SQL includes these casts.
pub(super) fn text(
    types: &mut TypeTable,
    field: &mut ProjectionExpression,
    tokens: &DeclarationTokens,
    expr: &Expr,
    optimize: bool,
) -> Result<(), Failure> {
    let (value, pretty, diagnostic) = &mut field.expression;
    if matches!(
        types.types[value.ty().0 as usize].kind,
        TypeKind::Null {} | TypeKind::Character { .. }
    ) {
        return Ok(());
    }
    let mut operand = (
        value.clone().into(),
        std::mem::take(pretty),
        std::mem::take(diagnostic),
    );
    let cast =
        ImplicitCast::Varchar.coerce_table(types, &mut operand, tokens, expr, optimize, true)?;
    let (arg, sql, diag) = operand;
    if let Some(original) = field.before_evaluation.take() {
        let mut original = (original.into(), String::new(), String::new());
        ImplicitCast::Varchar.coerce_table(types, &mut original, tokens, expr, false, false)?;
        field.before_evaluation = Some(as_output(&original.0, original.0.ty()));
    } else if let ArgumentReduction::Folded(original) = cast {
        field.before_evaluation = Some(as_output(&original, original.ty()));
        field.reduced = true;
    }
    field.expression = (as_output(&arg, arg.ty()), sql, diag);
    Ok(())
}

pub(super) fn common_result(
    types: &mut TypeTable,
    left: TypeId,
    right: TypeId,
    tokens: &DeclarationTokens,
    position: &Coordinates,
) -> Result<TypeId, Failure> {
    common_type(types, left, right).map_err(|failure| {
        use TypeKind::*;
        let lhs = &types.types[left.0 as usize].kind;
        let rhs = &types.types[right.0 as usize].kind;
        let scalar = |kind: &TypeKind| {
            matches!(
                kind,
                Boolean {} | Integer { .. } | Decimal { .. } | Float { .. } | Date {}
            )
        };
        let message = match (lhs, rhs) {
            (Array { .. }, Character { .. }) | (Character { .. }, Array { .. }) => {
                let (array, text) = if matches!(lhs, Array { .. }) {
                    (left, right)
                } else {
                    (right, left)
                };
                let source = if matches!(
                    types.types[text.0 as usize].kind,
                    Character {
                        length: feldera_sql_rel_model::types::Precision::Unspecified,
                        ..
                    }
                ) {
                    "VARCHAR".into()
                } else if let Ok(name) = crate::program::array::type_sql(types, text, false) {
                    name
                } else {
                    return failure;
                };
                let Ok(target) = crate::program::array::type_sql(types, array, false) else {
                    return failure;
                };
                format!(
                    "CAST cannot be used to convert {source} to {}",
                    target.replace("INTEGER", "INT")
                )
            }
            (Array { .. } | Boolean {}, other) | (other, Array { .. } | Boolean {})
                if scalar(other) =>
            {
                "Illegal mixing of types in CASE or COALESCE statement".into()
            }
            _ => return failure,
        };
        tokens.compilation_error(position.clone(), message)
    })
}
