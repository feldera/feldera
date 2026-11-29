//! Bind a binary numeric projection while retaining the validated SQL spelling.
use super::{ProjectInput, ProjectValue, TableOperand};
use crate::{
    BinaryOperator, Expr, Failure,
    frel::{CALCITE, arithmetic_key},
    program::{graph::insert_type, literal::Cell},
    unsupported,
};
use feldera_sql_rel_model::{
    TypeTable,
    expression_objects::ObjectPosition,
    literals::LiteralValue,
    source::Origin,
    types::{SqlType, TypeKind},
};

pub(super) fn bind(
    types: &mut TypeTable,
    left: &Expr,
    op: &BinaryOperator,
    right: &Expr,
    argument: impl Fn(&Expr) -> Result<ProjectInput, Failure>,
    render: impl Fn(ProjectInput) -> (String, String),
    position: impl FnOnce() -> Result<feldera_sql_rel_model::relation_metadata::Coordinates, Failure>,
) -> Result<(ProjectValue, String, String), Failure> {
    let mut operand = |expr: &Expr| -> Result<_, Failure> {
        let (expr, _) = crate::program::without_parentheses(expr);
        if matches!(expr, Expr::Identifier(_) | Expr::CompoundIdentifier(_)) {
            let input = argument(expr)?;
            let (pretty, diagnostic) = render(input);
            return Ok((TableOperand::Column(input), pretty, diagnostic));
        }
        let cell = Cell::parse(expr)?;
        let ty = insert_type(
            types,
            SqlType {
                nullable: matches!(cell.value, LiteralValue::Null {}),
                kind: cell.kind,
                origin: Origin::Absent {},
            },
        );
        let input = match cell.value {
            LiteralValue::Integer { value } => TableOperand::Integer {
                ty,
                value: value
                    .parse()
                    .map_err(|_| unsupported("integer operand exceeds BIGINT"))?,
            },
            LiteralValue::Null {} => TableOperand::Null(ty),
            value @ LiteralValue::Decimal { .. } => {
                TableOperand::Computed(Box::new(ProjectValue::Literal { ty, value }))
            }
            _ => return Err(unsupported("expected an exact numeric arithmetic literal")),
        };
        Ok((
            input,
            cell.text.render(true).into_owned(),
            cell.text.render(false).into_owned(),
        ))
    };
    let (lhs, left_pretty, left_diagnostic) = operand(left)?;
    let (rhs, right_pretty, right_diagnostic) = operand(right)?;
    if !matches!(lhs, TableOperand::Column(_)) && !matches!(rhs, TableOperand::Column(_)) {
        return Err(unsupported(
            "arithmetic over a table requires a column operand",
        ));
    }
    let left_type = &types.types[lhs.ty().0 as usize];
    let right_type = &types.types[rhs.ty().0 as usize];
    let symbol = op.to_string();
    let kind = match (&left_type.kind, &right_type.kind) {
        (TypeKind::Null {}, ty) | (ty, TypeKind::Null {}) => ty.common_numeric_operand(ty).cloned(),
        (left, right) => left.arithmetic_result(&symbol, right),
    }
    .ok_or_else(|| unsupported("arithmetic operands require compatible numeric types"))?;
    let key = arithmetic_key(&symbol, matches!(kind, TypeKind::Integer { .. }))?;
    let decimal = matches!(kind, TypeKind::Decimal { .. });
    let result = SqlType {
        kind,
        nullable: left_type.nullable || right_type.nullable,
        origin: Origin::Absent {},
    };
    let ty = insert_type(types, result);
    let position = ObjectPosition::user(position()?);
    let mut value = ProjectValue::Call {
        registry: CALCITE,
        key,
        arguments: vec![lhs, rhs],
        ty,
        position: position.clone(),
    };
    if decimal {
        value = value.annotate_decimal(position);
    }
    super::constants::substitute(types, [&mut value], |_| None);
    Ok((
        value,
        format!("{left_pretty} {op} {right_pretty}"),
        format!("({left_diagnostic} {op} {right_diagnostic})"),
    ))
}
