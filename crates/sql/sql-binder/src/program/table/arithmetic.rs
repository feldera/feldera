//! Bind a binary numeric projection while retaining the validated SQL spelling.
use super::{ProjectInput, ProjectValue, TableOperand};
use crate::{
    BinaryOperator, Expr, Failure,
    frel::{CALCITE, arithmetic_key},
    program::{graph::insert_type, literal::Cell, source::DeclarationTokens},
    unsupported,
};
use feldera_sql_rel_model::{
    TypeTable,
    expression_objects::ObjectPosition,
    literals::LiteralValue,
    relation_metadata::Coordinates,
    source::Origin,
    types::{SqlType, TypeKind},
};

pub(super) fn infix(
    types: &mut TypeTable,
    operands: [&Expr; 2],
    op: &BinaryOperator,
    column: impl Fn(&Expr) -> Result<(ProjectInput, String, String), Failure>,
    tokens: &DeclarationTokens<'_>,
    enclosing: usize,
) -> Result<(ProjectValue, String, String), Failure> {
    let [left, right] = operands;
    let position = if *op == BinaryOperator::Modulo {
        // Calcite replaces the infix operator with a MOD call at parser
        // position zero, then extends its range to cover the operands.
        let mut range = tokens.arithmetic_position(left, right, 0)?;
        range.line = 0;
        range.column = 0;
        ObjectPosition::Present {
            position: range,
            internal: None,
        }
    } else {
        ObjectPosition::user(tokens.arithmetic_position(left, right, enclosing)?)
    };
    bind(types, left, &op.to_string(), right, column, position)
}

pub(super) fn modulo(
    types: &mut TypeTable,
    arguments: &[&Expr],
    column: impl Fn(&Expr) -> Result<(ProjectInput, String, String), Failure>,
    position: Coordinates,
) -> Result<(ProjectValue, String, String), Failure> {
    let &[left, right] = arguments else {
        return Err(unsupported("MOD expects two operands"));
    };
    bind(
        types,
        left,
        "MOD",
        right,
        column,
        ObjectPosition::user(position),
    )
}

fn bind(
    types: &mut TypeTable,
    left: &Expr,
    symbol: &str,
    right: &Expr,
    column: impl Fn(&Expr) -> Result<(ProjectInput, String, String), Failure>,
    position: ObjectPosition,
) -> Result<(ProjectValue, String, String), Failure> {
    let mut operand = |expr: &Expr| -> Result<_, Failure> {
        let (expr, _) = crate::program::without_parentheses(expr);
        if matches!(expr, Expr::Identifier(_) | Expr::CompoundIdentifier(_)) {
            let (input, pretty, diagnostic) = column(expr)?;
            return Ok((TableOperand::Column(input), pretty, diagnostic));
        }
        let cell = Cell::numeric_operand(expr)?;
        let ty = insert_type(types, cell.sql_type());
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
    let kind = match (&left_type.kind, &right_type.kind) {
        (left, right) if matches!(symbol, "MOD" | "%") => left.arithmetic_result("MOD", right),
        (TypeKind::Null {}, ty) | (ty, TypeKind::Null {}) => ty.common_numeric_operand(ty).cloned(),
        (left, right) => left.arithmetic_result(symbol, right),
    }
    .ok_or_else(|| unsupported("arithmetic operands require compatible numeric types"))?;
    let key = arithmetic_key(symbol, matches!(kind, TypeKind::Integer { .. }))?;
    let decimal = matches!(kind, TypeKind::Decimal { .. });
    let result = SqlType {
        kind,
        nullable: left_type.nullable || right_type.nullable,
        origin: Origin::Absent {},
    };
    let ty = insert_type(types, result);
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
    let (pretty, diagnostic) = if symbol == "MOD" {
        (
            format!("MOD({left_pretty}, {right_pretty})"),
            format!("(MOD({left_diagnostic}, {right_diagnostic}))"),
        )
    } else {
        (
            format!("{left_pretty} {symbol} {right_pretty}"),
            format!("({left_diagnostic} {symbol} {right_diagnostic})"),
        )
    };
    Ok((value, pretty, diagnostic))
}
