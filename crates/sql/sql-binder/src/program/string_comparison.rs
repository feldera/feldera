//! Validate and fold comparisons between character literals in constant projections.

use super::{
    ConstantOperand,
    literal::Cell,
    source::{DeclarationTokens, SqlDisplay},
    string_cast::folded,
    without_parentheses,
};
use crate::{BinaryOperator, Expr, Failure, Value, unsupported};
use feldera_sql_rel_model::{
    literals::LiteralValue,
    program::Program,
    types::{Precision, TypeKind},
};

/// A bare NULL on the left inherits the right operand's type in validated SQL.
/// A bare NULL on the right retains its original spelling.
pub(super) fn bind(
    program: &mut Program,
    expression: &Expr,
    tokens: &DeclarationTokens,
    enclosing: usize,
    fold: bool,
) -> Result<Option<ConstantOperand>, Failure> {
    let Expr::BinaryOp { left, op, right } = expression else {
        return Ok(None);
    };
    use BinaryOperator::{Eq, Gt, GtEq, Lt, LtEq, NotEq};
    if !matches!(op, Eq | NotEq | Lt | LtEq | Gt | GtEq) {
        return Ok(None);
    }
    let literal = |expr: &Expr| {
        matches!(without_parentheses(expr).0, Expr::Value(v)
        if matches!(v.value, Value::SingleQuotedString(_) | Value::EscapedStringLiteral(_) | Value::UnicodeStringLiteral(_) | Value::Null))
    };
    if !literal(left) || !literal(right) {
        return Ok(None);
    }
    let lhs = Cell::parse(left)?;
    let rhs = Cell::parse(right)?;
    let (a, b) = (lhs.kind.charset(), rhs.kind.charset());
    let Some(charset) = a.or(b) else {
        return Ok(None);
    };
    if let (Some(a), Some(b)) = (a, b)
        && a != b
    {
        let position = tokens.infix_literal_position(left, right, enclosing)?;
        return Err(tokens.compilation_error(
            position,
            format!(
                "Cannot apply operation '{op}' to strings with different charsets '{a}' and '{b}'"
            ),
        ));
    }
    if !fold || lhs.needs_non_bmp_wrapper() || rhs.needs_non_bmp_wrapper() {
        return Err(unsupported(
            "character comparison requires a runtime expression",
        ));
    }
    let width = |cell: &Cell| match cell.kind {
        TypeKind::Character {
            length: Precision::Specified(n),
            ..
        } => Some(n),
        _ => None,
    };
    let (left_width, right_width) = (width(&lhs), width(&rhs));
    let common_width = left_width
        .max(right_width)
        .expect("at least one literal CHAR");
    let widen = matches!((left_width, right_width), (Some(a), Some(b)) if a != b);
    let value = match (&lhs.value, &rhs.value) {
        (LiteralValue::Character { value: a }, LiteralValue::Character { value: b }) => {
            let ord = a.encode_utf16().cmp(b.encode_utf16());
            LiteralValue::Boolean {
                value: match op {
                    Eq => ord.is_eq(),
                    NotEq => ord.is_ne(),
                    Lt => ord.is_lt(),
                    LtEq => ord.is_le(),
                    Gt => ord.is_gt(),
                    GtEq => ord.is_ge(),
                    _ => unreachable!("checked comparison operator"),
                },
            }
        }
        _ => LiteralValue::Null {},
    };
    let render = |quoted| {
        let name = if widen { "VARCHAR" } else { "CHAR" };
        let cast = |cell: &Cell| {
            let arg = cell.text.render(quoted);
            let ty = format!("{name}({common_width})");
            if quoted {
                format!("CAST({arg} AS {ty} CHARACTER SET `{charset}`)")
            } else {
                format!("CAST({arg} AS {ty})")
            }
        };
        let left = if widen || left_width.is_none() {
            cast(&lhs)
        } else {
            lhs.text.render(quoted).into_owned()
        };
        let right = if widen {
            cast(&rhs)
        } else {
            rhs.text.render(quoted).into_owned()
        };
        format!("{left} {op} {right}")
    };
    let mut display = SqlDisplay::atom(render(true));
    display.diagnostic = format!("({})", render(false));
    Ok(Some(folded(
        program,
        TypeKind::Boolean {},
        value,
        display,
        true,
    )))
}
