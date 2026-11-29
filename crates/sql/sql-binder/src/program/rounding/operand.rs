//! Numeric arguments evaluated by the rounding functions.
use super::{Cell, DeclarationTokens, SqlDisplay, null_cast_type};
use crate::{
    Expr, Failure,
    program::numeric_cast::{cast_display, cast_numeric},
    unsupported,
};
use feldera_sql_rel_model::{literals::LiteralValue, program::Program, types::TypeKind};
use sqlparser_064::ast::{CastKind, UnaryOperator};

pub(super) struct Operand {
    pub(super) kind: TypeKind,
    pub(super) value: LiteralValue,
    pub(super) display: SqlDisplay,
    pub(super) negate_float: bool,
}

impl Operand {
    pub(super) fn parse(
        program: &mut Program,
        tokens: &DeclarationTokens<'_>,
        expr: &Expr,
    ) -> Result<Self, Failure> {
        if let Ok(cell) = Cell::parse_projection(program, tokens, expr) {
            return Ok(Self {
                display: SqlDisplay::literal(&cell.text),
                negate_float: false,
                kind: cell.kind,
                value: cell.value,
            });
        }
        let (expr, _) = crate::program::without_parentheses(expr);
        let (expr, negate) = match expr {
            Expr::UnaryOp {
                op: UnaryOperator::Minus,
                expr,
            } => (crate::program::without_parentheses(expr).0, true),
            _ => (expr, false),
        };
        let Expr::Cast {
            kind: cast @ (CastKind::Cast | CastKind::DoubleColon),
            expr,
            data_type,
            format: None,
        } = expr
        else {
            return Err(unsupported("expected a literal numeric rounding operand"));
        };
        let (kind, ty) = null_cast_type(data_type)?;
        let cell = Cell::parse(expr)?;
        let value = cast_numeric(&cell, &kind, negate)?;
        let display = cast_display(&ty, &cell, *cast == CastKind::DoubleColon, negate);
        Ok(Self {
            negate_float: negate && matches!(kind, TypeKind::Float { .. }),
            kind,
            value,
            display,
        })
    }
}
