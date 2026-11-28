//! Bind constant LIKE predicates and preserve their validated SQL spelling.

use super::{
    ConstantOperand, graph,
    literal::Cell,
    source::{DeclarationTokens, SqlDisplay},
};
use crate::{Expr, Failure, unsupported};
use feldera_fold_probe::LikeOperator;
use feldera_sql_rel_model::{
    literals::LiteralValue,
    program::Program,
    source::Origin,
    types::{SqlType, TypeKind},
};

pub(super) fn bind(
    program: &mut Program,
    expression: &Expr,
    tokens: &DeclarationTokens<'_>,
    enclosing: usize,
    fold: bool,
) -> Result<Option<ConstantOperand>, Failure> {
    let (operator, negated, text, pattern, escape) = match expression {
        Expr::Like {
            negated,
            any: false,
            expr,
            pattern,
            escape_char,
        } => (LikeOperator::Like, *negated, expr, pattern, escape_char),
        Expr::ILike {
            negated,
            any: false,
            expr,
            pattern,
            escape_char,
        } => (LikeOperator::ILike, *negated, expr, pattern, escape_char),
        _ => return Ok(None),
    };
    if !fold {
        return Err(unsupported("unreduced LIKE expression"));
    }
    let last = escape.as_deref().unwrap_or(pattern);
    let position = || tokens.infix_literal_position(text, last, enclosing);
    let text = Cell::parse(text)?;
    let pattern = Cell::parse(pattern)?;
    let escape = escape.as_deref().map(Cell::parse).transpose()?;
    let operands = [&text, &pattern].into_iter().chain(&escape);
    let mut charsets = operands.clone().filter_map(|cell| cell.kind.charset());
    if let Some(first) = charsets.next()
        && charsets.any(|next| next != first)
    {
        let args = operands
            .map(|cell| cell.text.render(false))
            .collect::<Vec<_>>()
            .join(", ");
        return Err(tokens.compilation_error(
            position()?,
            format!("Operands {args} not comparable to each other"),
        ));
    }
    let text_value = character(&text)?;
    let pattern_value = character(&pattern)?;
    let escape_value = escape.as_ref().map(character).transpose()?;
    let value = match (text_value, pattern_value, escape_value) {
        (Some(text), Some(pattern), escape) if escape != Some(None) => {
            let matched = operator
                .matches(text, pattern, escape.flatten())
                .map_err(|error| {
                    unsupported(format!("cannot fold {}: {error:?}", operator.sql()))
                })?;
            LiteralValue::Boolean {
                value: matched != negated,
            }
        }
        _ => LiteralValue::Null {},
    };
    let render = |quoted| {
        let mut sql = format!(
            "{} {}{} {}",
            text.text.render(quoted),
            if negated { "NOT " } else { "" },
            operator.sql(),
            pattern.text.render(quoted)
        );
        if let Some(escape) = &escape {
            sql.push_str(" ESCAPE ");
            sql.push_str(&escape.text.render(quoted));
        }
        sql
    };
    let mut display = SqlDisplay::atom(render(true));
    display.diagnostic = format!("({})", render(false));
    let ty = graph::insert_type(
        &mut program.table.type_table,
        SqlType {
            kind: TypeKind::Boolean {},
            nullable: matches!(value, LiteralValue::Null {}),
            origin: Origin::Absent {},
        },
    );
    Ok(Some(ConstantOperand {
        root: graph::append_literal(program, ty, value),
        ty,
        display,
        folded: true,
        reduction_changed: true,
    }))
}

fn character(cell: &Cell) -> Result<Option<&str>, Failure> {
    match (&cell.value, &cell.kind) {
        (LiteralValue::Character { value }, TypeKind::Character { .. })
            if !cell.needs_non_bmp_wrapper() =>
        {
            Ok(Some(value))
        }
        (LiteralValue::Null {}, TypeKind::Null {} | TypeKind::Character { .. }) => Ok(None),
        _ => Err(unsupported(
            "LIKE operand requires a runtime expression or coercion",
        )),
    }
}
