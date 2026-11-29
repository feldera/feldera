//! Calcite retains casts of signed integer literals to unsigned types in Rex.

use super::{
    ConstantOperand, graph,
    literal::{Cell, CellText},
    source::{DeclarationTokens, SqlDisplay},
    table, without_parentheses,
};
use crate::{Expr, Failure, frel::CALCITE};
use feldera_sql_rel_model::{
    expression_objects::ObjectPosition, literals::LiteralValue, operators::OperatorObject,
    program::Program, types::TypeKind,
};
use sqlparser_064::ast::{CastKind, Spanned};

pub(super) fn unsigned_literal(
    program: &mut Program,
    tokens: &DeclarationTokens<'_>,
    expr: &Expr,
) -> Result<Option<ConstantOperand>, Failure> {
    let (expr, enclosing) = without_parentheses(expr);
    let Expr::Cast {
        kind: kind @ (CastKind::Cast | CastKind::DoubleColon),
        expr: source,
        data_type,
        format: None,
    } = expr
    else {
        return Ok(None);
    };
    let Ok((target @ TypeKind::Integer { signed: false, .. }, spelling)) =
        table::null_cast_type(data_type)
    else {
        return Ok(None);
    };
    let cell = Cell::parse(source)?;
    if !matches!(cell.value, LiteralValue::Integer { .. }) {
        return Ok(None);
    }
    let postfix = *kind == CastKind::DoubleColon;
    let position = if postfix {
        tokens.postfix_cast_position(source, enclosing)?
    } else {
        tokens.cast_position(source.span(), enclosing)?
    };
    let (arg, _) = cell.emit(program, tokens, source)?;
    let ty = graph::insert_type(
        &mut program.table.type_table,
        feldera_sql_rel_model::types::SqlType {
            kind: target,
            ..cell.sql_type()
        },
    );
    let root = graph::append_constant_call(
        program,
        OperatorObject::Builtin {
            registry: CALCITE.into(),
            registry_version: "1".into(),
            key: "SqlStdOperatorTable.CAST".into(),
        },
        vec![arg],
        ty,
        ObjectPosition::user(position),
    );
    Ok(Some(ConstantOperand {
        root,
        ty,
        folded: false,
        reduction_changed: false,
        display: SqlDisplay::literal(&CellText::Cast {
            operand: Box::new(cell.text),
            target: spelling,
            postfix,
        }),
    }))
}
