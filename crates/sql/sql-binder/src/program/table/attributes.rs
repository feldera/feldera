//! Column value slots follow catalog order, regardless of the order of SQL clauses.

use super::{DeclarationTokens, TypeSpelling};
use crate::{
    Failure,
    program::{literal::Cell, source::SqlDisplay},
    unsupported,
};
use feldera_sql_rel_model::{TypeId, expressions::ExprId, program::Program, types::TypeKind};
use sqlparser_064::ast::{ColumnDef, ColumnOption, Expr};
use std::collections::{HashMap, hash_map::Entry};

/// The Java catalog shares validated DEFAULT literals across table declarations.
pub(super) type DefaultLiterals = HashMap<String, ExprId>;

#[derive(Default)]
pub(super) struct ColumnValues {
    pub(super) invalid_null_default: bool,
    pub(super) lateness: Option<u32>,
    pub(super) default: Option<u32>,
}

pub(super) fn bind(
    program: &mut Program,
    column: &ColumnDef,
    ty: TypeId,
    tokens: &DeclarationTokens<'_>,
    defaults: &mut DefaultLiterals,
    roots: &mut Vec<ExprId>,
    declaration: &mut TypeSpelling,
) -> Result<ColumnValues, Failure> {
    let mut lateness = None;
    let mut default = None;
    for option in &column.options {
        match &option.option {
            ColumnOption::Lateness { expression, .. } => lateness = Some(expression),
            ColumnOption::Default(value) => default = Some(value),
            _ => {}
        }
    }
    let mut add = |clause: &str, sql: &SqlDisplay, root| {
        for (text, suffix) in [
            (&mut declaration.quoted, &sql.pretty),
            (&mut declaration.diagnostic, &sql.diagnostic),
        ] {
            text.push(' ');
            text.push_str(clause);
            text.push(' ');
            text.push_str(suffix);
        }
        let slot = roots.len() as u32;
        roots.push(root);
        slot
    };
    let mut values = ColumnValues::default();
    if let Some(expr) = lateness {
        let (literal, display) = match crate::program::without_parentheses(expr).0 {
            Expr::Interval(interval) => crate::program::interval::catalog_literal(interval)?,
            _ => {
                let cell = Cell::parse(expr)?;
                let display = SqlDisplay::literal(&cell.text);
                (cell, display)
            }
        };
        let target = &program.table.type_table.types[ty.0 as usize].kind;
        let compatible = match &literal.kind {
            TypeKind::Interval { .. } => matches!(
                target,
                TypeKind::Date {} | TypeKind::Time { .. } | TypeKind::Timestamp { .. }
            ),
            TypeKind::Integer { signed: true, .. } => {
                matches!(target, TypeKind::Integer { signed: true, .. })
            }
            TypeKind::Decimal { .. } => matches!(target, TypeKind::Decimal { .. }),
            _ => false,
        };
        if !compatible
            || matches!(
                literal.value,
                feldera_sql_rel_model::literals::LiteralValue::Null {}
            )
        {
            return Err(unsupported(format!(
                "unsupported LATENESS for column {}",
                column.name
            )));
        }
        let root = literal.emit(program, tokens, expr)?.0;
        values.lateness = Some(add("LATENESS", &display, root));
    }
    if let Some(expr) = default {
        let literal = Cell::parse(expr)?;
        let target = &program.table.type_table.types[ty.0 as usize];
        let expr_kind = crate::program::without_parentheses(expr).0;
        if !target.nullable
            && matches!(
                literal.value,
                feldera_sql_rel_model::literals::LiteralValue::Null {}
            )
        {
            // Report null defaults together after the table's key diagnostics.
            values.invalid_null_default = true;
            return Ok(values);
        }
        if !literal.value.fits_scalar_column(target)
            || literal.needs_non_bmp_wrapper()
            || matches!(expr_kind, Expr::Cast { .. } | Expr::Identifier(_))
        {
            return Err(unsupported(format!(
                "unsupported DEFAULT for column {}",
                column.name
            )));
        }
        let sql = literal.text.render(true);
        let root = if matches!(
            literal.text,
            crate::program::literal::CellText::FoldedCall(_)
        ) {
            // Each validated call has its own Rex result, even for identical defaults.
            literal.emit(program, tokens, expr)?.0
        } else {
            match defaults.entry(sql.to_string()) {
                Entry::Occupied(entry) => *entry.get(),
                Entry::Vacant(entry) => *entry.insert(literal.emit(program, tokens, expr)?.0),
            }
        };
        values.default = Some(add("DEFAULT", &SqlDisplay::literal(&literal.text), root));
    }
    Ok(values)
}
