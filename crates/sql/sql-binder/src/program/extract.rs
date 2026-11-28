//! Calcite folds EXTRACT on DATE literals and retains the other temporal calls.

use super::{
    ConstantOperand, graph, interval,
    literal::Cell,
    source::{DeclarationTokens, SqlDisplay},
    without_parentheses,
};
use crate::{Expr, Failure, unsupported};
use chrono::{Datelike, NaiveDate};
use feldera_sql_rel_model::{
    TypeId, TypeTable,
    expression_objects::ObjectPosition,
    literals::LiteralValue,
    operators::{OperatorObject, extract_operand},
    program::Program,
    source::Origin,
    types::{IntegerWidth, SqlType, TypeKind},
};
use sqlparser_064::{
    ast::{DateTimeField, Spanned},
    keywords::Keyword,
};

pub(super) fn bind(
    program: &mut Program,
    tokens: &DeclarationTokens<'_>,
    field: &DateTimeField,
    argument: &Expr,
    enclosing: usize,
    fold: bool,
) -> Result<ConstantOperand, Failure> {
    let field = field_name(field)?;
    let (cell, spelling) = match without_parentheses(argument).0 {
        Expr::Interval(interval) => interval::catalog_literal(interval)?,
        expr => {
            let cell = Cell::parse(expr)?;
            let spelling = SqlDisplay::literal(&cell.text);
            (cell, spelling)
        }
    };
    let render = |sql| format!("EXTRACT({field} FROM {sql})");
    let mut display = SqlDisplay::atom(render(spelling.pretty));
    display.diagnostic = render(spelling.diagnostic);
    let ty = result_type(
        &mut program.table.type_table,
        &field,
        &cell.kind,
        matches!(cell.value, LiteralValue::Null {}),
    )?;
    let folded = fold && matches!(cell.kind, TypeKind::Date {});
    let root = if folded {
        match cell.value {
            LiteralValue::Date { epoch_days } => {
                graph::append_integer(program, ty, date_part(&field, epoch_days)?)
            }
            LiteralValue::Null {} => graph::append_literal(program, ty, LiteralValue::Null {}),
            _ => return Err(unsupported("expected a DATE literal in EXTRACT")),
        }
    } else {
        let keyword = tokens.prefix_keyword(argument.span(), &[Keyword::EXTRACT])?;
        let position = tokens.call_position(keyword, enclosing)?;
        let (symbol, literal) = flag(&mut program.table.type_table, field);
        let flag = graph::append_literal(program, symbol, literal);
        let (value, _) = cell.emit(program, tokens, argument)?;
        graph::append_constant_call(
            program,
            OperatorObject::Builtin {
                registry: crate::frel::CALCITE.into(),
                registry_version: "1".into(),
                key: "SqlStdOperatorTable.EXTRACT".into(),
            },
            vec![flag, value],
            ty,
            ObjectPosition::user(position),
        )
    };
    Ok(ConstantOperand {
        root,
        ty,
        folded,
        reduction_changed: folded,
        display,
    })
}

pub(super) fn field_name(field: &DateTimeField) -> Result<String, Failure> {
    Ok(match field {
        DateTimeField::DayOfWeek => "DOW".to_owned(),
        DateTimeField::DayOfYear => "DOY".to_owned(),
        DateTimeField::Custom(_) => return Err(unsupported("custom EXTRACT time frame")),
        field => field.to_string(),
    })
}

pub(super) fn result_type(
    types: &mut TypeTable,
    field: &str,
    kind: &TypeKind,
    nullable: bool,
) -> Result<TypeId, Failure> {
    extract_operand(field, kind)
        .ok_or_else(|| unsupported("invalid EXTRACT field for operand type"))?;
    Ok(graph::insert_type(
        types,
        SqlType {
            nullable,
            kind: TypeKind::Integer {
                signed: true,
                width: IntegerWidth::I64,
            },
            origin: Origin::Absent {},
        },
    ))
}

pub(super) fn flag(types: &mut TypeTable, name: String) -> (TypeId, LiteralValue) {
    let ty = graph::insert_type(
        types,
        SqlType {
            nullable: false,
            kind: TypeKind::Symbol {},
            origin: Origin::Absent {},
        },
    );
    (
        ty,
        LiteralValue::Symbol {
            domain: "time_unit_range".into(),
            name,
        },
    )
}

fn date_part(field: &str, days: i32) -> Result<i64, Failure> {
    let date = NaiveDate::from_epoch_days(days)
        .ok_or_else(|| unsupported("DATE outside calendar range"))?;
    let year = i64::from(date.year());
    Ok(match field {
        "YEAR" => year,
        "MONTH" => i64::from(date.month()),
        "DAY" => i64::from(date.day()),
        "QUARTER" => i64::from(date.quarter()),
        "WEEK" => i64::from(date.iso_week().week()),
        "DOW" => i64::from(date.weekday().number_from_sunday()),
        "ISODOW" => i64::from(date.weekday().number_from_monday()),
        "ISOYEAR" => i64::from(date.iso_week().year()),
        "DOY" => i64::from(date.ordinal()),
        "DECADE" => year / 10,
        "CENTURY" => (year + 99) / 100,
        "MILLENNIUM" => (year + 999) / 1000,
        "EPOCH" => i64::from(days) * 86_400,
        "HOUR" | "MINUTE" | "SECOND" | "MILLISECOND" | "MICROSECOND" | "NANOSECOND" => 0,
        _ => return Err(unsupported("unknown DATE field in EXTRACT")),
    })
}
