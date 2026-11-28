//! Bind local temporal truncation, including Calcite's calendar folding rules.

use super::{
    ConstantOperand, graph,
    literal::Cell,
    source::{DeclarationTokens, SqlDisplay},
    without_parentheses,
};
use crate::{Expr, Failure, unsupported};
use chrono::{Datelike, Days, NaiveDate, Weekday};
use feldera_sql_rel_model::{
    expression_objects::ObjectPosition,
    literals::LiteralValue,
    operators::{OperatorObject, Truncation},
    program::Program,
    relation_metadata::Coordinates,
    source::Origin,
    types::{Precision, SqlType, TimeZone, TypeKind},
};

/// Return the start of the calendar period if it fits SQL DATE. Calcite's
/// WEEK starts on Sunday and its ISO year starts on the Monday of ISO week 1.
fn start_date(days: i32, field: &str) -> Option<i32> {
    let date = NaiveDate::from_epoch_days(days)?;
    let year = date.year();
    let start = match field {
        "DAY" => date,
        "WEEK" => {
            date.checked_sub_days(Days::new(u64::from(date.weekday().num_days_from_sunday())))?
        }
        "MONTH" => date.with_day(1)?,
        "QUARTER" => NaiveDate::from_ymd_opt(year, date.month0() / 3 * 3 + 1, 1)?,
        "YEAR" => NaiveDate::from_ymd_opt(year, 1, 1)?,
        "ISOYEAR" => NaiveDate::from_isoywd_opt(date.iso_week().year(), 1, Weekday::Mon)?,
        "DECADE" => NaiveDate::from_ymd_opt(year / 10 * 10, 1, 1)?,
        "CENTURY" => NaiveDate::from_ymd_opt((year - 1) / 100 * 100 + 1, 1, 1)?,
        "MILLENNIUM" => NaiveDate::from_ymd_opt((year - 1) / 1000 * 1000 + 1, 1, 1)?,
        _ => return None,
    };
    (start.year() > 0).then(|| start.to_epoch_days())
}

pub(super) fn field(expr: &Expr) -> Result<String, Failure> {
    match expr {
        Expr::Identifier(name) if name.quote_style.is_none() => Ok(name.value.to_ascii_uppercase()),
        _ => Err(unsupported("expected a truncation unit")),
    }
}

/// The reference executor abandons the whole batch if a valid DATE_TRUNC
/// crosses the lower year bound. Its other constant projections then stay calls.
pub(super) fn fold_overflows(expr: &Expr) -> bool {
    let Expr::Function(call) = without_parentheses(expr).0 else {
        return false;
    };
    let Ok((name, args)) = crate::scalar_args(call) else {
        return false;
    };
    if !name.eq_ignore_ascii_case("DATE_TRUNC") {
        return false;
    }
    let &[arg, unit] = args.as_slice() else {
        return false;
    };
    let Ok(Cell {
        value: LiteralValue::Date { epoch_days },
        ..
    }) = Cell::parse(arg)
    else {
        return false;
    };
    field(unit).is_ok_and(|unit| start_date(epoch_days, &unit).is_none())
}

fn spelling(function: Truncation, field: &str, pretty: &str, diagnostic: &str) -> SqlDisplay {
    let name = function.name();
    let mut display = SqlDisplay::atom(format!("{name}({pretty}, {field})"));
    let diagnostic = format!("{name}({diagnostic}, {field})");
    display.diagnostic = if function == Truncation::Date {
        format!("({diagnostic})")
    } else {
        diagnostic
    };
    display
}

/// Calcite inserts a cast to the default TIMESTAMP precision for DATE inputs.
fn signature(
    function: Truncation,
    input: &TypeKind,
    field: &str,
) -> Result<(TypeKind, bool), Failure> {
    let promote = function == Truncation::Timestamp && matches!(input, TypeKind::Date {});
    let timestamp = TypeKind::Timestamp {
        precision: Precision::Specified(6),
        zone: TimeZone::None,
    };
    let kind = function
        .result(if promote { &timestamp } else { input }, field)
        .ok_or_else(|| unsupported("invalid temporal truncation operands"))?;
    Ok((kind, promote))
}

pub(super) fn bind(
    program: &mut Program,
    tokens: &DeclarationTokens<'_>,
    function: Truncation,
    args: &[&Expr],
    position: Coordinates,
    fold: bool,
) -> Result<ConstantOperand, Failure> {
    let &[argument, unit] = args else {
        return Err(unsupported("expected a temporal value and truncation unit"));
    };
    let field = field(unit)?;
    let cell = Cell::parse(argument)?;
    let (kind, promote_date) = signature(function, &cell.kind, &field)?;
    let ty = graph::insert_type(
        &mut program.table.type_table,
        SqlType {
            kind,
            nullable: matches!(cell.value, LiteralValue::Null {}),
            origin: Origin::Absent {},
        },
    );
    let operand = SqlDisplay::literal(&cell.text);
    let display = spelling(function, &field, &operand.pretty, &operand.diagnostic);
    if fold && function == Truncation::Date && matches!(cell.kind, TypeKind::Date {}) {
        let value = match cell.value {
            LiteralValue::Date { epoch_days } => {
                start_date(epoch_days, &field).map(|epoch_days| LiteralValue::Date { epoch_days })
            }
            LiteralValue::Null {} => Some(LiteralValue::Null {}),
            _ => unreachable!("DATE literal was validated"),
        };
        if let Some(value) = value {
            return Ok(ConstantOperand {
                root: graph::append_literal(program, ty, value),
                ty,
                folded: true,
                reduction_changed: true,
                display,
            });
        }
    }
    let value = if promote_date && matches!(cell.value, LiteralValue::Null {}) {
        graph::append_literal(program, ty, LiteralValue::Null {})
    } else {
        let (value, _) = cell.emit(program, tokens, argument)?;
        if promote_date {
            graph::append_constant_call(
                program,
                OperatorObject::Builtin {
                    registry: crate::frel::CALCITE.into(),
                    registry_version: "1".into(),
                    key: "SqlStdOperatorTable.CAST".into(),
                },
                vec![value],
                ty,
                ObjectPosition::user(position.clone()),
            )
        } else {
            value
        }
    };
    let (flag_ty, unit) = graph::time_unit_flag(&mut program.table.type_table, field);
    let flag = graph::append_literal(program, flag_ty, unit);
    let root = graph::append_constant_call(
        program,
        OperatorObject::Builtin {
            registry: crate::frel::CALCITE.into(),
            registry_version: "1".into(),
            key: function.key().into(),
        },
        vec![value, flag],
        ty,
        ObjectPosition::user(position),
    );
    Ok(ConstantOperand {
        root,
        ty,
        folded: false,
        reduction_changed: false,
        display,
    })
}

pub(super) fn column(
    types: &mut feldera_sql_rel_model::TypeTable,
    function: Truncation,
    unit: &Expr,
    input: graph::ProjectInput,
    text: (String, String),
    position: Coordinates,
) -> Result<(graph::ProjectValue, String, String), Failure> {
    let field = field(unit)?;
    let source = &types.types[input.ty.0 as usize];
    let (kind, promote_date) = signature(function, &source.kind, &field)?;
    let ty = graph::insert_type(
        types,
        SqlType {
            kind,
            nullable: source.nullable,
            origin: Origin::Absent {},
        },
    );
    let display = spelling(function, &field, &text.0, &text.1);
    let flag = graph::TableOperand::time_unit(types, field);
    let mut operand = graph::TableOperand::Column(input);
    if promote_date {
        operand = graph::TableOperand::Computed(Box::new(graph::ProjectValue::Call {
            registry: crate::frel::CALCITE,
            key: "SqlStdOperatorTable.CAST",
            arguments: vec![operand],
            ty,
            position: ObjectPosition::user(position.clone()),
        }));
    }
    let call = graph::ProjectValue::Call {
        registry: crate::frel::CALCITE,
        key: function.key(),
        arguments: vec![operand, flag],
        ty,
        position: ObjectPosition::user(position),
    };
    Ok((call, display.pretty, display.diagnostic))
}
