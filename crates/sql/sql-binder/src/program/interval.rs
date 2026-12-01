//! Bind SQL interval literals and datetime arithmetic at the precision of the Rex result.

mod clock;
pub(super) mod numeric;
mod qualifier;

use super::{ConstantOperand, graph, literal::Cell, source::SqlDisplay, without_parentheses};
use crate::{Expr, Failure, unsupported};
use chrono::{Datelike, Months, NaiveDate};
use feldera_sql_rel_model::{
    literals::LiteralValue,
    program::Program,
    source::Origin,
    types::{Precision, SqlType, TypeKind},
};
use sqlparser_064::ast::{BinaryOperator, Interval};

const MICROS_PER_SECOND: i64 = 1_000_000;
const MICROS_PER_DAY: i64 = 86_400 * MICROS_PER_SECOND;

pub(super) fn bind(
    program: &mut Program,
    expr: &Expr,
    tokens: &super::DeclarationTokens<'_>,
    fold: bool,
) -> Result<Option<ConstantOperand>, Failure> {
    let (inner, enclosing) = without_parentheses(expr);
    if let Expr::Interval(interval) = inner {
        let span = tokens.parenthesized_span(tokens.interval_span(interval)?, enclosing)?;
        let literal = ProjectedInterval::parse(program, interval)?;
        let (root, ty) = literal.emit(program, tokens, span)?;
        return Ok(Some(ConstantOperand {
            root,
            ty,
            folded: !literal.retain_product,
            reduction_changed: literal.folded_product(),
            display: literal.display,
        }));
    }
    if parts(expr).is_none() {
        if matches!(
            without_parentheses(expr).0,
            Expr::Cast {
                data_type: crate::DataType::Time(..),
                ..
            }
        ) {
            return clock::bind(program, tokens, expr);
        }
        return Ok(None);
    }
    if let Some(time) = clock::bind(program, tokens, expr)? {
        return Ok(Some(time));
    }
    if !fold {
        return Ok(None);
    }
    let (kind, value, display) = evaluate(expr)?;
    let ty = graph::insert_type(
        &mut program.table.type_table,
        SqlType {
            kind,
            nullable: false,
            origin: Origin::Absent {},
        },
    );
    Ok(Some(ConstantOperand {
        root: graph::append_literal(program, ty, value),
        ty,
        folded: true,
        reduction_changed: true,
        display,
    }))
}

struct ProjectedInterval<'a> {
    sql: &'a Interval,
    cell: Cell,
    display: SqlDisplay,
    retain_product: bool,
}

impl<'a> ProjectedInterval<'a> {
    fn parse(program: &Program, sql: &'a Interval) -> Result<Self, Failure> {
        let (cell, mut display) = parse_literal(sql)?;
        let numeric = quoted_value(sql).is_none();
        if numeric {
            display.pretty = format!("({})", display.pretty);
            display.diagnostic = format!("({})", display.diagnostic);
        }
        let retain_product = numeric && !numeric::folds(program, &cell);
        Ok(Self {
            sql,
            cell,
            display,
            retain_product,
        })
    }

    fn folded_product(&self) -> bool {
        !self.retain_product && quoted_value(self.sql).is_none()
    }

    fn emit(
        &self,
        program: &mut Program,
        tokens: &super::DeclarationTokens<'_>,
        span: sqlparser_064::tokenizer::Span,
    ) -> Result<
        (
            feldera_sql_rel_model::expressions::ExprId,
            feldera_sql_rel_model::TypeId,
        ),
        Failure,
    > {
        let ty = graph::insert_type(&mut program.table.type_table, self.cell.sql_type());
        let root = if self.retain_product {
            numeric::constructor(program, self.sql, ty, tokens, tokens.coordinates(span)?)?
        } else {
            graph::append_literal(program, ty, self.cell.value.clone())
        };
        Ok((root, ty))
    }
}

/// An interval can carry a sign both inside and outside the quoted magnitude.
fn quoted_value(interval: &Interval) -> Option<(&str, bool)> {
    let (value, negative) = match interval.value.as_ref() {
        Expr::UnaryOp {
            op: sqlparser_064::ast::UnaryOperator::Minus,
            expr,
        } => (expr.as_ref(), true),
        Expr::UnaryOp {
            op: sqlparser_064::ast::UnaryOperator::Plus,
            expr,
        } => (expr.as_ref(), false),
        expr => (expr, false),
    };
    match value {
        Expr::Value(v) if let crate::Value::SingleQuotedString(s) = &v.value => Some((s, negative)),
        _ => None,
    }
}

pub(super) fn values_literal(interval: &Interval) -> Result<Cell, Failure> {
    let (mut cell, display) = parse_literal(interval)?;
    if quoted_value(interval).is_none() {
        cell.text = super::literal::CellText::NumericInterval(display);
    }
    Ok(cell)
}

/// The declaration keeps the written interval qualifier. Rex stores months or
/// decimal milliseconds, including the scale produced by unit multiplication.
pub(super) fn catalog_literal(interval: &Interval) -> Result<(Cell, SqlDisplay), Failure> {
    let (cell, display) = parse_literal(interval)?;
    if !numeric::fits_storage(&cell) {
        return Err(unsupported("year-month interval exceeds the runtime range"));
    }
    Ok((cell, display))
}

fn parse_literal(interval: &Interval) -> Result<(Cell, SqlDisplay), Failure> {
    use feldera_sql_rel_model::literals::{ExactDecimal, IntervalStorageUnit};
    let (amount, kind, display) = qualifier::parse(interval)?;
    let (coefficient, scale, unit) = match amount {
        Amount::Months(n) if quoted_value(interval).is_some() && i32::try_from(n).is_err() => {
            return Err(unsupported("year-month interval exceeds the runtime range"));
        }
        Amount::Months(n) => (i128::from(n), 0, IntervalStorageUnit::Months),
        Amount::Micros(n) if quoted_value(interval).is_none() => {
            (i128::from(n), 3, IntervalStorageUnit::Milliseconds)
        }
        Amount::Micros(n) if n % 1000 == 0 => {
            (i128::from(n / 1000), 0, IntervalStorageUnit::Milliseconds)
        }
        Amount::Micros(n) => (i128::from(n) * 1000, 6, IntervalStorageUnit::Milliseconds),
    };
    let cell = Cell {
        kind,
        text: super::literal::CellText::Literal(display.pretty.clone()),
        value: LiteralValue::Interval {
            value: ExactDecimal {
                coefficient: coefficient.to_string(),
                scale,
            },
            unit,
        },
    };
    Ok((cell, display))
}

/// External views cannot expose interval columns in the default I/O profile.
pub(super) fn validate_output(
    program: &Program,
    declaration: &super::ViewDeclaration,
    query: &super::BoundQuery,
    view: &sqlparser_064::ast::CreateView,
    tokens: &super::DeclarationTokens<'_>,
) -> Result<(), Failure> {
    let mut messages = Vec::new();
    let mut names = super::OutputNames::default();
    let range = crate::relation_ident(&view.name)?.span;
    for (i, (field, id)) in query.fields.iter().enumerate() {
        let name = &declaration.columns.get(i).unwrap_or(field).name;
        let name = names.disambiguate(name).unwrap_or_else(|| name.clone());
        let ty = &program.table.type_table.types[id.0 as usize];
        let TypeKind::Interval {
            start,
            end,
            leading_precision,
            fractional_precision,
        } = ty.kind
        else {
            continue;
        };
        let qualifier = start.qualifier_sql(end, leading_precision, fractional_precision);
        let nullability = if ty.nullable { "" } else { " NOT NULL" };
        let message = format!(
            "Column '{name}' of view '{}' has type 'INTERVAL {qualifier}{nullability}' which is currently not allowed in a view.",
            declaration.name.name
        );
        messages.push(
            tokens
                .source
                .diagnostic(
                    range,
                    crate::DiagnosticKind::UnsupportedColumnType,
                    &message,
                )
                .ok_or_else(|| unsupported("missing diagnostic position for view"))?,
        );
    }
    let mut messages = messages.into_iter();
    let Some(first) = messages.next() else {
        return Ok(());
    };
    let terminal = crate::CompilerDiagnostic::at(
        Default::default(),
        &[],
        false,
        "Compilation error",
        "Stopping compilation due to errors",
    )
    .map_err(unsupported)?;
    Err(Failure {
        category: "unsupported_column_type",
        message: first.message.clone(),
        span: Some(crate::span(range)),
        compiler_diagnostic: Some(Box::new(first)),
        related_diagnostics: messages.chain([terminal]).collect(),
        diagnostic_span: None,
    })
}

struct Operation<'a> {
    temporal: &'a Expr,
    interval: &'a Interval,
    interval_parentheses: usize,
    op: &'a BinaryOperator,
    interval_first: bool,
}

fn parts(expr: &Expr) -> Option<Operation<'_>> {
    let Expr::BinaryOp { left, op, right } = without_parentheses(expr).0 else {
        return None;
    };
    match (without_parentheses(left), op, without_parentheses(right)) {
        (_, BinaryOperator::Plus | BinaryOperator::Minus, (Expr::Interval(interval), parens)) => {
            Some(Operation {
                temporal: left,
                interval,
                interval_parentheses: parens,
                op,
                interval_first: false,
            })
        }
        ((Expr::Interval(interval), parens), BinaryOperator::Plus, _) => Some(Operation {
            temporal: right,
            interval,
            interval_parentheses: parens,
            op,
            interval_first: true,
        }),
        _ => None,
    }
}

fn evaluate(expr: &Expr) -> Result<(TypeKind, LiteralValue, SqlDisplay), Failure> {
    let Some(Operation {
        temporal,
        interval,
        op,
        interval_first,
        ..
    }) = parts(expr)
    else {
        let cell = Cell::parse(expr)?;
        return Ok((cell.kind, cell.value, SqlDisplay::literal(&cell.text)));
    };
    let (kind, value, temporal) = evaluate(temporal)?;
    let (amount, _, mut spelling) = qualifier::parse(interval)?;
    if quoted_value(interval).is_none() {
        spelling.pretty = format!("({})", spelling.pretty);
        spelling.diagnostic = format!("({})", spelling.diagnostic);
    }
    let display = if interval_first {
        SqlDisplay::binary(spelling, op, temporal)?
    } else {
        SqlDisplay::binary(temporal, op, spelling)?
    };
    let value = amount
        .apply(&kind, value, *op == BinaryOperator::Minus)
        .ok_or_else(|| unsupported("interval result requires a runtime projection"))?;
    Ok((kind, value, display))
}

enum Amount {
    Months(i64),
    Micros(i64),
}

impl Amount {
    fn apply(&self, kind: &TypeKind, value: LiteralValue, subtract: bool) -> Option<LiteralValue> {
        let (day, time) = match value {
            LiteralValue::Date { epoch_days } => (epoch_days, None),
            LiteralValue::Timestamp {
                epoch_days,
                nanoseconds_since_midnight,
            } => (epoch_days, Some(nanoseconds_since_midnight)),
            _ => return None,
        };
        let direction = if subtract { -1 } else { 1 };
        let (day, time) = match *self {
            Self::Months(n) => {
                let n = n.checked_mul(direction)?;
                let months = Months::new(n.unsigned_abs().try_into().ok()?);
                let date = NaiveDate::from_epoch_days(day)?;
                let shifted = if n < 0 {
                    date.checked_sub_months(months)?
                } else {
                    date.checked_add_months(months)?
                };
                (shifted.to_epoch_days(), time)
            }
            Self::Micros(n) => {
                let delta = i128::from(n) * i128::from(direction);
                let (days, time) = if let Some(nanos) = time {
                    let total = i128::from(nanos) + delta * 1000;
                    let day_nanos = i128::from(MICROS_PER_DAY) * 1000;
                    (
                        total.div_euclid(day_nanos),
                        Some(total.rem_euclid(day_nanos) as u64),
                    )
                } else {
                    // DATE discards the fractional day before adding the interval.
                    (delta / i128::from(MICROS_PER_DAY), None)
                };
                ((i128::from(day) + days).try_into().ok()?, time)
            }
        };
        if !(1..=9999).contains(&NaiveDate::from_epoch_days(day)?.year()) {
            return None;
        }
        match (time, kind) {
            (None, TypeKind::Date {}) => Some(LiteralValue::Date { epoch_days: day }),
            (
                Some(nanos),
                TypeKind::Timestamp {
                    precision: Precision::Specified(p),
                    ..
                },
            ) if *p <= 9 && nanos.is_multiple_of(10_u64.pow(9 - *p)) => {
                Some(LiteralValue::Timestamp {
                    epoch_days: day,
                    nanoseconds_since_midnight: nanos,
                })
            }
            _ => None,
        }
    }
}
