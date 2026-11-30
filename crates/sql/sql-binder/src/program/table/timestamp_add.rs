//! TIMESTAMPADD converts the integer count to an interval before adding it.
use super::{ColumnReferences, DeclarationTokens, ProjectValue, bind_operand};
use crate::{Expr, Failure, program::graph::insert_type, unsupported};
use feldera_sql_rel_model::{
    expression_objects::ObjectPosition,
    literals::{ExactDecimal, IntervalStorageUnit, LiteralValue},
    program::Program,
    relation_metadata::Coordinates,
    source::Origin,
    types::{IntegerWidth, IntervalEnd, IntervalUnit, Precision, SqlType, TimeZone, TypeKind},
};

pub(super) fn bind(
    program: &mut Program,
    args: &[&Expr],
    scope: ColumnReferences,
    tokens: &DeclarationTokens,
    position: Coordinates,
) -> Result<(ProjectValue, String, String), Failure> {
    let &[Expr::Identifier(unit), count, timestamp] = args else {
        return Err(unsupported(
            "expected a TIMESTAMPADD unit, count, and timestamp",
        ));
    };
    let unit = match unit.value.to_ascii_uppercase().as_str() {
        "MILLISECOND" if unit.quote_style.is_none() => IntervalUnit::Millisecond,
        "MICROSECOND" if unit.quote_style.is_none() => IntervalUnit::Microsecond,
        _ => return Err(unsupported("unsupported TIMESTAMPADD unit")),
    };
    let (count, count_sql, count_diagnostic) =
        bind_operand(program, count, scope, tokens)?.expression;
    let (timestamp, timestamp_sql, timestamp_diagnostic) =
        bind_operand(program, timestamp, scope, tokens)?.expression;
    let types = &mut program.table.type_table;
    let count_type = &types.types[count.ty().0 as usize];
    if !matches!(count_type.kind, TypeKind::Integer { signed: true, .. }) {
        return Err(unsupported("expected an integer TIMESTAMPADD count"));
    }
    let nullable = count_type.nullable;
    let datetime = &types.types[timestamp.ty().0 as usize];
    let TypeKind::Timestamp {
        precision: Precision::Specified(precision),
        zone: TimeZone::None,
    } = datetime.kind
    else {
        return Err(unsupported("expected a local TIMESTAMP argument"));
    };
    let result = SqlType {
        nullable: nullable || datetime.nullable,
        origin: Origin::Absent {},
        kind: TypeKind::Timestamp {
            precision: Precision::Specified(precision.max(if unit == IntervalUnit::Microsecond {
                6
            } else {
                3
            })),
            zone: TimeZone::None,
        },
    };
    let render = |n, t| format!("TIMESTAMPADD({}, {n}, {t})", unit.sql_name());
    let pretty = render(count_sql, timestamp_sql);
    let diagnostic = render(count_diagnostic, timestamp_diagnostic);
    if program.context.options.language.optimization_level >= 2
        && [&count, &timestamp].iter().any(|v| {
            matches!(
                v,
                ProjectValue::Null(_)
                    | ProjectValue::Literal {
                        value: LiteralValue::Null {},
                        ..
                    }
            )
        })
    {
        return Ok((
            ProjectValue::Null(insert_type(types, result)),
            pretty,
            diagnostic,
        ));
    }
    let interval = SqlType {
        nullable: false,
        origin: Origin::Absent {},
        kind: TypeKind::Interval {
            start: unit,
            end: IntervalEnd::Single,
            leading_precision: Precision::Unspecified,
            fractional_precision: Precision::Unspecified,
        },
    };
    let position = ObjectPosition::user(position);
    let interval_ty = insert_type(
        types,
        SqlType {
            nullable,
            ..interval.clone()
        },
    );
    let constant_micros = if program.context.options.language.optimization_level >= 2
        && let ProjectValue::Integer { value, .. } = count
    {
        if unit == IntervalUnit::Microsecond {
            Some(value)
        } else {
            value.checked_mul(1000)
        }
    } else {
        None
    };
    let offset = if let Some(micros) = constant_micros {
        ProjectValue::Literal {
            ty: interval_ty,
            value: LiteralValue::Interval {
                value: ExactDecimal {
                    coefficient: micros.to_string(),
                    scale: 3,
                },
                unit: IntervalStorageUnit::Milliseconds,
            },
        }
    } else {
        let unit_interval = ProjectValue::Literal {
            ty: insert_type(types, interval.clone()),
            value: LiteralValue::Interval {
                value: ExactDecimal {
                    coefficient: "1".into(),
                    scale: 0,
                },
                unit: IntervalStorageUnit::Milliseconds,
            },
        };
        let product = ProjectValue::Call {
            registry: crate::frel::CALCITE,
            key: "SqlStdOperatorTable.CHECKED_MULTIPLY",
            arguments: vec![unit_interval.into(), count.into()],
            ty: interval_ty,
            position: position.clone(),
        };
        // The Rex interval literal is stored in milliseconds for either qualifier.
        if unit == IntervalUnit::Microsecond {
            let divisor = ProjectValue::Integer {
                ty: insert_type(types, SqlType::signed_integer(IntegerWidth::I32, false)),
                value: 1000,
            };
            ProjectValue::Call {
                registry: crate::frel::CALCITE,
                key: "SqlStdOperatorTable.CHECKED_DIVIDE",
                ty: product.ty(),
                arguments: vec![product.into(), divisor.into()],
                position: position.clone(),
            }
        } else {
            product
        }
    };
    let sum = ProjectValue::Call {
        registry: crate::frel::CALCITE,
        key: "SqlStdOperatorTable.DATETIME_PLUS",
        arguments: vec![timestamp.into(), offset.into()],
        ty: insert_type(types, result),
        position,
    };
    Ok((sum, pretty, diagnostic))
}
