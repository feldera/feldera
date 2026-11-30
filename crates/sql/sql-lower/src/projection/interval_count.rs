//! Lower CAST(datetime subtraction AS integer), preserving the interval unit
//! and each implicit conversion in Java's circuit and plan.

use super::computed::Operand;
use crate::closure::ExpressionInputs;
use crate::{
    source_table::{range, Ids},
    values::temporal::{TemporalKind, TemporalLiteral},
    view::reference,
    Error,
};
use feldera_sql_rel_model::{
    expression_objects::{ObjectKind, ObjectPosition},
    expressions::ExprId,
    operators::OperatorObject,
    program::Program,
    relation_metadata::Coordinates,
    types::{IntegerWidth, IntervalEnd, IntervalUnit, Precision, TimeZone, TypeKind},
};
use serde_json::Value;

fn operands<'a>(
    program: &'a Program,
    id: ExprId,
    builtin: &str,
) -> Result<(&'a [ExprId], Value), Error> {
    let expr = &program.expressions.expressions[id.0 as usize];
    let ObjectKind::Call {
        operator,
        arguments,
    } = &expr.kind
    else {
        return Err(Error(format!("expected a {builtin} call")));
    };
    let resolved = &program.expressions.operators[operator.0 as usize];
    if !matches!(&program.expressions.operator_objects[resolved.object.0 as usize],
        OperatorObject::Builtin { registry, registry_version, key } if registry == "calcite-s1-fixture"
            && registry_version == "1" && key == builtin)
    {
        return Err(Error(format!("expected a {builtin} call")));
    }
    let ObjectPosition::Present { position, .. } = &expr.position else {
        return Err(Error(format!("missing position for {builtin}")));
    };
    Ok((arguments, location(position)))
}

fn location(position: &Coordinates) -> Value {
    range(
        position.line,
        position.column,
        position.end_line,
        position.end_column,
    )
}

pub(super) fn cast(ids: &mut Ids, position: &Value, source: Value, ty: Value) -> Value {
    let mut expr = ids.node("DBSPCastExpression", position);
    expr["source"] = source;
    expr["type"] = ty;
    expr["safe"] = "SqlUnsafe".into();
    expr
}

pub(super) struct Datetime {
    literal: TemporalLiteral,
    timestamp_cast: Option<(u32, Value)>,
}

impl Datetime {
    pub(super) fn resolve(program: &Program, id: ExprId) -> Result<Self, Error> {
        let expr = &program.expressions.expressions[id.0 as usize];
        let ty = &program.table.type_table.types[expr.ty.0 as usize];
        let (literal, timestamp_cast) = if matches!(expr.kind, ObjectKind::Call { .. }) {
            let TypeKind::Timestamp {
                precision: Precision::Specified(p),
                zone: TimeZone::None,
            } = ty.kind
            else {
                return Err(Error("expected a cast to a local timestamp".into()));
            };
            let (args, pos) = operands(program, id, "SqlStdOperatorTable.CAST")?;
            let &[source] = args else {
                return Err(Error("timestamp cast requires one operand".into()));
            };
            (
                &program.expressions.expressions[source.0 as usize],
                Some((p, pos)),
            )
        } else {
            (expr, None)
        };
        let ObjectKind::Literal { literal: value } = &literal.kind else {
            return Err(Error("expected a datetime literal".into()));
        };
        let source = &program.table.type_table.types[literal.ty.0 as usize];
        if ty.nullable || source.nullable {
            return Err(Error(
                "expected a nonnullable datetime literal or cast".into(),
            ));
        }
        let literal = TemporalLiteral::resolve(&source.kind, &value.value)?;
        if timestamp_cast.is_some() && literal.kind != TemporalKind::Date {
            return Err(Error(
                "expected DATE as the source of a datetime cast".into(),
            ));
        }
        Ok(Self {
            literal,
            timestamp_cast,
        })
    }

    fn kind(&self) -> TemporalKind {
        self.timestamp_cast
            .as_ref()
            .map_or(self.literal.kind, |(p, _)| TemporalKind::Timestamp(*p))
    }

    pub(super) fn digest(&self) -> String {
        let value = self.literal.typed_digest();
        match self.timestamp_cast {
            Some((p, _)) => format!("CAST({value}):TIMESTAMP({p}) NOT NULL"),
            None => value,
        }
    }

    pub(super) fn sql(&self) -> String {
        match self.timestamp_cast {
            Some((p, _)) => format!("CAST({} AS TIMESTAMP({p}))", self.literal.sql),
            None => self.literal.sql.clone(),
        }
    }

    pub(super) fn lower(&self, ids: &mut Ids) -> Value {
        let mut expr = self.literal.expression(ids);
        expr["type"] = self.literal.kind.lower_type(ids);
        if let Some((_, pos)) = &self.timestamp_cast {
            let ty = self.kind().lower_type(ids);
            cast(ids, pos, expr, ty)
        } else {
            expr
        }
    }
}

pub(super) struct IntervalCount {
    left: Operand,
    right: Operand,
    promote_left: bool,
    promote_right: bool,
    nullable: bool,
    promoted_type: Option<crate::source_table::ColumnLayout>,
    unit: IntervalUnit,
    width: IntegerWidth,
    minus_position: Value,
    cast_position: Value,
}

impl IntervalCount {
    pub(super) fn resolve(
        program: &Program,
        id: ExprId,
        budget: &mut usize,
        depth: usize,
    ) -> Result<Self, Error> {
        let (args, cast_position) = operands(program, id, "SqlStdOperatorTable.CAST")?;
        let &[minus] = args else {
            return Err(Error("interval cast requires one operand".into()));
        };
        let (args, minus_position) = operands(program, minus, "SqlStdOperatorTable.MINUS_DATE")?;
        let &[left, right] = args else {
            return Err(Error("datetime subtraction requires two operands".into()));
        };
        let ty = |id: ExprId| {
            let expr = &program.expressions.expressions[id.0 as usize];
            &program.table.type_table.types[expr.ty.0 as usize]
        };
        let TypeKind::Integer {
            width,
            signed: true,
        } = ty(id).kind
        else {
            return Err(Error("expected a signed integer count".into()));
        };
        let TypeKind::Interval {
            start: unit,
            end: IntervalEnd::Single,
            leading_precision: Precision::Unspecified,
            fractional_precision: Precision::Unspecified,
        } = ty(minus).kind
        else {
            return Err(Error("expected a single-unit datetime difference".into()));
        };
        let nullable = ty(left).nullable || ty(right).nullable;
        if ty(id).nullable != nullable
            || ty(minus).nullable != nullable
            || matches!(unit, IntervalUnit::Quarter | IntervalUnit::Week)
        {
            return Err(Error("unsupported interval count type".into()));
        }
        let datetime = |id| match ty(id).kind {
            TypeKind::Date {} => Some("date"),
            TypeKind::Time {
                zone: TimeZone::None,
                ..
            } => Some("time"),
            TypeKind::Timestamp {
                zone: TimeZone::None,
                ..
            } => Some("timestamp"),
            _ => None,
        };
        let lhs = datetime(left).ok_or_else(|| Error("expected a datetime operand".into()))?;
        let rhs = datetime(right).ok_or_else(|| Error("expected a datetime operand".into()))?;
        let promote_left = lhs != rhs && rhs == "timestamp";
        let promote_right = lhs != rhs && lhs == "timestamp";
        if lhs != rhs && !promote_left && !promote_right {
            return Err(Error(
                "expected matching datetime types or a common timestamp".into(),
            ));
        }
        // Different nullabilities require different circuit type objects.
        let promoted_type =
            if (promote_left || promote_right) && ty(left).nullable != ty(right).nullable {
                let (source, target) = if promote_left {
                    (left, right)
                } else {
                    (right, left)
                };
                let mut kind = ty(target).clone();
                kind.nullable = ty(source).nullable;
                Some(crate::source_table::ColumnLayout::scalar(&kind)?)
            } else {
                None
            };
        Ok(Self {
            left: Operand::resolve(program, left, budget, depth)?,
            right: Operand::resolve(program, right, budget, depth)?,
            promote_left,
            promote_right,
            promoted_type,
            nullable,
            unit,
            width,
            minus_position,
            cast_position,
        })
    }

    pub(super) fn digest(&self) -> String {
        format!(
            "CAST(-({}, {})):{}{}",
            self.left.digest(),
            self.right.digest(),
            self.width.signed_sql_name(),
            if self.nullable { "" } else { " NOT NULL" }
        )
    }

    pub(super) fn sql(
        &self,
        column: &impl Fn(usize, u8) -> Result<String, Error>,
    ) -> Result<String, Error> {
        Ok(format!(
            "CAST(({} - {}) AS {})",
            self.left.sql(column, 0)?,
            self.right.sql(column, 0)?,
            self.width.signed_sql_name()
        ))
    }

    pub(super) fn lower(
        &self,
        ids: &mut Ids,
        parameter: &mut dyn ExpressionInputs,
        result_type: Value,
    ) -> Result<Value, Error> {
        let mut left = self.left.lower(ids, parameter)?;
        let mut right = self.right.lower(ids, parameter)?;
        if self.promote_right {
            let ty = match &self.promoted_type {
                Some(ty) => ty.node(ids),
                None => reference(&left["type"])?,
            };
            right = cast(ids, &self.minus_position, right, ty);
        } else if self.promote_left {
            let ty = match &self.promoted_type {
                Some(ty) => ty.node(ids),
                None => {
                    let ty_ref = reference(&right["type"])?;
                    std::mem::replace(&mut right["type"], ty_ref)
                }
            };
            left = cast(ids, &self.minus_position, left, ty);
        }
        use IntervalUnit::*;
        let (class, code, units_field, units) = match self.unit {
            Year => (
                "DBSPTypeLongInterval",
                "INTERVAL_LONG",
                "longUnits",
                "YEARS",
            ),
            Month => (
                "DBSPTypeLongInterval",
                "INTERVAL_LONG",
                "longUnits",
                "MONTHS",
            ),
            unit => {
                let name = match unit {
                    Day => "DAYS",
                    Hour => "HOURS",
                    Minute => "MINUTES",
                    Second => "SECONDS",
                    _ => return Err(Error("unsupported day-time interval unit".into())),
                };
                (
                    "DBSPTypeShortInterval",
                    "INTERVAL_SHORT",
                    "shortUnits",
                    name,
                )
            }
        };
        let mut ty = ids.node(class, &range(0, 0, 0, 0));
        ty["units"] = units.into();
        ty["code"] = code.into();
        ty["mayBeNull"] = self.nullable.into();
        let mut difference = ids.node("DBSPTimeAddSub", &self.minus_position);
        difference["left"] = left;
        difference["right"] = right;
        difference["type"] = ty;
        difference["opcode"] = "SUB".into();
        difference[units_field] = units.into();
        Ok(cast(ids, &self.cast_position, difference, result_type))
    }
}
