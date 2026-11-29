//! Temporal functions retain a unit flag in the plan and specialize the circuit call.

use super::{computed::Computed, literal::ProjectedLiteral};
use crate::{source_table::Ids, values::interval::IntervalLiteral, Error};
use feldera_sql_rel_model::{
    expression_objects::ObjectKind,
    expressions::ExprId,
    literals::LiteralValue,
    operators::{extract_operand, Truncation},
    program::Program,
    types::{IntegerWidth, SqlType, TypeKind},
};
use serde_json::Value;

enum Argument {
    Column(usize),
    Computed(Box<Computed>),
    Datetime(Box<ProjectedLiteral>),
    Interval(IntervalLiteral),
}

#[derive(Clone, Copy)]
pub(super) enum Operation {
    Extract,
    Truncate(Truncation),
}

pub(super) struct TemporalCall {
    operation: Operation,
    field: String,
    function: String,
    argument: Argument,
}

impl TemporalCall {
    pub(super) fn resolve(
        program: &Program,
        operation: Operation,
        [flag, value]: [ExprId; 2],
        result: &SqlType,
        budget: &mut usize,
        depth: usize,
    ) -> Result<Self, Error> {
        let types = &program.table.type_table.types;
        let exprs = &program.expressions.expressions;
        let flag = &exprs[flag.0 as usize];
        let ObjectKind::Literal { literal } = &flag.kind else {
            return Err(Error("expected a temporal field literal".into()));
        };
        let LiteralValue::Symbol { domain, name } = &literal.value else {
            return Err(Error("expected a time-unit flag".into()));
        };
        let symbol = &types[flag.ty.0 as usize];
        if domain != "time_unit_range"
            || symbol.nullable
            || !matches!(symbol.kind, TypeKind::Symbol {})
        {
            return Err(Error("invalid time-unit flag type".into()));
        }
        let expr = &exprs[value.0 as usize];
        let operand = &types[expr.ty.0 as usize];
        let (function, suffix) = match operation {
            Operation::Extract => {
                let suffix = extract_operand(name, &operand.kind)
                    .ok_or_else(|| Error("invalid EXTRACT field for operand type".into()))?;
                if !matches!(
                    result.kind,
                    TypeKind::Integer {
                        width: IntegerWidth::I64,
                        signed: true
                    }
                ) {
                    return Err(Error("expected BIGINT in EXTRACT".into()));
                }
                ("EXTRACT", suffix)
            }
            Operation::Truncate(op) => {
                if op.result(&operand.kind, name).as_ref() != Some(&result.kind) {
                    return Err(Error("invalid temporal truncation signature".into()));
                }
                let suffix = match operand.kind {
                    TypeKind::Date {} => "Date",
                    TypeKind::Time { .. } => "Time",
                    TypeKind::Timestamp { .. } => "Timestamp",
                    _ => return Err(Error("expected a local datetime in truncation".into())),
                };
                (op.name(), suffix)
            }
        };
        if result.nullable != operand.nullable {
            return Err(Error(
                "temporal call must preserve operand nullability".into(),
            ));
        }
        let argument = match &expr.kind {
            ObjectKind::InputRef { object } => {
                Argument::Column(program.table.objects[object.0 as usize].field as usize)
            }
            ObjectKind::Call { .. } => Argument::Computed(Box::new(Computed::from_expr(
                program, value, budget, depth,
            )?)),
            ObjectKind::Literal { literal } => match &literal.value {
                LiteralValue::Interval { value, unit } => {
                    Argument::Interval(IntervalLiteral::resolve(&operand.kind, value, *unit)?)
                }
                _ => Argument::Datetime(Box::new(ProjectedLiteral::resolve(program, value)?)),
            },
            _ => return Err(Error("expected a temporal column or literal".into())),
        };
        let null = if operand.nullable { "N" } else { "" };
        Ok(Self {
            operation,
            field: name.clone(),
            function: format!(
                "{}_{}_{suffix}{null}",
                function.to_ascii_lowercase(),
                name.to_ascii_lowercase()
            ),
            argument,
        })
    }

    pub(super) fn sql(
        &self,
        column: &impl Fn(usize, u8) -> Result<String, Error>,
    ) -> Result<String, Error> {
        let value = match &self.argument {
            Argument::Column(index) => column(*index, 0)?,
            Argument::Computed(expr) => expr.sql(column)?,
            Argument::Datetime(lit) => lit.value.sql.clone(),
            Argument::Interval(lit) => lit.sql.clone(),
        };
        Ok(match self.operation {
            Operation::Extract => format!("EXTRACT({} FROM {value})", self.field),
            Operation::Truncate(op) => format!("{}({value}, {})", op.name(), self.field),
        })
    }

    pub(super) fn digest(&self) -> String {
        let digest = match &self.argument {
            Argument::Column(index) => format!("${index}"),
            Argument::Computed(expr) => expr.digest(),
            Argument::Datetime(lit) => lit.digest.clone(),
            Argument::Interval(lit) => lit.digest.clone(),
        };
        match self.operation {
            Operation::Extract => format!("EXTRACT(FLAG({}), {digest})", self.field),
            Operation::Truncate(op) => format!("{}({digest}, FLAG({}))", op.name(), self.field),
        }
    }

    pub(super) fn lower(
        &self,
        ids: &mut Ids,
        call: &Computed,
        row: &mut dyn crate::closure::ExpressionInputs,
    ) -> Result<Value, Error> {
        let argument = match &self.argument {
            Argument::Column(index) => row.read(ids, *index)?,
            Argument::Computed(expr) => expr.lower(ids, row)?,
            Argument::Datetime(lit) => lit.lower(ids)?,
            Argument::Interval(lit) => lit.lower(ids),
        };
        Ok(call.apply(ids, &self.function, vec![argument]))
    }
}
