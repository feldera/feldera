//! EXTRACT retains a unit flag in the plan and specializes the circuit call.

use super::{computed::Computed, literal::ProjectedLiteral};
use crate::{source_table::Ids, values::interval::IntervalLiteral, Error};
use feldera_sql_rel_model::{
    expression_objects::ObjectKind,
    expressions::ExprId,
    literals::LiteralValue,
    operators::extract_operand,
    program::Program,
    types::{IntegerWidth, SqlType, TypeKind},
};
use serde_json::Value;

enum Argument {
    Column(usize),
    Datetime(Box<ProjectedLiteral>),
    Interval(IntervalLiteral),
}

pub(super) struct Extract {
    field: String,
    function: String,
    argument: Argument,
}

impl Extract {
    pub(super) fn resolve(
        program: &Program,
        flag: ExprId,
        value: ExprId,
        result: &SqlType,
    ) -> Result<Self, Error> {
        let types = &program.table.type_table.types;
        let exprs = &program.expressions.expressions;
        let flag = &exprs[flag.0 as usize];
        let ObjectKind::Literal { literal } = &flag.kind else {
            return Err(Error("expected an EXTRACT field literal".into()));
        };
        let LiteralValue::Symbol { domain, name } = &literal.value else {
            return Err(Error("expected a time-unit flag for EXTRACT".into()));
        };
        let symbol = &types[flag.ty.0 as usize];
        if domain != "time_unit_range"
            || symbol.nullable
            || !matches!(symbol.kind, TypeKind::Symbol {})
        {
            return Err(Error("invalid EXTRACT field type".into()));
        }
        let expr = &exprs[value.0 as usize];
        let operand = &types[expr.ty.0 as usize];
        let suffix = extract_operand(name, &operand.kind)
            .ok_or_else(|| Error("invalid EXTRACT field for operand type".into()))?;
        if !matches!(
            result.kind,
            TypeKind::Integer {
                width: IntegerWidth::I64,
                signed: true
            }
        ) || result.nullable != operand.nullable
        {
            return Err(Error(
                "expected BIGINT with the EXTRACT operand's nullability".into(),
            ));
        }
        let argument = match &expr.kind {
            ObjectKind::InputRef { object } => {
                Argument::Column(program.table.objects[object.0 as usize].field as usize)
            }
            ObjectKind::Literal { literal } => match &literal.value {
                LiteralValue::Interval { value, unit } => {
                    Argument::Interval(IntervalLiteral::resolve(&operand.kind, value, *unit)?)
                }
                _ => Argument::Datetime(Box::new(ProjectedLiteral::resolve(program, value)?)),
            },
            _ => {
                return Err(Error(
                    "expected a temporal column or literal in EXTRACT".into(),
                ))
            }
        };
        let null = if operand.nullable { "N" } else { "" };
        Ok(Self {
            field: name.clone(),
            function: format!("extract_{}_{suffix}{null}", name.to_ascii_lowercase()),
            argument,
        })
    }

    pub(super) fn sql(
        &self,
        column: &impl Fn(usize, u8) -> Result<String, Error>,
    ) -> Result<String, Error> {
        let value = match &self.argument {
            Argument::Column(index) => column(*index, 0)?,
            Argument::Datetime(lit) => lit.value.sql.clone(),
            Argument::Interval(lit) => lit.sql.clone(),
        };
        Ok(format!("EXTRACT({} FROM {value})", self.field))
    }

    pub(super) fn digest(&self) -> String {
        let digest = match &self.argument {
            Argument::Column(index) => format!("${index}"),
            Argument::Datetime(lit) => lit.digest.clone(),
            Argument::Interval(lit) => lit.digest.clone(),
        };
        format!("EXTRACT(FLAG({}), {digest})", self.field)
    }

    pub(super) fn lower(
        &self,
        ids: &mut Ids,
        call: &Computed,
        row: &mut crate::closure::RowParameter,
    ) -> Result<Value, Error> {
        let argument = match &self.argument {
            Argument::Column(index) => row.read(ids, *index)?,
            Argument::Datetime(lit) => lit.lower(ids)?,
            Argument::Interval(lit) => lit.lower(ids),
        };
        Ok(call.apply(ids, &self.function, vec![argument]))
    }
}
