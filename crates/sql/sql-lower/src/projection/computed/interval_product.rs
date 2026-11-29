//! A numeric interval constructor has number-first Rex operands. DBSP scales
//! the interval in months or seconds and then truncates to the declared unit.
use super::{Computed, Operand, cast};
use crate::{
    Error,
    closure::RowParameter,
    source_table::{ColumnLayout, Ids},
};
use feldera_sql_ir::BinaryOp;
use feldera_sql_rel_model::{
    expressions::ExprId,
    program::Program,
    types::{IntegerWidth, IntervalEnd, IntervalUnit, SqlType, TypeKind},
};
use serde_json::Value;

pub(super) struct IntervalProduct {
    pub(super) magnitude: Operand,
    pub(super) unit: Operand,
    promoted_integer: Option<ColumnLayout>,
    finest: Option<ColumnLayout>,
}

impl IntervalProduct {
    pub(super) fn resolve(
        program: &Program,
        [number, unit]: [ExprId; 2],
        result: &SqlType,
        budget: &mut usize,
        depth: usize,
    ) -> Result<Self, Error> {
        let ty = |id: ExprId| {
            &program.table.type_table.types
                [program.expressions.expressions[id.0 as usize].ty.0 as usize]
        };
        let input = ty(number);
        let TypeKind::Interval {
            start,
            end: IntervalEnd::Single,
            ..
        } = result.kind
        else {
            return Err(Error(
                "expected a single interval unit for a numeric constructor".into(),
            ));
        };
        if ty(unit) != result || result.nullable || input.nullable {
            return Err(Error(
                "expected a required numeric magnitude and matching interval unit".into(),
            ));
        }
        let promotion = if start.is_year_month() {
            IntegerWidth::I32
        } else {
            IntegerWidth::I64
        };
        let promoted_integer = match input.kind {
            TypeKind::Integer {
                width,
                signed: true,
            } if width != promotion => Some(ColumnLayout::scalar(&SqlType {
                kind: TypeKind::Integer {
                    width: promotion,
                    signed: true,
                },
                ..input.clone()
            })?),
            TypeKind::Integer { signed: true, .. } | TypeKind::Decimal { .. } => None,
            _ => return Err(Error("expected an exact numeric interval magnitude".into())),
        };
        let finest_unit = if start.is_year_month() {
            IntervalUnit::Month
        } else {
            IntervalUnit::Second
        };
        let finest = if finest_unit == start.storage_field() {
            None
        } else {
            let mut finest = result.clone();
            if let TypeKind::Interval { start, .. } = &mut finest.kind {
                *start = finest_unit;
            }
            Some(ColumnLayout::scalar(&finest)?)
        };
        Ok(Self {
            magnitude: Operand::resolve(program, number, budget, depth)?,
            unit: Operand::resolve(program, unit, budget, depth)?,
            promoted_integer,
            finest,
        })
    }

    pub(super) fn lower(
        &self,
        ids: &mut Ids,
        call: &Computed,
        parameter: &mut RowParameter,
    ) -> Result<Value, Error> {
        let mut number = self.magnitude.lower(ids, parameter)?;
        if let Some(promoted) = &self.promoted_integer {
            let ty = promoted.type_node_with_origin(ids, number["type"]["sourceEmpty"] == true);
            number = cast(ids, &call.position, number, ty);
        }
        let mut product = ids.node("DBSPBinaryExpression", &call.position);
        product["type"] = self.finest.as_ref().unwrap_or(&call.result).node(ids);
        product["opcode"] = BinaryOp::MulInterval.wire_name().into();
        product["left"] = self.unit.lower(ids, parameter)?;
        product["right"] = number;
        if self.finest.is_some() {
            let target = call.result.node(ids);
            product = cast(ids, &call.position, product, target);
        }
        Ok(product)
    }
}
