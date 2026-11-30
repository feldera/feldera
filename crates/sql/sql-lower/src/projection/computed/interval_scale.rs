//! Rex preserves SQL operand order. DBSP takes the interval first, scales
//! the interval in months or seconds and then truncates to the declared unit.
use super::{cast, Computed, Operand};
use crate::{
    closure::ExpressionInputs,
    source_table::{ColumnLayout, Ids},
    Error,
};
use feldera_sql_ir::BinaryOp;
use feldera_sql_rel_model::types::FloatFlavor;
use feldera_sql_rel_model::{
    expressions::ExprId,
    program::Program,
    types::{IntegerWidth, IntervalEnd, IntervalUnit, SqlType, TypeKind},
};
use serde_json::Value;

pub(super) struct IntervalScale {
    opcode: BinaryOp,
    magnitude: Operand,
    unit: Operand,
    unit_first: bool,
    promoted_magnitude: Option<ColumnLayout>,
    finest: Option<ColumnLayout>,
}

impl IntervalScale {
    pub(super) fn resolve(
        program: &Program,
        [number, unit]: [ExprId; 2],
        result: &SqlType,
        opcode: BinaryOp,
        budget: &mut usize,
        depth: usize,
    ) -> Result<Self, Error> {
        let ty = |id: ExprId| {
            &program.table.type_table.types
                [program.expressions.expressions[id.0 as usize].ty.0 as usize]
        };
        let unit_first = matches!(ty(number).kind, TypeKind::Interval { .. });
        if opcode == BinaryOp::DivInterval && !unit_first {
            return Err(Error(
                "interval division requires an interval dividend".into(),
            ));
        }
        let (number, unit) = if unit_first {
            (unit, number)
        } else {
            (number, unit)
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
        if ty(unit).kind != result.kind || result.nullable != (ty(unit).nullable || input.nullable)
        {
            return Err(Error(
                "numeric magnitude and interval unit do not match the product type".into(),
            ));
        }
        let promotion = if start.is_year_month() {
            IntegerWidth::I32
        } else {
            IntegerWidth::I64
        };
        let promoted_magnitude = match input.kind {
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
            TypeKind::Float {
                flavor: FloatFlavor::Real,
            } => Some(ColumnLayout::scalar(&SqlType {
                kind: TypeKind::Float {
                    flavor: FloatFlavor::Double,
                },
                ..input.clone()
            })?),
            TypeKind::Integer { signed: true, .. }
            | TypeKind::Decimal { .. }
            | TypeKind::Float { .. } => None,
            _ => return Err(Error("expected a numeric interval magnitude".into())),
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
            opcode,
            magnitude: Operand::resolve(program, number, budget, depth)?,
            unit: Operand::resolve(program, unit, budget, depth)?,
            unit_first,
            promoted_magnitude,
            finest,
        })
    }

    pub(super) fn symbol(&self) -> char {
        if self.opcode == BinaryOp::MulInterval {
            '*'
        } else {
            '/'
        }
    }

    pub(super) fn operands(&self) -> [&Operand; 2] {
        if self.unit_first {
            [&self.unit, &self.magnitude]
        } else {
            [&self.magnitude, &self.unit]
        }
    }

    pub(super) fn lower(
        &self,
        ids: &mut Ids,
        call: &Computed,
        parameter: &mut dyn ExpressionInputs,
    ) -> Result<Value, Error> {
        let mut number = self.magnitude.lower(ids, parameter)?;
        if let Some(promoted) = &self.promoted_magnitude {
            let ty = promoted.type_node_with_origin(ids, number["type"]["sourceEmpty"] == true);
            number = cast(ids, &call.position, number, ty);
        }
        let mut product = ids.node("DBSPBinaryExpression", &call.position);
        product["type"] = self.finest.as_ref().unwrap_or(&call.result).node(ids);
        product["opcode"] = self.opcode.wire_name().into();
        product["left"] = self.unit.lower(ids, parameter)?;
        product["right"] = number;
        if self.finest.is_some() {
            let target = call.result.node(ids);
            product = cast(ids, &call.position, product, target);
        }
        Ok(product)
    }
}
