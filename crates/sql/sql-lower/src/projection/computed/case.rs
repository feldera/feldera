//! Lower a searched CASE to nested conditionals in SQL branch order.

use super::{Computed, Operand};
use crate::{
    closure::RowParameter,
    projection::interval_count::cast,
    source_table::{range, Ids},
    view::reference,
    Error,
};
use feldera_sql_rel_model::{
    expressions::ExprId,
    program::Program,
    types::{SqlType, TypeKind},
};
use serde_json::Value;

struct Arm {
    value: Operand,
    cast: bool,
}

struct Branch {
    condition: Operand,
    nullable_condition: bool,
    arm: Arm,
}

pub(super) struct SearchedCase {
    branches: Vec<Branch>,
    otherwise: Arm,
}

impl SearchedCase {
    pub(super) fn resolve(
        program: &Program,
        args: &[ExprId],
        result: &SqlType,
        budget: &mut usize,
        depth: usize,
    ) -> Result<Self, Error> {
        let Some((&otherwise, pairs)) = args.split_last() else {
            return Err(Error("empty CASE expression".into()));
        };
        if pairs.is_empty() || !pairs.len().is_multiple_of(2) || pairs.len() / 2 > depth {
            return Err(Error(
                "expected WHEN/THEN pairs and an ELSE expression within the nesting limit".into(),
            ));
        }
        let ty = |id: ExprId| {
            &program.table.type_table.types
                [program.expressions.expressions[id.0 as usize].ty.0 as usize]
        };
        let arm = |id: ExprId, budget: &mut usize, depth| {
            let ty = ty(id);
            if ty.nullable && !result.nullable
                || ty.kind != result.kind
                    && !matches!(ty.kind, TypeKind::Null {})
                    && !ty.kind.supports_column_cast_to(&result.kind)
            {
                return Err(Error("incompatible CASE result type".into()));
            }
            Ok(Arm {
                value: Operand::resolve(program, id, budget, depth)?,
                cast: ty.kind != result.kind || ty.nullable != result.nullable,
            })
        };
        let mut branches = Vec::with_capacity(pairs.len() / 2);
        for (index, &[condition, value]) in pairs.as_chunks::<2>().0.iter().enumerate() {
            let depth = depth - index;
            let predicate = ty(condition);
            if !matches!(predicate.kind, TypeKind::Boolean {}) {
                return Err(Error("expected a BOOLEAN CASE condition".into()));
            }
            branches.push(Branch {
                condition: Operand::resolve(program, condition, budget, depth)?,
                nullable_condition: predicate.nullable,
                arm: arm(value, budget, depth)?,
            });
        }
        Ok(Self {
            branches,
            otherwise: arm(otherwise, budget, depth - (pairs.len() / 2 - 1))?,
        })
    }

    pub(super) fn digest(&self) -> String {
        let mut args = Vec::with_capacity(self.branches.len() * 2 + 1);
        for branch in &self.branches {
            args.push(branch.condition.digest());
            args.push(branch.arm.value.digest());
        }
        args.push(self.otherwise.value.digest());
        format!("CASE({})", args.join(", "))
    }

    pub(super) fn sql(
        &self,
        field: &impl Fn(usize, u8) -> Result<String, Error>,
    ) -> Result<String, Error> {
        use std::fmt::Write;
        let mut sql = String::from("CASE");
        for branch in &self.branches {
            write!(
                sql,
                " WHEN {} THEN {}",
                branch.condition.sql(field, 0)?,
                branch.arm.value.sql(field, 0)?
            )
            .expect("writing to String");
        }
        write!(sql, " ELSE {} END", self.otherwise.value.sql(field, 0)?)
            .expect("writing to String");
        Ok(sql)
    }

    pub(super) fn lower(
        &self,
        ids: &mut Ids,
        row: &mut RowParameter,
        call: &Computed,
    ) -> Result<Value, Error> {
        let mut target = None;
        let mut lower_arm =
            |arm: &Arm, ids: &mut Ids, row: &mut RowParameter| -> Result<Value, Error> {
                let value = arm.value.lower(ids, row)?;
                if !arm.cast {
                    return Ok(value);
                }
                let ty = target.take().unwrap_or_else(|| call.result.node(ids));
                target = Some(reference(&ty)?);
                Ok(cast(ids, &call.position, value, ty))
            };
        let mut branches = Vec::with_capacity(self.branches.len());
        for branch in &self.branches {
            let mut condition = branch.condition.lower(ids, row)?;
            let nullable = match branch.condition {
                Operand::Column(index) => row.field_nullable(index)?,
                _ => branch.nullable_condition,
            };
            if nullable {
                let mut wrap = if let Some(position) = condition.get("position") {
                    ids.node("DBSPUnaryExpression", position)
                } else {
                    ids.generated("DBSPUnaryExpression")
                };
                let mut ty = if matches!(branch.condition, Operand::Column(_)) {
                    ids.node("DBSPTypeBool", &range(0, 0, 0, 0))
                } else if let Some(origin) = condition["type"].get("position") {
                    ids.node("DBSPTypeBool", origin)
                } else {
                    ids.generated("DBSPTypeBool")
                };
                ty["code"] = "BOOL".into();
                ty["mayBeNull"] = false.into();
                wrap["opcode"] = "WRAP_BOOL".into();
                wrap["source"] = condition;
                wrap["type"] = ty;
                condition = wrap;
            }
            branches.push((condition, lower_arm(&branch.arm, ids, row)?));
        }
        let mut result = lower_arm(&self.otherwise, ids, row)?;
        for (condition, mut positive) in branches.into_iter().rev() {
            let mut node = ids.node("DBSPIfExpression", &call.position);
            let positive_type = reference(&positive["type"])?;
            node["type"] = std::mem::replace(&mut positive["type"], positive_type);
            node["positive"] = positive;
            node["negative"] = result;
            node["condition"] = condition;
            result = node;
        }
        Ok(result)
    }
}
