//! Integral MOD returns the divisor's SQL type. DBSP computes at the wider width.
use super::{Computed, Operand};
use crate::{
    closure::ExpressionInputs,
    projection::interval_count::cast,
    source_table::{ColumnLayout, Ids},
    values::scalar::ScalarLiteral,
    view::reference,
    Error,
};
use feldera_sql_rel_model::{
    expression_objects::ObjectKind,
    expressions::ExprId,
    literals::{Literal, LiteralValue},
    program::Program,
    types::SqlType,
};
use serde_json::Value;

pub(super) struct Remainder {
    operands: [Operand; 2],
    operation: Operation,
}

enum Operation {
    Null(SqlType),
    Integer {
        common: ColumnLayout,
        widen: [bool; 2],
        nullable: [bool; 2],
        cast_result: bool,
    },
}

impl Remainder {
    pub(super) fn resolve(
        program: &Program,
        inputs: [ExprId; 2],
        result: &SqlType,
        budget: &mut usize,
        depth: usize,
    ) -> Result<Self, Error> {
        let exprs = inputs.map(|id| &program.expressions.expressions[id.0 as usize]);
        let [left, right] = exprs.map(|expr| &program.table.type_table.types[expr.ty.0 as usize]);
        let any_null = left.nullable || right.nullable;
        if left.kind.arithmetic_result("MOD", &right.kind).as_ref() != Some(&result.kind)
            || any_null && !result.nullable
        {
            return Err(Error("invalid integer MOD signature".into()));
        }
        let has_null_literal = exprs.iter().any(|expr| {
            matches!(
                &expr.kind,
                ObjectKind::Literal {
                    literal: Literal {
                        value: LiteralValue::Null {},
                        ..
                    }
                }
            )
        });
        let operation = if has_null_literal {
            Operation::Null(result.clone())
        } else {
            let kind = left
                .kind
                .common_numeric_operand(&right.kind)
                .ok_or_else(|| Error("expected signed integer MOD operands".into()))?;
            let common = SqlType {
                kind: kind.clone(),
                nullable: any_null,
                ..result.clone()
            };
            Operation::Integer {
                common: ColumnLayout::scalar(&common)?,
                widen: [left.kind != *kind, right.kind != *kind],
                nullable: [left.nullable, right.nullable],
                cast_result: *kind != result.kind || any_null != result.nullable,
            }
        };
        let [lhs, rhs] = inputs;
        Ok(Self {
            operands: [
                Operand::resolve(program, lhs, budget, depth)?,
                Operand::resolve(program, rhs, budget, depth)?,
            ],
            operation,
        })
    }

    pub(super) fn returns_null_literal(&self) -> bool {
        matches!(self.operation, Operation::Null(_))
    }

    pub(super) fn digest(&self) -> String {
        let [left, right] = &self.operands;
        format!("MOD({}, {})", left.digest(), right.digest())
    }

    pub(super) fn sql(
        &self,
        field: &impl Fn(usize, u8) -> Result<String, Error>,
    ) -> Result<String, Error> {
        let [left, right] = &self.operands;
        Ok(format!(
            "MOD({}, {})",
            left.sql(field, 0)?,
            right.sql(field, 0)?
        ))
    }

    pub(super) fn lower(
        &self,
        ids: &mut Ids,
        computed: &Computed,
        row: &mut dyn ExpressionInputs,
    ) -> Result<Value, Error> {
        let (common, widen, nullable, cast_result) = match &self.operation {
            Operation::Integer {
                common,
                widen,
                nullable,
                cast_result,
            } => (common, widen, nullable, cast_result),
            Operation::Null(ty) => {
                let literal = ScalarLiteral::resolve(ty, &LiteralValue::Null {})?;
                let mut target = computed.result.node(ids);
                return literal.expression(ids, ty, &mut target, None);
            }
        };
        let [lhs, rhs] = &self.operands;
        let mut args = [lhs.lower(ids, row)?, rhs.lower(ids, row)?];
        let any_null = nullable[0] || nullable[1];
        let generated = matches!(lhs, Operand::Integer(_));
        let ty = if !widen[0] && !widen[1] && nullable[0] == any_null {
            let shared = reference(&args[0]["type"])?;
            std::mem::replace(&mut args[0]["type"], shared)
        } else {
            common.type_node_with_origin(ids, generated)
        };
        for (index, arg) in args.iter_mut().enumerate() {
            if widen[index] {
                let target = if nullable[index] == any_null {
                    reference(&ty)?
                } else {
                    let mut target = common.type_node_with_origin(ids, generated);
                    target["mayBeNull"] = false.into();
                    target
                };
                *arg = cast(ids, &computed.position, arg.take(), target);
            }
        }
        let mut expr = ids.node("DBSPBinaryExpression", &computed.position);
        let [left, right] = args;
        expr["type"] = ty;
        expr["opcode"] = "MOD".into();
        expr["left"] = left;
        expr["right"] = right;
        Ok(if *cast_result {
            let target = computed.result.node(ids);
            cast(ids, &computed.position, expr, target)
        } else {
            expr
        })
    }
}
