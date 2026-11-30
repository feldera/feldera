//! Lower variadic CONCAT to binary string concatenation.
use super::{Computed, Operand, cast};
use crate::{Error, closure::ExpressionInputs, source_table::Ids, view::reference};
use feldera_sql_rel_model::{
    expressions::ExprId, operators::Concatenation, program::Program, types::SqlType,
};
use serde_json::Value;

pub(super) struct Concat {
    operation: Concatenation,
    arguments: Vec<(Operand, bool)>,
    balanced: bool,
}

impl Concat {
    pub(super) fn resolve(
        operation: Concatenation,
        program: &Program,
        args: &[ExprId],
        result: &SqlType,
        budget: &mut usize,
        depth: usize,
    ) -> Result<Self, Error> {
        let types = &program.table.type_table.types;
        let operands = args
            .iter()
            .map(|id| &types[program.expressions.expressions[id.0 as usize].ty.0 as usize])
            .collect::<Vec<_>>();
        if !operation
            .result(&operands)
            .is_some_and(|ty| ty.kind == result.kind && ty.nullable == result.nullable)
        {
            return Err(Error("invalid character concatenation signature".into()));
        }
        let mut balanced = true;
        let mut arguments = Vec::with_capacity(args.len());
        for (&id, ty) in args.iter().zip(operands) {
            balanced &= ty.kind == result.kind && ty.nullable == result.nullable;
            arguments.push((Operand::resolve(program, id, budget, depth)?, ty.nullable));
        }
        let levels = if balanced {
            args.len().next_power_of_two().ilog2() as usize
        } else {
            args.len() - 1
        };
        if levels > depth {
            return Err(Error("CONCAT exceeds the expression depth limit".into()));
        }
        Ok(Self {
            operation,
            arguments,
            balanced,
        })
    }

    pub(super) fn digest(&self) -> String {
        let args = self
            .arguments
            .iter()
            .map(|(a, _)| a.digest())
            .collect::<Vec<_>>();
        format!("{}({})", self.operation.name(), args.join(", "))
    }

    pub(super) fn precedence(&self) -> u8 {
        match self.operation {
            Concatenation::Infix => 4,
            Concatenation::Function => u8::MAX,
        }
    }

    pub(super) fn sql(
        &self,
        column: &impl Fn(usize, u8) -> Result<String, Error>,
    ) -> Result<String, Error> {
        if self.operation == Concatenation::Infix {
            let left = self.arguments[0].0.sql(column, 4)?;
            let right = self.arguments[1].0.sql(column, 5)?;
            return Ok(format!("{left} || {right}"));
        }
        let args = self
            .arguments
            .iter()
            .map(|(a, _)| a.sql(column, 0))
            .collect::<Result<Vec<_>, _>>()?;
        Ok(format!("CONCAT({})", args.join(", ")))
    }

    pub(super) fn lower(
        &self,
        ids: &mut Ids,
        call: &Computed,
        row: &mut dyn ExpressionInputs,
    ) -> Result<Value, Error> {
        let ty = call.result.node(ids);
        let result_ref = reference(&ty)?;
        let mut terms = self
            .arguments
            .iter()
            .map(|(arg, nullable)| Ok((arg.lower(ids, row)?, *nullable)))
            .collect::<Result<Vec<_>, Error>>()?;
        let mut combine = |(left, l): (Value, bool), (right, r): (Value, bool)| {
            let mut node = ids.node("DBSPBinaryExpression", &call.position);
            node["left"] = left;
            node["right"] = right;
            node["opcode"] = "CONCAT".into();
            if l || r || !call.result.nullable() {
                node["type"] = result_ref.clone();
            } else {
                let mut required = call.result.node(ids);
                required["mayBeNull"] = false.into();
                node["type"] = required;
                node = cast(ids, &call.position, node, result_ref.clone());
            }
            (node, call.result.nullable())
        };
        let (mut expr, _) = if self.balanced {
            while terms.len() > 1 {
                let mut pairs = terms.into_iter();
                terms = Vec::with_capacity(pairs.len().div_ceil(2));
                while let Some(left) = pairs.next() {
                    terms.push(match pairs.next() {
                        Some(right) => combine(left, right),
                        None => left,
                    });
                }
            }
            terms.pop().unwrap()
        } else {
            terms.into_iter().reduce(combine).unwrap()
        };
        expr["type"] = ty;
        Ok(expr)
    }
}
