//! Variadic operators that combine operands left to right at a single result type.
use super::{cast, Computed, Operand};
use crate::{closure::ExpressionInputs, source_table::Ids, view::reference, Error};
use feldera_sql_rel_model::{
    expressions::ExprId,
    program::Program,
    types::{SqlType, TypeKind},
};
use serde_json::Value;

pub(super) struct VariadicFold {
    name: &'static str,
    operands: Vec<(Operand, bool)>,
}

impl VariadicFold {
    pub(super) fn resolve(
        program: &Program,
        name: &'static str,
        args: &[ExprId],
        result: &SqlType,
        budget: &mut usize,
        depth: usize,
    ) -> Result<Self, Error> {
        if args.is_empty() || args.len() - 1 > depth {
            return Err(Error(format!("invalid {name} operand count")));
        }
        let valid = |ty: &SqlType| {
            if feldera_sql_rel_model::operators::ArrayCombination::named(name).is_some() {
                matches!(ty.kind, TypeKind::Array { .. })
            } else {
                matches!(
                    ty.kind,
                    TypeKind::Integer { signed: true, .. }
                        | TypeKind::Float { .. }
                        | TypeKind::Decimal { .. }
                )
            }
        };
        if !valid(result) {
            return Err(Error(format!("incompatible {name} result type")));
        }
        let mut operands = Vec::with_capacity(args.len());
        for &id in args {
            let ty = &program.table.type_table.types
                [program.expressions.expressions[id.0 as usize].ty.0 as usize];
            if !valid(ty) || ty.nullable && !result.nullable {
                return Err(Error(format!("incompatible {name} operand")));
            }
            operands.push((
                Operand::resolve(program, id, budget, depth)?,
                ty.kind != result.kind || ty.nullable != result.nullable,
            ));
        }
        Ok(Self { name, operands })
    }
    pub(super) fn digest(&self) -> String {
        let args = self
            .operands
            .iter()
            .map(|(a, _)| a.digest())
            .collect::<Vec<_>>();
        let name = if feldera_sql_rel_model::operators::ArrayCombination::named(self.name)
            .is_some_and(|op| op.compares_elements)
        {
            self.name.to_ascii_lowercase()
        } else {
            self.name.to_owned()
        };
        format!("{name}({})", args.join(", "))
    }
    pub(super) fn sql(
        &self,
        column: &impl Fn(usize, u8) -> Result<String, Error>,
    ) -> Result<String, Error> {
        let args = self
            .operands
            .iter()
            .map(|(a, _)| a.sql(column, 0))
            .collect::<Result<Vec<_>, _>>()?;
        Ok(format!("{}({})", self.name, args.join(", ")))
    }
    pub(super) fn lower(
        &self,
        ids: &mut Ids,
        call: &Computed,
        row: &mut dyn ExpressionInputs,
    ) -> Result<Value, Error> {
        let ty = call.result.node(ids);
        let ty_ref = reference(&ty)?;
        let mut result = None;
        for (arg, needs_cast) in &self.operands {
            let mut right = arg.lower(ids, row)?;
            if *needs_cast {
                right = cast(ids, &call.position, right, ty_ref.clone());
            }
            result = Some(if let Some(left) = result {
                if let Some(op) =
                    feldera_sql_rel_model::operators::ArrayCombination::named(self.name)
                {
                    let suffix = if call.result.nullable() { "NN" } else { "__" };
                    let runtime = format!("{}{suffix}", op.name.to_ascii_lowercase());
                    call.apply_typed(ids, &runtime, vec![left, right], |_| ty_ref.clone())
                } else {
                    let mut node = ids.node("DBSPBinaryExpression", &call.position);
                    node["type"] = ty_ref.clone();
                    node["left"] = left;
                    node["right"] = right;
                    node["opcode"] = if self.name == "GREATEST" {
                        "MAX_NULL_WINS"
                    } else {
                        "MIN"
                    }
                    .into();
                    node
                }
            } else {
                right
            });
        }
        let mut result = result.expect("at least one fold operand");
        if self.operands.len() > 1 || self.operands[0].1 {
            result["type"] = ty;
        }
        Ok(result)
    }
}
