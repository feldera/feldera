//! Lower character and binary slices to their sqllib overloads.

use super::{Computed, Operand};
use crate::{
    closure::ExpressionInputs,
    integer::runtime_i32_cast,
    projection::interval_count::cast,
    source_table::{ColumnLayout, Ids},
    Error,
};
use feldera_sql_rel_model::{
    expressions::ExprId,
    operators::StringSlice,
    program::Program,
    types::{SqlType, TypeKind},
};
use serde_json::Value;

struct Argument {
    operand: Operand,
    index_cast: Option<ColumnLayout>,
}

pub(super) struct SliceCall {
    function: StringSlice,
    arguments: Vec<Argument>,
    runtime_name: String,
    pub(super) nullable: bool,
}

impl SliceCall {
    pub(super) fn resolve(
        program: &Program,
        function: StringSlice,
        ids: &[ExprId],
        result: &SqlType,
        budget: &mut usize,
        depth: usize,
    ) -> Result<Self, Error> {
        let types = ids
            .iter()
            .map(|id| {
                let ty = program.expressions.expressions[id.0 as usize].ty;
                &program.table.type_table.types[ty.0 as usize]
            })
            .collect::<Vec<_>>();
        let signature = function
            .result(&types)
            .filter(|ty| ty.kind == result.kind && (!ty.nullable || result.nullable))
            .ok_or_else(|| Error(format!("invalid {} signature", function.name())))?;
        let runtime_name = runtime_name(function, &types);
        let mut arguments = Vec::with_capacity(ids.len());
        for (index, (&id, ty)) in ids.iter().zip(types).enumerate() {
            arguments.push(Argument {
                operand: Operand::resolve(program, id, budget, depth)?,
                index_cast: if index == 0 {
                    None
                } else {
                    runtime_i32_cast(ty)?
                },
            });
        }
        Ok(Self {
            function,
            arguments,
            runtime_name,
            nullable: signature.nullable,
        })
    }

    pub(super) fn digest(&self) -> String {
        let args: Vec<_> = self.arguments.iter().map(|a| a.operand.digest()).collect();
        format!("{}({})", self.function.name(), args.join(", "))
    }

    pub(super) fn sql(
        &self,
        field: &impl Fn(usize, u8) -> Result<String, Error>,
    ) -> Result<String, Error> {
        let args = self
            .arguments
            .iter()
            .map(|a| a.operand.sql(field, 0))
            .collect::<Result<Vec<_>, _>>()?;
        Ok(format!("{}({})", self.function.name(), args.join(", ")))
    }

    pub(super) fn lower(
        &self,
        ids: &mut Ids,
        row: &mut dyn ExpressionInputs,
        call: &Computed,
    ) -> Result<Value, Error> {
        if call.result.is_null_type() {
            let mut value = ids.generated("DBSPNullLiteral");
            value["type"] = call.result.node(ids);
            return Ok(value);
        }
        let mut values = Vec::with_capacity(self.arguments.len());
        for argument in &self.arguments {
            let mut value = argument.operand.lower(ids, row)?;
            if let Some(target) = &argument.index_cast {
                // A column carries its declared type by arena reference.
                let generated = !matches!(argument.operand, Operand::Column(_))
                    && value["type"].get("position").is_none();
                let ty = target.type_node_with_origin(ids, generated);
                value = cast(ids, &call.position, value, ty);
            }
            values.push(value);
        }
        Ok(call.apply(ids, &self.runtime_name, values))
    }
}

fn runtime_name(function: StringSlice, types: &[&SqlType]) -> String {
    let binary = matches!(types[0].kind, TypeKind::Binary { .. });
    match function {
        StringSlice::Substring => {
            let prefix = if binary { "binary_" } else { "" };
            let suffix: String = types
                .iter()
                .map(|ty| if ty.nullable { 'N' } else { '_' })
                .collect();
            format!("{prefix}substring{}{suffix}", types.len())
        }
        StringSlice::Left | StringSlice::Right => {
            let name = function.name().to_ascii_lowercase();
            let input = if binary { "bytes" } else { "s" };
            let nullable = |ty: &SqlType| if ty.nullable { "N" } else { "" };
            format!(
                "{name}_{input}{}_i32{}",
                nullable(types[0]),
                nullable(types[1])
            )
        }
    }
}
