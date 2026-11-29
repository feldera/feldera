//! Lower Calcite's strict math functions to sqllib's DOUBLE overloads.
use super::{Computed, Operand};
use crate::{
    closure::ExpressionInputs,
    projection::interval_count::cast,
    source_table::{ColumnLayout, Ids},
    Error,
};
use feldera_sql_rel_model::{
    expressions::ExprId,
    operators::FloatMath,
    program::Program,
    types::{FloatFlavor, SqlType, TypeKind},
};
use serde_json::Value;

struct Argument {
    operand: Operand,
    nullable: bool,
    cast: Option<ColumnLayout>,
    suffix: &'static str,
}

pub(super) struct MathCall {
    pub(super) always_null: bool,
    name: String,
    arguments: Vec<Argument>,
}

impl MathCall {
    pub(super) fn resolve(
        function: FloatMath<'_>,
        program: &Program,
        ids: &[ExprId],
        result: &SqlType,
        budget: &mut usize,
        depth: usize,
    ) -> Result<Self, Error> {
        if !function.accepts_arity(ids.len()) {
            return Err(Error(format!(
                "invalid number of arguments to {}",
                function.name
            )));
        }
        let double = TypeKind::Float {
            flavor: FloatFlavor::Double,
        };
        let mut arguments = Vec::with_capacity(ids.len());
        let mut nullable = false;
        for (index, &id) in ids.iter().enumerate() {
            let expr = &program.expressions.expressions[id.0 as usize];
            let input = &program.table.type_table.types[expr.ty.0 as usize];
            if !FloatMath::accepts_type(&input.kind) {
                return Err(Error(format!(
                    "expected a numeric {} argument",
                    function.name
                )));
            }
            // POWER preserves an integer exponent in its i32 runtime overload.
            let (cast, suffix) = if function.name == "POWER"
                && index == 1
                && matches!(input.kind, TypeKind::Integer { .. })
            {
                (crate::integer::runtime_i32_cast(input)?, "_i32")
            } else {
                let cast = (input.kind != double)
                    .then(|| {
                        ColumnLayout::scalar(&SqlType {
                            kind: double.clone(),
                            ..input.clone()
                        })
                    })
                    .transpose()?;
                (cast, "_d")
            };
            nullable |= input.nullable;
            arguments.push(Argument {
                nullable: input.nullable,
                operand: Operand::resolve(program, id, budget, depth)?,
                cast,
                suffix,
            });
        }
        if result.kind != double || result.nullable != nullable {
            return Err(Error(format!("unexpected {} result type", function.name)));
        }
        let always_null =
            function.name != "SQRT" && arguments.iter().any(|arg| arg.operand.is_null_literal());
        Ok(Self {
            always_null,
            name: function.name.into(),
            arguments,
        })
    }

    pub(super) fn digest(&self) -> String {
        let args: Vec<_> = self.arguments.iter().map(|a| a.operand.digest()).collect();
        format!("{}({})", self.name, args.join(", "))
    }

    pub(super) fn sql(
        &self,
        column: &impl Fn(usize, u8) -> Result<String, Error>,
    ) -> Result<String, Error> {
        let args = self
            .arguments
            .iter()
            .map(|a| a.operand.sql(column, 0))
            .collect::<Result<Vec<_>, _>>()?;
        Ok(format!("{}({})", self.name, args.join(", ")))
    }

    pub(super) fn lower(
        &self,
        ids: &mut Ids,
        row: &mut dyn ExpressionInputs,
        call: &Computed,
    ) -> Result<Value, Error> {
        if self.always_null {
            let mut null = ids.generated("DBSPDoubleLiteral");
            null["type"] = call.result.node(ids);
            return Ok(null);
        }
        let mut values = Vec::with_capacity(self.arguments.len());
        let mut runtime_function = self.name.to_ascii_lowercase();
        let mut nullable = false;
        for arg in &self.arguments {
            let mut value = arg.operand.lower(ids, row)?;
            // An integer rounding call can simplify to its required operand even
            // when Rex declares its result nullable.
            let arg_nullable = value["type"]["mayBeNull"].as_bool().unwrap_or(arg.nullable);
            nullable |= arg_nullable;
            runtime_function.push_str(arg.suffix);
            if arg_nullable {
                runtime_function.push('N');
            }
            if let Some(target) = &arg.cast {
                // ensureDouble inherits the origin of the argument type.
                let generated = value["type"].get("position").is_none();
                let mut ty = target.type_node_with_origin(ids, generated);
                ty["mayBeNull"] = arg_nullable.into();
                value = cast(ids, &call.position, value, ty);
            }
            values.push(value);
        }
        if !call.result.nullable() || nullable {
            return Ok(call.apply(ids, &runtime_function, values));
        }
        let required = call.apply_typed(ids, &runtime_function, values, |ids| {
            let mut ty = call.result.type_node_with_origin(ids, true);
            ty["mayBeNull"] = false.into();
            ty
        });
        if matches!(self.name.as_str(), "LN" | "LOG10") {
            return Ok(required);
        }
        let ty = call.result.type_node_with_origin(ids, true);
        Ok(cast(ids, &call.position, required, ty))
    }
}
