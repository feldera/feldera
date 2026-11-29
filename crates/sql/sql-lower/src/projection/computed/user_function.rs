//! Lower calls by their declared signature. External UDFs return a Rust Result.
use super::{cast, function_path, typed_function_path, Computed, Operand};
use crate::{
    closure::ExpressionInputs,
    functions::{external_result, layout},
    source_table::{ColumnLayout, Ids},
    view::reference,
    Error,
};
use feldera_sql_rel_model::{expressions::ExprId, operators::FunctionParameter, program::Program};
use serde_json::{json, Value};

struct Argument {
    value: Operand,
    parameter: ColumnLayout,
    needs_cast: bool,
}

pub(super) struct UserFunction {
    name: String,
    arguments: Vec<Argument>,
    generated: bool,
}

impl UserFunction {
    pub(super) fn resolve(
        program: &Program,
        name: &str,
        parameters: &[FunctionParameter],
        arguments: &[ExprId],
        generated: bool,
        budget: &mut usize,
        depth: usize,
    ) -> Result<Self, Error> {
        if parameters.len() != arguments.len() {
            return Err(Error(format!(
                "argument count differs from the signature of {name}"
            )));
        }
        let arguments = arguments
            .iter()
            .zip(parameters)
            .map(|(&id, parameter)| {
                let source = layout(program, program.expressions.expressions[id.0 as usize].ty)?;
                let parameter = layout(program, parameter.ty)?;
                Ok(Argument {
                    value: Operand::resolve(program, id, budget, depth)?,
                    needs_cast: !source.same_stream_type(&parameter),
                    parameter,
                })
            })
            .collect::<Result<_, Error>>()?;
        Ok(Self {
            name: name.to_owned(),
            arguments,
            generated,
        })
    }

    pub(super) fn digest(&self) -> String {
        let args = self
            .arguments
            .iter()
            .map(|arg| arg.value.digest())
            .collect::<Vec<_>>();
        format!("{}({})", self.name, args.join(", "))
    }

    pub(super) fn sql(
        &self,
        column: &impl Fn(usize, u8) -> Result<String, Error>,
    ) -> Result<String, Error> {
        let args = self
            .arguments
            .iter()
            .map(|arg| arg.value.sql(column, 0))
            .collect::<Result<Vec<_>, _>>()?;
        Ok(format!("{}({})", self.name.to_uppercase(), args.join(", ")))
    }

    pub(super) fn lower(
        &self,
        ids: &mut Ids,
        call: &Computed,
        inputs: &mut dyn ExpressionInputs,
    ) -> Result<Value, Error> {
        let success = call.result.node(ids);
        let success_ref = reference(&success)?;
        let return_type = if self.generated {
            success.clone()
        } else {
            external_result(ids, success_ref)
        };
        let mut parameter_types = Vec::with_capacity(self.arguments.len());
        let mut arguments = Vec::with_capacity(self.arguments.len());
        for arg in &self.arguments {
            let ty = arg.parameter.node(ids);
            let mut value = arg.value.lower(ids, inputs)?;
            if arg.needs_cast {
                value = cast(ids, &call.position, value, reference(&ty)?);
            }
            parameter_types.push(ty);
            arguments.push(value);
        }
        let mut signature = ids.generated("DBSPTypeFunction");
        signature["parameterTypes"] = parameter_types.into();
        signature["resultType"] = reference(&return_type)?;
        signature["code"] = "FUNCTION".into();
        signature["mayBeNull"] = false.into();

        let mut apply = ids.generated("DBSPApplyExpression");
        apply["function"] = typed_function_path(ids, &self.name, signature);
        apply["type"] = return_type;
        apply["arguments"] = arguments.into();
        if self.generated {
            return Ok(apply);
        }

        let mut unwrap = ids.generated("DBSPApplyMethodExpression");
        unwrap["self"] = apply;
        unwrap["type"] = success;
        unwrap["function"] = function_path(ids, "unwrap");
        unwrap["arguments"] = json!([]);
        Ok(unwrap)
    }
}
