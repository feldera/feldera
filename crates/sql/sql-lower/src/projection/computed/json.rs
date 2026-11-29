//! Lower JSON conversions and VARIANT type inspection using the program's VARIANT representation.
use super::{Call, Computed, Operand};
use crate::{closure::ExpressionInputs, source_table::Ids, values::scalar::ScalarLiteral, Error};
use feldera_sql_rel_model::{
    expression_objects::{ExpressionObject, ObjectKind},
    expressions::ExprId,
    literals::LiteralValue,
    operators::JsonFunction,
    program::Program,
    statements::Statement,
    types::{SqlType, TypeKind},
    TypeId,
};
use serde_json::Value;

pub(super) struct JsonCall {
    function: JsonFunction,
    arguments: Vec<Operand>,
    output: Output,
}

enum Output {
    Null(SqlType),
    Apply(String),
}

impl JsonCall {
    pub(super) fn resolve(
        program: &Program,
        function: JsonFunction,
        ids: &[ExprId],
        result: &SqlType,
        budget: &mut usize,
        depth: usize,
    ) -> Result<Self, Error> {
        let expressions = &program.expressions.expressions;
        let types = &program.table.type_table;
        let inputs: Vec<_> = ids.iter().map(|id| expressions[id.0 as usize].ty).collect();
        if !function
            .result(types, &inputs)
            .is_some_and(|ty| ty.matches(types, result))
        {
            return Err(Error(format!("invalid {} signature", function.name())));
        }
        let mut arguments = Vec::with_capacity(ids.len());
        let mut scalar_null = false;
        for (&id, &input) in ids.iter().zip(&inputs) {
            let argument = Operand::resolve(program, id, budget, depth)?;
            scalar_null |= is_null_literal(
                &expressions[id.0 as usize],
                &types.types[input.0 as usize],
                &argument,
            );
            arguments.push(argument);
        }
        let output = if scalar_null {
            Output::Null(result.clone())
        } else {
            Output::Apply(runtime_name(program, function, &inputs)?)
        };
        Ok(Self {
            function,
            arguments,
            output,
        })
    }

    pub(super) fn returns_sql_null(&self) -> bool {
        matches!(self.output, Output::Null(_))
    }

    pub(super) fn digest(&self) -> String {
        let args: Vec<_> = self.arguments.iter().map(Operand::digest).collect();
        format!(
            "{}({})",
            match self.function {
                JsonFunction::TypeOf | JsonFunction::VariantNull => self.function.name().to_owned(),
                _ => self.function.name().to_ascii_lowercase(),
            },
            args.join(", ")
        )
    }

    pub(super) fn sql(
        &self,
        column: &impl Fn(usize, u8) -> Result<String, Error>,
    ) -> Result<String, Error> {
        let args: Vec<_> = self
            .arguments
            .iter()
            .map(|arg| arg.sql(column, 0))
            .collect::<Result<_, _>>()?;
        Ok(format!("{}({})", self.function.name(), args.join(", ")))
    }

    pub(super) fn lower(
        &self,
        ids: &mut Ids,
        computed: &Computed,
        row: &mut dyn ExpressionInputs,
    ) -> Result<Value, Error> {
        match &self.output {
            Output::Apply(name) => {
                let args = self
                    .arguments
                    .iter()
                    .map(|arg| arg.lower(ids, row))
                    .collect::<Result<_, _>>()?;
                Ok(computed.apply(ids, name, args))
            }
            Output::Null(ty) => {
                let mut layout = computed.result.node(ids);
                ScalarLiteral::resolve(ty, &LiteralValue::Null {})?.expression(
                    ids,
                    ty,
                    &mut layout,
                    None,
                )
            }
        }
    }
}

// Java represents a null VARIANT as a constructor. Its strictness check
// folds scalar SQL NULL literals, including ones produced by a nested call.
fn is_null_literal(expr: &ExpressionObject, input: &SqlType, argument: &Operand) -> bool {
    if matches!(input.kind, TypeKind::Variant {}) {
        return false;
    }
    match argument {
        Operand::Call(call) => {
            matches!(&call.call, Call::Json(json) if json.returns_sql_null())
        }
        _ => {
            matches!(&expr.kind, ObjectKind::Literal { literal } if matches!(literal.value, LiteralValue::Null {}))
        }
    }
}

fn runtime_name(
    program: &Program,
    function: JsonFunction,
    inputs: &[TypeId],
) -> Result<String, Error> {
    let flat = flat_variant(program)?;
    let mut name = function.name().to_ascii_lowercase();
    let suffix = match function {
        JsonFunction::VariantNull | JsonFunction::TypeOf => {
            if flat {
                name.push_str("_fv");
            }
            if function == JsonFunction::TypeOf {
                let nullable = program.table.type_table.types[inputs[0].0 as usize].nullable;
                name.push(if nullable { 'N' } else { '_' });
            }
            return Ok(name);
        }
        JsonFunction::Parse | JsonFunction::TryParse => {
            if flat {
                name.push_str("_fv");
            }
            "s"
        }
        _ if flat => "FV",
        _ => "V",
    };
    for input in inputs {
        name.push('_');
        name.push_str(suffix);
        if program.table.type_table.types[input.0 as usize].nullable {
            name.push('N');
        }
    }
    Ok(name)
}

fn flat_variant(program: &Program) -> Result<bool, Error> {
    for statement in &program.statements {
        let Statement::SetOption { name, values, .. } = statement else {
            continue;
        };
        if name.name == "feldera_flat_variant" {
            return program
                .setting_value(&name.name, *values)
                .map(|value| value.enabled())
                .map_err(|e| Error(e.into()));
        }
    }
    Ok(true)
}
