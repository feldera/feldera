//! Lower strict JSON conversions using the program's VARIANT representation.
use super::{Call, Computed, Operand};
use crate::{closure::RowParameter, source_table::Ids, values::scalar::ScalarLiteral, Error};
use feldera_sql_rel_model::{
    expression_objects::ObjectKind,
    expressions::ExprId,
    literals::LiteralValue,
    operators::JsonFunction,
    program::Program,
    statements::Statement,
    types::{SqlType, TypeKind},
};
use serde_json::Value;

pub(super) struct JsonCall {
    function: JsonFunction,
    argument: Operand,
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
        id: ExprId,
        result: &SqlType,
        budget: &mut usize,
        depth: usize,
    ) -> Result<Self, Error> {
        let expr = &program.expressions.expressions[id.0 as usize];
        let input = &program.table.type_table.types[expr.ty.0 as usize];
        if function.result(input).as_ref() != Some(result) {
            return Err(Error(format!("invalid {} signature", function.name())));
        }
        let argument = Operand::resolve(program, id, budget, depth)?;
        // The reference reduces strict calls on scalar NULL literals. A NULL
        // VARIANT is a constructor expression and goes through the runtime.
        let scalar_null = match &argument {
            Operand::Call(call) => matches!(&call.call, Call::Json(json)
                if json.function == JsonFunction::ToJson && matches!(json.output, Output::Null(_))),
            _ => {
                !matches!(input.kind, TypeKind::Variant {})
                    && matches!(&expr.kind, ObjectKind::Literal { literal } if matches!(literal.value, LiteralValue::Null {}))
            }
        };
        let output = if scalar_null {
            Output::Null(result.clone())
        } else {
            let flat = flat_variant(program)?;
            let base = match function {
                JsonFunction::Parse if flat => "parse_json_fv_s",
                JsonFunction::Parse => "parse_json_s",
                JsonFunction::TryParse if flat => "try_parse_json_fv_s",
                JsonFunction::TryParse => "try_parse_json_s",
                JsonFunction::ToJson if flat => "to_json_FV",
                JsonFunction::ToJson => "to_json_V",
            };
            Output::Apply(format!("{base}{}", if input.nullable { "N" } else { "" }))
        };
        Ok(Self {
            function,
            argument,
            output,
        })
    }

    pub(super) fn digest(&self) -> String {
        format!(
            "{}({})",
            self.function.name().to_ascii_lowercase(),
            self.argument.digest()
        )
    }

    pub(super) fn sql(
        &self,
        column: &impl Fn(usize, u8) -> Result<String, Error>,
    ) -> Result<String, Error> {
        Ok(format!(
            "{}({})",
            self.function.name(),
            self.argument.sql(column, 0)?
        ))
    }

    pub(super) fn lower(
        &self,
        ids: &mut Ids,
        computed: &Computed,
        row: &mut RowParameter,
    ) -> Result<Value, Error> {
        match &self.output {
            Output::Apply(name) => {
                let argument = self.argument.lower(ids, row)?;
                Ok(computed.apply(ids, name, vec![argument]))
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
