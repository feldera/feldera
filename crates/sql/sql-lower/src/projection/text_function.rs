//! Lower Feldera text functions over scalar operands.

use super::literal::ProjectedLiteral;
use crate::{
    Error,
    closure::RowParameter,
    source_table::{ColumnLayout, Ids, expression_range},
    values::scalar::ScalarLiteral,
};
use feldera_sql_ir::TypeKind as CircuitType;
use feldera_sql_rel_model::{
    expression_objects::ObjectKind,
    expressions::ExprId,
    literals::LiteralValue,
    operators::TextFunction,
    program::Program,
    types::{SqlType, TypeKind},
};
use serde_json::Value;

enum Argument {
    Column { index: usize, ty: SqlType },
    Literal(Box<ProjectedLiteral>),
}

impl Argument {
    fn ty(&self) -> &SqlType {
        match self {
            Self::Literal(literal) => &literal.ty,
            Self::Column { ty, .. } => ty,
        }
    }
}

pub(super) struct TextCall {
    function: &'static TextFunction,
    arguments: Vec<Argument>,
    result: SqlType,
}

impl TextCall {
    pub(super) fn resolve(
        program: &Program,
        function: &'static TextFunction,
        args: &[ExprId],
        result: &SqlType,
    ) -> Result<Self, Error> {
        let ty = |id: ExprId| {
            &program.table.type_table.types
                [program.expressions.expressions[id.0 as usize].ty.0 as usize]
        };
        if !function
            .result(&args.iter().copied().map(ty).collect::<Vec<_>>())
            .is_some_and(|inferred| {
                inferred.kind == result.kind && inferred.nullable == result.nullable
            })
        {
            return Err(Error(format!("invalid {} signature", function.sql_name)));
        }
        let argument = |id: ExprId| -> Result<Argument, Error> {
            let expr = &program.expressions.expressions[id.0 as usize];
            if let ObjectKind::InputRef { object } = expr.kind {
                return Ok(Argument::Column {
                    index: program.table.objects[object.0 as usize].field as usize,
                    ty: ty(id).clone(),
                });
            }
            let literal = match ProjectedLiteral::wrapped(program, id)? {
                Some(value) => value,
                None => ProjectedLiteral::resolve(program, id)?,
            };
            Ok(Argument::Literal(Box::new(literal)))
        };
        Ok(Self {
            function,
            arguments: args
                .iter()
                .copied()
                .map(argument)
                .collect::<Result<_, _>>()?,
            result: result.clone(),
        })
    }

    pub(super) fn digest(&self) -> String {
        let args = self
            .arguments
            .iter()
            .map(|arg| match arg {
                Argument::Column { index, .. } => format!("${index}"),
                Argument::Literal(literal) => literal.digest.clone(),
            })
            .collect::<Vec<_>>();
        format!(
            "{}({})",
            self.function.sql_name.to_ascii_lowercase(),
            args.join(", ")
        )
    }

    pub(super) fn sql(
        &self,
        column: &impl Fn(usize, u8) -> Result<String, Error>,
    ) -> Result<String, Error> {
        let args = self
            .arguments
            .iter()
            .map(|arg| match arg {
                Argument::Column { index, .. } => column(*index, 0),
                Argument::Literal(literal) => Ok(literal.value.sql.clone()),
            })
            .collect::<Result<Vec<_>, _>>()?;
        Ok(format!("{}({})", self.function.sql_name, args.join(", ")))
    }

    pub(super) fn lower(
        &self,
        ids: &mut Ids,
        expression: &super::computed::Computed,
        parameter: &mut RowParameter,
    ) -> Result<Value, Error> {
        let parse = self.function.parses_text();
        let regex = self.function.uses_regex();

        // A typed null folds a strict call. Java wraps the regex pattern in
        // make_regex and untyped nulls in casts before this fold.
        if (parse || self.function.is_regexp_replace())
            && self.arguments.iter().enumerate().any(|(index, arg)| {
                (!regex || index != 1)
                    && matches!(arg, Argument::Literal(literal) if literal.ty.nullable && !matches!(literal.ty.kind, TypeKind::Null {}))
            })
        {
            let literal = ScalarLiteral::resolve(&self.result, &LiteralValue::Null {})?;
            let mut ty = ColumnLayout::scalar(&self.result)?.node(ids);
            return literal.expression(ids, &self.result, &mut ty, None);
        }
        let mut name = self.function.sql_name.to_ascii_lowercase();
        if self.function.is_regexp_replace() {
            name.push_str(&self.arguments.len().to_string());
        }
        let mut args = Vec::with_capacity(self.arguments.len());
        for (index, argument) in self.arguments.iter().enumerate() {
            name.push(if argument.ty().nullable { 'N' } else { '_' });
            let mut value = match argument {
                Argument::Column { index, .. } => parameter.read_owned(ids, *index)?,
                Argument::Literal(literal) => literal.lower(ids)?,
            };
            if matches!(argument.ty().kind, TypeKind::Null {}) {
                if self.function.is_split_part() && index == 2 {
                    value = expression.cast_null_index(ids, value);
                } else if parse || regex || self.function.is_split_part() {
                    let mut cast = ids.generated("DBSPCastExpression");
                    cast["source"] = value;
                    cast["type"] = ids.singleton(CircuitType::String, "STRING", true);
                    cast["safe"] = "SqlUnsafe".into();
                    value = cast;
                }
            }
            args.push(value);
        }
        if regex {
            let nullable = self.arguments[1].ty().nullable;
            let mut ty = ids.generated("DBSPTypeUser");
            ty["name"] = "ParsedRegex".into();
            ty["code"] = "USER".into();
            ty["mayBeNull"] = nullable.into();
            ty["typeArgs"] = serde_json::json!([]);
            let path = super::computed::function_path(
                ids,
                if nullable {
                    "make_regexN"
                } else {
                    "make_regex_"
                },
            );
            let mut parsed = ids.generated("DBSPApplyExpression");
            parsed["type"] = ty;
            parsed["function"] = path;
            parsed["arguments"] = vec![args[1].take()].into();
            args[1] = parsed;
        }
        Ok(expression.apply(ids, &name, args))
    }
}

pub(super) fn check_arguments(
    program: &Program,
    call: &feldera_sql_rel_model::expression_objects::ExpressionObject,
    context: &Value,
    messages: &mut Vec<Value>,
) {
    use feldera_sql_rel_model::{expression_objects::ObjectPosition, operators::OperatorObject};
    let ObjectKind::Call {
        operator,
        arguments,
    } = &call.kind
    else {
        return;
    };
    let graph = &program.expressions;
    let signature = &graph.operators[operator.0 as usize];
    let OperatorObject::Builtin {
        registry,
        registry_version,
        key,
    } = &graph.operator_objects[signature.object.0 as usize]
    else {
        return;
    };
    if registry != "feldera-s1-builtins" || registry_version != "1" {
        return;
    }
    let Some(function) = TextFunction::from_key(key) else {
        return;
    };
    if function.uses_regex() {
        if let Some(id) = arguments.get(1) {
            super::regex::check_pattern(program, *id, &call.position, context, messages);
        }
        return;
    }
    if !(function.parses_text() || function.format_input().is_some()) {
        return;
    }
    let &[pattern, value] = arguments.as_slice() else {
        return;
    };
    let argument = |id: ExprId| {
        let expr = &graph.expressions[id.0 as usize];
        let literal = match &expr.kind {
            ObjectKind::Literal { literal } => Some(&literal.value),
            _ => program
                .non_bmp_literal_input(id)
                .map(|(_, literal)| &literal.value),
        };
        (
            literal,
            &program.table.type_table.types[expr.ty.0 as usize].kind,
            &expr.position,
        )
    };
    let (fmt, kind, format_pos) = argument(pattern);
    let (data, _, value_pos) = argument(value);
    let (message, source) = match (kind, fmt) {
        (TypeKind::Null {}, _) => (
            "Format argument is expected to be a string, but the type is NULL",
            format_pos,
        ),
        (_, Some(LiteralValue::Null {})) => ("Format argument is NULL.", format_pos),
        (_, Some(LiteralValue::Character { value })) if !value.contains('%') => (
            "Format argument does not look like a format string.",
            format_pos,
        ),
        _ if matches!(data, Some(LiteralValue::Character { value }) if value.contains('%')) => {
            ("Are the two arguments swapped?", value_pos)
        }
        _ => return,
    };
    let source = if matches!(source, ObjectPosition::Absent {}) {
        &call.position
    } else {
        source
    };
    messages.push(serde_json::json!({
        "warning":true, "continuation":false, "type":"Suspicious argument", "message":message,
        "context":context, "range":expression_range(source)
    }));
}
