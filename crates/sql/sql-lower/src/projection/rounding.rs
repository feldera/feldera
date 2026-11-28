//! Lower approximate rounding calls retained by constant reduction.

use super::{computed::Computed, literal::ProjectedLiteral};
use crate::{
    integer::SignedInteger,
    source_table::{expression_range, Ids},
    Error,
};
use feldera_sql_rel_model::{
    expression_objects::ObjectKind,
    expressions::ExprId,
    operators::OperatorObject,
    program::Program,
    types::{FloatFlavor, IntegerWidth, SqlType, TypeKind},
};
use serde_json::{json, Value};

pub(super) struct RoundingCall {
    name: &'static str,
    value: ProjectedLiteral,
    negative: Option<Value>,
    scale: Option<ProjectedLiteral>,
}

impl RoundingCall {
    pub(super) fn resolve(
        program: &Program,
        name: &'static str,
        args: &[ExprId],
        result: &SqlType,
    ) -> Result<Self, Error> {
        let (&value, tail) = args
            .split_first()
            .ok_or_else(|| Error("missing rounding operand".into()))?;
        let expr = &program.expressions.expressions[value.0 as usize];
        let (value, negative) = match &expr.kind {
            ObjectKind::Call {
                operator,
                arguments,
            } => {
                let op = &program.expressions.operators[operator.0 as usize];
                let [child] = arguments.as_slice() else {
                    return Err(Error("expected a unary numeric sign".into()));
                };
                if !matches!(&program.expressions.operator_objects[op.object.0 as usize], OperatorObject::Builtin {registry,registry_version,key}
                    if registry == "calcite-s1-fixture" && registry_version == "1" && key == "SqlStdOperatorTable.UNARY_MINUS")
                    || program.expressions.expressions[child.0 as usize].ty != expr.ty
                {
                    return Err(Error("unsupported rounding operand".into()));
                }
                (*child, Some(expression_range(&expr.position)))
            }
            _ => (value, None),
        };
        let value = ProjectedLiteral::resolve(program, value)?;
        let scale = match tail {
            [] => None,
            [arg] if matches!(name, "ROUND" | "TRUNCATE") => {
                Some(ProjectedLiteral::resolve(program, *arg)?)
            }
            _ => return Err(Error("expected an optional rounding scale".into())),
        };
        if scale.as_ref().is_some_and(|s| {
            !matches!(
                s.ty.kind,
                TypeKind::Integer {
                    signed: true,
                    width: IntegerWidth::I32
                } | TypeKind::Null {}
            )
        }) || !matches!(
            value.ty.kind,
            TypeKind::Float {
                flavor: FloatFlavor::Real | FloatFlavor::Double
            }
        ) || result.kind != value.ty.kind
            || result.nullable
                != (value.ty.nullable || scale.as_ref().is_some_and(|s| s.ty.nullable))
        {
            return Err(Error(
                "incompatible types in floating-point rounding".into(),
            ));
        }
        Ok(Self {
            name,
            value,
            negative,
            scale,
        })
    }

    pub(super) fn render(&self, sql: bool) -> String {
        let text = |arg: &ProjectedLiteral| {
            if sql {
                arg.value.sql.clone()
            } else {
                arg.digest.clone()
            }
        };
        let mut value = text(&self.value);
        if self.negative.is_some() {
            value = if sql {
                format!("- {value}")
            } else {
                format!("-({value})")
            };
        }
        if let Some(scale) = &self.scale {
            value.push_str(", ");
            value.push_str(&text(scale));
        }
        format!("{}({value})", self.name)
    }

    pub(super) fn lower(&self, ids: &mut Ids, call: &Computed) -> Result<Value, Error> {
        let (class, suffix) = if matches!(
            self.value.ty.kind,
            TypeKind::Float {
                flavor: FloatFlavor::Real
            }
        ) {
            ("DBSPRealLiteral", "f")
        } else {
            ("DBSPDoubleLiteral", "d")
        };
        if self.scale.as_ref().is_some_and(|s| s.ty.nullable) {
            let mut literal = ids.generated(class);
            literal["type"] = call.result.node(ids);
            return Ok(literal);
        }
        let mut value = self.value.lower(ids)?;
        if let Some(position) = &self.negative {
            let mut expr = ids.node("DBSPUnaryExpression", position);
            expr["type"] = crate::view::reference(&value["type"])?;
            expr["opcode"] = "NEG".into();
            expr["source"] = value;
            value = expr;
        }
        let nullable = if self.value.ty.nullable { "N" } else { "" };
        let function = format!("{}_{suffix}{nullable}", self.name.to_ascii_lowercase());
        if matches!(self.name, "FLOOR" | "CEIL") {
            return Ok(call.apply(ids, &function, vec![value]));
        }
        let scale = match &self.scale {
            Some(scale) => scale.lower(ids)?,
            None => SignedInteger {
                value: 0,
                width: IntegerWidth::I32,
            }
            .lower(ids),
        };
        Ok(call.apply(ids, &format!("{function}_i32"), vec![value, scale]))
    }
}

/// Java emits this warning during lowering, after visiting both operands.
pub(super) fn warn_null_scale(
    program: &Program,
    expr: &feldera_sql_rel_model::expression_objects::ExpressionObject,
    context: &Value,
    messages: &mut Vec<Value>,
) -> Result<(), Error> {
    use feldera_sql_rel_model::literals::LiteralValue;
    let ObjectKind::Call {
        operator,
        arguments,
    } = &expr.kind
    else {
        return Ok(());
    };
    let [_, scale] = arguments.as_slice() else {
        return Ok(());
    };
    let graph = &program.expressions;
    if !matches!(&graph.expressions[scale.0 as usize].kind,
        ObjectKind::Literal { literal } if matches!(literal.value, LiteralValue::Null {}))
    {
        return Ok(());
    }
    let op = &graph.operators[operator.0 as usize];
    let OperatorObject::Builtin {
        registry,
        registry_version,
        key,
    } = &graph.operator_objects[op.object.0 as usize]
    else {
        return Ok(());
    };
    let name = match (registry.as_str(), registry_version.as_str(), key.as_str()) {
        ("calcite-s1-fixture", "1", "SqlStdOperatorTable.ROUND") => "ROUND",
        ("calcite-s1-fixture", "1", "SqlStdOperatorTable.TRUNCATE") => "TRUNCATE",
        _ => return Ok(()),
    };
    let result = &program.table.type_table.types[expr.ty.0 as usize];
    let call = RoundingCall::resolve(program, name, arguments, result)?;
    let range = expression_range(&expr.position);
    let start = range["start_line_number"].as_u64().unwrap_or(0);
    let end = range["end_line_number"].as_u64().unwrap_or(0);
    let suffix = match (start, end) {
        (0, _) => String::new(),
        _ if start == end => format!("#{start}"),
        _ => format!("#{start}-{end}"),
    };
    messages.push(json!({ "type":"unnecessary function call", "message":format!("{}{suffix}: always returns NULL",call.render(true)),
        "warning":true, "continuation":false, "range":range, "context":context }));
    Ok(())
}
