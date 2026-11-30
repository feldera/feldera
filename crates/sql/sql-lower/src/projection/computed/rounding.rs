//! Numeric FLOOR, CEIL, ROUND and TRUNCATE retained in a projected expression.
use super::{Computed, Operand};
use crate::{
    closure::ExpressionInputs,
    integer::SignedInteger,
    source_table::{expression_range, Ids},
    values::scalar::ScalarLiteral,
    Error,
};
use feldera_sql_rel_model::{
    expression_objects::{ExpressionObject, ObjectKind},
    expressions::ExprId,
    literals::LiteralValue,
    operators::OperatorObject,
    program::Program,
    types::{FloatFlavor, IntegerWidth, SqlType, TypeKind},
    ValidationLimits,
};
use serde_json::{json, Value};

pub(super) fn name(key: &str) -> Option<&'static str> {
    Some(match key {
        "SqlStdOperatorTable.ROUND" => "ROUND",
        "SqlLibraryOperators.TRUNC_BIG_QUERY" => "TRUNC",
        "SqlStdOperatorTable.TRUNCATE" => "TRUNCATE",
        "SqlStdOperatorTable.CEIL" => "CEIL",
        "SqlStdOperatorTable.FLOOR" => "FLOOR",
        _ => return None,
    })
}

pub(super) struct RoundingCall {
    name: &'static str,
    value: Operand,
    scale: Option<Operand>,
    input: SqlType,
    result: SqlType,
    nullable_scale: bool,
}

impl RoundingCall {
    pub(super) fn resolve(
        program: &Program,
        name: &'static str,
        args: &[ExprId],
        result: &SqlType,
        budget: &mut usize,
        depth: usize,
    ) -> Result<Self, Error> {
        let (value, scale) = match args {
            [value] => (*value, None),
            [value, scale] if matches!(name, "ROUND" | "TRUNCATE" | "TRUNC") => {
                (*value, Some(*scale))
            }
            _ => {
                return Err(Error(
                    "expected a number and optional rounding scale".into(),
                ));
            }
        };
        let ty = |id: ExprId| {
            &program.table.type_table.types
                [program.expressions.expressions[id.0 as usize].ty.0 as usize]
        };
        let input = ty(value).clone();
        let mut expected = input.clone();
        if let (true, TypeKind::Decimal { scale, .. }) =
            (matches!(name, "CEIL" | "FLOOR"), &mut expected.kind)
        {
            *scale = 0;
        }
        if let Some(id) = scale {
            if !matches!(
                ty(id).kind,
                TypeKind::Integer {
                    width: IntegerWidth::I32,
                    signed: true
                } | TypeKind::Null {}
            ) {
                return Err(Error("expected a 32-bit integer rounding scale".into()));
            }
            expected.nullable |= ty(id).nullable;
            if matches!(expected.kind, TypeKind::Null {})
                && matches!(ty(id).kind, TypeKind::Null {})
            {
                expected.kind = TypeKind::Decimal {
                    precision: 38,
                    scale: 19,
                    explicit_scale: true,
                };
            }
        }
        if !matches!(
            input.kind,
            TypeKind::Integer { signed: true, .. }
                | TypeKind::Float {
                    flavor: FloatFlavor::Real | FloatFlavor::Double
                }
                | TypeKind::Decimal { .. }
                | TypeKind::Null {}
        ) || expected.kind != result.kind
            || expected.nullable != result.nullable
        {
            return Err(Error("incompatible numeric rounding types".into()));
        }
        Ok(Self {
            name,
            nullable_scale: scale.is_some_and(|id| ty(id).nullable),
            value: Operand::resolve(program, value, budget, depth)?,
            scale: scale
                .map(|id| Operand::resolve(program, id, budget, depth))
                .transpose()?,
            input,
            result: result.clone(),
        })
    }

    pub(super) fn digest(&self) -> String {
        let value = self.value.digest();
        match &self.scale {
            None => format!("{}({value})", self.name),
            Some(scale) => format!("{}({value}, {})", self.name, scale.digest()),
        }
    }

    pub(super) fn sql(
        &self,
        column: &impl Fn(usize, u8) -> Result<String, Error>,
    ) -> Result<String, Error> {
        let value = self.value.sql(column, 0)?;
        Ok(match &self.scale {
            None => format!("{}({value})", self.name),
            Some(scale) => format!("{}({value}, {})", self.name, scale.sql(column, 0)?),
        })
    }

    fn integral(&self) -> bool {
        matches!(self.name, "CEIL" | "FLOOR")
    }

    fn null_scale(&self) -> bool {
        self.scale.as_ref().is_some_and(Operand::is_null_literal)
    }

    fn simplifies_to_null(&self) -> bool {
        matches!(self.result.kind, TypeKind::Null {})
            || self.integral() && self.value.is_null_literal()
            || self.null_scale() && !matches!(self.input.kind, TypeKind::Integer { .. })
    }

    pub(super) fn returns_null_literal(&self) -> bool {
        self.simplifies_to_null()
            || matches!(self.input.kind, TypeKind::Integer { .. }) && self.value.is_null_literal()
    }

    pub(super) fn lower(
        &self,
        ids: &mut Ids,
        parameter: &mut dyn ExpressionInputs,
        call: &Computed,
    ) -> Result<Value, Error> {
        if self.simplifies_to_null() {
            let null = ScalarLiteral::resolve(&self.result, &LiteralValue::Null {})?;
            let mut ty = call.result.node(ids);
            return null.expression(ids, &self.result, &mut ty, None);
        }
        let value = self.value.lower(ids, parameter)?;
        let suffix = match self.input.kind {
            TypeKind::Float {
                flavor: FloatFlavor::Real,
            } => "f",
            TypeKind::Float {
                flavor: FloatFlavor::Double,
            } => "d",
            TypeKind::Decimal { .. } => "SqlDecimal",
            TypeKind::Integer { .. } => return Ok(value),
            _ => return Err(Error("unsupported numeric rounding operand".into())),
        };
        let nullable = if self.input.nullable { "N" } else { "" };
        let name = format!("{}_{suffix}{nullable}", self.name.to_ascii_lowercase());
        if self.integral() {
            return Ok(call.apply(ids, &name, vec![value]));
        }
        let scale = match &self.scale {
            Some(scale) => scale.lower(ids, parameter)?,
            None => SignedInteger {
                value: 0,
                width: IntegerWidth::I32,
            }
            .lower(ids),
        };
        let function = if self.nullable_scale {
            format!("{name}_i32N")
        } else {
            format!("{name}_i32")
        };
        Ok(call.apply(ids, &function, vec![value, scale]))
    }
}

pub(in crate::projection) fn warn_rounding(
    program: &Program,
    expr: &ExpressionObject,
    context: &Value,
    messages: &mut Vec<Value>,
) -> Result<(), Error> {
    let ObjectKind::Call {
        operator,
        arguments,
    } = &expr.kind
    else {
        return Ok(());
    };
    let graph = &program.expressions;
    let op = &graph.operators[operator.0 as usize];
    let OperatorObject::Builtin {
        registry,
        registry_version,
        key,
    } = &graph.operator_objects[op.object.0 as usize]
    else {
        return Ok(());
    };
    if registry != "calcite-s1-fixture" || registry_version != "1" {
        return Ok(());
    }
    let Some(name) = name(key) else { return Ok(()) };
    let [first, ..] = arguments.as_slice() else {
        return Ok(());
    };
    let result = &program.table.type_table.types[expr.ty.0 as usize];
    if matches!(result.kind, TypeKind::Null {}) {
        return Ok(());
    }
    let input = &graph.expressions[first.0 as usize];
    let literal_null = |expr: &ExpressionObject| matches!(&expr.kind, ObjectKind::Literal {literal} if matches!(literal.value,LiteralValue::Null {}));
    let range = expression_range(&expr.position);
    let (class, message) = if matches!(
        program.table.type_table.types[input.ty.0 as usize].kind,
        TypeKind::Integer { .. }
    ) {
        let lower = name.to_ascii_lowercase();
        if matches!(name, "CEIL" | "FLOOR") {
            if literal_null(input) {
                return Ok(());
            }
            (
                "Noop",
                format!("Function '{lower}' applied to integer arguments is useless."),
            )
        } else {
            (
                "Useless operation",
                format!("'{lower}' applied to integer value does nothing"),
            )
        }
    } else if arguments
        .get(1)
        .is_some_and(|scale| literal_null(&graph.expressions[scale.0 as usize]))
    {
        let limits = ValidationLimits::default();
        let mut budget = limits.references;
        let call =
            RoundingCall::resolve(program, name, arguments, result, &mut budget, limits.depth)?;
        let sql = call.sql(&|i, _| Ok(format!("${i}")))?;
        let suffix = crate::projection::line_suffix(&range);
        (
            "unnecessary function call",
            format!("{sql}{suffix}: always returns NULL"),
        )
    } else {
        return Ok(());
    };
    messages.push(json!({"type":class,"message":message,"warning":true,"continuation":false,"range":range,"context":context}));
    Ok(())
}
