//! Lower alternating MAP keys and values to DBSP's two ordered lists.
use super::{Computed, Operand};
use crate::{
    closure::ExpressionInputs,
    projection::{interval_count::cast, literal::ProjectedLiteral},
    source_table::Ids,
    view::reference,
    Error,
};
use feldera_sql_rel_model::{
    constant_collection::ConstantValue,
    expression_objects::{ObjectKind, ObjectPosition},
    expressions::ExprId,
    literals::LiteralValue,
    operators::{OperatorObject, MAP_CONSTRUCTOR_KEY},
    program::Program,
    types::{SqlType, TypeKind},
    ValidationLimits,
};
use serde_json::{json, Value};
use std::collections::{HashMap, HashSet};

pub(super) struct MapConstructor {
    operands: Vec<(Operand, bool)>,
}

impl MapConstructor {
    pub(super) fn resolve(
        program: &Program,
        result: &SqlType,
        args: &[ExprId],
        budget: &mut usize,
        depth: usize,
    ) -> Result<Self, Error> {
        let TypeKind::Map { key, value } = result.kind else {
            return Err(Error("MAP constructor requires a map result".into()));
        };
        if result.nullable || args.is_empty() || !args.len().is_multiple_of(2) {
            return Err(Error(
                "MAP constructor requires key/value pairs and a non-null result".into(),
            ));
        }
        let types = &program.table.type_table.types;
        let mut operands = Vec::with_capacity(args.len());
        for (&id, target) in args.iter().zip([key, value].into_iter().cycle()) {
            let expr = &program.expressions.expressions[id.0 as usize];
            let ty = &types[expr.ty.0 as usize];
            let target = &types[target.0 as usize];
            let bare_null = matches!(ty.kind, TypeKind::Null {});
            if (ty.kind != target.kind && !bare_null) || (ty.nullable && !target.nullable) {
                return Err(Error(
                    "MAP operand differs from the inferred component type".into(),
                ));
            }
            let operand = if matches!(expr.kind, ObjectKind::Literal { .. }) {
                Operand::Literal(Box::new(ProjectedLiteral::resolve(program, id)?))
            } else {
                Operand::resolve(program, id, budget, depth)?
            };
            operands.push((
                operand,
                ty.kind != target.kind || ty.nullable != target.nullable,
            ));
        }
        Ok(Self { operands })
    }

    pub(super) fn digest(&self) -> String {
        let args = self
            .operands
            .iter()
            .map(|(arg, _)| arg.digest())
            .collect::<Vec<_>>();
        format!("MAP({})", args.join(", "))
    }

    pub(super) fn sql(
        &self,
        column: &impl Fn(usize, u8) -> Result<String, Error>,
    ) -> Result<String, Error> {
        let args = self
            .operands
            .iter()
            .map(|(arg, _)| arg.sql(column, 0))
            .collect::<Result<Vec<_>, _>>()?;
        Ok(format!("MAP[{}]", args.join(", ")))
    }

    pub(super) fn lower(
        &self,
        ids: &mut Ids,
        call: &Computed,
        row: &mut dyn ExpressionInputs,
    ) -> Result<Value, Error> {
        let ty = call.result.node(ids);
        let mut entries = [Vec::new(), Vec::new()];
        for (i, (operand, needs_cast)) in self.operands.iter().enumerate() {
            let side = i % 2;
            let mut value = operand.lower(ids, row)?;
            if *needs_cast {
                value = cast(
                    ids,
                    &call.position,
                    value,
                    reference(&ty["typeArgs"][side])?,
                );
            }
            entries[side].push(value);
        }
        let [keys, values] = entries;
        let mut map = ids.generated("DBSPMapExpression");
        map["type"] = ty;
        map["keys"] = keys.into();
        map["values"] = values.into();
        Ok(map)
    }
}

/// Java reports one warning per distinct message in the order of the first key.
pub(in crate::projection) fn warn_duplicate_keys(
    program: &Program,
    id: ExprId,
    context: &Value,
    messages: &mut Vec<Value>,
) -> Result<(), Error> {
    let graph = &program.expressions;
    let Some((OperatorObject::Builtin { key, .. }, args)) = graph.scalar_call(id) else {
        return Ok(());
    };
    if key != MAP_CONSTRUCTOR_KEY {
        return Ok(());
    }
    let expr = &graph.expressions[id.0 as usize];
    let types = &program.table.type_table.types;
    let TypeKind::Map { key: key_type, .. } = types[expr.ty.0 as usize].kind else {
        return Err(Error("MAP constructor requires a map result".into()));
    };
    if args.len() <= 2 {
        return Ok(());
    }
    let mut limits = ValidationLimits::default();
    let keys = args
        .iter()
        .step_by(2)
        .map(|&key| {
            let value = ConstantValue::read(graph, key, &mut limits.references, limits.depth)
                .ok_or_else(|| Error("computed MAP key equivalence is unsupported".into()))?;
            Ok((key, value))
        })
        .collect::<Result<Vec<_>, Error>>()?;
    let mut counts = HashMap::new();
    for (_, value) in &keys {
        *counts.entry(value).or_insert(0usize) += 1;
    }
    let mut reported = HashSet::new();
    for &(key, ref value) in &keys {
        let count = counts.get_mut(value).expect("counted MAP key");
        *count -= 1;
        if *count == 0 {
            continue;
        }
        let key_expr = &graph.expressions[key.0 as usize];
        let same_type = types[key_expr.ty.0 as usize] == types[key_type.0 as usize];
        let mut message = "MAP constructor contains two identical keys".to_owned();
        if let Some(lit) = graph.literal(key).filter(|_| same_type) {
            message.push_str(": ");
            message.push_str(&literal_key_sql(program, key, &lit.value)?);
        }
        let position = if same_type && matches!(key_expr.position, ObjectPosition::Present { .. }) {
            &key_expr.position
        } else {
            &expr.position
        };
        let range = crate::source_table::expression_range(position);
        if reported.insert((message.clone(), range.clone())) {
            messages.push(json!({
                "type": "Duplicate MAP key", "message": message, "warning": true,
                "continuation": false, "context": context, "range": range
            }));
        }
    }
    Ok(())
}

fn literal_key_sql(program: &Program, key: ExprId, value: &LiteralValue) -> Result<String, Error> {
    let literal = ProjectedLiteral::resolve(program, key)?;
    Ok(match value {
        LiteralValue::Null {} => "NULL".into(),
        LiteralValue::Character { value } => format!("'{value}'"),
        LiteralValue::Binary { value } => format!("x'{}'", hex::encode(value)),
        LiteralValue::Float32 { bits } => format!(
            "{}e0",
            feldera_sql_ir::numeric_text::floating_text(f32::from_bits(*bits))
        ),
        LiteralValue::Float64 { bits } => format!(
            "{}e0",
            feldera_sql_ir::numeric_text::floating_text(f64::from_bits(*bits))
        ),
        LiteralValue::Time { .. } | LiteralValue::Timestamp { .. } => literal.value.sql,
        LiteralValue::Interval { value, unit } => {
            let interval =
                crate::values::interval::IntervalLiteral::resolve(&literal.ty.kind, value, *unit)?;
            interval.diagnostic_sql(*unit)
        }
        _ => literal.value.digest,
    })
}
