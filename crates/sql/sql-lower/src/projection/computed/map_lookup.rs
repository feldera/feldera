//! Lower map membership using the common key type chosen for SQL equality.

use super::{Computed, Operand};
use crate::{
    closure::ExpressionInputs,
    projection::interval_count::cast,
    source_table::{expression_range, ColumnLayout, Ids},
    view::reference,
    Error,
};
use feldera_sql_rel_model::{
    column_type::ColumnType,
    diagnostics::{floating_equality_message, floating_subject, floating_type},
    expressions::ExprId,
    operators::{MapLookup, OperatorObject},
    program::Program,
    types::{SqlType, TypeKind},
    ValidationLimits,
};
use serde_json::{json, Value};

pub(super) struct LookupCall {
    map: Operand,
    key: Operand,
    map_cast: Option<ColumnLayout>,
    key_cast: Option<ColumnLayout>,
    share_key_element: bool,
    function: Option<String>,
}

impl LookupCall {
    pub(super) fn resolve(
        program: &Program,
        args: [ExprId; 2],
        result: &SqlType,
        budget: &mut usize,
        depth: usize,
    ) -> Result<Self, Error> {
        let types = &program.table.type_table;
        let [map_id, key_id] = args.map(|id| program.expressions.expressions[id.0 as usize].ty);
        let map = &types.types[map_id.0 as usize];
        let key = &types.types[key_id.0 as usize];
        let lookup = MapLookup::resolve(types, map_id, key_id)
            .filter(|lookup| &lookup.result == result)
            .ok_or_else(|| Error("unsupported MAP_CONTAINS_KEY signature".into()))?;
        let stored = &types.types[lookup.key.0 as usize];
        let target = |nullable| SqlType {
            kind: lookup.common.clone(),
            nullable,
            ..stored.clone()
        };
        let descriptor = |ty| {
            types
                .column_type_of(ty)
                .ok_or_else(|| Error("unsupported map key layout".into()))
        };
        let map_key = target(stored.nullable);
        let map_cast = if stored.kind == lookup.common {
            None
        } else {
            let value = types
                .column_type(lookup.value)
                .ok_or_else(|| Error("unsupported map value layout".into()))?;
            Some(ColumnLayout::lower(&ColumnType::Map {
                nullable: map.nullable,
                key: Box::new(descriptor(&map_key)?),
                value: Box::new(value),
            })?)
        };
        let search_key = target(key.nullable);
        let null = matches!(key.kind, TypeKind::Null {});
        let key_cast = if null || key.kind == lookup.common {
            None
        } else {
            Some(ColumnLayout::lower(
                &types
                    .column_type_of(&search_key)
                    .ok_or_else(|| Error("unsupported search key layout".into()))?,
            )?)
        };
        let suffix = |nullable| if nullable { 'N' } else { '_' };
        Ok(Self {
            map: Operand::resolve(program, args[0], budget, depth)?,
            key: Operand::resolve(program, args[1], budget, depth)?,
            map_cast,
            key_cast,
            share_key_element: matches!(lookup.common, TypeKind::Array { .. })
                && stored.kind == lookup.common,
            function: (!null).then(|| {
                format!(
                    "map_contains_key{}{}",
                    suffix(map.nullable),
                    suffix(key.nullable)
                )
            }),
        })
    }

    pub(super) fn digest(&self) -> String {
        format!(
            "MAP_CONTAINS_KEY({}, {})",
            self.map.digest(),
            self.key.digest()
        )
    }
    pub(super) fn sql(
        &self,
        column: &impl Fn(usize, u8) -> Result<String, Error>,
    ) -> Result<String, Error> {
        Ok(format!(
            "MAP_CONTAINS_KEY({}, {})",
            self.map.sql(column, 0)?,
            self.key.sql(column, 0)?
        ))
    }
    pub(super) fn lower(
        &self,
        ids: &mut Ids,
        call: &Computed,
        row: &mut dyn ExpressionInputs,
    ) -> Result<Value, Error> {
        let Some(function) = &self.function else {
            let mut value = ids.generated("DBSPBoolLiteral");
            value["type"] = call.result.type_node_with_origin(ids, true);
            return Ok(value);
        };
        let mut map = self.map.lower(ids, row)?;
        let mut key = self.key.lower(ids, row)?;
        if let Some(target) = &self.map_cast {
            let original_value = match self.map {
                Operand::Column(index) => row.collection_argument_type(index, 1)?,
                _ => &map["type"]["typeArgs"][1],
            };
            let mut ty = target.node(ids);
            ty["typeArgs"][1] = reference(original_value)?;
            map = cast(ids, &call.position, map, ty);
        }
        if let Some(target) = &self.key_cast {
            let mut ty = target.node(ids);
            if self.share_key_element {
                let map_key = match self.map {
                    Operand::Column(index) => row.collection_argument_type(index, 0)?,
                    _ => &map["type"]["typeArgs"][0],
                };
                ty["typeArgs"][0] = reference(&map_key["typeArgs"][0])?;
            }
            key = cast(ids, &call.position, key, ty);
        }
        Ok(call.apply(ids, function, vec![map, key]))
    }
}

pub(in crate::projection) fn warn(
    program: &Program,
    row: feldera_sql_rel_model::TypeId,
    id: ExprId,
    context: &Value,
    messages: &mut Vec<Value>,
) -> Result<(), Error> {
    let graph = &program.expressions;
    let Some((OperatorObject::Builtin { key, .. }, &[map, search])) = graph.scalar_call(id) else {
        return Ok(());
    };
    if key != MapLookup::KEY {
        return Ok(());
    }
    let types = &program.table.type_table;
    let TypeKind::Map { key, .. } =
        types.types[graph.expressions[map.0 as usize].ty.0 as usize].kind
    else {
        return Err(Error("expected a MAP operand".into()));
    };
    let expr = &graph.expressions[id.0 as usize];
    let range = expression_range(&expr.position);
    let mut warn = |class: &str, message: String| {
        messages.push(json!({"type":class,"message":message,"warning":true,"continuation":false,"context":context,"range":range}))
    };
    if let Some(name) = floating_type(types, key) {
        warn(
            "Floating point equality",
            floating_equality_message("MAP_CONTAINS_KEY", &floating_subject(name)),
        );
    }
    if matches!(
        types.types[graph.expressions[search.0 as usize].ty.0 as usize].kind,
        TypeKind::Null {}
    ) {
        let limits = ValidationLimits::default();
        let mut budget = limits.references;
        let call = LookupCall::resolve(
            program,
            [map, search],
            &types.types[expr.ty.0 as usize],
            &mut budget,
            limits.depth,
        )?;
        let text = call
            .sql(&|index, _| crate::projection::diagnostic_column(program, row, index))
            .unwrap_or_else(|_| call.digest());
        warn(
            "unnecessary function call",
            format!(
                "{text}{}: always returns NULL",
                crate::projection::line_suffix(&range)
            ),
        );
    }
    Ok(())
}
