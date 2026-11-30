//! ARRAY_POSITION and ARRAY_CONTAINS compare in a common type. A nullable
//! search key can match an array element, including a NULL element.
mod coercion;

use super::{Computed, Operand};
use crate::{
    Error,
    closure::ExpressionInputs,
    projection::{array::ArrayArgument, interval_count::cast},
    source_table::{ColumnLayout, Ids},
    view::reference,
};
use coercion::Origin;
use feldera_sql_rel_model::{
    expressions::ExprId,
    operators::RuntimeFunction,
    program::Program,
    types::{SqlType, TypeKind},
};
use serde_json::{Value, json};

pub(super) struct ArraySearch {
    op: RuntimeFunction,
    array: ArrayArgument,
    key: Operand,
    array_nullable: bool,
    lift: Option<ColumnLayout>,
    coercion: Option<Coercion>,
}

struct Coercion {
    common: ColumnLayout,
    origin: Origin,
    cast_array: bool,
    cast_key: bool,
}

impl ArraySearch {
    pub(super) fn resolve(
        program: &Program,
        op: RuntimeFunction,
        args: [ExprId; 2],
        result: &SqlType,
        budget: &mut usize,
        depth: usize,
    ) -> Result<Self, Error> {
        let types = &program.table.type_table;
        let arg_types = args.map(|id| program.expressions.expressions[id.0 as usize].ty);
        if !op
            .result(types, arg_types)
            .is_some_and(|ty| ty.matches(types, result))
        {
            return Err(Error(format!("invalid {} signature", op.name())));
        }
        let [array, search] = arg_types.map(|ty| &types.types[ty.0 as usize]);
        let TypeKind::Array { element, .. } = array.kind else {
            return Err(Error("expected array search operand".into()));
        };
        let element = &types.types[element.0 as usize];
        let layout = |ty: &SqlType| {
            ColumnLayout::lower(
                &types
                    .column_type_of(ty)
                    .ok_or_else(|| Error("unsupported array search type".into()))?,
            )
        };
        let key_type = SqlType {
            nullable: search.nullable || element.nullable,
            ..search.clone()
        };
        let key_layout = layout(&key_type)?;
        let element_layout = layout(element)?;
        let coercion = if element_layout.same_stream_type(&key_layout) {
            None
        } else {
            let (kind, origin) = coercion::common(types, &element.kind, &search.kind)?;
            let common = layout(&SqlType {
                kind,
                nullable: key_type.nullable,
                ..element.clone()
            })?;
            let cast_key = !common.same_stream_type(&key_layout);
            let cast_array = !common.same_stream_type(&element_layout);
            Some(Coercion {
                common,
                origin,
                cast_array,
                cast_key,
            })
        };
        Ok(Self {
            op,
            array: ArrayArgument::resolve_child(program, args[0], budget, depth)?,
            key: Operand::resolve(program, args[1], budget, depth)?,
            array_nullable: array.nullable,
            lift: (key_type.nullable != search.nullable).then_some(key_layout),
            coercion,
        })
    }

    pub(super) fn digest(&self) -> String {
        format!(
            "{}({}, {})",
            self.op.name().to_ascii_lowercase(),
            self.array.digest(),
            self.key.digest()
        )
    }

    pub(super) fn sql(
        &self,
        column: &impl Fn(usize, u8) -> Result<String, Error>,
    ) -> Result<String, Error> {
        Ok(format!(
            "{}({}, {})",
            self.op.name(),
            self.array.sql(&|i| column(i, 0))?,
            self.key.sql(column, 0)?
        ))
    }

    fn lower_key(&self, ids: &mut Ids, row: &mut dyn ExpressionInputs) -> Result<Value, Error> {
        let Some(layout) = &self.lift else {
            return self.key.lower(ids, row);
        };
        // Lower a lifted literal directly so that a discarded non-nullable
        // singleton cannot become the defining occurrence of its type.
        match &self.key {
            Operand::Integer(n) => {
                let mut key = n.lower(ids);
                key["type"]["mayBeNull"] = true.into();
                Ok(key)
            }
            Operand::Literal(literal)
                if !matches!(
                    literal.ty.kind,
                    TypeKind::Array { .. }
                        | TypeKind::Row { .. }
                        | TypeKind::Map { .. }
                        | TypeKind::Variant {}
                ) =>
            {
                let mut ty = layout.node(ids);
                let mut value = literal.value.expression(ids, &literal.ty, &mut ty, None)?;
                if matches!(literal.ty.kind, TypeKind::Uuid {}) {
                    value["type"] = ids.singleton(feldera_sql_ir::TypeKind::Uuid, "UUID", true);
                    value["sourceEmpty"] = true.into();
                    value
                        .as_object_mut()
                        .expect("literal object")
                        .remove("position");
                }
                Ok(value)
            }
            _ => {
                let value = self.key.lower(ids, row)?;
                let mut some = if let Some(pos) = value.get("position") {
                    ids.node("DBSPSomeExpression", pos)
                } else {
                    ids.generated("DBSPSomeExpression")
                };
                let mut ty = layout.type_node(ids);
                if let Some(children) = value["type"].get("typeArgs").and_then(Value::as_array) {
                    ty["typeArgs"] = children
                        .iter()
                        .map(reference)
                        .collect::<Result<Vec<_>, _>>()?
                        .into();
                } else if let (Operand::Column(index), Some("ARRAY")) =
                    (&self.key, ty["code"].as_str())
                {
                    ty["typeArgs"] = json!([row.array_element_type(*index)?]);
                }
                some["type"] = ty;
                some["expression"] = value;
                Ok(some)
            }
        }
    }

    pub(super) fn lower(
        &self,
        ids: &mut Ids,
        call: &Computed,
        row: &mut dyn ExpressionInputs,
    ) -> Result<Value, Error> {
        let mut array = self.array.lower(ids, row, true)?;
        let mut key = self.lower_key(ids, row)?;
        if let Some(c) = &self.coercion {
            let common = match c.origin {
                Origin::Element if !c.cast_array => match &self.array {
                    ArrayArgument::Column(i) => row.array_element_type(*i)?,
                    _ => reference(&array["type"]["typeArgs"][0])?,
                },
                Origin::Key if !c.cast_key => {
                    let shared = reference(&key["type"])?;
                    std::mem::replace(&mut key["type"], shared)
                }
                Origin::ArrayComponent { from_key } => {
                    let child = if from_key {
                        match self.key {
                            Operand::Column(i) => row.array_element_type(i)?,
                            _ => reference(&key["type"]["typeArgs"][0])?,
                        }
                    } else {
                        match &self.array {
                            ArrayArgument::Column(i) => row.component_type(*i, &[0, 0])?,
                            _ => reference(&array["type"]["typeArgs"][0]["typeArgs"][0])?,
                        }
                    };
                    let mut ty = c.common.type_node(ids);
                    ty["typeArgs"] = json!([child]);
                    ty
                }
                // reduceType constructs a new DOUBLE for DECIMAL versus
                // floating point, even when the search literal is a DOUBLE.
                _ if c.common.is_floating_point() => c.common.type_node(ids),
                _ => c.common.node(ids),
            };
            if c.cast_array {
                let mut ty = if common["sourceEmpty"] == true || c.common.is_floating_point() {
                    ids.generated("DBSPTypeArray")
                } else {
                    ids.node("DBSPTypeArray", &crate::source_table::range(0, 0, 0, 0))
                };
                ty["code"] = "ARRAY".into();
                ty["name"] = "Array".into();
                ty["mayBeNull"] = self.array_nullable.into();
                let shared = reference(&common)?;
                ty["typeArgs"] = json!([common]);
                array = cast(ids, &call.position, array, ty);
                if c.cast_key {
                    key = cast(ids, &call.position, key, shared);
                }
            } else if c.cast_key {
                key = cast(ids, &call.position, key, common);
            }
        }
        let suffix = if self.array_nullable { 'N' } else { '_' };
        let name = format!("{}{suffix}", self.op.name().to_ascii_lowercase());
        let args = vec![array, key];
        if !self.array_nullable && call.result.nullable() {
            let value = call.apply_typed(ids, &name, args, |ids| {
                let mut ty = call.result.node(ids);
                ty["mayBeNull"] = false.into();
                ty
            });
            let ty = call.result.node(ids);
            Ok(cast(ids, &call.position, value, ty))
        } else {
            Ok(call.apply(ids, &name, args))
        }
    }
}
