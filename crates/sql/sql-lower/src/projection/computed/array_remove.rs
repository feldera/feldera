//! ARRAY_REMOVE compares the search value in the element type while retaining
//! the nullability of each operand for runtime overload selection.
mod null_elements;

use super::{Computed, Operand};
use crate::{
    closure::ExpressionInputs,
    projection::{array::ArrayArgument, interval_count::cast},
    source_table::{ColumnLayout, Ids},
    view::reference,
    Error,
};
use feldera_sql_rel_model::{
    expressions::ExprId,
    operators::RuntimeFunction,
    program::Program,
    types::{SqlType, TypeKind},
};
use serde_json::Value;

pub(super) struct ArrayRemove {
    array: ArrayArgument,
    key: Operand,
    search: SearchKey,
    overload: String,
}

enum SearchKey {
    Unchanged,
    CastToElement,
    CastTo(Box<ColumnLayout>),
    NullElements { nullable_key: bool },
}

impl ArrayRemove {
    pub(super) fn resolve(
        program: &Program,
        args: [ExprId; 2],
        result: &SqlType,
        budget: &mut usize,
        depth: usize,
    ) -> Result<Self, Error> {
        let types = &program.table.type_table;
        let ids = args.map(|id| program.expressions.expressions[id.0 as usize].ty);
        if !RuntimeFunction::ArrayRemove
            .result(types, ids)
            .is_some_and(|ty| ty.matches(types, result))
        {
            return Err(Error("invalid ARRAY_REMOVE signature".into()));
        }
        let [array, key] = ids.map(|id| &types.types[id.0 as usize]);
        let TypeKind::Array { element, .. } = array.kind else {
            return Err(Error("ARRAY_REMOVE requires an array".into()));
        };
        let element = &types.types[element.0 as usize];
        let search = if matches!(element.kind, TypeKind::Null {})
            && !matches!(key.kind, TypeKind::Null {})
        {
            SearchKey::NullElements {
                nullable_key: key.nullable,
            }
        } else {
            let target = SqlType {
                nullable: key.nullable,
                ..element.clone()
            };
            let layout = |ty| {
                let descriptor = types
                    .column_type_of(ty)
                    .ok_or_else(|| Error("unsupported ARRAY_REMOVE element layout".into()))?;
                ColumnLayout::lower(&descriptor)
            };
            let target = layout(&target)?;
            if target.same_stream_type(&layout(key)?) {
                SearchKey::Unchanged
            } else if key.nullable == element.nullable {
                SearchKey::CastToElement
            } else {
                SearchKey::CastTo(Box::new(target))
            }
        };
        let suffix = |nullable| if nullable { 'N' } else { '_' };
        Ok(Self {
            array: ArrayArgument::resolve_child(program, args[0], budget, depth)?,
            key: Operand::resolve(program, args[1], budget, depth)?,
            search,
            overload: format!(
                "array_remove{}{}{}",
                suffix(array.nullable),
                suffix(element.nullable),
                suffix(key.nullable || matches!(element.kind, TypeKind::Null {}))
            ),
        })
    }

    pub(super) fn digest(&self) -> String {
        format!(
            "array_remove({}, {})",
            self.array.digest(),
            self.key.digest()
        )
    }

    pub(super) fn sql(
        &self,
        column: &impl Fn(usize, u8) -> Result<String, Error>,
    ) -> Result<String, Error> {
        Ok(format!(
            "ARRAY_REMOVE({}, {})",
            self.array.sql(&|index| column(index, 0))?,
            self.key.sql(column, 0)?
        ))
    }

    pub(super) fn lower(
        &self,
        ids: &mut Ids,
        call: &Computed,
        row: &mut dyn ExpressionInputs,
    ) -> Result<Value, Error> {
        let array = self.array.lower(ids, row, true)?;
        let cast_target = match &self.search {
            SearchKey::NullElements { nullable_key } => {
                return null_elements::lower(
                    ids,
                    call,
                    &self.overload,
                    array,
                    &self.key,
                    row,
                    *nullable_key,
                );
            }
            SearchKey::Unchanged => None,
            SearchKey::CastToElement => {
                let element = match &self.array {
                    ArrayArgument::Column(index) => row.array_element_type(*index)?,
                    _ => &array["type"]["typeArgs"][0],
                };
                Some(reference(element)?)
            }
            SearchKey::CastTo(target) => Some(target.node(ids)),
        };
        let mut key = self.key.lower(ids, row)?;
        if let Some(target) = cast_target {
            key = cast(ids, &call.position, key, target);
        }
        Ok(call.apply(ids, &self.overload, vec![array, key]))
    }
}
