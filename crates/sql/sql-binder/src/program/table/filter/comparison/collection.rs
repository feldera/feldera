//! A common ARRAY or MAP type makes the fields of its nullable records nullable.
use crate::{Failure, program::graph::insert_type, unsupported};
use feldera_sql_rel_model::{TypeId, TypeTable, ValidationLimits, types::TypeKind};
use std::collections::HashMap;

pub(super) fn comparison_type(
    types: &mut TypeTable,
    ty: TypeId,
) -> Result<(TypeKind, bool), Failure> {
    fn normalize(
        types: &mut TypeTable,
        id: TypeId,
        nullable: bool,
        depth: usize,
        cache: &mut HashMap<(TypeId, bool), (TypeId, bool)>,
    ) -> Result<(TypeId, bool), Failure> {
        if let Some(result) = cache.get(&(id, nullable)) {
            return Ok(*result);
        }
        let next = depth
            .checked_sub(1)
            .ok_or_else(|| unsupported("nested comparison exceeds the type depth limit"))?;
        let mut ty = types.types[id.0 as usize].clone();
        ty.nullable |= nullable;
        let contains_row = match &mut ty.kind {
            TypeKind::Row { fields, .. } => {
                for f in fields {
                    f.ty = normalize(types, f.ty, ty.nullable, next, cache)?.0;
                }
                true
            }
            TypeKind::Array { element, .. } => {
                let (child, has_row) = normalize(types, *element, false, next, cache)?;
                *element = child;
                has_row
            }
            TypeKind::Map { key, value } => {
                let (k, row_key) = normalize(types, *key, false, next, cache)?;
                let (v, row_value) = normalize(types, *value, false, next, cache)?;
                *key = k;
                *value = v;
                row_key || row_value
            }
            _ => false,
        };
        let result = (insert_type(types, ty), contains_row);
        cache.insert((id, nullable), result);
        Ok(result)
    }
    let (common, contains_row) = normalize(
        types,
        ty,
        false,
        ValidationLimits::default().depth,
        &mut HashMap::new(),
    )?;
    Ok((types.types[common.0 as usize].kind.clone(), contains_row))
}
