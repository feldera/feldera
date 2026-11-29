//! Feldera checks ARRAYS_OVERLAP element types by SQL name, recursively.
//! Both character types match. Row fields match by ordinal.
use crate::{
    TypeId, TypeTable,
    source::Origin,
    types::{SqlType, TypeKind},
};
use std::collections::HashSet;

pub(super) fn result(types: &TypeTable, [left, right]: [TypeId; 2]) -> Option<SqlType> {
    let left = types.types.get(left.0 as usize)?;
    let right = types.types.get(right.0 as usize)?;
    match (&left.kind, &right.kind) {
        (TypeKind::Null {}, TypeKind::Null {}) => {}
        (TypeKind::Array { element: a, .. }, TypeKind::Array { element: b, .. }) => {
            same_element_type(types, *a, *b)?;
        }
        _ => return None,
    }
    Some(SqlType {
        kind: TypeKind::Boolean {},
        nullable: left.nullable || right.nullable,
        origin: Origin::Absent {},
    })
}

fn same_element_type(types: &TypeTable, left: TypeId, right: TypeId) -> Option<()> {
    let mut pending = vec![(left, right)];
    let mut seen = HashSet::new();
    while let Some((a, b)) = pending.pop() {
        let a_kind = &types.types.get(a.0 as usize)?.kind;
        let b_kind = &types.types.get(b.0 as usize)?.kind;
        if a == b || !seen.insert((a, b)) {
            continue;
        }
        match (a_kind, b_kind) {
            (TypeKind::Array { element: a, .. }, TypeKind::Array { element: b, .. }) => {
                pending.push((*a, *b))
            }
            (TypeKind::Map { key: a, value: v }, TypeKind::Map { key: b, value: w }) => {
                pending.extend([(*a, *b), (*v, *w)])
            }
            (TypeKind::Row { fields: a, .. }, TypeKind::Row { fields: b, .. })
                if a.len() == b.len() =>
            {
                pending.extend(a.iter().zip(b).map(|(l, r)| (l.ty, r.ty)));
            }
            (TypeKind::Character { .. }, TypeKind::Character { .. })
            | (TypeKind::Decimal { .. }, TypeKind::Decimal { .. }) => {}
            (TypeKind::Binary { fixed: a, .. }, TypeKind::Binary { fixed: b, .. }) if a == b => {}
            (TypeKind::Time { zone: a, .. }, TypeKind::Time { zone: b, .. })
            | (TypeKind::Timestamp { zone: a, .. }, TypeKind::Timestamp { zone: b, .. })
                if a == b => {}
            (
                TypeKind::Interval {
                    start: a, end: b, ..
                },
                TypeKind::Interval {
                    start: c, end: d, ..
                },
            ) if a == c && b == d => {}
            _ if a_kind == b_kind => {}
            _ => return None,
        }
    }
    Some(())
}
