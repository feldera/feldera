//! Types used to compare a map key with the search operand of MAP_CONTAINS_KEY.

use crate::{
    TypeId, TypeTable,
    source::Origin,
    types::{Precision, SqlType, TypeKind},
};

pub struct MapLookup {
    pub key: TypeId,
    pub value: TypeId,
    pub common: TypeKind,
    pub result: SqlType,
}

impl MapLookup {
    pub const KEY: &'static str = "SqlLibraryOperators.MAP_CONTAINS_KEY";

    pub fn resolve(types: &TypeTable, map: TypeId, search: TypeId) -> Option<Self> {
        let map = &types.types[map.0 as usize];
        let TypeKind::Map { key, value } = map.kind else {
            return None;
        };
        let stored = &types.types[key.0 as usize];
        let search = &types.types[search.0 as usize];
        if stored.nullable || matches!(stored.kind, TypeKind::Row { .. }) {
            return None;
        }
        let common = if stored.kind == search.kind || matches!(search.kind, TypeKind::Null {}) {
            stored.kind.clone()
        } else if let Some(common) = stored.kind.common_numeric_operand(&search.kind) {
            common.clone()
        } else {
            match (&stored.kind, &search.kind) {
                (
                    TypeKind::Character {
                        fixed: a,
                        length: x,
                        metadata,
                    },
                    TypeKind::Character {
                        fixed: b,
                        length: y,
                        metadata: rhs,
                    },
                ) if metadata == rhs => {
                    let length = match (*x, *y) {
                        (Precision::Specified(x), Precision::Specified(y)) => {
                            Precision::Specified(x.max(y))
                        }
                        _ => Precision::Unspecified,
                    };
                    TypeKind::Character {
                        fixed: *a && *b,
                        length,
                        metadata: metadata.clone(),
                    }
                }
                (
                    TypeKind::Array {
                        element: a,
                        cardinality: x,
                    },
                    TypeKind::Array {
                        element: b,
                        cardinality: y,
                    },
                ) if x == y => {
                    let lhs = &types.types[a.0 as usize];
                    let rhs = &types.types[b.0 as usize];
                    if lhs.kind != rhs.kind {
                        return None;
                    }
                    if rhs.nullable {
                        search.kind.clone()
                    } else {
                        stored.kind.clone()
                    }
                }
                _ => return None,
            }
        };
        Some(Self {
            key,
            value,
            common,
            result: SqlType {
                kind: TypeKind::Boolean {},
                nullable: map.nullable || search.nullable,
                origin: Origin::Absent {},
            },
        })
    }
}
