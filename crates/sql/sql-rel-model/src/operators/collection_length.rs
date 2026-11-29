//! SQL collection length functions and their sqllib overloads.
use crate::{
    source::Origin,
    types::{IntegerWidth, SqlType, TypeKind},
};

#[derive(Clone, Copy, Eq, PartialEq)]
pub struct CollectionLength {
    pub name: &'static str,
    pub key: &'static str,
}

impl CollectionLength {
    pub const CARDINALITY: Self = Self {
        name: "CARDINALITY",
        key: "SqlStdOperatorTable.CARDINALITY",
    };

    const FUNCTIONS: [Self; 3] = [
        Self::CARDINALITY,
        Self {
            name: "ARRAY_LENGTH",
            key: "SqlLibraryOperators.ARRAY_LENGTH",
        },
        Self {
            name: "ARRAY_SIZE",
            key: "SqlLibraryOperators.ARRAY_SIZE",
        },
    ];

    pub fn named(name: &str) -> Option<Self> {
        Self::FUNCTIONS.into_iter().find(|f| f.name == name)
    }

    pub fn from_key(key: &str) -> Option<Self> {
        Self::FUNCTIONS.into_iter().find(|f| f.key == key)
    }

    pub fn signature(self, input: &SqlType) -> Option<(SqlType, &'static str)> {
        let runtime = match (&input.kind, input.nullable) {
            (TypeKind::Null {}, _) | (TypeKind::Array { .. }, true) => "cardinalityVecN",
            (TypeKind::Array { .. }, false) => "cardinalityVec",
            (TypeKind::Map { .. }, true) if self == Self::CARDINALITY => "cardinalityMapN",
            (TypeKind::Map { .. }, false) if self == Self::CARDINALITY => "cardinalityMap",
            _ => return None,
        };
        let result = SqlType {
            kind: TypeKind::Integer {
                width: IntegerWidth::I32,
                signed: true,
            },
            nullable: input.nullable || matches!(input.kind, TypeKind::Null {}),
            origin: Origin::Absent {},
        };
        Some((result, runtime))
    }
}
