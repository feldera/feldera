//! Inferred result types for runtime calls that may introduce collection components.
use crate::{
    TypeId, TypeTable,
    source::Origin,
    types::{Cardinality, SqlType, TypeKind},
};

pub enum FunctionResult {
    Known(SqlType),
    Array {
        element: SqlType,
        nullable: bool,
    },
    Map {
        key: SqlType,
        value: SqlType,
        nullable: bool,
    },
}

impl FunctionResult {
    /// Give each inferred component a slot in the binder's type arena.
    pub fn resolve(self, mut component: impl FnMut(SqlType) -> TypeId) -> SqlType {
        let (kind, nullable) = match self {
            Self::Known(ty) => return ty,
            Self::Array { element, nullable } => (
                TypeKind::Array {
                    element: component(element),
                    cardinality: Cardinality::Unbounded,
                },
                nullable,
            ),
            Self::Map {
                key,
                value,
                nullable,
            } => (
                TypeKind::Map {
                    key: component(key),
                    value: component(value),
                },
                nullable,
            ),
        };
        SqlType {
            kind,
            nullable,
            origin: Origin::Absent {},
        }
    }

    /// Check the actual component slots. An imported arena may contain
    /// distinct IDs for structurally equal types.
    pub fn matches(&self, types: &TypeTable, actual: &SqlType) -> bool {
        let component = |id: TypeId| types.types.get(id.0 as usize);
        match (self, &actual.kind) {
            (Self::Known(ty), _) => ty == actual,
            (
                Self::Array { element, nullable },
                TypeKind::Array {
                    element: id,
                    cardinality: Cardinality::Unbounded,
                },
            ) => {
                *nullable == actual.nullable
                    && actual.origin == Origin::Absent {}
                    && component(*id) == Some(element)
            }
            (
                Self::Map {
                    key,
                    value,
                    nullable,
                },
                TypeKind::Map { key: k, value: v },
            ) => {
                *nullable == actual.nullable
                    && actual.origin == Origin::Absent {}
                    && component(*k) == Some(key)
                    && component(*v) == Some(value)
            }
            _ => false,
        }
    }
}
