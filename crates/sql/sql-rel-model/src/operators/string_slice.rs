//! Calcite's character and binary slice signatures at the lowering boundary.
use crate::{
    source::Origin,
    types::{SqlType, TypeKind},
};

#[derive(Clone, Copy, Eq, PartialEq)]
pub enum StringSlice {
    Left,
    Right,
    Substring,
}

impl StringSlice {
    pub fn named(name: &str) -> Option<Self> {
        match name {
            "LEFT" => Some(Self::Left),
            "RIGHT" => Some(Self::Right),
            "SUBSTRING" => Some(Self::Substring),
            _ => None,
        }
    }

    pub fn name(self) -> &'static str {
        match self {
            Self::Left => "LEFT",
            Self::Right => "RIGHT",
            Self::Substring => "SUBSTRING",
        }
    }

    pub fn key(self) -> &'static str {
        match self {
            Self::Left => "SqlLibraryOperators.LEFT",
            Self::Right => "SqlLibraryOperators.RIGHT",
            Self::Substring => "SqlStdOperatorTable.SUBSTRING",
        }
    }

    pub fn from_key(key: &str) -> Option<Self> {
        [Self::Left, Self::Right, Self::Substring]
            .into_iter()
            .find(|function| function.key() == key)
    }

    pub fn result(self, types: &[&SqlType]) -> Option<SqlType> {
        let (input, indices) = types.split_first()?;
        if !(indices.len() == 1 || self == Self::Substring && indices.len() == 2)
            || !indices.iter().all(|i| {
                matches!(
                    i.kind,
                    TypeKind::Integer { signed: true, .. } | TypeKind::Null {}
                )
            })
        {
            return None;
        }
        let mut kind = input.kind.clone();
        match &mut kind {
            TypeKind::Character { fixed, .. } | TypeKind::Binary { fixed, .. } => *fixed = false,
            TypeKind::Null {} => {}
            _ => return None,
        }
        Some(SqlType {
            kind,
            nullable: types.iter().any(|t| t.nullable),
            origin: Origin::Absent {},
        })
    }
}
