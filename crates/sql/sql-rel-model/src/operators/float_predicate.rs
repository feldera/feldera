use crate::{
    source::Origin,
    types::{FloatFlavor, SqlType, TypeKind},
};

#[derive(Clone, Copy)]
pub enum FloatPredicate {
    IsInf,
    IsNan,
}

impl FloatPredicate {
    pub fn named(name: &str) -> Option<Self> {
        match name {
            "IS_INF" => Some(Self::IsInf),
            "IS_NAN" => Some(Self::IsNan),
            _ => None,
        }
    }

    pub fn name(self) -> &'static str {
        match self {
            Self::IsInf => "IS_INF",
            Self::IsNan => "IS_NAN",
        }
    }

    pub fn key(self) -> &'static str {
        match self {
            Self::IsInf => "SqlLibraryOperators.IS_INF",
            Self::IsNan => "SqlLibraryOperators.IS_NAN",
        }
    }

    pub fn result(input: &SqlType) -> Option<SqlType> {
        matches!(
            input.kind,
            TypeKind::Null {}
                | TypeKind::Integer { .. }
                | TypeKind::Decimal { .. }
                | TypeKind::Float {
                    flavor: FloatFlavor::Real | FloatFlavor::Double
                }
        )
        .then_some(SqlType {
            kind: TypeKind::Boolean {},
            nullable: input.nullable,
            origin: Origin::Absent {},
        })
    }
}
