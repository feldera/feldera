//! SQL types and operator identities for JSON document functions.
use crate::{
    TypeId, TypeTable,
    source::Origin,
    types::{SqlType, TypeKind},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum JsonFunction {
    Parse,
    TryParse,
    ToJson,
    Merge,
}

impl JsonFunction {
    const ALL: [Self; 4] = [Self::Parse, Self::TryParse, Self::ToJson, Self::Merge];

    pub(super) fn named(name: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|f| f.name() == name)
    }

    pub fn from_key(key: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|f| f.key() == key)
    }

    pub fn name(self) -> &'static str {
        match self {
            Self::Parse => "PARSE_JSON",
            Self::TryParse => "TRY_PARSE_JSON",
            Self::ToJson => "TO_JSON",
            Self::Merge => "VARIANT_MERGE",
        }
    }

    pub(super) fn key(self) -> &'static str {
        match self {
            Self::Parse => {
                "org.dbsp.sqlCompiler.compiler.frontend.calciteCompiler.functions.CustomFunctions$ParseJsonFunction#parse_json"
            }
            Self::TryParse => {
                "org.dbsp.sqlCompiler.compiler.frontend.calciteCompiler.functions.CustomFunctions$TryParseJsonFunction#try_parse_json"
            }
            Self::Merge => {
                "org.dbsp.sqlCompiler.compiler.frontend.calciteCompiler.functions.CustomFunctions$VariantMergeFunction#variant_merge"
            }
            Self::ToJson => {
                "org.dbsp.sqlCompiler.compiler.frontend.calciteCompiler.functions.CustomFunctions$ToJsonFunction#to_json"
            }
        }
    }

    /// Validate the coerced arguments and derive SQL result nullability.
    pub fn result(self, types: &TypeTable, args: &[TypeId]) -> Option<SqlType> {
        let ty = |id: &TypeId| types.types.get(id.0 as usize);
        let variant = |nullable| SqlType {
            kind: TypeKind::Variant {},
            nullable,
            origin: Origin::Absent {},
        };
        let accepts_variant =
            |t: &SqlType| matches!(t.kind, TypeKind::Variant {} | TypeKind::Null {});
        match (self, args) {
            (Self::Parse | Self::TryParse, [id]) => {
                let input = ty(id)?;
                matches!(input.kind, TypeKind::Character { .. } | TypeKind::Null {})
                    .then(|| variant(self == Self::TryParse || input.nullable))
            }
            (Self::ToJson, [id]) => accepts_variant(ty(id)?).then(|| SqlType::varchar(true)),
            (Self::Merge, [left, right]) => {
                let (left, right) = (ty(left)?, ty(right)?);
                (accepts_variant(left) && accepts_variant(right))
                    .then(|| variant(left.nullable || right.nullable))
            }
            _ => None,
        }
    }
}
