//! SQL types and operator identities for conversion between JSON text and VARIANT.
use crate::{
    source::Origin,
    types::{SqlType, TypeKind},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum JsonFunction {
    Parse,
    TryParse,
    ToJson,
}

impl JsonFunction {
    const ALL: [Self; 3] = [Self::Parse, Self::TryParse, Self::ToJson];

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
            Self::ToJson => {
                "org.dbsp.sqlCompiler.compiler.frontend.calciteCompiler.functions.CustomFunctions$ToJsonFunction#to_json"
            }
        }
    }

    /// The validated input already contains any coercion to character data.
    pub fn result(self, input: &SqlType) -> Option<SqlType> {
        match (self, &input.kind) {
            (Self::Parse | Self::TryParse, TypeKind::Character { .. } | TypeKind::Null {}) => {
                Some(SqlType {
                    kind: TypeKind::Variant {},
                    nullable: self == Self::TryParse || input.nullable,
                    origin: Origin::Absent {},
                })
            }
            (Self::ToJson, TypeKind::Variant {} | TypeKind::Null {}) => {
                Some(SqlType::varchar(true))
            }
            _ => None,
        }
    }
}
