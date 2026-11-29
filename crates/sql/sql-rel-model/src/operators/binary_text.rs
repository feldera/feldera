//! Scalar functions that decode binary data into SQL strings.
use crate::types::{SqlType, TypeKind};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum BinaryText {
    Utf8,
    Gunzip,
}

impl BinaryText {
    pub fn name(self) -> &'static str {
        match self {
            Self::Utf8 => "BIN2UTF8",
            Self::Gunzip => "GUNZIP",
        }
    }

    pub fn key(self) -> &'static str {
        match self {
            Self::Utf8 => {
                "org.dbsp.sqlCompiler.compiler.frontend.calciteCompiler.functions.CustomFunctions$Bin2Utf8Function#bin2utf8"
            }
            Self::Gunzip => {
                "org.dbsp.sqlCompiler.compiler.frontend.calciteCompiler.functions.CustomFunctions$GunzipFunction#gunzip"
            }
        }
    }

    pub fn from_key(key: &str) -> Option<Self> {
        [Self::Utf8, Self::Gunzip]
            .into_iter()
            .find(|op| op.key() == key)
    }

    pub fn result(self, input: &SqlType) -> Option<SqlType> {
        // An invalid UTF-8 sequence produces SQL NULL even for a required input.
        matches!(input.kind, TypeKind::Binary { .. } | TypeKind::Null {})
            .then(|| SqlType::varchar(input.nullable || self == Self::Utf8))
    }
}
