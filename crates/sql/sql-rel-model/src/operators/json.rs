//! SQL types and operator identities for JSON document functions.
use super::FunctionResult;
use crate::{
    TypeId, TypeTable,
    source::Origin,
    types::{IntegerWidth, Precision, SqlType, TimeZone, TypeKind},
};

macro_rules! custom_key {
    ($suffix:literal) => {
        concat!(
            "org.dbsp.sqlCompiler.compiler.frontend.calciteCompiler.functions.CustomFunctions$",
            $suffix
        )
    };
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum JsonFunction {
    Parse,
    TryParse,
    ToJson,
    Merge,
    Keys,
    ObjectKeys,
    EachBigint,
    EachString,
    EachBoolean,
    EachDate,
    EachTime,
    EachTimestamp,
    TypeOf,
    VariantNull,
}

impl JsonFunction {
    const ALL: [Self; 14] = [
        Self::Parse,
        Self::TryParse,
        Self::ToJson,
        Self::Merge,
        Self::Keys,
        Self::ObjectKeys,
        Self::EachBigint,
        Self::EachString,
        Self::EachBoolean,
        Self::EachDate,
        Self::EachTime,
        Self::EachTimestamp,
        Self::TypeOf,
        Self::VariantNull,
    ];

    pub(super) fn named(name: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|f| f.name() == name)
    }

    pub fn from_key(key: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|f| f.key() == key)
    }

    pub fn takes_variant(self) -> bool {
        !matches!(self, Self::Parse | Self::TryParse | Self::VariantNull)
    }

    pub fn registry(self) -> &'static str {
        match self {
            Self::TypeOf | Self::VariantNull => "calcite-s1-fixture",
            _ => "feldera-s1-builtins",
        }
    }

    pub fn name(self) -> &'static str {
        match self {
            Self::Parse => "PARSE_JSON",
            Self::TryParse => "TRY_PARSE_JSON",
            Self::ToJson => "TO_JSON",
            Self::Merge => "VARIANT_MERGE",
            Self::Keys => "JSON_KEYS",
            Self::ObjectKeys => "JSON_OBJECT_KEYS",
            Self::EachBigint => "JSON_EACH_BIGINT",
            Self::EachString => "JSON_EACH_STRING",
            Self::EachBoolean => "JSON_EACH_BOOLEAN",
            Self::EachDate => "JSON_EACH_DATE",
            Self::EachTime => "JSON_EACH_TIME",
            Self::EachTimestamp => "JSON_EACH_TIMESTAMP",
            Self::TypeOf => "TYPEOF",
            Self::VariantNull => "VARIANTNULL",
        }
    }

    pub(super) fn key(self) -> &'static str {
        match self {
            Self::TypeOf => "SqlStdOperatorTable.TYPEOF",
            Self::VariantNull => "SqlStdOperatorTable.VARIANTNULL",
            Self::Keys => custom_key!("JsonKeysFunction#json_keys"),
            Self::ObjectKeys => custom_key!("JsonKeysFunction#json_object_keys"),
            Self::EachBigint => custom_key!("JsonEachFunction#json_each_bigint"),
            Self::EachString => custom_key!("JsonEachFunction#json_each_string"),
            Self::EachBoolean => custom_key!("JsonEachFunction#json_each_boolean"),
            Self::EachDate => custom_key!("JsonEachFunction#json_each_date"),
            Self::EachTime => custom_key!("JsonEachFunction#json_each_time"),
            Self::EachTimestamp => custom_key!("JsonEachFunction#json_each_timestamp"),
            Self::Parse => custom_key!("ParseJsonFunction#parse_json"),
            Self::TryParse => custom_key!("TryParseJsonFunction#try_parse_json"),
            Self::Merge => custom_key!("VariantMergeFunction#variant_merge"),
            Self::ToJson => custom_key!("ToJsonFunction#to_json"),
        }
    }

    /// Validate the coerced arguments and derive SQL result nullability.
    pub fn result(self, types: &TypeTable, args: &[TypeId]) -> Option<FunctionResult> {
        let ty = |id: &TypeId| types.types.get(id.0 as usize);
        let variant = |nullable| SqlType {
            kind: TypeKind::Variant {},
            nullable,
            origin: Origin::Absent {},
        };
        let accepts_variant =
            |t: &SqlType| matches!(t.kind, TypeKind::Variant {} | TypeKind::Null {});
        let scalar = match (self, args) {
            (Self::Parse | Self::TryParse, [id]) => {
                let input = ty(id)?;
                matches!(input.kind, TypeKind::Character { .. } | TypeKind::Null {})
                    .then(|| variant(self == Self::TryParse || input.nullable))
            }
            (Self::ToJson, [id]) => accepts_variant(ty(id)?).then(|| SqlType::varchar(true)),
            (Self::VariantNull, []) => Some(variant(false)),
            (Self::TypeOf, [id]) => {
                matches!(ty(id)?.kind, TypeKind::Variant {}).then(|| SqlType::varchar(false))
            }
            (Self::Merge, [left, right]) => {
                let (left, right) = (ty(left)?, ty(right)?);
                (accepts_variant(left) && accepts_variant(right))
                    .then(|| variant(left.nullable || right.nullable))
            }
            (Self::Keys | Self::ObjectKeys, [id]) if accepts_variant(ty(id)?) => {
                return Some(FunctionResult::Array {
                    element: SqlType::varchar(false),
                    nullable: ty(id)?.nullable,
                });
            }
            (function, [id]) if accepts_variant(ty(id)?) => {
                let kind = match function {
                    Self::EachBigint => SqlType::signed_integer(IntegerWidth::I64, true).kind,
                    Self::EachString => SqlType::varchar(true).kind,
                    Self::EachBoolean => TypeKind::Boolean {},
                    Self::EachDate => TypeKind::Date {},
                    Self::EachTime => TypeKind::Time {
                        precision: Precision::Specified(9),
                        zone: TimeZone::None,
                    },
                    Self::EachTimestamp => TypeKind::Timestamp {
                        precision: Precision::Specified(6),
                        zone: TimeZone::None,
                    },
                    _ => return None,
                };
                return Some(FunctionResult::Map {
                    key: SqlType::varchar(false),
                    value: SqlType {
                        kind,
                        nullable: true,
                        origin: Origin::Absent {},
                    },
                    nullable: ty(id)?.nullable,
                });
            }
            _ => None,
        };
        scalar.map(FunctionResult::Known)
    }
}
