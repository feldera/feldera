//! Calcite library functions that transform one array into another.
use super::OperatorObject;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ArrayTransform {
    Compact,
    Distinct,
    Reverse,
}

impl ArrayTransform {
    pub fn named(name: &str) -> Option<Self> {
        match name {
            "ARRAY_COMPACT" => Some(Self::Compact),
            "ARRAY_DISTINCT" => Some(Self::Distinct),
            "ARRAY_REVERSE" => Some(Self::Reverse),
            _ => None,
        }
    }

    pub fn name(self) -> &'static str {
        match self {
            Self::Compact => "ARRAY_COMPACT",
            Self::Distinct => "ARRAY_DISTINCT",
            Self::Reverse => "ARRAY_REVERSE",
        }
    }

    pub fn key(self) -> &'static str {
        match self {
            Self::Compact => "SqlLibraryOperators.ARRAY_COMPACT",
            Self::Distinct => "SqlLibraryOperators.ARRAY_DISTINCT",
            Self::Reverse => "SqlLibraryOperators.ARRAY_REVERSE",
        }
    }

    pub fn operator(self) -> OperatorObject {
        OperatorObject::Builtin {
            registry: "calcite-s1-fixture".into(),
            registry_version: "1".into(),
            key: self.key().into(),
        }
    }

    pub fn from_operator(operator: &OperatorObject) -> Option<Self> {
        match operator {
            OperatorObject::Builtin {
                registry,
                registry_version,
                key,
            } if registry == "calcite-s1-fixture" && registry_version == "1" => {
                Self::named(key.strip_prefix("SqlLibraryOperators.")?)
            }
            _ => None,
        }
    }
}
