//! SQL functions that select a scalar element from an array.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ArrayReduction {
    Element,
    Minimum,
    Maximum,
}

impl ArrayReduction {
    pub fn named(name: &str) -> Option<Self> {
        match name {
            "ELEMENT" => Some(Self::Element),
            "ARRAY_MIN" => Some(Self::Minimum),
            "ARRAY_MAX" => Some(Self::Maximum),
            _ => None,
        }
    }

    pub fn name(self) -> &'static str {
        match self {
            Self::Element => "ELEMENT",
            Self::Minimum => "ARRAY_MIN",
            Self::Maximum => "ARRAY_MAX",
        }
    }

    pub fn result(
        self,
        types: &crate::TypeTable,
        operand: crate::TypeId,
    ) -> Option<crate::types::SqlType> {
        let ty = types.types.get(operand.0 as usize)?;
        if self == Self::Element && matches!(ty.kind, crate::types::TypeKind::Null {}) {
            Some(ty.clone())
        } else {
            super::nullable_array_element(types, operand)
        }
    }

    pub fn key(self) -> &'static str {
        match self {
            Self::Element => "SqlStdOperatorTable.ELEMENT",
            Self::Minimum => "SqlLibraryOperators.ARRAY_MIN",
            Self::Maximum => "SqlLibraryOperators.ARRAY_MAX",
        }
    }

    pub fn from_key(key: &str) -> Option<Self> {
        [Self::Element, Self::Minimum, Self::Maximum]
            .into_iter()
            .find(|op| op.key() == key)
    }
}
