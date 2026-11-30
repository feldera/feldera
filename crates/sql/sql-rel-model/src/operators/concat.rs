use crate::types::{MAX_STRING_PRECISION, Precision, SqlType, TypeKind};

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Concatenation {
    Function,
    Infix,
}

impl Concatenation {
    pub fn name(self) -> &'static str {
        match self {
            Self::Function => "CONCAT",
            Self::Infix => "||",
        }
    }

    pub fn key(self) -> &'static str {
        match self {
            Self::Function => "SqlLibraryOperators.CONCAT_FUNCTION",
            Self::Infix => "SqlStdOperatorTable.CONCAT",
        }
    }

    pub fn from_key(key: &str) -> Option<Self> {
        [Self::Function, Self::Infix]
            .into_iter()
            .find(|op| op.key() == key)
    }

    pub fn result(self, args: &[&SqlType]) -> Option<SqlType> {
        if args.len() < 2 || self == Self::Infix && args.len() != 2 {
            return None;
        }
        let mut fixed = self == Self::Infix;
        let mut width = Some(0u32);
        let mut ty = SqlType::varchar(false);
        for arg in args {
            let TypeKind::Character {
                fixed: arg_fixed,
                length,
                ..
            } = arg.kind
            else {
                return None;
            };
            if arg.kind.has_different_charset(&ty.kind) {
                return None;
            }
            fixed &= arg_fixed;
            ty.nullable |= arg.nullable;
            width = match (width, length) {
                (Some(sum), Precision::Specified(n)) => sum.checked_add(n),
                _ => None,
            };
        }
        if let TypeKind::Character {
            fixed: result_fixed,
            length,
            ..
        } = &mut ty.kind
        {
            *result_fixed = fixed;
            *length = width
                .filter(|w| *w <= MAX_STRING_PRECISION)
                .map_or(Precision::Unspecified, Precision::Specified);
        }
        Some(ty)
    }
}
