//! Postfix SQL predicates that always return a required Boolean.

pub struct TruthTest {
    pub key: &'static str,
    pub sql: &'static str,
    pub opcode: &'static str,
}

impl TruthTest {
    pub const IS_TRUE: Self = Self {
        key: "SqlStdOperatorTable.IS_TRUE",
        sql: "IS TRUE",
        opcode: "IS_TRUE",
    };
    pub const IS_FALSE: Self = Self {
        key: "SqlStdOperatorTable.IS_FALSE",
        sql: "IS FALSE",
        opcode: "IS_FALSE",
    };
    pub const IS_NOT_TRUE: Self = Self {
        key: "SqlStdOperatorTable.IS_NOT_TRUE",
        sql: "IS NOT TRUE",
        opcode: "IS_NOT_TRUE",
    };
    pub const IS_NOT_FALSE: Self = Self {
        key: "SqlStdOperatorTable.IS_NOT_FALSE",
        sql: "IS NOT FALSE",
        opcode: "IS_NOT_FALSE",
    };

    pub fn from_key(key: &str) -> Option<Self> {
        [
            Self::IS_TRUE,
            Self::IS_FALSE,
            Self::IS_NOT_TRUE,
            Self::IS_NOT_FALSE,
        ]
        .into_iter()
        .find(|test| test.key == key)
    }
}

/// An n-ary conjunction or disjunction at the SQL-to-relational boundary.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum BooleanConnective {
    And,
    Or,
}

impl BooleanConnective {
    pub fn key(self) -> &'static str {
        match self {
            Self::And => "SqlStdOperatorTable.AND",
            Self::Or => "SqlStdOperatorTable.OR",
        }
    }

    pub fn from_key(key: &str) -> Option<Self> {
        [Self::And, Self::Or].into_iter().find(|op| op.key() == key)
    }

    pub fn sql(self) -> &'static str {
        match self {
            Self::And => "AND",
            Self::Or => "OR",
        }
    }

    pub fn opposite(self) -> Self {
        match self {
            Self::And => Self::Or,
            Self::Or => Self::And,
        }
    }
}
