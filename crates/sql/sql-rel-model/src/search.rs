//! Declarative SEARCH arguments. Preserve disjoint ordered intervals so lowering
//! performs the same expansion as the SQL frontend's resolved expression tree.
use crate::{
    LiteralLimits, TypeId, ValidatedTypes, ValidationError,
    literals::{Literal, LiteralValue},
    source::Origin,
};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use std::cmp::Ordering;

type Result<T> = std::result::Result<T, ValidationError>;
fn error(message: &'static str) -> ValidationError {
    ValidationError {
        path: "search_argument".into(),
        message,
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, JsonSchema, PartialEq, Serialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum UnknownAs {
    True,
    False,
    Unknown,
}

#[derive(Clone, Debug, Deserialize, Eq, JsonSchema, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct SearchRange {
    pub lower: SearchBound,
    pub upper: SearchBound,
}

#[derive(Clone, Debug, Deserialize, Eq, JsonSchema, PartialEq, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum SearchBound {
    Unbounded {},
    Bounded { closed: bool, literal: Literal },
}

impl SearchRange {
    pub(crate) fn validate_all(
        ranges: &[Self],
        ty: TypeId,
        types: &ValidatedTypes<'_>,
        limits: LiteralLimits,
    ) -> Result<()> {
        let mut previous: Option<&Self> = None;
        for range in ranges {
            for bound in [&range.lower, &range.upper] {
                if let SearchBound::Bounded { literal, .. } = bound {
                    if literal.ty != ty || !matches!(literal.origin, Origin::Absent {}) {
                        return Err(error("search endpoint type or origin differs"));
                    }
                    types.validate_literal(literal, limits)?;
                    // Also reject payloads with no defined SEARCH ordering.
                    compare(&literal.value, &literal.value)?;
                }
            }
            if let (
                SearchBound::Bounded {
                    closed: left,
                    literal: lower,
                },
                SearchBound::Bounded {
                    closed: right,
                    literal: upper,
                },
            ) = (&range.lower, &range.upper)
            {
                let order = compare(&lower.value, &upper.value)?;
                if order == Ordering::Greater || (order == Ordering::Equal && !(*left && *right)) {
                    return Err(error("empty or reversed search range"));
                }
            }
            if let Some(previous) = previous {
                match (&previous.upper, &range.lower) {
                    (
                        SearchBound::Bounded {
                            closed: left,
                            literal: upper,
                        },
                        SearchBound::Bounded {
                            closed: right,
                            literal: lower,
                        },
                    ) => {
                        let order = compare(&upper.value, &lower.value)?;
                        if order == Ordering::Greater
                            || (order == Ordering::Equal && (*left || *right))
                        {
                            return Err(error(
                                "search ranges overlap, connect, or are out of order",
                            ));
                        }
                    }
                    _ => return Err(error("unbounded search range is out of order")),
                }
            }
            previous = Some(range);
        }
        Ok(())
    }
}

fn compare(left: &LiteralValue, right: &LiteralValue) -> Result<Ordering> {
    crate::literals::compare_scalars(left, right)
        .ok_or_else(|| error("unsupported search endpoint ordering"))
}
