//! Calcite intersects comparisons on the same column into one Rex predicate.

use super::{ProjectInput, ProjectValue, TableOperand};
use crate::{Failure, frel::CALCITE, unsupported};
use feldera_sql_rel_model::{
    TypeId,
    expression_objects::ObjectPosition,
    literals::{Literal, LiteralValue},
    search::{SearchBound, SearchRange},
    source::Origin,
};

struct Comparison<'a> {
    column: ProjectInput,
    operand: &'a TableOperand,
    literal: i64,
    literal_type: TypeId,
    key: &'a str,
    reversed: bool,
    position: &'a ObjectPosition,
}

impl<'a> Comparison<'a> {
    fn read(value: &'a ProjectValue) -> Option<Self> {
        let ProjectValue::Call {
            key,
            arguments,
            position,
            ..
        } = value
        else {
            return None;
        };
        let (operand, literal, literal_type, reversed) = match arguments.as_slice() {
            [c, TableOperand::Integer { value, ty }] => (c, value, ty, false),
            [TableOperand::Integer { value, ty }, c] => (c, value, ty, true),
            _ => return None,
        };
        let column = match operand {
            TableOperand::Column(c) => c,
            TableOperand::Computed(v)
                if let ProjectValue::Call {
                    key: "SqlStdOperatorTable.CAST",
                    arguments,
                    ..
                } = v.as_ref()
                    && let [TableOperand::Column(c)] = arguments.as_slice() =>
            {
                c
            }
            _ => return None,
        };
        Some(Self {
            column: *column,
            operand,
            literal: *literal,
            literal_type: *literal_type,
            key,
            reversed,
            position,
        })
    }

    fn bound(&self) -> Result<(bool, bool), Failure> {
        let (lower, closed) = match self.key {
            "SqlStdOperatorTable.GREATER_THAN" => (true, false),
            "SqlStdOperatorTable.GREATER_THAN_OR_EQUAL" => (true, true),
            "SqlStdOperatorTable.LESS_THAN" => (false, false),
            "SqlStdOperatorTable.LESS_THAN_OR_EQUAL" => (false, true),
            _ => return Err(unsupported("expected an ordered integer bound")),
        };
        Ok((lower != self.reversed, closed))
    }

    fn endpoint(&self, closed: bool) -> SearchBound {
        SearchBound::Bounded {
            closed,
            literal: Literal {
                ty: self.literal_type,
                origin: Origin::Absent {},
                value: LiteralValue::Integer {
                    value: self.literal.to_string(),
                },
            },
        }
    }
}

pub(in crate::program::table) fn constrained_column(value: &ProjectValue) -> Option<u32> {
    Comparison::read(value).map(|c| c.column.field)
}

pub(in crate::program::table) fn duplicates(left: &ProjectValue, right: &ProjectValue) -> bool {
    matches!((Comparison::read(left), Comparison::read(right)), (Some(a), Some(b))
        if a.column.field == b.column.field && a.literal == b.literal
            && a.literal_type == b.literal_type && a.bound().ok().is_some_and(|bound| Some(bound) == b.bound().ok()))
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(in crate::program::table) enum Context {
    Filter,
    Join,
}

/// A filter accumulates bounds in encounter order. A join simplifies its ON
/// terms before pushing them, preserving the surviving term's source range.
pub(in crate::program::table) fn intersect(
    left: &ProjectValue,
    right: &ProjectValue,
    context: Context,
) -> Result<Option<ProjectValue>, Failure> {
    let (Some(a), Some(b)) = (Comparison::read(left), Comparison::read(right)) else {
        return Err(unsupported("expected two integer column bounds"));
    };
    if a.column.field != b.column.field
        || a.column.ty != b.column.ty
        || a.operand.ty() != b.operand.ty()
        || a.literal_type != b.literal_type
    {
        return Err(unsupported("expected bounds on one integer column"));
    }
    let (a_lower, a_closed) = a.bound()?;
    let (b_lower, b_closed) = b.bound()?;
    let (
        ObjectPosition::Present {
            position: first, ..
        },
        ObjectPosition::Present {
            position: second, ..
        },
    ) = (a.position, b.position)
    else {
        return Err(unsupported("expected positioned range comparisons"));
    };
    let mut span = first.clone();
    span.cover(second);
    let position = ObjectPosition::Present {
        position: span,
        internal: None,
    };
    let compare = |key, position| ProjectValue::Call {
        registry: CALCITE,
        key,
        ty: right.ty(),
        position,
        arguments: vec![
            b.operand.clone(),
            TableOperand::Integer {
                ty: b.literal_type,
                value: b.literal,
            },
        ],
    };
    if a_lower == b_lower {
        let stronger = if a.literal == b.literal {
            !b_closed && a_closed
        } else if a_lower {
            b.literal > a.literal
        } else {
            b.literal < a.literal
        };
        if !stronger {
            return Ok(Some(left.clone()));
        }
        if context == Context::Join {
            return Ok(Some(right.clone()));
        }
        let key = match (b_lower, b_closed) {
            (true, true) => "SqlStdOperatorTable.GREATER_THAN_OR_EQUAL",
            (true, false) => "SqlStdOperatorTable.GREATER_THAN",
            (false, true) => "SqlStdOperatorTable.LESS_THAN_OR_EQUAL",
            (false, false) => "SqlStdOperatorTable.LESS_THAN",
        };
        return Ok(Some(compare(key, position)));
    }
    let ((lower, lower_closed), (upper, upper_closed)) = if a_lower {
        ((&a, a_closed), (&b, b_closed))
    } else {
        ((&b, b_closed), (&a, a_closed))
    };
    if lower.literal > upper.literal
        || (lower.literal == upper.literal && !(lower_closed && upper_closed))
    {
        return Ok(None);
    }
    if lower.literal == upper.literal {
        let position = if context == Context::Join {
            b.position.clone()
        } else {
            position
        };
        return Ok(Some(compare("SqlStdOperatorTable.EQUALS", position)));
    }
    let range = SearchRange {
        lower: lower.endpoint(lower_closed),
        upper: upper.endpoint(upper_closed),
    };
    Ok(Some(ProjectValue::Call {
        registry: CALCITE,
        key: "SqlStdOperatorTable.SEARCH",
        arguments: vec![
            a.operand.clone(),
            TableOperand::SearchRange {
                ty: a.literal_type,
                range: Box::new(range),
            },
        ],
        ty: left.ty(),
        position,
    }))
}
