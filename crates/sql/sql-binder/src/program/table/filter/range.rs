//! Combine ordered comparisons on one integer column into a Rex predicate.

use super::{ProjectInput, ProjectValue, TableOperand};
use crate::{Failure, frel::CALCITE, unsupported};
use feldera_sql_rel_model::{
    TypeId,
    expression_objects::ObjectPosition,
    literals::{Literal, LiteralValue},
    operators::BooleanConnective,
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
        let column = input_column(operand)?;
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

/// Integer filters may widen a column before comparing it with a literal.
pub(in crate::program::table) fn input_column(operand: &TableOperand) -> Option<&ProjectInput> {
    match operand {
        TableOperand::Column(c) => Some(c),
        TableOperand::Computed(value) => match value.as_ref() {
            ProjectValue::Call {
                key: "SqlStdOperatorTable.CAST",
                arguments,
                ..
            } => match arguments.as_slice() {
                [TableOperand::Column(c)] => Some(c),
                _ => None,
            },
            _ => None,
        },
        _ => None,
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

fn comparisons<'a>(
    left: &'a ProjectValue,
    right: &'a ProjectValue,
) -> Result<(Comparison<'a>, Comparison<'a>, ObjectPosition), Failure> {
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
    Ok((a, b, position))
}

fn search(
    operand: &Comparison<'_>,
    ty: TypeId,
    position: ObjectPosition,
    ranges: Vec<SearchRange>,
) -> ProjectValue {
    ProjectValue::Call {
        registry: CALCITE,
        key: "SqlStdOperatorTable.SEARCH",
        arguments: vec![
            operand.operand.clone(),
            TableOperand::SearchRanges {
                null_as: feldera_sql_rel_model::search::UnknownAs::Unknown,
                ty: operand.literal_type,
                ranges,
            },
        ],
        ty,
        position,
    }
}

/// Build the intersection or union of two half-lines when both endpoints
/// survive simplification. Keep the first written operand's implicit cast.
pub(super) fn two_sided(
    left: &ProjectValue,
    right: &ProjectValue,
    op: BooleanConnective,
) -> Result<ProjectValue, Failure> {
    let (a, b, position) = comparisons(left, right)?;
    let (a_lower, a_closed) = a.bound()?;
    let (b_lower, b_closed) = b.bound()?;
    if a_lower == b_lower {
        return Err(unsupported("expected a lower and an upper integer bound"));
    }
    let (lower, upper, lower_closed, upper_closed) = if a_lower {
        (&a, &b, a_closed, b_closed)
    } else {
        (&b, &a, b_closed, a_closed)
    };
    let ranges = match op {
        BooleanConnective::And if lower.literal < upper.literal => vec![SearchRange {
            lower: lower.endpoint(lower_closed),
            upper: upper.endpoint(upper_closed),
        }],
        BooleanConnective::Or if upper.literal < lower.literal => vec![
            SearchRange {
                lower: SearchBound::Unbounded {},
                upper: upper.endpoint(upper_closed),
            },
            SearchRange {
                lower: lower.endpoint(lower_closed),
                upper: SearchBound::Unbounded {},
            },
        ],
        _ => {
            return Err(unsupported(
                "integer bounds simplify to a point, a constant or a null test",
            ));
        }
    };
    Ok(search(&a, left.ty(), position, ranges))
}

/// An inclusive or exclusive endpoint and the conjunct that supplied it.
#[derive(Clone, Copy)]
struct Endpoint<'a> {
    ordinal: usize,
    term: &'a ProjectValue,
    value: i64,
    closed: bool,
}

impl Endpoint<'_> {
    fn stricter_than(self, old: Self, lower: bool) -> bool {
        match self.value.cmp(&old.value) {
            std::cmp::Ordering::Less => !lower,
            std::cmp::Ordering::Greater => lower,
            std::cmp::Ordering::Equal => !self.closed && old.closed,
        }
    }

    fn includes(self, point: i64, lower: bool) -> bool {
        if point == self.value {
            self.closed
        } else if lower {
            point > self.value
        } else {
            point < self.value
        }
    }

    fn conjunct(self) -> (usize, ProjectValue) {
        (self.ordinal, self.term.clone())
    }
}

/// Combine bounds on a column after substituting correlation keys. Points
/// retain their defining comparison. A bounded interval takes its first
/// conjunct's ordinal and the combined position of its contributing terms.
pub(in crate::program::table) fn intersect_conjuncts(
    terms: &[(usize, &ProjectValue)],
) -> Result<Option<(usize, ProjectValue)>, Failure> {
    let &(first_index, first_term) = terms.first().expect("at least one column constraint");
    if terms.len() == 1 {
        return Ok(Some((first_index, first_term.clone())));
    }
    let first = Comparison::read(first_term).expect("grouped column constraint");
    let mut lower = None;
    let mut upper = None;
    let mut point: Option<Endpoint> = None;
    let mut position = first.position.clone();
    // RexSimplify tests each new half-line against preceding constraints in
    // order. Once their intersection has two ends it cannot enclose another
    // half-line. Only the initial run of like bounds can imply a later term.
    let mut prefix: Option<(bool, Endpoint)> = None;
    for &(ordinal, term) in terms {
        let bound = Comparison::read(term).expect("grouped column constraint");
        if bound.column.ty != first.column.ty
            || bound.operand.ty() != first.operand.ty()
            || bound.literal_type != first.literal_type
        {
            return Err(unsupported("incompatible correlation bound types"));
        }
        let mut current = Endpoint {
            ordinal,
            term,
            value: bound.literal,
            closed: true,
        };
        if bound.key == "SqlStdOperatorTable.EQUALS" {
            if point.is_some_and(|p| p.value != current.value) {
                return Ok(None);
            }
            point.get_or_insert(current);
            continue;
        }
        let (is_lower, closed) = bound.bound()?;
        current.closed = closed;
        if prefix
            .is_some_and(|(side, limit)| side == is_lower && !current.stricter_than(limit, side))
        {
            continue;
        }
        if (lower.is_none() || upper.is_none()) && prefix.is_none_or(|(side, _)| side == is_lower) {
            prefix = Some((is_lower, current));
        }
        let endpoint = if is_lower { &mut lower } else { &mut upper };
        if endpoint.is_none_or(|old| current.stricter_than(old, is_lower)) {
            *endpoint = Some(current);
        }
        if let (
            ObjectPosition::Present { position, internal },
            ObjectPosition::Present { position: next, .. },
        ) = (&mut position, bound.position)
        {
            position.cover(next);
            *internal = None;
        }
    }
    if let Some(point) = point {
        let fits = lower.is_none_or(|e| e.includes(point.value, true))
            && upper.is_none_or(|e| e.includes(point.value, false));
        return Ok(fits.then(|| point.conjunct()));
    }
    match (lower, upper) {
        (Some(a), Some(b)) => {
            let (a, b) = if a.ordinal < b.ordinal {
                (a, b)
            } else {
                (b, a)
            };
            let Some(mut value) = intersect(a.term, b.term, Context::Join)? else {
                return Ok(None);
            };
            if let ProjectValue::Call {
                key: "SqlStdOperatorTable.SEARCH",
                position: span,
                ..
            } = &mut value
            {
                *span = position;
                Ok(Some((first_index, value)))
            } else {
                Ok(Some((b.ordinal, value)))
            }
        }
        (Some(endpoint), None) | (None, Some(endpoint)) => Ok(Some(endpoint.conjunct())),
        (None, None) => unreachable!("a comparison supplied an endpoint"),
    }
}

/// A filter accumulates bounds in encounter order. A join simplifies its ON
/// terms before pushing them, preserving the surviving term's source range.
pub(in crate::program::table) fn intersect(
    left: &ProjectValue,
    right: &ProjectValue,
    context: Context,
) -> Result<Option<ProjectValue>, Failure> {
    let (a, b, position) = comparisons(left, right)?;
    let (a_lower, a_closed) = a.bound()?;
    let (b_lower, b_closed) = b.bound()?;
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
    Ok(Some(search(&a, left.ty(), position, vec![range])))
}
