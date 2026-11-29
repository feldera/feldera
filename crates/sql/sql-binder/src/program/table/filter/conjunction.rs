//! Calcite composes filter and join conjuncts before running optimizer rules.
//! It preserves the first occurrence of a term and the span of the original calls.
use super::{ProjectValue, TableOperand, boolean, insert_type};
use crate::frel::CALCITE;
use feldera_sql_rel_model::{
    expression_objects::ObjectPosition, literals::LiteralValue, types::TypeTable,
};

pub(super) fn same_operand(lhs: &TableOperand, rhs: &TableOperand) -> bool {
    use TableOperand::*;
    if lhs.ty() != rhs.ty() {
        return false;
    }
    match (lhs, rhs) {
        (
            Column(a) | RepeatedColumn { column: a, .. },
            Column(b) | RepeatedColumn { column: b, .. },
        ) => a.field == b.field,
        (Integer { value: a, .. }, Integer { value: b, .. }) => a == b,
        (
            SearchRanges {
                ranges: a,
                null_as: x,
                ..
            },
            SearchRanges {
                ranges: b,
                null_as: y,
                ..
            },
        ) => a == b && x == y,
        (Null(_), Null(_)) => true,
        (Computed(a), Computed(b)) => same_value(a, b),
        _ => false,
    }
}

pub(in crate::program::table) fn same_value(lhs: &ProjectValue, rhs: &ProjectValue) -> bool {
    use ProjectValue::*;
    if lhs.ty() != rhs.ty() {
        return false;
    }
    match (lhs, rhs) {
        (Column(a), Column(b)) => a.field == b.field,
        (Integer { value: a, .. }, Integer { value: b, .. }) => a == b,
        (Null(_), Null(_)) => true,
        (Literal { value: a, .. }, Literal { value: b, .. }) => a == b,
        (
            Call {
                registry: r,
                key,
                arguments: a,
                ..
            },
            Call {
                registry: s,
                key: other,
                arguments: b,
                ..
            },
        ) if r == s && a.len() == b.len() => {
            if key == other && a.iter().zip(b).all(|(x, y)| same_operand(x, y)) {
                return true;
            }
            let reverse = match *key {
                "SqlStdOperatorTable.LESS_THAN" => "SqlStdOperatorTable.GREATER_THAN",
                "SqlStdOperatorTable.GREATER_THAN" => "SqlStdOperatorTable.LESS_THAN",
                "SqlStdOperatorTable.LESS_THAN_OR_EQUAL" => {
                    "SqlStdOperatorTable.GREATER_THAN_OR_EQUAL"
                }
                "SqlStdOperatorTable.GREATER_THAN_OR_EQUAL" => {
                    "SqlStdOperatorTable.LESS_THAN_OR_EQUAL"
                }
                "SqlStdOperatorTable.EQUALS"
                | "SqlStdOperatorTable.NOT_EQUALS"
                | "SqlStdOperatorTable.IS_NOT_DISTINCT_FROM"
                | "SqlStdOperatorTable.CHECKED_PLUS"
                | "SqlStdOperatorTable.CHECKED_MULTIPLY" => key,
                _ => return false,
            };
            reverse == *other
                && a.len() == 2
                && same_operand(&a[0], &b[1])
                && same_operand(&a[1], &b[0])
        }
        _ => false,
    }
}

pub(in crate::program::table) fn literal(types: &mut TypeTable, value: bool) -> ProjectValue {
    ProjectValue::Literal {
        ty: insert_type(types, boolean(false)),
        value: LiteralValue::Boolean { value },
    }
}

/// In a match condition UNKNOWN rejects the row. A bare Boolean conjunct
/// therefore implies that its input is non-null.
pub(in crate::program::table) fn compose_for_match(
    types: &mut TypeTable,
    mut terms: Vec<ProjectValue>,
) -> ProjectValue {
    let required: std::collections::HashSet<_> = terms
        .iter()
        .filter_map(|term| match term {
            ProjectValue::Column(c) => Some(c.field),
            _ => None,
        })
        .collect();
    let tests_required_column = |term: &ProjectValue, operator| {
        matches!(term, ProjectValue::Call { key, arguments, .. } if *key == operator
            && matches!(arguments.as_slice(), [TableOperand::Column(c)] if required.contains(&c.field)))
    };
    if terms
        .iter()
        .any(|term| tests_required_column(term, "SqlStdOperatorTable.IS_NULL"))
    {
        return literal(types, false);
    }
    terms.retain(|term| !tests_required_column(term, "SqlStdOperatorTable.IS_NOT_NULL"));
    compose(types, terms)
}

pub(in crate::program::table) fn compose(
    types: &mut TypeTable,
    terms: Vec<ProjectValue>,
) -> ProjectValue {
    let mut position = ObjectPosition::Absent {};
    let mut kept = Vec::new();
    let multiple = terms.len() > 1;
    for term in terms {
        if let ProjectValue::Call {
            position: source @ ObjectPosition::Present { position: span, .. },
            ..
        } = &term
        {
            match &mut position {
                ObjectPosition::Present { position, internal } if *position != *span => {
                    position.cover(span);
                    *internal = None;
                }
                ObjectPosition::Absent {} => position = source.clone(),
                _ => {}
            }
        }
        if multiple
            && let ProjectValue::Call {
                key: "SqlStdOperatorTable.IS_NULL",
                arguments,
                ..
            } = &term
            && let [TableOperand::Column(c)] = arguments.as_slice()
            && !types.types[c.ty.0 as usize].nullable
        {
            return literal(types, false);
        }
        match &term {
            ProjectValue::Literal {
                value: LiteralValue::Boolean { value: false },
                ..
            } => return term,
            ProjectValue::Literal {
                value: LiteralValue::Boolean { value: true },
                ..
            } => {}
            _ if !kept.iter().any(|prior| same_value(prior, &term)) => kept.push(term),
            _ => {}
        }
    }
    match kept.len() {
        0 => literal(types, true),
        1 => kept.pop().expect("single conjunct"),
        _ => {
            let nullable = kept
                .iter()
                .any(|term| types.types[term.ty().0 as usize].nullable);
            ProjectValue::Call {
                registry: CALCITE,
                key: "SqlStdOperatorTable.AND",
                ty: insert_type(types, boolean(nullable)),
                arguments: kept.into_iter().map(Into::into).collect(),
                position,
            }
        }
    }
}
