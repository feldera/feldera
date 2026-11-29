//! Simplify the filter formed by substituting inner keys for correlated references.

use super::correlation::equality_columns;
use crate::{
    Failure,
    frel::CALCITE,
    program::{
        graph::{ProjectInput, ProjectValue, TableOperand, insert_type},
        table::filter::{self, conjunction, range},
    },
    unsupported,
};
use feldera_sql_rel_model::{TypeTable, expression_objects::ObjectPosition, search::UnknownAs};
use std::collections::{HashMap, HashSet};

fn null_test(term: &ProjectValue, operator: &str) -> Option<ProjectInput> {
    match term {
        ProjectValue::Call { key, arguments, .. } if *key == operator => match arguments.as_slice()
        {
            [TableOperand::Column(c)] => Some(*c),
            _ => None,
        },
        _ => None,
    }
}

fn required_columns<'a>(terms: impl IntoIterator<Item = &'a ProjectValue>) -> HashSet<u32> {
    let mut columns = HashSet::new();
    for term in terms {
        if let ProjectValue::Call { key, arguments, .. } = term
            && matches!(
                *key,
                "SqlStdOperatorTable.EQUALS"
                    | "SqlStdOperatorTable.NOT_EQUALS"
                    | "SqlStdOperatorTable.LESS_THAN"
                    | "SqlStdOperatorTable.GREATER_THAN"
                    | "SqlStdOperatorTable.LESS_THAN_OR_EQUAL"
                    | "SqlStdOperatorTable.GREATER_THAN_OR_EQUAL"
                    | "SqlStdOperatorTable.SEARCH"
            )
        {
            for argument in arguments {
                if let Some(c) = range::input_column(argument) {
                    columns.insert(c.field);
                }
            }
        }
    }
    columns
}

fn bounded_column(term: &ProjectValue) -> Option<u32> {
    if let ProjectValue::Call {
        key: "SqlStdOperatorTable.SEARCH",
        arguments,
        ..
    } = term
        && let [TableOperand::Column(c), _] = arguments.as_slice()
    {
        Some(c.field)
    } else {
        range::constrained_column(term)
    }
}

/// Combine literal bounds and remove null checks implied by other comparisons.
pub(super) fn simplify_bounds(
    types: &mut TypeTable,
    predicates: &[ProjectValue],
    negated: bool,
) -> Result<Vec<ProjectValue>, Failure> {
    let required = required_columns(predicates);
    let mut bounds = HashMap::<u32, Vec<(usize, &ProjectValue)>>::new();
    let mut terms: Vec<(usize, ProjectValue)> = Vec::new();
    // A preceding null check supplies the first position and ordinal for
    // the interval that supersedes it. A later one only sets the NULL policy.
    let mut guards = HashMap::new();
    for (ordinal, term) in predicates.iter().enumerate() {
        let explicit = null_test(term, "SqlStdOperatorTable.IS_NOT_NULL");
        let implicit = equality_columns(term)
            .filter(|(a, b)| !negated && a.field == b.field)
            .map(|(a, _)| a);
        if let Some(c) = explicit.or(implicit)
            && types.types[c.ty.0 as usize].nullable
        {
            guards.entry(c.field).or_insert((ordinal, position(term)));
        }
        if explicit.is_some_and(|c| required.contains(&c.field)) {
            continue;
        }
        if null_test(term, "SqlStdOperatorTable.IS_NULL")
            .is_some_and(|c| required.contains(&c.field))
        {
            return Err(unsupported(
                "contradictory EXISTS filter requires an empty correlation domain",
            ));
        }
        if let Some(column) = range::constrained_column(term) {
            bounds.entry(column).or_default().push((ordinal, term));
        } else {
            terms.push((ordinal, term.clone()));
        }
    }
    for constraints in bounds.values() {
        terms.push(range::intersect_conjuncts(constraints)?.ok_or_else(|| {
            unsupported("empty EXISTS range requires an empty correlation domain")
        })?);
    }
    for (ordinal, term) in &mut terms {
        let Some(column) = bounded_column(term) else {
            continue;
        };
        let Some((first, guard)) = guards.get(&column) else {
            continue;
        };
        let ProjectValue::Call {
            key,
            position,
            arguments,
            ty,
            ..
        } = term
        else {
            continue;
        };
        if *key == "SqlStdOperatorTable.SEARCH"
            && let [_, TableOperand::SearchRanges { null_as, .. }] = arguments.as_mut_slice()
        {
            *null_as = UnknownAs::False;
            *ty = insert_type(types, filter::boolean(false));
        }
        if first < ordinal {
            if let (
                ObjectPosition::Present {
                    position: source, ..
                },
                ObjectPosition::Present {
                    position: target,
                    internal,
                },
            ) = (guard, position)
            {
                target.cover(source);
                *internal = None;
            }
            *ordinal = *first;
        }
    }
    terms.sort_by_key(|(ordinal, _)| *ordinal);
    Ok(terms.into_iter().map(|(_, term)| term).collect())
}

fn position(term: &ProjectValue) -> ObjectPosition {
    match term {
        ProjectValue::Call { position, .. } => position.clone(),
        _ => ObjectPosition::Absent {},
    }
}

pub(super) struct InnerFilter {
    pub condition: Option<ProjectValue>,
    pub null_safe_keys: HashSet<u32>,
}

/// Once outer keys have been substituted, a comparison may read the same
/// field on both sides. SQL comparisons with NULL still reject the row.
pub(super) fn self_comparison(term: &ProjectValue) -> Option<(ProjectInput, bool)> {
    let ProjectValue::Call { key, arguments, .. } = term else {
        return None;
    };
    let [TableOperand::Column(a), TableOperand::Column(b)] = arguments.as_slice() else {
        return None;
    };
    if a.field != b.field {
        return None;
    }
    let accepts_nonnull = match *key {
        "SqlStdOperatorTable.EQUALS"
        | "SqlStdOperatorTable.LESS_THAN_OR_EQUAL"
        | "SqlStdOperatorTable.GREATER_THAN_OR_EQUAL" => true,
        "SqlStdOperatorTable.LESS_THAN"
        | "SqlStdOperatorTable.GREATER_THAN"
        | "SqlStdOperatorTable.NOT_EQUALS" => false,
        _ => return None,
    };
    Some((*a, accepts_nonnull))
}

pub(super) fn filter(
    types: &mut TypeTable,
    predicates: &[ProjectValue],
    original_position: &ObjectPosition,
    optimize: bool,
    negated: bool,
) -> Result<InnerFilter, Failure> {
    let unchanged_filter = |types: &mut TypeTable, terms, keep_position| {
        let mut condition = conjunction::compose(types, terms);
        if keep_position
            && let ProjectValue::Call {
                key: "SqlStdOperatorTable.AND",
                position,
                ..
            } = &mut condition
        {
            *position = original_position.clone();
        }
        InnerFilter {
            condition: Some(condition),
            null_safe_keys: HashSet::new(),
        }
    };
    if !optimize {
        return Ok(unchanged_filter(types, predicates.to_vec(), true));
    }
    let original_count = predicates.len();
    let mut predicates = simplify_bounds(types, predicates, negated)?;
    let is_null_check =
        |term: &ProjectValue| null_test(term, "SqlStdOperatorTable.IS_NOT_NULL").is_some();
    let unchanged = predicates.len() == original_count
        && (original_count <= 2
            || predicates
                .iter()
                .skip_while(|term| !is_null_check(term))
                .all(is_null_check));
    if !unchanged {
        // RexSimplify appends surviving explicit null tests after comparisons.
        // Binary AND also recognizes the original pair in the opposite order.
        predicates.sort_by_key(is_null_check);
        for term in predicates
            .iter_mut()
            .rev()
            .take_while(|term| is_null_check(term))
        {
            if let ProjectValue::Call { position, .. } = term {
                *position = ObjectPosition::Absent {};
            }
        }
    }
    if negated {
        return Ok(unchanged_filter(types, predicates, unchanged));
    }

    // x=x rejects exactly the NULL keys. Calcite appends the resulting null
    // checks after the comparisons that do not already imply them.
    let mut terms = Vec::new();
    let mut null_tests: Vec<(ProjectInput, ObjectPosition)> = Vec::new();
    for term in &predicates {
        let null_column = match self_comparison(term) {
            Some((c, true)) => Some(c),
            _ => null_test(term, "SqlStdOperatorTable.IS_NOT_NULL"),
        };
        if let Some(c) = null_column {
            if types.types[c.ty.0 as usize].nullable
                && !null_tests.iter().any(|(prior, _)| prior.field == c.field)
            {
                null_tests.push((c, position(term)));
            }
        } else {
            terms.push(term.clone());
        }
    }

    let required = required_columns(&terms);
    null_tests.retain(|(c, _)| !required.contains(&c.field));
    let multiple = terms.len() + null_tests.len() > 1;
    for (c, source) in null_tests {
        terms.push(ProjectValue::Call {
            registry: CALCITE,
            key: "SqlStdOperatorTable.IS_NOT_NULL",
            arguments: vec![TableOperand::Column(c)],
            ty: insert_type(types, filter::boolean(false)),
            position: if multiple {
                ObjectPosition::Absent {}
            } else {
                source
            },
        });
    }
    // The domain preserves NULL equality for an explicit NULL AS FALSE
    // range, unless another comparison already proves the key is non-null.
    let mut null_safe_keys: HashSet<_> = terms.iter().filter_map(guarded_range_key).collect();
    let strict = required_columns(
        terms
            .iter()
            .filter(|term| guarded_range_key(term).is_none()),
    );
    null_safe_keys.retain(|field| !strict.contains(field));
    Ok(InnerFilter {
        condition: (!terms.is_empty()).then(|| conjunction::compose(types, terms)),
        null_safe_keys,
    })
}

fn guarded_range_key(term: &ProjectValue) -> Option<u32> {
    if let ProjectValue::Call {
        key: "SqlStdOperatorTable.SEARCH",
        arguments,
        ..
    } = term
        && let [
            TableOperand::Column(c),
            TableOperand::SearchRanges {
                null_as: UnknownAs::False,
                ..
            },
        ] = arguments.as_slice()
    {
        Some(c.field)
    } else {
        None
    }
}
