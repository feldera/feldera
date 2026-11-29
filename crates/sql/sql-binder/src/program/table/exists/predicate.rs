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
use feldera_sql_rel_model::{TypeTable, expression_objects::ObjectPosition};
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

fn required_columns(terms: &[ProjectValue]) -> HashSet<u32> {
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
                if let TableOperand::Column(c) = argument {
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
fn simplify_bounds(predicates: &[ProjectValue]) -> Result<Vec<ProjectValue>, Failure> {
    let required = required_columns(predicates);
    let mut bounds = HashMap::<u32, usize>::new();
    let mut terms = Vec::new();
    for term in predicates {
        if null_test(term, "SqlStdOperatorTable.IS_NOT_NULL")
            .is_some_and(|c| required.contains(&c.field))
        {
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
            if let Some(&i) = bounds.get(&column) {
                terms[i] = range::intersect(&terms[i], term, range::Context::Filter)?.ok_or_else(
                    || unsupported("empty EXISTS range requires an empty correlation domain"),
                )?;
                continue;
            }
            bounds.insert(column, terms.len());
        }
        terms.push(term.clone());
    }
    Ok(terms)
}

fn position(term: &ProjectValue) -> ObjectPosition {
    match term {
        ProjectValue::Call { position, .. } => position.clone(),
        _ => ObjectPosition::Absent {},
    }
}

pub(super) fn filter(
    types: &mut TypeTable,
    predicates: &[ProjectValue],
    optimize: bool,
    negated: bool,
) -> Result<Option<ProjectValue>, Failure> {
    if !optimize {
        return Ok(Some(conjunction::compose(types, predicates.to_vec())));
    }
    let predicates = simplify_bounds(predicates)?;
    if negated {
        return Ok(Some(conjunction::compose(types, predicates)));
    }

    // x=x rejects exactly the NULL keys. Calcite appends the resulting null
    // checks after the comparisons that do not already imply them.
    let mut terms = Vec::new();
    let mut null_tests: Vec<(ProjectInput, ObjectPosition)> = Vec::new();
    for term in &predicates {
        let null_column = match equality_columns(term) {
            Some((a, b)) if a.field == b.field => Some(a),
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

    // A SEARCH over a nullable correlation key can acquire NULL AS FALSE.
    // That changes both its Rex type and the join's null-matching policy.
    if terms.iter().any(|term| {
        matches!(
            term,
            ProjectValue::Call {
                key: "SqlStdOperatorTable.SEARCH",
                ..
            }
        ) && bounded_column(term)
            .is_some_and(|column| null_tests.iter().any(|(key, _)| key.field == column))
    }) {
        return Err(unsupported(
            "correlated SEARCH requires NULL AS FALSE lowering",
        ));
    }
    // When RexSimplify strengthens an earlier null check to a literal bound,
    // the surviving range covers both source operands.
    if let [term] = terms.as_mut_slice()
        && let Some(column) = bounded_column(term)
        && null_tests.iter().all(|(key, _)| key.field == column)
        && !null_tests.is_empty()
        && predicates
            .first()
            .is_some_and(|first| bounded_column(first).is_none())
        && let ProjectValue::Call {
            position: result, ..
        } = term
    {
        *result = position(&conjunction::compose(types, predicates));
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
    Ok((!terms.is_empty()).then(|| conjunction::compose(types, terms)))
}
