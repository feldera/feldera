//! Merge a derived projection into its input and retain the surviving expression roots.
use super::{Failure, Program, ProjectionHistory, Properties, QueryContext, unsupported};
use crate::program::{
    graph::{ProjectValue, compose_expression},
    table::{
        Projection,
        constants::{self, KnownValue},
    },
};

use feldera_sql_rel_model::{
    TypeId, expression_objects::ObjectKind, expressions::ExprId, types::TypeKind,
};

pub(in crate::program::table) struct MergeField<'a> {
    value: &'a ProjectValue,
    before_evaluation: Option<&'a ProjectValue>,
    reduced: bool,
}

impl<'a> From<&'a ProjectValue> for MergeField<'a> {
    fn from(value: &'a ProjectValue) -> Self {
        Self {
            value,
            before_evaluation: None,
            reduced: false,
        }
    }
}

impl<'a> From<&'a Projection> for MergeField<'a> {
    fn from(field: &'a Projection) -> Self {
        Self {
            value: &field.value,
            before_evaluation: field.before_evaluation.as_ref(),
            reduced: field.reduced,
        }
    }
}

/// Compose the outer expressions with the roots of the inner projection.
/// A merged identity reads its child directly, even if SQL renames its fields.
pub(in crate::program::table) fn merge_projection<'a>(
    program: &mut Program,
    relation: u32,
    output: TypeId,
    fields: impl IntoIterator<Item = impl Into<MergeField<'a>>>,
    context: &mut QueryContext,
    hints: &mut ProjectionHistory,
) -> Result<u32, Failure> {
    let i = relation as usize;
    let inputs = std::mem::take(&mut program.expressions.relation_uses[i].roots);
    let fields: Vec<_> = fields.into_iter().map(Into::into).collect();
    let evaluated = hints.evaluated_inputs(program, &inputs);
    let (mut roots, changes) = compose_fields(program, &fields, &evaluated, hints, true);
    if evaluated != inputs
        || !changes.before_evaluation.is_empty()
        || fields.iter().any(|f| f.before_evaluation.is_some())
        || inputs.iter().any(|&id| hints.has_original(id))
    {
        let originals = hints.original_inputs(program, &inputs);
        let (original_roots, _) = compose_fields(program, &fields, &originals, hints, false);
        if changes.failed {
            for (&original, &evaluated) in original_roots.iter().zip(&roots) {
                hints.defer(original, evaluated);
            }
            roots = original_roots;
        } else {
            for (&root, original) in roots.iter().zip(original_roots) {
                hints.remember(root, original);
            }
        }
    }
    context.pruned_projects = true;
    let child = program.producers.relations[i].inputs[0];
    let row = program.producers.relations[child as usize].row;
    if let TypeKind::Row { fields, .. } = &program.table.type_table.types[row.0 as usize].kind
        && roots.len() == fields.len()
        && roots.iter().enumerate().all(|(i, id)| {
            matches!(
            program.expressions.expressions[id.0 as usize].kind, ObjectKind::InputRef { object }
            if program.table.objects[object.0 as usize].field as usize == i)
        })
    {
        return Ok(child);
    }
    let Properties::Project { expressions, .. } = &mut program.properties.relations[i].fields
    else {
        return Err(unsupported("expected a derived projection"));
    };
    *expressions = roots.len() as u32;
    program.expressions.relation_uses[i].roots = roots;
    program.producers.relations[i].row = output;
    Ok(relation)
}

/// Projection merging precedes batch evaluation. If one constant expression
/// fails, its siblings and the inner expressions substituted into them stay in Rex.
fn compose_fields(
    program: &mut Program,
    fields: &[MergeField],
    inputs: &[ExprId],
    history: &mut ProjectionHistory,
    evaluate_batch: bool,
) -> (Vec<ExprId>, constants::Changes) {
    let (mut fields, mut rewritten): (Vec<_>, Vec<_>) = fields
        .iter()
        .map(|field| {
            // RexSimplify sees the substituted expression, not the declared
            // nullability of the intermediate column.
            let candidate = field.before_evaluation.unwrap_or(field.value);
            if program.context.options.language.optimization_level >= 2
                && let Some((test, column, ty)) =
                    crate::program::null_test::NullTest::on_column(candidate)
            {
                let input = inputs[column.field as usize];
                if let Some(null) = crate::program::null_test::known_nullness(program, input) {
                    return (test.literal(ty, null), true);
                }
                return (candidate.clone(), history.was_rewritten(input));
            }
            let original = field.before_evaluation.filter(|_| !evaluate_batch);
            let mut value = original.unwrap_or(field.value).clone();
            let mut rewritten = field.reduced && original.is_none();
            value.visit_columns(&mut |c| {
                rewritten |= history.was_rewritten(inputs[c.field as usize])
            });
            (value, rewritten)
        })
        .unzip();
    let mut changes = constants::Changes::default();
    if program.context.options.language.optimization_level >= 2 {
        let known: Vec<_> = inputs
            .iter()
            .map(|&id| KnownValue::from_root(program, id))
            .collect();
        let (indices, calls): (Vec<_>, Vec<_>) = fields
            .iter_mut()
            .enumerate()
            .filter(|(_, field)| matches!(field, ProjectValue::Call { .. }))
            .unzip();
        changes = constants::reduce(
            &mut program.table.type_table,
            calls,
            |i| known[i as usize].clone(),
            evaluate_batch,
        );
        for &i in &changes.reduced {
            rewritten[indices[i]] = true;
        }
    }
    let mut inherited_failure = false;
    let roots = fields
        .iter_mut()
        .zip(rewritten)
        .map(|(field, rewritten)| {
            let mut failed = false;
            field.visit_columns(&mut |column| {
                failed |= history.failed.contains(&inputs[column.field as usize]);
            });
            let root = compose_expression(program, field, inputs);
            if failed {
                inherited_failure = true;
                history.failed.insert(root);
            }
            if rewritten {
                history.mark_rewritten(root);
            }
            root
        })
        .collect();
    changes.failed |= inherited_failure;
    (roots, changes)
}
