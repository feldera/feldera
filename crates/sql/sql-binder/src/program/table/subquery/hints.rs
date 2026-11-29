//! Alias hints are attached during SQL conversion, before projection merging
//! and constant propagation. Apply them once the surviving projection is known.
use super::{Hint, Program, Properties};
use crate::program::{
    graph::{ProjectValue, append_table_expression},
    table::{Projection, constants::Changes},
};
use feldera_sql_rel_model::expressions::ExprId;
use feldera_sql_rel_model::input_uses::InputEnvironmentId;
use std::collections::{HashMap, HashSet};

enum SavedExpression {
    Input(InputEnvironmentId, ProjectValue),
    Composed(ExprId),
}

#[derive(Default)]
pub(in crate::program) struct ProjectionHistory {
    aliases: Vec<(Hint, bool)>,
    rewritten: HashSet<ExprId>,
    /// Constant evaluation of these roots failed. Their callers share the projection batch.
    pub(super) failed: HashSet<ExprId>,
    after_evaluation: HashMap<ExprId, SavedExpression>,
    before_evaluation: HashMap<ExprId, (SavedExpression, bool)>,
    pub(super) values_source: Option<Hint>,
}

impl ProjectionHistory {
    pub(in crate::program::table) fn from_values(values_source: Option<Hint>) -> Self {
        Self {
            values_source,
            ..Self::default()
        }
    }

    pub(in crate::program::table) fn after_rewrite(
        program: &Program,
        root: u32,
        fields: Vec<usize>,
    ) -> Self {
        let mut hints = Self::default();
        if matches!(
            program.properties.relations[root as usize].fields,
            Properties::Project { .. }
        ) {
            let roots = &program.expressions.relation_uses[root as usize].roots;
            hints.rewritten.extend(fields.into_iter().map(|i| roots[i]));
        }
        hints
    }

    pub(in crate::program::table) fn for_table(
        program: &Program,
        root: u32,
        mut fields: Vec<Projection>,
        changes: Changes,
    ) -> Self {
        if !matches!(
            program.properties.relations[root as usize].fields,
            Properties::Project { .. }
        ) {
            return Self::default();
        }
        let affected = changes
            .affected()
            .chain(
                fields
                    .iter()
                    .enumerate()
                    .filter_map(|(i, f)| f.reduced.then_some(i)),
            )
            .collect();
        let mut history = Self::after_rewrite(program, root, affected);
        let site = &program.expressions.relation_uses[root as usize];
        let input = program.expressions.environments[site.environment.0 as usize].input;
        history
            .failed
            .extend(changes.failed_fields.iter().map(|&i| site.roots[i]));
        for (i, result) in changes.after_evaluation {
            history
                .after_evaluation
                .insert(site.roots[i], SavedExpression::Input(input, result));
        }
        for (i, value) in changes.before_evaluation {
            fields[i].before_evaluation = Some(value);
        }
        for (i, field) in fields.into_iter().enumerate() {
            if field.evaluation_failed {
                history.failed.insert(site.roots[i]);
            }
            if let Some(value) = field.before_evaluation {
                history.before_evaluation.insert(
                    site.roots[i],
                    (
                        SavedExpression::Input(input, value),
                        changes.substituted.contains(&i),
                    ),
                );
            }
        }
        history
    }

    /// Materialize an earlier batch only when another projection merges into it.
    pub(super) fn original_inputs(
        &mut self,
        program: &mut Program,
        inputs: &[ExprId],
    ) -> Vec<ExprId> {
        inputs
            .iter()
            .map(|id| match self.before_evaluation.get_mut(id) {
                None => *id,
                Some((SavedExpression::Composed(root), _)) => *root,
                Some((before, rewritten)) => {
                    let SavedExpression::Input(input, value) = before else {
                        unreachable!()
                    };
                    let root = append_table_expression(program, *input, value);
                    *before = SavedExpression::Composed(root);
                    if *rewritten {
                        self.rewritten.insert(root);
                    }
                    root
                }
            })
            .collect()
    }

    pub(super) fn evaluated_inputs(
        &mut self,
        program: &mut Program,
        inputs: &[ExprId],
    ) -> Vec<ExprId> {
        inputs
            .iter()
            .map(|id| {
                let Some(saved) = self.after_evaluation.get_mut(id) else {
                    return *id;
                };
                match saved {
                    SavedExpression::Composed(root) => *root,
                    SavedExpression::Input(input, value) => {
                        let root = append_table_expression(program, *input, value);
                        *saved = SavedExpression::Composed(root);
                        self.rewritten.insert(root);
                        root
                    }
                }
            })
            .collect()
    }

    pub(super) fn defer(&mut self, root: ExprId, evaluated: ExprId) {
        if root != evaluated {
            self.after_evaluation
                .insert(root, SavedExpression::Composed(evaluated));
        }
    }

    pub(super) fn has_original(&self, root: ExprId) -> bool {
        self.before_evaluation.contains_key(&root)
    }

    pub(super) fn remember(&mut self, root: ExprId, original: ExprId) {
        if root != original {
            self.before_evaluation.insert(
                root,
                (
                    SavedExpression::Composed(original),
                    self.was_rewritten(original),
                ),
            );
        }
    }

    pub(super) fn was_rewritten(&self, root: ExprId) -> bool {
        self.rewritten.contains(&root)
    }

    pub(super) fn mark_rewritten(&mut self, root: ExprId) {
        self.rewritten.insert(root);
    }

    pub(super) fn push(&mut self, hint: Hint, filtered_join: bool) {
        self.aliases.push((hint, filtered_join));
    }

    pub(in crate::program) fn attach(&mut self, program: &mut Program, root: u32) {
        let index = root as usize;
        if matches!(
            program.properties.relations[index].fields,
            Properties::Project { .. }
        ) && !program.expressions.relation_uses[index]
            .roots
            .iter()
            .any(|id| self.rewritten.contains(id))
        {
            for (hint, filtered_join) in self.aliases.drain(..) {
                apply_derived_hint(program, root, hint, filtered_join);
            }
        }
    }
}

/// A derived SELECT keeps its alias on its root and propagates it through
/// unary operators to the underlying join. Calcite records the path before
/// a WHERE moves into the join or down to an input.
pub(in crate::program::table) fn apply_derived_hint(
    program: &mut Program,
    root: u32,
    mut hint: Hint,
    filtered_join: bool,
) {
    let mut id = root;
    loop {
        let relation = &mut program.properties.relations[id as usize];
        if matches!(relation.fields, Properties::Window { .. }) {
            // The validated ranking projection contributes one edge above the window.
            hint.inherit_path.push(0);
            relation.metadata.hints.push(hint);
            return;
        }
        if matches!(relation.fields, Properties::Join { .. }) {
            if filtered_join {
                hint.inherit_path.push(0);
            }
            relation.metadata.hints.push(hint);
            return;
        }
        if id == root
            && (relation.metadata.hints.is_empty()
                || matches!(relation.fields, Properties::Project { .. }))
            && matches!(
                relation.fields,
                Properties::Project { .. }
                    | Properties::Aggregate { .. }
                    | Properties::Values { .. }
                    | Properties::Set { .. }
            )
        {
            relation.metadata.hints.push(hint.clone());
        }
        let [child] = program.producers.relations[id as usize].inputs.as_slice() else {
            return;
        };
        hint.inherit_path.push(0);
        id = *child;
    }
}
