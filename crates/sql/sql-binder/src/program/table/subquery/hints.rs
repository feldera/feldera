//! Alias hints are attached during SQL conversion, before projection merging
//! and constant propagation. Apply them once the surviving projection is known.
use super::{Hint, Program, Properties};
use feldera_sql_rel_model::expressions::ExprId;
use std::collections::HashSet;

#[derive(Default)]
pub(in crate::program) struct ProjectionHints {
    aliases: Vec<(Hint, bool)>,
    rewritten: HashSet<ExprId>,
    pub(super) values_source: Option<Hint>,
}

impl ProjectionHints {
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
pub(super) fn apply_derived_hint(
    program: &mut Program,
    root: u32,
    mut hint: Hint,
    filtered_join: bool,
) {
    let mut id = root;
    loop {
        let relation = &mut program.properties.relations[id as usize];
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
