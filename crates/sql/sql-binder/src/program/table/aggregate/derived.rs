//! Shape the argument row of an aggregate over a derived SELECT.
use super::{
    AggregateInput, BoundAggregate, Failure, Input, Program, ProjectInput, ProjectValue,
    append_project_on, insert_row_fields, unsupported,
};
use feldera_sql_rel_model::relation_properties::Properties;

impl BoundAggregate {
    /// Calcite merges the outer aggregate's argument projection with a derived
    /// SELECT. Moving the expression roots preserves their environments.
    pub(in crate::program::table) fn prepare_derived_input(
        &mut self,
        program: &mut Program,
        relation: u32,
        width: usize,
    ) -> Result<AggregateInput, Failure> {
        let props = &program.properties.relations[relation as usize].fields;
        if self.inputs.is_empty() && matches!(props, Properties::Project { .. }) {
            return Err(unsupported(
                "COUNT over a derived projection requires removing unused expressions",
            ));
        }
        // On rows already unique by the outer group, Calcite replaces SUM,
        // COUNT and extrema by scalar expressions. AVG retains its aggregate.
        let mut source = relation;
        while matches!(
            program.properties.relations[source as usize].fields,
            Properties::Project { .. } | Properties::Filter { .. }
        ) {
            source = program.producers.relations[source as usize].inputs[0];
        }
        if let Properties::Aggregate { group, .. } =
            &program.properties.relations[source as usize].fields
            && self
                .calls
                .iter()
                .any(|call| call.key != "SqlStdOperatorTable.AVG")
            && (group.is_empty() || self.group_count > 0)
        {
            return Err(unsupported(
                "simplifying consecutive aggregates with unique grouping keys",
            ));
        }
        if self.inputs.is_empty() || self.direct_projection(width) {
            return Ok(AggregateInput::relation(program, relation, width));
        }
        let output = insert_row_fields(program, self.inputs.iter().map(Input::field));
        let relation = if let Properties::Project { expressions, .. } =
            &mut program.properties.relations[relation as usize].fields
        {
            let roots = &mut program.expressions.relation_uses[relation as usize].roots;
            let fields = self
                .inputs
                .iter()
                .map(|i| {
                    i.column().ok_or_else(|| {
                        unsupported("computed aggregate arguments over a derived projection")
                    })
                })
                .collect::<Result<Vec<_>, _>>()?;
            if fields
                .iter()
                .collect::<std::collections::HashSet<_>>()
                .len()
                != roots.len()
            {
                return Err(unsupported(
                    "pruning the inner projection of a derived aggregate",
                ));
            }
            *roots = fields.iter().map(|&i| roots[i]).collect();
            *expressions = roots.len() as u32;
            program.producers.relations[relation as usize].row = output;
            relation
        } else {
            let row = program.producers.relations[relation as usize].row;
            append_project_on(
                program,
                relation,
                row,
                output,
                self.inputs.iter().map(|i| &i.value),
            )
        };
        for (index, input) in self.inputs.iter_mut().enumerate() {
            input.value = ProjectValue::Column(ProjectInput {
                field: index as u32,
                ty: input.value.ty(),
            });
        }
        Ok(AggregateInput::relation(
            program,
            relation,
            self.inputs.len(),
        ))
    }
}
