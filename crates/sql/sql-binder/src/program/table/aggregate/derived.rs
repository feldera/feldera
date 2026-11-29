//! Shape the argument row of an aggregate over a derived SELECT.
use super::{
    AggregateInput, BoundAggregate, Failure, Input, Program, ProjectInput, ProjectValue,
    append_project_on, insert_row_fields, unsupported,
};
use feldera_sql_rel_model::relation_properties::Properties;

impl BoundAggregate {
    pub(in crate::program::table) fn counts_required_column(&self) -> bool {
        self.inputs.is_empty() && !self.argument_free
    }

    /// Calcite merges the outer aggregate's argument projection with a derived
    /// SELECT. Moving the expression roots preserves their environments.
    pub(in crate::program::table) fn prepare_derived_input(
        &mut self,
        program: &mut Program,
        mut relation: u32,
        mut width: usize,
        context: &mut super::super::QueryContext,
    ) -> Result<AggregateInput, Failure> {
        let projected = matches!(
            program.properties.relations[relation as usize].fields,
            Properties::Project { .. }
        );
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
        while self.inputs.is_empty()
            && matches!(
                program.properties.relations[relation as usize].fields,
                Properties::Project { .. }
            )
        {
            let child = program.producers.relations[relation as usize].inputs[0];
            let row = program.producers.relations[child as usize].row;
            let feldera_sql_rel_model::types::TypeKind::Row { fields, .. } =
                &program.table.type_table.types[row.0 as usize].kind
            else {
                return Err(unsupported("expected a row below the derived projection"));
            };
            context.pruned_projects = true;
            relation = child;
            width = fields.len();
        }
        let values = matches!(
            program.properties.relations[relation as usize].fields,
            Properties::Values { .. }
        );
        if self.group_count > 0 && values {
            return Err(unsupported(
                "grouping literal tuples requires checking distinct group keys",
            ));
        }
        if self.argument_free && values {
            // SQL-to-Rel supplies one zero per input row for COUNT(*).
            let ty = crate::program::graph::integer_type(program);
            let row = insert_row_fields(program, [("$f0", ty)]);
            let zero = ProjectValue::Integer { ty, value: 0 };
            super::super::subquery::values::project(program, relation, row, [&zero], context)?;
            return Ok(AggregateInput::relation(program, relation, 1));
        }
        if self.inputs.is_empty() || self.direct_projection(width) {
            return Ok(AggregateInput::relation(program, relation, width));
        }
        let output = insert_row_fields(program, self.inputs.iter().map(Input::field));
        let relation = if projected {
            let fields = self
                .inputs
                .iter()
                .map(|i| {
                    i.column().ok_or_else(|| {
                        unsupported("computed aggregate arguments over a derived projection")
                    })
                })
                .collect::<Result<Vec<_>, _>>()?;
            super::super::subquery::merge_projection(program, relation, output, &fields, context)?
        } else if values && program.context.options.language.optimization_level >= 2 {
            super::super::subquery::values::project(
                program,
                relation,
                output,
                self.inputs.iter().map(|input| &input.value),
                context,
            )?;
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
