//! Shape the argument row of an aggregate over a derived SELECT.
use super::{
    AggregateInput, BoundAggregate, Failure, Input, Program, ProjectInput, ProjectValue,
    append_project_on, insert_row_fields, unsupported,
};
use feldera_sql_rel_model::{
    expression_objects::{ObjectKind, ObjectPosition},
    relation_properties::{OptionalField, Properties},
    types::TypeKind,
};
use std::collections::BTreeSet;

/// A projection preserves a grouping column if it passes the column through.
/// Filters can remove groups but cannot duplicate any of them.
fn groups_are_unique(program: &Program, mut relation: u32, mut keys: BTreeSet<u32>) -> bool {
    loop {
        let i = relation as usize;
        match &program.properties.relations[i].fields {
            Properties::Aggregate { group, .. } => {
                return (0..group.len() as u32).all(|field| keys.contains(&field));
            }
            Properties::Project { .. } => {
                let roots = &program.expressions.relation_uses[i].roots;
                keys = keys
                    .into_iter()
                    .filter_map(|field| {
                        let root = roots[field as usize];
                        match program.expressions.expressions[root.0 as usize].kind {
                            ObjectKind::InputRef { object } => {
                                Some(program.table.objects[object.0 as usize].field)
                            }
                            _ => None,
                        }
                    })
                    .collect();
            }
            Properties::Filter { .. } => {}
            _ => return false,
        }
        relation = program.producers.relations[i].inputs[0];
    }
}

impl BoundAggregate {
    /// On singleton groups, extrema select their argument and COUNT tests
    /// its nullability. An ungrouped aggregate still has to handle empty input.
    pub(super) fn project_singletons(
        &self,
        program: &mut Program,
        relation: u32,
        input: &AggregateInput,
        projection: &[super::Projection],
    ) -> Option<u32> {
        if self.group_count == 0 || self.distinct_select || self.distinct_argument {
            return None;
        }
        let groups = &self.inputs[..self.group_count];
        let keys = groups
            .iter()
            .filter_map(|input| input.column().map(|i| i as u32))
            .collect();
        if !groups_are_unique(program, relation, keys) {
            return None;
        }
        let mut slots: Vec<_> = groups.iter().map(|input| input.value.clone()).collect();
        for call in &self.calls {
            if !matches!(call.filter, OptionalField::Absent {}) {
                return None;
            }
            let arg = call
                .arguments
                .first()
                .map(|&i| &self.inputs[i as usize].value);
            let value = match call.key {
                "SqlStdOperatorTable.MIN"
                | "SqlStdOperatorTable.MAX"
                | "SqlStdOperatorTable.SUM"
                    if arg?.ty() == call.ty =>
                {
                    arg?.clone()
                }
                "SqlStdOperatorTable.COUNT" => {
                    let literal = |value| ProjectValue::Integer { ty: call.ty, value };
                    if let Some(arg) = arg {
                        let present = ProjectValue::Call {
                            registry: super::CALCITE,
                            key: "SqlStdOperatorTable.IS_NOT_NULL",
                            arguments: vec![arg.clone().into()],
                            ty: super::insert_type(
                                &mut program.table.type_table,
                                super::filter::boolean(false),
                            ),
                            position: ObjectPosition::Absent {},
                        };
                        ProjectValue::Call {
                            registry: super::CALCITE,
                            key: "SqlStdOperatorTable.CASE",
                            arguments: vec![present.into(), literal(1).into(), literal(0).into()],
                            ty: call.ty,
                            position: ObjectPosition::Absent {},
                        }
                    } else {
                        literal(1)
                    }
                }
                _ => return None,
            };
            slots.push(value);
        }
        let fields: Vec<_> = projection
            .iter()
            .map(|field| match field.value {
                ProjectValue::Column(col) => slots.get(col.field as usize),
                _ => None,
            })
            .collect::<Option<_>>()?;
        if fields.len() == input.width
            && fields.iter().enumerate().all(
                |(i, value)| matches!(value, ProjectValue::Column(col) if col.field as usize == i),
            )
        {
            Some(relation)
        } else {
            let TypeKind::Row {
                fields: source_fields,
                ..
            } = &program.table.type_table.types[input.row.0 as usize].kind
            else {
                return None;
            };
            let names: Vec<_> = fields
                .iter()
                .enumerate()
                .map(|(i, value)| match value {
                    ProjectValue::Column(col) => {
                        source_fields[col.field as usize].name.name.clone()
                    }
                    _ => format!("$f{i}"),
                })
                .collect();
            let row = insert_row_fields(
                program,
                names
                    .iter()
                    .zip(&fields)
                    .map(|(name, value)| (name.as_str(), value.ty())),
            );
            Some(append_project_on(program, relation, input.row, row, fields))
        }
    }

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
        hints: &mut super::super::subquery::ProjectionHistory,
    ) -> Result<AggregateInput, Failure> {
        let projected = matches!(
            program.properties.relations[relation as usize].fields,
            Properties::Project { .. }
        );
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
        // An unfiltered global aggregate always yields one row. COUNT(*)
        // needs only that cardinality, irrespective of its input.
        if self.argument_free
            && matches!(&program.properties.relations[relation as usize].fields,
            Properties::Aggregate { group, .. } if group.is_empty())
        {
            context.discard_subtree(program, relation);
            let ty = crate::program::graph::integer_type(program);
            let row = insert_row_fields(program, [("$f0", ty)]);
            let zero = super::append_integer(program, ty, 0);
            let values = super::append_values(program, row, 1, vec![zero])?;
            return Ok(AggregateInput::relation(program, values, 1));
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
            super::super::subquery::merge_projection(
                program,
                relation,
                output,
                self.inputs.iter().map(|input| &input.value),
                context,
                hints,
            )?
        } else if values
            && program.context.options.language.optimization_level >= 2
            && super::super::subquery::values::project(
                program,
                relation,
                output,
                self.inputs.iter().map(|input| &input.value),
                context,
            )?
        {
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
