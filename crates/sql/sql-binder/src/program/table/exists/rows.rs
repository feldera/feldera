//! Build the input and join that implement a table-dependent existence test.

use crate::{
    Failure,
    frel::CALCITE,
    program::{
        graph::{
            ProjectInput, ProjectValue, append_aggregate_on, append_filter_on, append_join,
            append_project_on, append_table_scan, insert_row_fields, insert_type,
        },
        projected_row,
        table::{Projection, TableColumn, apply_filtered_projection, filter, grouping},
    },
};
use feldera_sql_rel_model::{
    TypeId,
    catalog::Name,
    expression_objects::ObjectPosition,
    program::Program,
    relation_metadata::{Coordinates, Hint},
    relation_properties::JoinKind,
};

pub(super) struct Scan {
    pub(super) correlation: Option<super::correlation::Correlation>,
    pub(super) schema: u32,
    pub(super) table: String,
    pub(super) row: TypeId,
    pub(super) hint: Hint,
    pub(super) filter: Option<ProjectValue>,
    pub(super) distinct_keys: Option<DistinctKeys>,
}

/// Only the keys of an inner DISTINCT survive pruning of the SELECT list.
pub(super) struct DistinctKeys {
    projection: Vec<ProjectValue>,
    row: TypeId,
    identity: bool,
    at_most_one: bool,
}

impl DistinctKeys {
    pub(super) fn bind(
        program: &mut Program,
        fields: &[Projection],
        width: usize,
        predicate: Option<&filter::Predicate>,
    ) -> Self {
        let keys = grouping::unique_outputs(fields);
        let row = insert_row_fields(
            program,
            keys.iter()
                .map(|(i, name)| (name.as_str(), fields[*i].value.ty())),
        );
        let mut projection = keys
            .into_iter()
            .map(|(i, _)| fields[i].value.clone())
            .collect::<Vec<_>>();
        apply_filtered_projection(program, &mut projection, predicate);
        let identity = projection.len() == width
            && projection
                .iter()
                .enumerate()
                .all(|(i, v)| matches!(v, ProjectValue::Column(c) if c.field as usize == i));
        let fixed = super::super::constants::fixed_column(&mut program.table.type_table, predicate)
            .map(|(i, _)| i);
        let at_most_one = projection.iter_mut().all(|value| {
            if matches!(value, ProjectValue::Column(c) if Some(c.field) == fixed) {
                return true;
            }
            let mut constant = true;
            value.visit_columns(&mut |_| constant = false);
            constant
        });
        Self {
            projection,
            row,
            identity,
            at_most_one,
        }
    }

    fn append(&self, program: &mut Program, input: u32, row: TypeId) -> u32 {
        let (input, row) = if self.identity {
            (input, row)
        } else {
            (
                append_project_on(program, input, row, self.row, &self.projection),
                self.row,
            )
        };
        append_aggregate_on(
            program,
            input,
            row,
            row,
            (0..self.projection.len() as u32).collect(),
            vec![],
        )
    }
}

pub(super) struct JoinInput {
    pub(super) relation: u32,
    pub(super) fields: Vec<(Name, TypeId)>,
    pub(super) condition: ProjectValue,
}

impl Scan {
    fn uncorrelated_input(
        &self,
        program: &mut Program,
        mut inner: u32,
        negated: bool,
    ) -> JoinInput {
        if let Some(filter) = &self.filter {
            inner = append_filter_on(program, inner, self.row, filter);
        }
        if let Some(keys) = &self.distinct_keys {
            inner = keys.append(program, inner, self.row);
        }
        let inner_row = program.producers.relations[inner as usize].row;
        let indicator = filter::conjunction::literal(&mut program.table.type_table, true);
        let ty = indicator.ty();
        let indicator_row = insert_row_fields(program, [("i", ty)]);
        inner = append_project_on(program, inner, inner_row, indicator_row, [&indicator]);
        if !negated
            && !self
                .distinct_keys
                .as_ref()
                .is_some_and(|keys| keys.at_most_one)
        {
            // A duplicate inner match must not duplicate the outer row.
            inner = append_aggregate_on(
                program,
                inner,
                indicator_row,
                indicator_row,
                vec![0],
                vec![],
            );
        }
        JoinInput {
            relation: inner,
            fields: vec![(
                Name {
                    name: "i".into(),
                    quoted: true,
                },
                ty,
            )],
            condition: indicator,
        }
    }
}

pub(in crate::program::table) struct ExistsJoin {
    pub(super) scan: Box<Scan>,
    /// The generated IS NULL test inherits the position of NOT EXISTS.
    pub(super) negation: Option<Coordinates>,
}

impl ExistsJoin {
    pub(in crate::program::table) fn append(
        &self,
        program: &mut Program,
        outer: u32,
        columns: &[TableColumn],
        outer_table: &crate::TableInput,
        projection: &[Projection],
        view_row: TypeId,
    ) -> Result<u32, Failure> {
        let scan = &self.scan;
        // Calcite interns scans by table and alias within one query.
        let inner_scan = |program: &mut Program| {
            if scan.table == outer_table.name && scan.hint.list == [outer_table.qualifier.as_str()]
            {
                Ok(outer)
            } else {
                append_table_scan(
                    program,
                    scan.schema,
                    scan.row,
                    scan.table.clone(),
                    scan.hint.clone(),
                )
            }
        };
        let negated = self.negation.is_some();
        let (outer, input) = match &scan.correlation {
            Some(correlation) => {
                let mut keys = correlation.outer_keys();
                let source = outer;
                let outer = if negated {
                    super::projection::OuterProjection::unchanged(outer, columns, projection)
                } else {
                    super::projection::OuterProjection::push(
                        program, outer, columns, projection, &mut keys,
                    )
                };
                let input = match correlation {
                    super::correlation::Correlation::Substitution(s) => s.append(
                        program,
                        inner_scan,
                        scan.row,
                        &keys,
                        outer.fields.len(),
                        negated,
                    )?,
                    super::correlation::Correlation::Domain(domain) => {
                        let inner = inner_scan(program)?;
                        domain.append(program, source, inner, &outer, &keys, negated)?
                    }
                };
                (outer, input)
            }
            None => (
                super::projection::OuterProjection::unchanged(outer, columns, projection),
                {
                    let inner = inner_scan(program)?;
                    scan.uncorrelated_input(program, inner, negated)
                },
            ),
        };
        let mut fields = outer.fields.clone();
        let kind = if self.negation.is_some() {
            let mut nullable = Default::default();
            for (name, ty) in input.fields {
                let ty = crate::program::table::types::nullable_type(
                    &mut program.table.type_table,
                    ty,
                    &mut nullable,
                    feldera_sql_rel_model::ValidationLimits::default().depth,
                )?;
                fields.push((name, ty));
            }
            JoinKind::Left
        } else {
            fields.extend(input.fields);
            JoinKind::Inner
        };
        let (mut relation, row) = if !negated
            && matches!(
                scan.correlation,
                Some(super::correlation::Correlation::Domain(_))
            ) {
            let join = super::domain::swapped_join(
                program,
                outer.relation,
                input.relation,
                input.condition,
            )?;
            (join, program.producers.relations[join as usize].row)
        } else {
            let row = projected_row(program, &fields);
            (
                append_join(
                    program,
                    [outer.relation, input.relation],
                    row,
                    kind,
                    &input.condition,
                )?,
                row,
            )
        };
        if let Some(position) = &self.negation {
            let marker = ProjectValue::Column(ProjectInput {
                field: (fields.len() - 1) as u32,
                ty: fields.last().expect("existence indicator").1,
            });
            let missing = ProjectValue::Call {
                registry: CALCITE,
                key: "SqlStdOperatorTable.IS_NULL",
                ty: insert_type(&mut program.table.type_table, filter::boolean(false)),
                position: ObjectPosition::user(position.clone()),
                arguments: vec![marker.into()],
            };
            relation = append_filter_on(program, relation, row, &missing);
        }
        Ok(outer.finish(
            program,
            relation,
            row,
            view_row,
            scan.correlation.is_some() && !negated,
        ))
    }
}
