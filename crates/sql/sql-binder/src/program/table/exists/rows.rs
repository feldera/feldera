//! Lower an uncorrelated existence test to a join with a Boolean indicator.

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

pub(in crate::program::table) struct ExistsJoin {
    pub(super) scan: Scan,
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
    ) -> Result<(u32, TypeId), Failure> {
        let scan = &self.scan;
        // Calcite interns scans by table and alias within one query.
        let mut inner = if scan.table == outer_table.name
            && scan.hint.list == [outer_table.qualifier.as_str()]
        {
            outer
        } else {
            append_table_scan(
                program,
                scan.schema,
                scan.row,
                scan.table.clone(),
                scan.hint.clone(),
            )?
        };
        if let Some(filter) = &scan.filter {
            inner = append_filter_on(program, inner, scan.row, filter);
        }
        if let Some(keys) = &scan.distinct_keys {
            inner = keys.append(program, inner, scan.row);
        }
        let inner_row = program.producers.relations[inner as usize].row;
        let indicator = filter::conjunction::literal(&mut program.table.type_table, true);
        let required = indicator.ty();
        let indicator_row = insert_row_fields(program, [("i", required)]);
        inner = append_project_on(program, inner, inner_row, indicator_row, [&indicator]);
        let (kind, marker_type) = if self.negation.is_some() {
            (
                JoinKind::Left,
                insert_type(&mut program.table.type_table, filter::boolean(true)),
            )
        } else {
            // One inner match per outer row, even when the subquery returns duplicates.
            if !scan
                .distinct_keys
                .as_ref()
                .is_some_and(|keys| keys.at_most_one)
            {
                inner = append_aggregate_on(
                    program,
                    inner,
                    indicator_row,
                    indicator_row,
                    vec![0],
                    vec![],
                );
            }
            (JoinKind::Inner, required)
        };
        let mut fields = columns
            .iter()
            .map(|c| (c.name.clone(), c.ty))
            .collect::<Vec<_>>();
        fields.push((
            Name {
                name: "i".into(),
                quoted: true,
            },
            marker_type,
        ));
        let row = projected_row(program, &fields);
        let mut relation = append_join(program, [outer, inner], row, kind, &indicator)?;
        if let Some(position) = &self.negation {
            let marker = ProjectValue::Column(ProjectInput {
                field: columns.len() as u32,
                ty: marker_type,
            });
            let missing = ProjectValue::Call {
                registry: CALCITE,
                key: "SqlStdOperatorTable.IS_NULL",
                ty: required,
                position: ObjectPosition::user(position.clone()),
                arguments: vec![marker.into()],
            };
            relation = append_filter_on(program, relation, row, &missing);
        }
        Ok((relation, row))
    }
}
