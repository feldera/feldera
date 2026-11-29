//! Push the outer SELECT through the inner join introduced by decorrelation.
//! Keep the correlation key even when the SELECT does not return it.

use super::super::{Projection, TableColumn};
use crate::program::{
    graph::{ProjectInput, ProjectValue, append_project_on},
    projected_row,
};
use feldera_sql_rel_model::{TypeId, catalog::Name, program::Program};
use std::collections::{BTreeSet, HashMap, HashSet};

pub(super) struct OuterProjection {
    pub(super) relation: u32,
    pub(super) fields: Vec<(Name, TypeId)>,
    /// SELECT expressions in the joined row's coordinate system.
    outputs: Vec<ProjectValue>,
}

fn column(index: usize, ty: TypeId) -> ProjectValue {
    ProjectValue::Column(ProjectInput {
        field: index as u32,
        ty,
    })
}

impl OuterProjection {
    pub(super) fn unchanged(
        relation: u32,
        columns: &[TableColumn],
        projection: &[Projection],
    ) -> Self {
        Self {
            relation,
            fields: columns.iter().map(|c| (c.name.clone(), c.ty)).collect(),
            outputs: projection.iter().map(|p| p.value.clone()).collect(),
        }
    }

    /// Raw columns keep scan order. Expressions that depend on the scan follow
    /// in SELECT order. Constants can still be evaluated above the join.
    pub(super) fn push(
        program: &mut Program,
        scan: u32,
        columns: &[TableColumn],
        projection: &[Projection],
        key: ProjectInput,
    ) -> (Self, ProjectInput) {
        let mut required = BTreeSet::from([key.field]);
        for field in projection {
            if let ProjectValue::Column(c) = &field.value {
                required.insert(c.field);
            }
        }
        let ordinals: HashMap<_, _> = required.iter().copied().zip(0u32..).collect();
        let mut fields = Vec::new();
        let mut values = Vec::new();
        for index in required {
            let c = &columns[index as usize];
            fields.push((c.name.clone(), c.ty));
            values.push(column(index as usize, c.ty));
        }

        let mut names: HashSet<_> = fields.iter().map(|(n, _)| n.name.clone()).collect();
        let mut computed = HashMap::new();
        let mut outputs = Vec::with_capacity(projection.len());
        for item in projection {
            let mut value = item.value.clone();
            if let ProjectValue::Column(mut c) = value {
                c.field = ordinals[&c.field];
                outputs.push(ProjectValue::Column(c));
                continue;
            }
            let mut reads_input = false;
            value.visit_columns(&mut |_| reads_input = true);
            if !reads_input {
                outputs.push(value);
                continue;
            }
            let index = *computed.entry(&item.pretty).or_insert_with(|| {
                let mut name = item.name.clone();
                if !names.insert(name.name.clone()) {
                    for suffix in 1.. {
                        name.name = format!("{}{suffix}", item.name.name);
                        if names.insert(name.name.clone()) {
                            break;
                        }
                    }
                }
                fields.push((name, value.ty()));
                values.push(value);
                fields.len() - 1
            });
            outputs.push(column(index, item.value.ty()));
        }
        let relation = if ordinals.len() == columns.len() && computed.is_empty() {
            scan
        } else {
            let row = projected_row(program, &fields);
            append_project_on(
                program,
                scan,
                program.producers.relations[scan as usize].row,
                row,
                &values,
            )
        };
        let key = ProjectInput {
            field: ordinals[&key.field],
            ..key
        };
        (
            Self {
                relation,
                fields,
                outputs,
            },
            key,
        )
    }

    pub(super) fn finish(
        self,
        program: &mut Program,
        mut relation: u32,
        mut row: TypeId,
        mut view_row: TypeId,
        pushed: bool,
    ) -> u32 {
        if pushed {
            let left_row = projected_row(program, &self.fields);
            let identity = self.fields.len() == self.outputs.len()
                && self.outputs.iter().enumerate().all(
                    |(i, value)| matches!(value, ProjectValue::Column(c) if c.field as usize == i),
                );
            if identity {
                // A rename-only project disappears during decorrelation. The
                // view declaration still carries the validated SELECT names.
                view_row = left_row;
            } else if program.context.options.language.optimization_level >= 2 {
                let left = self
                    .fields
                    .iter()
                    .enumerate()
                    .map(|(i, (_, ty))| column(i, *ty))
                    .collect::<Vec<_>>();
                relation = append_project_on(program, relation, row, left_row, &left);
                row = left_row;
            }
        }
        append_project_on(program, relation, row, view_row, &self.outputs)
    }
}
