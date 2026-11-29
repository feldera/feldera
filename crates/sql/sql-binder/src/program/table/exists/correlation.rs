//! Group matching inner rows by the correlated outer columns before joining.
//! This preserves the multiplicity of each outer row, even for duplicate keys.

use super::rows::JoinInput;
use crate::{
    Failure,
    frel::CALCITE,
    program::{
        graph::{
            ProjectInput, ProjectValue, TableOperand, append_aggregate_on, append_filter_on,
            append_project_on,
        },
        projected_row,
        table::{
            TableColumn,
            filter::{self, Predicate},
        },
    },
    unsupported,
};
use feldera_sql_rel_model::{
    TypeId, catalog::Name, expression_objects::ObjectPosition, program::Program,
};
use std::collections::{BTreeMap, HashSet};

struct Key {
    inner: ProjectInput,
    outer: ProjectInput,
    name: Name,
    result: TypeId,
}

pub(super) struct Correlation {
    /// One representative per outer column, in outer scan order.
    keys: Vec<Key>,
    /// The original conjuncts, with each outer reference replaced by its representative.
    predicates: Vec<ProjectValue>,
    position: ObjectPosition,
    inner_width: usize,
}

fn conjuncts(value: &ProjectValue) -> Result<Vec<&ProjectValue>, Failure> {
    if let ProjectValue::Call {
        key: "SqlStdOperatorTable.AND",
        arguments,
        ..
    } = value
    {
        arguments
            .iter()
            .map(|arg| match arg {
                TableOperand::Computed(value) => Ok(value.as_ref()),
                _ => Err(unsupported(
                    "expected comparisons in a correlated EXISTS filter",
                )),
            })
            .collect()
    } else {
        Ok(vec![value])
    }
}

pub(super) fn equality_columns(value: &ProjectValue) -> Option<(ProjectInput, ProjectInput)> {
    let ProjectValue::Call {
        key: "SqlStdOperatorTable.EQUALS",
        arguments,
        ..
    } = value
    else {
        return None;
    };
    let [TableOperand::Column(a), TableOperand::Column(b)] = arguments.as_slice() else {
        return None;
    };
    Some((*a, *b))
}

impl Correlation {
    pub(super) fn bind(
        predicate: Option<&Predicate>,
        columns: &[TableColumn],
    ) -> Result<Self, Failure> {
        let Some(Predicate::Expression { value, .. }) = predicate else {
            return Err(unsupported("EXISTS requires a correlated equality"));
        };
        let terms = conjuncts(value)?;
        let position = match value {
            ProjectValue::Call { position, .. } => position.clone(),
            _ => ObjectPosition::Absent {},
        };
        let width = columns.len() as u32;
        let mut keys = BTreeMap::new();
        for term in &terms {
            let Some((left, right)) = equality_columns(term) else {
                continue;
            };
            let (inner, outer) = match (left.field < width, right.field < width) {
                (true, false) => (left, right),
                (false, true) => (right, left),
                _ => continue,
            };
            keys.entry(outer.field).or_insert_with(|| Key {
                inner,
                outer: ProjectInput {
                    field: outer.field - width,
                    ..outer
                },
                name: columns[inner.field as usize].name.clone(),
                result: term.ty(),
            });
        }
        if keys.is_empty() {
            return Err(unsupported(
                "EXISTS requires equality between an inner and an outer column",
            ));
        }
        let mut predicates = Vec::with_capacity(terms.len());
        for term in terms {
            let mut value = term.clone();
            let mut missing_key = false;
            let mut inner_reference = false;
            value.visit_columns(&mut |c| {
                if c.field >= width {
                    match keys.get(&c.field) {
                        Some(key) => *c = key.inner,
                        None => missing_key = true,
                    }
                } else {
                    inner_reference = true;
                }
            });
            if !inner_reference {
                return Err(unsupported(
                    "outer-only EXISTS predicate requires a correlation domain",
                ));
            }
            if missing_key {
                return Err(unsupported("EXISTS column lacks a correlated equality"));
            }
            predicates.push(value);
        }
        let mut keys: Vec<_> = keys.into_values().collect();
        // Calcite names these projections after the synthetic indicator i.
        let mut used = HashSet::from([String::from("i")]);
        for (i, key) in keys.iter_mut().enumerate() {
            if !used.insert(key.name.name.clone()) {
                let base = &key.name.name;
                let name = (i + 1..)
                    .map(|suffix| format!("{base}{suffix}"))
                    .find(|candidate| used.insert(candidate.clone()))
                    .unwrap();
                key.name.name = name;
            }
        }
        Ok(Self {
            keys,
            predicates,
            position,
            inner_width: columns.len(),
        })
    }

    pub(super) fn outer_keys(&self) -> Vec<ProjectInput> {
        self.keys.iter().map(|key| key.outer).collect()
    }

    pub(super) fn append(
        &self,
        program: &mut Program,
        mut relation: u32,
        row: TypeId,
        outer_keys: &[ProjectInput],
        outer_width: usize,
        negated: bool,
    ) -> Result<JoinInput, Failure> {
        let optimize = program.context.options.language.optimization_level >= 2;
        let filter = super::predicate::filter(
            &mut program.table.type_table,
            &self.predicates,
            &self.position,
            optimize,
            negated,
        )?;
        if let Some(condition) = filter.condition {
            relation = append_filter_on(program, relation, row, &condition);
        }
        let mut fields: Vec<_> = self
            .keys
            .iter()
            .map(|k| (k.name.clone(), k.inner.ty))
            .collect();
        let key_row = projected_row(program, &fields);
        let identity = self.keys.len() == self.inner_width
            && self
                .keys
                .iter()
                .enumerate()
                .all(|(i, k)| k.inner.field as usize == i);
        let input_row = if identity {
            row
        } else {
            let projected: Vec<_> = self
                .keys
                .iter()
                .map(|k| ProjectValue::Column(k.inner))
                .collect();
            relation = append_project_on(program, relation, row, key_row, &projected);
            key_row
        };
        relation = append_aggregate_on(
            program,
            relation,
            key_row,
            input_row,
            (0..self.keys.len() as u32).collect(),
            vec![],
        );
        if negated {
            let mut projected: Vec<_> = self
                .keys
                .iter()
                .enumerate()
                .map(|(i, k)| {
                    ProjectValue::Column(ProjectInput {
                        field: i as u32,
                        ty: k.inner.ty,
                    })
                })
                .collect();
            let marker = (fields.len()..)
                .map(|i| format!("$f{i}"))
                .find(|name| fields.iter().all(|(key, _)| key.name != *name))
                .unwrap();
            let indicator = filter::conjunction::literal(&mut program.table.type_table, true);
            fields.push((
                Name {
                    name: marker,
                    quoted: true,
                },
                indicator.ty(),
            ));
            projected.push(indicator);
            let marked = projected_row(program, &fields);
            relation = append_project_on(program, relation, key_row, marked, &projected);
        }
        let conditions = self
            .keys
            .iter()
            .zip(outer_keys)
            .enumerate()
            .map(|(i, (k, outer))| {
                let (key, ty) = if filter.null_safe_keys.contains(&k.inner.field) {
                    (
                        "SqlStdOperatorTable.IS_NOT_DISTINCT_FROM",
                        crate::program::graph::insert_type(
                            &mut program.table.type_table,
                            filter::boolean(false),
                        ),
                    )
                } else {
                    ("SqlStdOperatorTable.EQUALS", k.result)
                };
                ProjectValue::Call {
                    registry: CALCITE,
                    key,
                    ty,
                    position: ObjectPosition::Absent {},
                    arguments: vec![
                        TableOperand::Column(*outer),
                        TableOperand::Column(ProjectInput {
                            field: (outer_width + i) as u32,
                            ty: k.inner.ty,
                        }),
                    ],
                }
            })
            .collect();
        Ok(JoinInput {
            relation,
            fields,
            condition: filter::conjunction::compose(&mut program.table.type_table, conditions),
        })
    }
}
