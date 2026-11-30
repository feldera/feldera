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

pub(super) enum Correlation {
    Substitution(Substitution),
    Domain(super::domain::Domain),
}

pub(super) struct Substitution {
    /// One representative per outer column, in outer scan order.
    keys: Vec<Key>,
    /// The original conjuncts, with each outer reference replaced by its representative.
    predicates: Vec<ProjectValue>,
    position: ObjectPosition,
    inner_width: usize,
}

fn conjuncts(value: &ProjectValue) -> Result<Vec<std::borrow::Cow<'_, ProjectValue>>, Failure> {
    if let ProjectValue::Call {
        key: "SqlStdOperatorTable.AND",
        arguments,
        ..
    } = value
    {
        arguments
            .iter()
            .map(|arg| match arg {
                TableOperand::Computed(value) => Ok(std::borrow::Cow::Borrowed(value.as_ref())),
                TableOperand::Column(c) => Ok(std::borrow::Cow::Owned(ProjectValue::Column(*c))),
                _ => Err(unsupported(
                    "expected comparisons in a correlated EXISTS filter",
                )),
            })
            .collect()
    } else {
        Ok(vec![std::borrow::Cow::Borrowed(value)])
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
        let conjuncts = conjuncts(value)?;
        let terms: Vec<_> = conjuncts.iter().map(|term| term.as_ref()).collect();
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
        let domain = || super::domain::Domain::bind(&terms, width).map(Self::Domain);
        if keys.is_empty() {
            return domain();
        }
        let mut predicates = Vec::with_capacity(terms.len());
        for &term in &terms {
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
            if !inner_reference || missing_key {
                return domain();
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
        Ok(Self::Substitution(Substitution {
            keys,
            predicates,
            position,
            inner_width: columns.len(),
        }))
    }

    pub(super) fn outer_keys(&self) -> Vec<ProjectInput> {
        match self {
            Self::Substitution(s) => s.keys.iter().map(|key| key.outer).collect(),
            Self::Domain(d) => d.keys(),
        }
    }
}

impl Substitution {
    pub(super) fn append(
        &self,
        program: &mut Program,
        inner_scan: impl FnOnce(&mut Program) -> Result<u32, Failure>,
        row: TypeId,
        outer_keys: &[ProjectInput],
        outer_width: usize,
        mode: super::Use,
    ) -> Result<JoinInput, Failure> {
        let negated = mode == super::Use::NotExists;
        let optimize = program.context.options.language.optimization_level >= 2;
        let mut fields: Vec<_> = self
            .keys
            .iter()
            .map(|k| (k.name.clone(), k.inner.ty))
            .collect();
        let key_row = projected_row(program, &fields);
        let empty = optimize
            && !negated
            && self
                .predicates
                .iter()
                .any(|term| matches!(super::predicate::self_comparison(term), Some((_, false))));
        let mut relation;
        let null_safe_keys = if empty {
            relation = crate::program::graph::append_values(program, key_row, 0, vec![])?;
            self.keys.iter().map(|key| key.inner.field).collect()
        } else {
            relation = inner_scan(program)?;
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
            filter.null_safe_keys
        };
        relation = mark_matches(program, relation, key_row, &mut fields, mode);
        let conditions = self
            .keys
            .iter()
            .zip(outer_keys)
            .enumerate()
            .map(|(i, (k, outer))| {
                let (key, ty) = if null_safe_keys.contains(&k.inner.field) {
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
                            field: (outer_width + i + usize::from(mode == super::Use::Projection))
                                as u32,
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

pub(super) fn mark_matches(
    program: &mut Program,
    relation: u32,
    key_row: TypeId,
    fields: &mut Vec<(Name, TypeId)>,
    mode: super::Use,
) -> u32 {
    if mode == super::Use::Exists {
        return relation;
    }
    let mut projected: Vec<_> = fields
        .iter()
        .enumerate()
        .map(|(i, (_, ty))| {
            ProjectValue::Column(ProjectInput {
                field: i as u32,
                ty: *ty,
            })
        })
        .collect();
    let (index, marker) = if mode == super::Use::Projection {
        (0, "i".into())
    } else {
        (
            fields.len(),
            (fields.len()..)
                .map(|i| format!("$f{i}"))
                .find(|name| fields.iter().all(|(key, _)| key.name != *name))
                .expect("fresh indicator name"),
        )
    };
    let indicator = filter::conjunction::literal(&mut program.table.type_table, true);
    fields.insert(
        index,
        (
            Name {
                name: marker,
                quoted: true,
            },
            indicator.ty(),
        ),
    );
    projected.insert(index, indicator);
    let marked = projected_row(program, fields);
    append_project_on(program, relation, key_row, marked, &projected)
}
