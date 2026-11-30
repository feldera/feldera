//! Decorrelate a comparison that cannot substitute inner columns for every
//! outer reference. Evaluate it once per distinct outer key, then group the
//! matching keys before joining them back to the original outer rows.

use super::{projection::OuterProjection, rows::JoinInput};
use crate::{
    Failure,
    frel::CALCITE,
    program::{
        OutputNames,
        graph::{
            ProjectInput, ProjectValue, TableOperand, append_aggregate_on, append_filter_on,
            append_join, append_project_on, insert_type,
        },
        projected_row,
        table::filter::{self, conjunction},
    },
    unsupported,
};
use feldera_sql_rel_model::{
    TypeId, catalog::Name, expression_objects::ObjectPosition, program::Program,
    relation_properties::JoinKind, types::TypeKind,
};
use std::collections::{BTreeMap, BTreeSet};

type Fields = Vec<(Name, TypeId)>;

pub(super) struct Domain {
    keys: Vec<ProjectInput>,
    strict_keys: BTreeSet<u32>,
    join_terms: Vec<ProjectValue>,
    inner_filters: Vec<ProjectValue>,
}

impl Domain {
    pub(super) fn bind(terms: &[&ProjectValue], inner_width: u32) -> Result<Self, Failure> {
        let mut keys = BTreeMap::new();
        let mut strict_keys = BTreeSet::new();
        let mut join_terms = Vec::new();
        let mut inner_filters = Vec::new();
        for &term in terms {
            let mut term = term.clone();
            let mut outer = false;
            let mut inner = false;
            term.visit_columns(&mut |c| {
                if c.field >= inner_width {
                    outer = true;
                    let field = c.field - inner_width;
                    keys.insert(field, ProjectInput { field, ty: c.ty });
                } else {
                    inner = true;
                }
            });
            if !outer {
                inner_filters.push(term);
                continue;
            }
            if !inner {
                return Err(unsupported(
                    "outer-only EXISTS predicate requires a projected domain expression",
                ));
            }
            if let ProjectValue::Call { key, arguments, .. } = &term
                && matches!(
                    *key,
                    "SqlStdOperatorTable.EQUALS"
                        | "SqlStdOperatorTable.NOT_EQUALS"
                        | "SqlStdOperatorTable.LESS_THAN"
                        | "SqlStdOperatorTable.LESS_THAN_OR_EQUAL"
                        | "SqlStdOperatorTable.GREATER_THAN"
                        | "SqlStdOperatorTable.GREATER_THAN_OR_EQUAL"
                )
            {
                for argument in arguments {
                    if let TableOperand::Column(c) = argument
                        && c.field >= inner_width
                    {
                        strict_keys.insert(c.field - inner_width);
                    }
                }
            }
            join_terms.push(term);
        }
        if keys.is_empty() {
            return Err(unsupported(
                "expected a correlated column in the EXISTS domain",
            ));
        }
        let keys: Vec<_> = keys.into_values().collect();
        for term in &mut join_terms {
            term.visit_columns(&mut |c| {
                if c.field >= inner_width {
                    let index = keys
                        .binary_search_by_key(&(c.field - inner_width), |key| key.field)
                        .expect("collected domain key");
                    c.field = inner_width + index as u32;
                }
            });
        }
        Ok(Self {
            keys,
            strict_keys,
            join_terms,
            inner_filters,
        })
    }

    pub(super) fn keys(&self) -> Vec<ProjectInput> {
        self.keys.clone()
    }

    /// Project distinct correlation keys from the outer input, sharing the
    /// SELECT's projection when both consume exactly the same columns.
    fn distinct_outer_keys(
        &self,
        program: &mut Program,
        source: u32,
        outer: &OuterProjection,
        output_keys: &[ProjectInput],
    ) -> Result<(u32, Fields), Failure> {
        let outer_fields = fields(program, source)?;
        let key_fields: Fields = self
            .keys
            .iter()
            .map(|c| outer_fields[c.field as usize].clone())
            .collect();
        let key_row = projected_row(program, &key_fields);
        // The domain and the outer SELECT can have the same key projection.
        // Keep the shared producer when the SELECT adds no other columns.
        let key_projection = if outer.fields.len() == output_keys.len()
            && output_keys
                .iter()
                .enumerate()
                .all(|(i, c)| c.field as usize == i)
        {
            outer.relation
        } else if self.keys.len() == outer_fields.len() {
            source
        } else {
            let refs: Vec<_> = self
                .keys
                .iter()
                .copied()
                .map(ProjectValue::Column)
                .collect();
            let row = program.producers.relations[source as usize].row;
            append_project_on(program, source, row, key_row, &refs)
        };
        let ordinals: Vec<_> = (0..self.keys.len() as u32).collect();
        let domain =
            append_aggregate_on(program, key_projection, key_row, key_row, ordinals, vec![]);
        Ok((domain, key_fields))
    }

    fn filtered_inner(
        &self,
        program: &mut Program,
        mut inner: u32,
        negated: bool,
    ) -> Result<u32, Failure> {
        if !self.inner_filters.is_empty() {
            let row = program.producers.relations[inner as usize].row;
            // Pulling inner conjuncts below the domain join invokes RexSimplify
            // even at optimization level zero.
            let mut terms = super::predicate::simplify_bounds(
                &mut program.table.type_table,
                &self.inner_filters,
                negated,
            )?;
            if program.context.options.language.optimization_level >= 2 && !negated {
                for term in &mut terms {
                    if let ProjectValue::Call {
                        key: "SqlStdOperatorTable.IS_NOT_NULL",
                        position,
                        ..
                    } = term
                    {
                        *position = ObjectPosition::Absent {};
                    }
                }
            }
            let filter = conjunction::compose(&mut program.table.type_table, terms);
            inner = append_filter_on(program, inner, row, &filter);
        }
        Ok(inner)
    }

    pub(super) fn append(
        &self,
        program: &mut Program,
        source: u32,
        inner: u32,
        outer: &OuterProjection,
        output_keys: &[ProjectInput],
        mode: super::Use,
    ) -> Result<JoinInput, Failure> {
        let (domain, key_fields) = self.distinct_outer_keys(program, source, outer, output_keys)?;
        let filter_after_join = matches!(mode, super::Use::Projection)
            && program.context.options.language.optimization_level < 2
            && self.strict_keys.len() < self.keys.len();
        let (inner, terms) = if filter_after_join {
            (
                inner,
                self.join_terms
                    .iter()
                    .chain(&self.inner_filters)
                    .cloned()
                    .collect(),
            )
        } else {
            (
                self.filtered_inner(program, inner, matches!(mode, super::Use::NotExists))?,
                self.join_terms.clone(),
            )
        };
        let inner_fields = fields(program, inner)?;
        let condition = conjunction::compose(&mut program.table.type_table, terms);
        let matches = swap_filtered_join(program, inner, domain, condition, filter_after_join)?;
        let matched_row = program.producers.relations[matches as usize].row;
        let mut names = OutputNames::default();
        for (name, _) in &inner_fields {
            names.record(&name.name);
        }
        let mut matched_fields = key_fields;
        for (name, _) in &mut matched_fields {
            if let Some(unique) = names.disambiguate(&name.name) {
                name.name = unique;
            }
        }
        let matched_keys = projected_row(program, &matched_fields);
        let refs: Vec<_> = self
            .keys
            .iter()
            .enumerate()
            .map(|(i, c)| column(inner_fields.len() + i, c.ty))
            .collect();
        let matching = append_project_on(program, matches, matched_row, matched_keys, &refs);
        let mut relation = append_aggregate_on(
            program,
            matching,
            matched_keys,
            matched_keys,
            (0..self.keys.len() as u32).collect(),
            vec![],
        );
        relation = super::correlation::mark_matches(
            program,
            relation,
            matched_keys,
            &mut matched_fields,
            mode,
        );
        let terms = output_keys
            .iter()
            .enumerate()
            .map(|(i, &outer_key)| {
                let nullable = program.table.type_table.types[outer_key.ty.0 as usize].nullable;
                let null_safe = nullable && !self.strict_keys.contains(&self.keys[i].field);
                ProjectValue::Call {
                    registry: CALCITE,
                    key: if null_safe {
                        "SqlStdOperatorTable.IS_NOT_DISTINCT_FROM"
                    } else {
                        "SqlStdOperatorTable.EQUALS"
                    },
                    arguments: vec![
                        TableOperand::Column(outer_key),
                        column(
                            outer.fields.len()
                                + i
                                + usize::from(matches!(mode, super::Use::Projection)),
                            outer_key.ty,
                        )
                        .into(),
                    ],
                    ty: insert_type(
                        &mut program.table.type_table,
                        filter::boolean(nullable && !null_safe),
                    ),
                    position: ObjectPosition::Absent {},
                }
            })
            .collect();
        let condition = conjunction::compose(&mut program.table.type_table, terms);
        Ok(JoinInput {
            relation,
            fields: matched_fields,
            condition,
        })
    }
}

fn column(index: usize, ty: TypeId) -> ProjectValue {
    ProjectValue::Column(ProjectInput {
        field: index as u32,
        ty,
    })
}

fn fields(program: &Program, relation: u32) -> Result<Fields, Failure> {
    let row = program.producers.relations[relation as usize].row;
    let TypeKind::Row { fields, .. } = &program.table.type_table.types[row.0 as usize].kind else {
        return Err(unsupported("domain input requires a row type"));
    };
    Ok(fields
        .iter()
        .map(|f| {
            (
                Name {
                    name: f.name.name.clone(),
                    quoted: f.name.quoted,
                },
                f.ty,
            )
        })
        .collect())
}

/// Put the domain on the left of an inner join, then restore SQL column
/// order. The projection retains the disambiguated names of the physical join.
pub(super) fn swapped_join(
    program: &mut Program,
    left: u32,
    right: u32,
    condition: ProjectValue,
) -> Result<u32, Failure> {
    swap_filtered_join(program, left, right, condition, false)
}

fn swap_filtered_join(
    program: &mut Program,
    left: u32,
    right: u32,
    mut condition: ProjectValue,
    filter_after_join: bool,
) -> Result<u32, Failure> {
    let left_fields = fields(program, left)?;
    let mut physical = fields(program, right)?;
    let right_width = physical.len();
    let left_width = left_fields.len();
    physical.extend(left_fields);
    condition.visit_columns(&mut |c| {
        c.field = if c.field < left_width as u32 {
            c.field + right_width as u32
        } else {
            c.field - left_width as u32
        };
    });
    let row = projected_row(program, &physical);
    let join = if filter_after_join {
        let cross = conjunction::literal(&mut program.table.type_table, true);
        let join = append_join(program, [right, left], row, JoinKind::Inner, &cross)?;
        append_filter_on(program, join, row, &condition)
    } else {
        append_join(program, [right, left], row, JoinKind::Inner, &condition)?
    };
    let physical = fields(program, join)?;
    let order = (right_width..physical.len()).chain(0..right_width);
    let reordered = order
        .clone()
        .map(|i| physical[i].clone())
        .collect::<Fields>();
    let output = projected_row(program, &reordered);
    let refs: Vec<_> = order.map(|i| column(i, physical[i].1)).collect();
    Ok(append_project_on(program, join, row, output, &refs))
}
