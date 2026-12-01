//! Place single-input predicates before or after a join. ON sees the input
//! column types, while WHERE sees the output after null extension.

use super::{Field, Input, QueryText, render_column, resolve};
use crate::{
    Expr, Failure,
    program::{
        graph::{ProjectInput, ProjectValue, TableOperand, append_filter_on},
        source::DeclarationTokens,
        table::{Projection, QueryContext, constants, filter},
    },
    unsupported,
};
use feldera_sql_rel_model::{program::Program, relation_properties::JoinKind};
use sqlparser_064::ast::BinaryOperator;
use std::cell::Cell;

pub(super) struct Selection {
    pub(super) filters: Vec<JoinFilter>,
    pub(super) sql: Option<QueryText>,
    pub(super) kind: JoinKind,
}

impl Selection {
    pub(super) fn bind(
        program: &mut Program,
        expr: Option<&Expr>,
        inputs: [&Input; 2],
        fields: &[Field<'_>],
        kind: JoinKind,
        tokens: &DeclarationTokens<'_>,
    ) -> Result<Self, Failure> {
        let mut filters = Vec::<JoinFilter>::new();
        let mut reduced = kind;
        let push_down = program.context.options.language.optimization_level >= 2;
        let mut bind = |expr: &Expr| {
            let filter =
                JoinFilter::bind(program, expr, inputs, fields, Clause::Where(kind), tokens)?;
            // A predicate can become TRUE on the original input only after
            // its null-padded rows have been rejected by an inner join.
            reduced = filter.kind;
            if filter.in_join_condition() {
                return Err(unsupported("combining ON with a two-input WHERE condition"));
            }
            let (pretty, diagnostic) = filter.predicate.render();
            let text = QueryText {
                pretty: pretty.into(),
                diagnostic: diagnostic.into(),
            };
            if push_down
                && matches!(
                    filter.predicate,
                    filter::Predicate::Constant { value: true, .. }
                )
            {
                return Ok(text);
            }
            if filter.filters_input()
                && let Some(i) = filters
                    .iter()
                    .position(|f| f.filters_input() && f.side == filter.side)
            {
                let prior = filters.remove(i);
                filters.insert(
                    i,
                    prior.combine_bounds(filter, filter::range::Context::Filter)?,
                );
            } else {
                filters.push(filter);
            }
            Ok(text)
        };
        // Each one-sided conjunct can run on its own input of an inner join.
        // Bind outer-join WHERE as a whole before deciding its reduced kind.
        let sql = match expr {
            Some(expr) if push_down && kind == JoinKind::Inner => Some(filter::render_terms(
                expr,
                &BinaryOperator::And,
                0,
                &mut bind,
            )?),
            Some(expr) => Some(bind(expr)?),
            None => None,
        };
        Ok(Self {
            filters,
            sql,
            kind: reduced,
        })
    }
}

/// A conjunct testing a direct column for NULL can select a padded outer row.
/// A test inside OR does not require the column to be NULL.
fn has_null_conjunct(value: &ProjectValue, matches: &impl Fn(ProjectInput) -> bool) -> bool {
    match value {
        ProjectValue::Call {
            key: "SqlStdOperatorTable.IS_NULL",
            arguments,
            ..
        } => {
            matches!(arguments.as_slice(), [TableOperand::Column(c)] if matches(*c))
        }
        ProjectValue::Call {
            key: "SqlStdOperatorTable.AND",
            arguments,
            ..
        } => arguments.iter().any(
            |arg| matches!(arg, TableOperand::Computed(value) if has_null_conjunct(value, matches)),
        ),
        _ => false,
    }
}

#[derive(Clone, Copy)]
pub(super) enum Clause {
    On(JoinKind),
    Where(JoinKind),
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Placement {
    Input,
    Condition,
    Output,
}

pub(super) struct JoinFilter {
    pub(super) side: usize,
    pub(super) predicate: filter::Predicate,
    pub(super) kind: JoinKind,
    placement: Placement,
    predicate_offset: usize,
    derived_from_bounds: bool,
}

impl JoinFilter {
    pub(super) fn bind(
        program: &mut Program,
        expression: &Expr,
        inputs: [&Input; 2],
        fields: &[Field<'_>],
        clause: Clause,
        tokens: &DeclarationTokens<'_>,
    ) -> Result<Self, Failure> {
        // Bind the names in the complete join scope before numbering columns
        // relative to the input that will execute the filter.
        let uses = Cell::new([false; 2]);
        let left_width = inputs[0].columns.len();
        let column = |expr: &Expr| {
            let field = resolve(fields, expr, tokens)?;
            let input = usize::from(field.index >= left_width);
            let mut used = uses.get();
            used[input] = true;
            uses.set(used);
            let (pretty, diagnostic) = render_column(field.qualifier, &field.column.name.name);
            Ok((
                ProjectInput {
                    field: field.index as u32,
                    ty: match clause {
                        Clause::Where(_) => field.output,
                        Clause::On(_) => field.column.ty,
                    },
                },
                pretty,
                diagnostic,
            ))
        };
        // Bind against the validated output. Pushing the predicate changes
        // field reference types but preserves the result types of its calls.
        let checkpoint = crate::program::graph::BindingCheckpoint::new(program);
        let predicate = filter::bind_columns(
            program,
            expression,
            filter::QuerySpelling::Validated,
            tokens,
            column,
        );
        let used_general_binder = matches!(&predicate, Err(e) if e.category == "outside_scope");
        let mut predicate = match predicate {
            Err(e) if e.category == "outside_scope" => {
                checkpoint.discard(program);
                let original: Vec<_> = fields
                    .iter()
                    .map(|field| Field {
                        output: match clause {
                            Clause::On(_) => field.column.ty,
                            Clause::Where(_) => field.output,
                        },
                        ..*field
                    })
                    .collect();
                let refs = super::super::ColumnReferences::from_scope(
                    super::super::scope::Scope::Join(&original, tokens),
                );
                let mut predicate = filter::bind_in_scope(program, expression, refs, tokens)?;
                let mut read = [false; 2];
                if let filter::Predicate::Expression { value, .. } = &mut predicate {
                    value.visit_columns(&mut |col| {
                        read[usize::from(col.field as usize >= left_width)] = true
                    });
                }
                uses.set(read);
                predicate
            }
            result => result?,
        };
        let both = uses.get() == [true, true];
        let push_down = program.context.options.language.optimization_level >= 2;
        if push_down
            && matches!(clause, Clause::On(_))
            && let filter::Predicate::Expression { value, .. } = &mut predicate
            && let crate::program::graph::ProjectValue::Call {
                key: "SqlStdOperatorTable.IS_TRUE",
                arguments,
                ..
            } = value
            && let [crate::program::graph::TableOperand::Column(c)] = arguments.as_slice()
        {
            *value = crate::program::graph::ProjectValue::Column(*c);
        }
        let side = usize::from(uses.get() == [false, true]);
        let kind = match clause {
            Clause::Where(kind) | Clause::On(kind) => kind,
        };
        let null_extended = kind == JoinKind::Full
            || kind == JoinKind::Left && side == 1
            || kind == JoinKind::Right && side == 0;
        let keep_null_padding = used_general_binder
            || matches!(&predicate, filter::Predicate::Expression { value, .. }
                if has_null_conjunct(value, &|_| true))
            || matches!(
                crate::program::without_parentheses(expression).0,
                Expr::IsNull(_) | Expr::IsTrue(_)
            );
        let above = matches!(clause, Clause::Where(_))
            && ((both && kind != JoinKind::Inner) || (null_extended && keep_null_padding));
        let placement = match clause {
            Clause::On(_) if !push_down => Placement::Condition,
            Clause::Where(_) if !push_down => Placement::Output,
            Clause::Where(_) if above => Placement::Output,
            Clause::Where(JoinKind::Inner) if both => Placement::Condition,
            Clause::On(_)
                if both
                    || !(kind == JoinKind::Inner
                        || kind == JoinKind::Left && side == 1
                        || kind == JoinKind::Right && side == 0) =>
            {
                Placement::Condition
            }
            _ => Placement::Input,
        };
        let input_offset = if side == 0 { 0 } else { left_width };
        let mut reduced = kind;
        if placement == Placement::Input
            && matches!(predicate, filter::Predicate::Expression { .. })
        {
            reduced = match (clause, side) {
                (Clause::Where(JoinKind::Left), 1) | (Clause::Where(JoinKind::Right), 0) => {
                    JoinKind::Inner
                }
                (Clause::Where(JoinKind::Full), 0) => JoinKind::Left,
                (Clause::Where(JoinKind::Full), 1) => JoinKind::Right,
                _ => kind,
            };
            predicate = at_input(program, predicate, &inputs[side].columns, input_offset);
        }
        Ok(Self {
            side,
            predicate,
            kind: reduced,
            placement,
            predicate_offset: if above { input_offset } else { 0 },
            derived_from_bounds: false,
        })
    }

    pub(super) fn in_join_condition(&self) -> bool {
        self.placement == Placement::Condition
    }

    pub(super) fn requires_missing_right_row(
        &self,
        program: &Program,
        left_width: usize,
        right: &Input,
    ) -> bool {
        let filter::Predicate::Expression { value, .. } = &self.predicate else {
            return false;
        };
        self.placement == Placement::Output
            && has_null_conjunct(value, &|column| {
                let Some(index) = (column.field as usize).checked_sub(left_width) else {
                    return false;
                };
                let ty = right.columns[index].ty;
                !program.table.type_table.types[ty.0 as usize].nullable
            })
    }

    pub(super) fn combine_bounds(
        mut self,
        other: Self,
        context: filter::range::Context,
    ) -> Result<Self, Failure> {
        self.predicate = self.predicate.intersect(other.predicate, context)?;
        if context == filter::range::Context::Join && self.empty() {
            return Err(unsupported("empty join range requires an empty input"));
        }
        self.derived_from_bounds = context == filter::range::Context::Join;
        Ok(self)
    }

    pub(super) fn empty(&self) -> bool {
        matches!(
            self.predicate,
            filter::Predicate::Constant { value: false, .. }
        )
    }

    pub(super) fn filters_input(&self) -> bool {
        self.placement == Placement::Input
            && matches!(self.predicate, filter::Predicate::Expression { .. })
    }

    pub(super) fn attach(
        &self,
        program: &mut Program,
        inputs: &mut [u32; 2],
        context: &mut QueryContext,
    ) {
        inputs[self.side] = self.attach_to_input(program, inputs[self.side], context);
    }

    pub(super) fn attach_to_input(
        &self,
        program: &mut Program,
        input: u32,
        context: &mut QueryContext,
    ) -> u32 {
        if self.placement == Placement::Input
            && let filter::Predicate::Expression { value, .. } = &self.predicate
        {
            if let Some(project) =
                crate::program::graph::filter_window_columns(program, input, value)
            {
                context.discarded_inputs.insert(input);
                return project;
            }
            let row = program.producers.relations[input as usize].row;
            append_filter_on(program, input, row, value)
        } else {
            input
        }
    }

    pub(super) fn after_join(
        &self,
        program: &mut Program,
        join: u32,
        inserted: Option<usize>,
    ) -> u32 {
        if self.placement == Placement::Output
            && let filter::Predicate::Expression { value, .. } = &self.predicate
        {
            let row = program.producers.relations[join as usize].row;
            if let Some(index) = inserted {
                let mut rebased = value.clone();
                rebased.visit_columns(&mut |c| c.field += u32::from(c.field as usize >= index));
                append_filter_on(program, join, row, &rebased)
            } else {
                append_filter_on(program, join, row, value)
            }
        } else {
            join
        }
    }

    pub(super) fn substitute(
        &self,
        program: &mut Program,
        projection: &mut [Projection],
        offset: usize,
    ) -> Vec<usize> {
        // Projection substitution precedes intersection of the ON bounds.
        if self.derived_from_bounds {
            return Vec::new();
        }
        let types = &mut program.table.type_table;
        let Some((column, value)) = constants::fixed_column(types, Some(&self.predicate)) else {
            return Vec::new();
        };
        constants::substitute(
            types,
            projection.iter_mut().map(|p| &mut p.value),
            |index| {
                (index as usize == offset + (column as usize - self.predicate_offset))
                    .then(|| value.clone())
            },
        )
    }
}

fn at_input(
    program: &Program,
    predicate: filter::Predicate,
    columns: &[super::TableColumn],
    offset: usize,
) -> filter::Predicate {
    use crate::program::graph::{ProjectValue, TableOperand};

    let filter::Predicate::Expression {
        mut value,
        pretty,
        diagnostic,
    } = predicate
    else {
        return predicate;
    };
    value.visit_columns(&mut |c| {
        c.field -= offset as u32;
        c.ty = columns[c.field as usize].ty;
    });
    if let ProjectValue::Call {
        key: "SqlStdOperatorTable.IS_NOT_NULL",
        arguments,
        ..
    } = &value
        && let [TableOperand::Column(c)] = arguments.as_slice()
        && !program.table.type_table.types[c.ty.0 as usize].nullable
    {
        filter::Predicate::Constant {
            value: true,
            pretty,
            diagnostic,
        }
    } else {
        filter::Predicate::Expression {
            value,
            pretty,
            diagnostic,
        }
    }
}
