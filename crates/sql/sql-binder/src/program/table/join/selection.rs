//! Place single-input predicates before or after a join. ON sees the input
//! column types, while WHERE sees the output after null extension.

use super::{Field, Input, render_column, resolve};
use crate::{
    Expr, Failure,
    program::{
        graph::{ProjectInput, append_filter_on},
        source::DeclarationTokens,
        table::{Projection, constants, filter},
    },
    unsupported,
};
use feldera_sql_rel_model::{program::Program, relation_properties::JoinKind};
use std::cell::Cell;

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
        let mut predicate =
            filter::bind_columns(&mut program.table.type_table, expression, tokens, column)?;
        let both = uses.get() == [true, true];
        if both && matches!(clause, Clause::Where(_)) {
            return Err(unsupported("join WHERE predicate reads both inputs"));
        }
        let side = usize::from(uses.get() == [false, true]);
        let kind = match clause {
            Clause::Where(kind) | Clause::On(kind) => kind,
        };
        let null_extended = kind == JoinKind::Full || kind == JoinKind::Left && side == 1;
        let above = matches!(clause, Clause::Where(_))
            && null_extended
            && matches!(
                crate::program::without_parentheses(expression).0,
                Expr::IsNull(_) | Expr::IsTrue(_)
            );
        let placement = match clause {
            Clause::Where(_) if above => Placement::Output,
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
        if matches!(clause, Clause::On(_))
            && matches!(predicate, filter::Predicate::Constant { value: false, .. })
        {
            return Err(unsupported(
                "false join condition requires empty join inputs",
            ));
        }
        let input_offset = if side == 0 { 0 } else { left_width };
        let mut reduced = kind;
        if placement == Placement::Input
            && matches!(predicate, filter::Predicate::Expression { .. })
        {
            reduced = match (clause, side) {
                (Clause::Where(JoinKind::Left), 1) => JoinKind::Inner,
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

    pub(super) fn combine_bounds(mut self, other: Self) -> Result<Self, Failure> {
        self.predicate = self
            .predicate
            .intersect(other.predicate, filter::range::Context::Join)?;
        if self.empty() {
            return Err(unsupported("empty join range requires an empty input"));
        }
        self.derived_from_bounds = true;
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

    pub(super) fn attach(&self, program: &mut Program, inputs: &mut [u32; 2]) {
        if self.placement == Placement::Input
            && let filter::Predicate::Expression { value, .. } = &self.predicate
        {
            let scan = inputs[self.side];
            let row = program.producers.relations[scan as usize].row;
            inputs[self.side] = append_filter_on(program, scan, row, value);
        }
    }

    pub(super) fn after_join(&self, program: &mut Program, join: u32) -> u32 {
        if self.placement == Placement::Output
            && let filter::Predicate::Expression { value, .. } = &self.predicate
        {
            let row = program.producers.relations[join as usize].row;
            append_filter_on(program, join, row, value)
        } else {
            join
        }
    }

    pub(super) fn substitute(
        &self,
        program: &mut Program,
        projection: &mut [Projection],
        offset: usize,
    ) -> bool {
        // Projection substitution precedes intersection of the ON bounds.
        if self.derived_from_bounds {
            return false;
        }
        let types = &mut program.table.type_table;
        let Some((column, value)) = constants::fixed_column(types, Some(&self.predicate)) else {
            return false;
        };
        constants::substitute(
            types,
            projection.iter_mut().map(|p| &mut p.value),
            |index| {
                (index as usize == offset + (column as usize - self.predicate_offset))
                    .then_some(value)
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

    fn visit(value: &mut ProjectValue, rebase: &impl Fn(&mut ProjectInput)) {
        match value {
            ProjectValue::Column(c) => rebase(c),
            ProjectValue::Call { arguments, .. } => {
                for argument in arguments {
                    match argument {
                        TableOperand::Column(c) => rebase(c),
                        TableOperand::Computed(v) => visit(v, rebase),
                        _ => {}
                    }
                }
            }
            _ => {}
        }
    }

    let filter::Predicate::Expression {
        mut value,
        pretty,
        diagnostic,
    } = predicate
    else {
        return predicate;
    };
    visit(&mut value, &|c| {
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
