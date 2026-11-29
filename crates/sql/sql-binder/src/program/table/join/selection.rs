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

pub(super) struct JoinFilter {
    pub(super) side: usize,
    pub(super) predicate: filter::Predicate,
    pub(super) kind: JoinKind,
    above: bool,
    predicate_offset: usize,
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
        let side = Cell::new(None);
        let left_width = inputs[0].columns.len();
        let column = |expr: &Expr| {
            let field = resolve(fields, expr, tokens)?;
            let input = usize::from(field.index >= left_width);
            if side
                .replace(Some(input))
                .is_some_and(|previous| previous != input)
            {
                return Err(unsupported("join filter reads both inputs"));
            }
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
        let side = side.get().unwrap_or(0);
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
        if matches!(clause, Clause::On(_)) {
            match predicate {
                filter::Predicate::Constant { value: false, .. } => {
                    return Err(unsupported(
                        "false join condition requires empty join inputs",
                    ));
                }
                filter::Predicate::Expression { .. }
                    if !(kind == JoinKind::Inner || kind == JoinKind::Left && side == 1) =>
                {
                    return Err(unsupported(
                        "join condition on a preserved input requires residual evaluation",
                    ));
                }
                _ => {}
            }
        }
        let input_offset = if side == 0 { 0 } else { left_width };
        let mut reduced = kind;
        if !above && matches!(predicate, filter::Predicate::Expression { .. }) {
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
            above,
            predicate_offset: if above { input_offset } else { 0 },
        })
    }

    pub(super) fn empty(&self) -> bool {
        matches!(
            self.predicate,
            filter::Predicate::Constant { value: false, .. }
        )
    }

    pub(super) fn filters_input(&self) -> bool {
        !self.above && matches!(self.predicate, filter::Predicate::Expression { .. })
    }

    pub(super) fn attach(&self, program: &mut Program, inputs: &mut [u32; 2]) {
        if !self.above
            && let filter::Predicate::Expression { value, .. } = &self.predicate
        {
            let scan = inputs[self.side];
            let row = program.producers.relations[scan as usize].row;
            inputs[self.side] = append_filter_on(program, scan, row, value);
        }
    }

    pub(super) fn after_join(&self, program: &mut Program, join: u32) -> u32 {
        if self.above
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
