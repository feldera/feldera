//! A WHERE predicate can move below an inner join when all its columns
//! belong to one input. A left join also permits this on its preserved input.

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

pub(super) struct PushedFilter {
    pub(super) side: usize,
    pub(super) predicate: filter::Predicate,
}

impl PushedFilter {
    pub(super) fn bind(
        program: &mut Program,
        expression: &Expr,
        inputs: [&Input; 2],
        fields: &[Field<'_>],
        kind: JoinKind,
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
            if kind != JoinKind::Inner && !(kind == JoinKind::Left && input == 0) {
                return Err(unsupported("filter on a null-extended join input"));
            }
            let index = if input == 0 {
                field.index
            } else {
                field.index - left_width
            };
            let (pretty, diagnostic) = render_column(field.qualifier, &field.column.name.name);
            Ok((
                ProjectInput {
                    field: index as u32,
                    ty: field.column.ty,
                },
                pretty,
                diagnostic,
            ))
        };
        let predicate =
            filter::bind_columns(&mut program.table.type_table, expression, tokens, column)?;
        let side = side.get().unwrap_or(0);
        Ok(Self { side, predicate })
    }

    pub(super) fn attach(
        &self,
        program: &mut Program,
        inputs: &mut [u32; 2],
    ) -> Result<(), Failure> {
        let scan = inputs[self.side];
        match &self.predicate {
            filter::Predicate::Expression { value, .. } => {
                let row = program.producers.relations[scan as usize].row;
                inputs[self.side] = append_filter_on(program, scan, row, value);
            }
            filter::Predicate::Constant { value: true, .. } => {}
            filter::Predicate::Constant { value: false, .. } => {
                return Err(unsupported("empty join input"));
            }
        }
        Ok(())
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
            |index| (index as usize == offset + column as usize).then_some(value),
        )
    }
}
