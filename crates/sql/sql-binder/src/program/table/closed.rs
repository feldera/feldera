//! Bind a column-independent scalar using the same rules as SELECT without FROM.

use super::ProjectionExpression;
use crate::{
    ColumnScope, Expr, Failure,
    program::{
        ConstantFolding, ConstantScope, array, batch_fold_fails, constant_operand,
        graph::ExpressionCheckpoint, source::DeclarationTokens,
    },
};
use feldera_sql_rel_model::program::Program;
use sqlparser_064::ast::visit_expressions;
use std::{cell::Cell, ops::ControlFlow};

/// Keep identifiers in the table scope, including unknown names that need a located diagnostic.
pub(super) fn is_closed(expr: &Expr) -> bool {
    visit_expressions(expr, |part| match part {
        Expr::Identifier(_)
        | Expr::CompoundIdentifier(_)
        | Expr::Subquery(_)
        | Expr::Exists { .. }
        | Expr::In {
            target: sqlparser_064::ast::InTarget::Subquery(_),
            ..
        } => ControlFlow::Break(()),
        _ => ControlFlow::Continue(()),
    })
    .is_continue()
}

pub(super) fn projection(
    program: &mut Program,
    expr: &Expr,
    tokens: &DeclarationTokens<'_>,
    context: array::Context,
) -> Result<ProjectionExpression, Failure> {
    let columns = ColumnScope::constant(tokens.sql);
    let scope = ConstantScope {
        columns: &columns,
        tokens,
        aliases: &Default::default(),
        array_context: context,
    };
    let bind = |program: &mut Program, batch| {
        let checkpoint = ExpressionCheckpoint::new(program);
        let result = constant_operand(program, &scope, expr, batch);
        match result {
            Ok(arg) => Ok((
                checkpoint.close(program, arg.root)?,
                arg.display,
                arg.reduction_changed,
            )),
            Err(error) => {
                checkpoint.restore(program);
                Err(error)
            }
        }
    };
    let optimize = program.context.options.language.optimization_level >= 2;
    let failed = Cell::new(optimize && batch_fold_fails(expr, &columns));
    let (value, display, reduced) = if optimize && !failed.get() {
        let result = bind(program, ConstantFolding::Enabled(&failed));
        if failed.get() {
            bind(program, ConstantFolding::Disabled)?
        } else {
            result?
        }
    } else {
        bind(program, ConstantFolding::Disabled)?
    };
    let before_evaluation = if reduced {
        Some(bind(program, ConstantFolding::Disabled)?.0)
    } else {
        None
    };
    Ok(ProjectionExpression {
        reduced,
        before_evaluation,
        evaluation_failed: failed.get(),
        expression: (value, display.pretty, display.diagnostic),
    })
}
