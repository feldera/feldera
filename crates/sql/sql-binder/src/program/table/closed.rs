//! Bind a column-independent scalar using the same rules as SELECT without FROM.

use super::ProjectionExpression;
use crate::{
    ColumnScope, Expr, Failure,
    program::{
        ConstantFolding, ConstantScope, array, batch_fold_fails, constant_operand,
        graph::{BindingCheckpoint, ExpressionCheckpoint},
        source::DeclarationTokens,
    },
};
use feldera_sql_rel_model::program::Program;
use sqlparser_064::ast::visit_expressions;
use std::{cell::Cell, ops::ControlFlow};

/// These two identifiers denote SQL scalars even when a table has a column of the same name.
pub(super) fn is_scalar_keyword(expr: &Expr) -> bool {
    matches!(expr, Expr::Identifier(id) if id.quote_style.is_none()
        && (id.value.eq_ignore_ascii_case("UNKNOWN") || id.value.eq_ignore_ascii_case("PI")))
}

/// Keep identifiers in the table scope, including unknown names that need a located diagnostic.
pub(in crate::program) fn is_closed(expr: &Expr) -> bool {
    visit_expressions(expr, |part| match part {
        part if is_scalar_keyword(part) => ControlFlow::Continue(()),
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

/// A column-independent expression can still call a catalog function.
pub(super) fn try_projection(
    program: &mut Program,
    expr: &Expr,
    tokens: &DeclarationTokens,
) -> Result<Option<ProjectionExpression>, Failure> {
    let checkpoint = BindingCheckpoint::new(program);
    match projection(program, expr, tokens, array::Context::Projection) {
        Err(error) if error.category == "outside_scope" => {
            checkpoint.discard(program);
            Ok(None)
        }
        result => result.map(Some),
    }
}

pub(in crate::program) fn projection(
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
        let checkpoint = BindingCheckpoint::new(program);
        let result = bind(program, ConstantFolding::Enabled(&failed));
        if failed.get() {
            checkpoint.discard(program);
            bind(program, ConstantFolding::Disabled)?
        } else {
            result?
        }
    } else {
        bind(program, ConstantFolding::Disabled)?
    };
    let before_evaluation = if reduced {
        // Keep the original expression for a sibling's failed evaluation.
        // The chosen binding has already reported this SQL's diagnostics.
        let warnings = program.diagnostics.before[0].messages.len();
        let original = bind(program, ConstantFolding::Disabled)?.0;
        program.diagnostics.before[0].messages.truncate(warnings);
        Some(original)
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
