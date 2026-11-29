//! Bind searched CASE in a projection without an input row.
use super::{
    Expr, Failure, Program, ProjectionExpression, bind_with, filter::comparison, graph,
    without_parentheses,
};
use crate::program::{
    ConstantFolding, ConstantOperand, ConstantScope, batch_fold_fails, constant_operand,
    graph::ExpressionCheckpoint, source::SqlDisplay,
};
use sqlparser_064::ast::Spanned;
use std::cell::Cell;

pub(in crate::program) fn bind(
    program: &mut Program,
    scope: &ConstantScope<'_>,
    expr: &Expr,
    batch: ConstantFolding<'_>,
) -> Result<Option<ConstantOperand>, Failure> {
    let (inner, enclosing) = without_parentheses(expr);
    let Expr::Case {
        operand: None,
        conditions,
        else_result,
        ..
    } = inner
    else {
        return Ok(None);
    };
    let tokens = scope.tokens;
    let position = tokens.coordinates(tokens.parenthesized_span(inner.span(), enclosing)?)?;
    let fold = matches!(batch, ConstantFolding::Enabled(_));
    let bound = bind_with(
        program,
        tokens,
        conditions,
        else_result.as_deref(),
        position,
        fold,
        |program, expr, context| bind_arm(program, scope, expr, context, fold),
    )?;
    if bound.evaluation_failed
        && let ConstantFolding::Enabled(failed) = batch
    {
        failed.set(true);
    }
    let (value, pretty, diagnostic) = bound.expression;
    let ty = value.ty();
    let root = graph::compose_expression(program, &value, &[]);
    Ok(Some(ConstantOperand {
        root,
        ty,
        folded: program.expressions.literal(root).is_some(),
        reduction_changed: bound.reduced,
        display: SqlDisplay::scalar(pretty, diagnostic),
    }))
}

fn bind_arm(
    program: &mut Program,
    scope: &ConstantScope<'_>,
    expr: &Expr,
    context: comparison::Context,
    fold: bool,
) -> Result<ProjectionExpression, Failure> {
    // Validate every arm. Only reachable arms can abort the projection's
    // batch of constant reductions.
    let failed = Cell::new(fold && batch_fold_fails(expr, scope.columns));
    let local_batch = if fold && !failed.get() {
        ConstantFolding::Enabled(&failed)
    } else {
        ConstantFolding::Disabled
    };
    let checkpoint = ExpressionCheckpoint::new(program);
    let optimize = program.context.options.language.optimization_level >= 2;
    let (inner, enclosing) = without_parentheses(expr);
    // RexSimplify decides literal WHEN comparisons even if the
    // projection's executor has deferred other constants.
    let comparison = if optimize && context == comparison::Context::Match {
        comparison::constant(program, inner, scope.tokens, enclosing, true)?
    } else {
        None
    };
    let arg = match comparison {
        Some(arg) => arg,
        None => constant_operand(program, scope, expr, local_batch)?,
    };
    let value = checkpoint.close(program, arg.root)?;
    Ok(ProjectionExpression {
        expression: (value, arg.display.pretty, arg.display.diagnostic),
        reduced: arg.reduction_changed,
        before_evaluation: None,
        evaluation_failed: failed.get(),
    })
}
