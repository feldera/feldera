//! Calcite folds predicates on exact numeric constants and retains calls on approximate values.
use super::{
    ConstantFolding, ConstantOperand, float_cast, graph,
    literal::Cell,
    source::{DeclarationTokens, SqlDisplay},
    without_parentheses,
};
use crate::{
    Expr, Failure,
    frel::{CALCITE, arithmetic_key},
    unsupported,
};
use feldera_sql_rel_model::{
    expression_objects::{ObjectKind, ObjectPosition},
    literals::LiteralValue,
    operators::{FloatPredicate, OperatorObject},
    program::Program,
    relation_metadata::Coordinates,
    types::TypeKind,
};

use sqlparser_064::ast::UnaryOperator;

pub(super) fn argument(
    program: &mut Program,
    tokens: &DeclarationTokens<'_>,
    expr: &Expr,
    function: sqlparser_064::tokenizer::Span,
    batch: ConstantFolding<'_>,
) -> Result<Option<ConstantOperand>, Failure> {
    if let Expr::UnaryOp {
        op: UnaryOperator::Minus,
        expr: child,
    } = without_parentheses(expr).0
        && let Some(value) = float_cast::bind(program, tokens, child, batch)?
    {
        let position = tokens.first_argument_position(function)?;
        return Ok(Some(negate(program, value, position)));
    }
    arithmetic(program, tokens, expr)
}

fn negate(
    program: &mut Program,
    mut value: ConstantOperand,
    position: Coordinates,
) -> ConstantOperand {
    value.root = graph::append_constant_call(
        program,
        builtin("SqlStdOperatorTable.UNARY_MINUS"),
        vec![value.root],
        value.ty,
        ObjectPosition::user(position),
    );
    value.display.pretty = format!("- {}", value.display.pretty);
    value.display.diagnostic = format!("(- {})", value.display.diagnostic);
    value.folded = false;
    value
}

fn builtin(key: &str) -> OperatorObject {
    OperatorObject::Builtin {
        registry: CALCITE.into(),
        registry_version: "1".into(),
        key: key.into(),
    }
}

/// An explicit minus on approximate zero survives as a separate Rex call.
fn numeric_literal(expr: &Expr) -> Option<(Cell, bool)> {
    if let Ok(cell) = Cell::parse(expr) {
        return Some((cell, false));
    }
    let Expr::UnaryOp {
        op: UnaryOperator::Minus,
        expr: inner,
    } = without_parentheses(expr).0
    else {
        return None;
    };
    let zero = Cell::parse(inner).ok()?;
    matches!(zero.value, LiteralValue::Float64 { bits: 0 }).then_some((zero, true))
}

/// Approximate literal arithmetic remains a Rex call, including division by zero.
pub(super) fn arithmetic(
    program: &mut Program,
    tokens: &DeclarationTokens<'_>,
    expr: &Expr,
) -> Result<Option<ConstantOperand>, Failure> {
    let (expr, enclosing) = without_parentheses(expr);
    let Expr::BinaryOp { left, op, right } = expr else {
        return Ok(None);
    };
    let Some(lhs) = numeric_literal(left) else {
        return Ok(None);
    };
    let Some(rhs) = numeric_literal(right) else {
        return Ok(None);
    };
    let left_float = matches!(lhs.0.kind, TypeKind::Float { .. });
    let right_float = matches!(rhs.0.kind, TypeKind::Float { .. });
    let mixed_division = matches!(op, sqlparser_064::ast::BinaryOperator::Divide)
        && (left_float && matches!(rhs.0.kind, TypeKind::Integer { .. })
            || right_float && matches!(lhs.0.kind, TypeKind::Integer { .. }));
    if !mixed_division && !(left_float && lhs.0.kind == rhs.0.kind) {
        return Ok(None);
    }
    let key = arithmetic_key(&op.to_string(), false)?;
    let mut emit = |(cell, negative_zero): (Cell, bool), expr: &Expr| -> Result<_, Failure> {
        let (root, ty) = cell.emit(program, tokens, expr)?;
        let display = SqlDisplay::literal(&cell.text);
        let mut value = ConstantOperand {
            root,
            ty,
            display,
            folded: true,
            reduction_changed: false,
        };
        if negative_zero {
            let position = tokens.coordinates(tokens.literal_span(expr)?)?;
            value = negate(program, value, position);
        }
        Ok(value)
    };
    let lhs = emit(lhs, left)?;
    let rhs = emit(rhs, right)?;
    let ty = if left_float { lhs.ty } else { rhs.ty };
    let root = graph::append_constant_call(
        program,
        builtin(key),
        vec![lhs.root, rhs.root],
        ty,
        ObjectPosition::user(tokens.infix_literal_position(left, right, enclosing)?),
    );
    let display = SqlDisplay::binary(lhs.display, op, rhs.display)?;
    Ok(Some(ConstantOperand {
        root,
        ty,
        display,
        folded: false,
        reduction_changed: false,
    }))
}

pub(super) fn bind(
    program: &mut Program,
    predicate: FloatPredicate,
    input: ConstantOperand,
    position: Coordinates,
    fold: bool,
) -> Result<ConstantOperand, Failure> {
    let types = &mut program.table.type_table;
    let source = &types.types[input.ty.0 as usize];
    let result = FloatPredicate::result(source)
        .ok_or_else(|| unsupported("expected a numeric floating-point predicate operand"))?;
    let approximate = matches!(source.kind, TypeKind::Float { .. });
    let ty = graph::insert_type(types, result);
    let name = predicate.name();
    let mut display = SqlDisplay::atom(format!("{name}({})", input.display.pretty));
    display.diagnostic = format!("{name}({})", input.display.diagnostic);
    let argument = &mut program.expressions.expressions[input.root.0 as usize];
    if fold
        && !approximate
        && let ObjectKind::Literal { literal } = &mut argument.kind
    {
        // Constant binding allocates a fresh operand. Reuse it so the graph
        // has no unreachable numeric literal after reducing the predicate.
        argument.ty = ty;
        literal.ty = ty;
        literal.value = if matches!(literal.value, LiteralValue::Null {}) {
            LiteralValue::Null {}
        } else {
            LiteralValue::Boolean { value: false }
        };
        return Ok(ConstantOperand {
            root: input.root,
            ty,
            display,
            folded: true,
            reduction_changed: true,
        });
    }
    let root = graph::append_constant_call(
        program,
        builtin(predicate.key()),
        vec![input.root],
        ty,
        ObjectPosition::user(position),
    );
    Ok(ConstantOperand {
        root,
        ty,
        display,
        folded: false,
        reduction_changed: input.reduction_changed,
    })
}
