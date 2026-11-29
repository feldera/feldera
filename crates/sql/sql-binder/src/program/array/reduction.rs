//! Bind ELEMENT, ARRAY_MIN and ARRAY_MAX over constant array expressions.
use crate::{
    Expr, Failure,
    program::{
        ConstantFolding, ConstantOperand, graph,
        graph::{ProjectInput, ProjectValue, TableOperand},
        source::{DeclarationTokens, SqlDisplay},
        table::ProjectionExpression,
        without_parentheses,
    },
    unsupported,
};
use feldera_sql_rel_model::{
    TypeId, TypeTable,
    expression_objects::{ExpressionObjects, ObjectPosition},
    expressions::ExprId,
    literals::LiteralValue,
    operators::{ArrayReduction, ArrayTransform, OperatorObject},
    program::Program,
    relation_metadata::Coordinates,
    type_name::{Spelling, format_type},
    types::{SqlType, TypeKind},
};
use std::{cell::Cell, cmp::Ordering};

fn display(op: ArrayReduction, pretty: &str, diagnostic: &str) -> SqlDisplay {
    let name = op.name();
    let mut display = SqlDisplay::atom(format!("{name}({pretty})"));
    let call = format!("{name}({diagnostic})");
    display.diagnostic = if op == ArrayReduction::Element {
        call
    } else {
        format!("({call})")
    };
    display
}

/// Calcite can materialize a typed floating-point NULL even when it retains
/// the call on a non-null array of floating-point literals.
pub(in crate::program) fn can_fold_null(kind: &TypeKind) -> bool {
    super::can_fold_elements(kind) || matches!(kind, TypeKind::Float { .. })
}

fn empty_array(graph: &ExpressionObjects, op: &OperatorObject, args: &[ExprId]) -> bool {
    let [child] = args else {
        return false;
    };
    let Some((child_op, elements)) = graph.scalar_call(*child) else {
        return false;
    };
    if matches!(op, OperatorObject::Builtin {key, ..} if key == "SqlStdOperatorTable.CAST") {
        return child_op == &OperatorObject::empty_array() && elements.is_empty();
    }
    ArrayTransform::from_operator(op) == Some(ArrayTransform::Compact)
        && child_op == &OperatorObject::array_constructor()
        && elements.iter().all(|id| {
            graph
                .literal(*id)
                .is_some_and(|lit| matches!(lit.value, LiteralValue::Null {}))
        })
}

fn evaluate(
    graph: &ExpressionObjects,
    op: ArrayReduction,
    array: ExprId,
    element: &TypeKind,
    failed: &Cell<bool>,
) -> Result<Option<LiteralValue>, Failure> {
    if let Some(literal) = graph.literal(array) {
        let null = matches!(literal.value, LiteralValue::Null {}) && can_fold_null(element);
        return Ok(null.then_some(LiteralValue::Null {}));
    }
    let Some((function, args)) = graph.scalar_call(array) else {
        return Ok(None);
    };
    if empty_array(graph, function, args) {
        if can_fold_null(element) {
            return Ok(Some(LiteralValue::Null {}));
        }
        // Materializing the empty array cast fails before its consumer runs.
        failed.set(true);
        return Ok(None);
    }
    if function != &OperatorObject::array_constructor() || !super::can_fold_elements(element) {
        return Ok(None);
    }
    evaluate_elements(
        op,
        args.iter()
            .map(|id| graph.literal(*id).map(|lit| &lit.value)),
        failed,
    )
}

fn evaluate_elements<'a>(
    op: ArrayReduction,
    mut elements: impl ExactSizeIterator<Item = Option<&'a LiteralValue>>,
    failed: &Cell<bool>,
) -> Result<Option<LiteralValue>, Failure> {
    if op == ArrayReduction::Element && elements.len() > 1 {
        if elements.all(|value| value.is_some()) {
            failed.set(true);
        }
        return Ok(None);
    }
    let mut selected: Option<&LiteralValue> = None;
    for literal in elements {
        let Some(literal) = literal else {
            return Ok(None);
        };
        if matches!(literal, LiteralValue::Null {}) {
            continue;
        }
        if let Some(previous) = selected {
            let ordering = super::compare_elements(literal, previous)
                .ok_or_else(|| unsupported("array element ordering requires runtime evaluation"))?;
            if (op == ArrayReduction::Minimum && ordering != Ordering::Less)
                || (op == ArrayReduction::Maximum && ordering != Ordering::Greater)
            {
                continue;
            }
        }
        selected = Some(literal);
    }
    Ok(Some(selected.cloned().unwrap_or(LiteralValue::Null {})))
}

pub(in crate::program) fn argument<'a>(
    op: ArrayReduction,
    args: &[&'a Expr],
    tokens: &DeclarationTokens,
    position: &Coordinates,
) -> Result<&'a Expr, Failure> {
    match args {
        [arg] => Ok(arg),
        _ => Err(tokens.compilation_error(
            position.clone(),
            format!(
                "Invalid number of arguments to function '{}'. Was expecting 1 arguments",
                op.name()
            ),
        )),
    }
}

pub(in crate::program) fn result_type(
    op: ArrayReduction,
    types: &TypeTable,
    input: TypeId,
    tokens: &DeclarationTokens,
    position: &Coordinates,
) -> Result<SqlType, Failure> {
    if let Some(result) = op.result(types, input) {
        return Ok(result);
    }
    if matches!(
        types.types[input.0 as usize].kind,
        TypeKind::Array { .. } | TypeKind::Multiset { .. }
    ) {
        return Err(unsupported("structured array or multiset element"));
    }
    let ty = format_type(types, input, Spelling::Compact).map_err(unsupported)?;
    let name = op.name();
    let signatures = if op == ArrayReduction::Element {
        "'ELEMENT(<MULTISET>)'\n'ELEMENT(<ARRAY>)'".into()
    } else {
        format!("'{name}(<ARRAY>)'")
    };
    Err(tokens.compilation_error(position.clone(), format!("Cannot apply '{name}' to arguments of type '{name}(<{ty}>)'. Supported form(s): {signatures}")))
}

pub(in crate::program) fn bind(
    program: &mut Program,
    op: ArrayReduction,
    args: &[&Expr],
    position: Coordinates,
    tokens: &DeclarationTokens,
    batch: ConstantFolding<'_>,
    operand: impl FnOnce(&mut Program, &Expr) -> Result<ConstantOperand, Failure>,
) -> Result<ConstantOperand, Failure> {
    let array = argument(op, args, tokens, &position)?;
    let checkpoint = graph::ExpressionCheckpoint::new(program);
    let array = operand(program, array)?;
    let types = &mut program.table.type_table;
    let result = result_type(op, types, array.ty, tokens, &position)?;
    let value = if let ConstantFolding::Enabled(failed) = batch {
        evaluate(&program.expressions, op, array.root, &result.kind, failed)?
    } else {
        None
    };
    let changed = value.is_some() || array.reduction_changed;
    let (root, ty, folded) = super::finish_read(
        program,
        checkpoint,
        result,
        value,
        op.key(),
        vec![array.root],
        position,
    );
    Ok(ConstantOperand {
        root,
        ty,
        folded,
        reduction_changed: changed,
        display: display(op, &array.display.pretty, &array.display.diagnostic),
    })
}

/// A table projection can still contain a constant array. Keep the executable
/// call when another element of the same projection cancels constant folding.
pub(in crate::program) fn over_table(
    program: &mut Program,
    op: ArrayReduction,
    args: &[&Expr],
    tokens: &DeclarationTokens,
    range: Coordinates,
    column: impl Fn(&Expr) -> Result<(ProjectInput, String, String), Failure>,
) -> Result<ProjectionExpression, Failure> {
    let arg = argument(op, args, tokens, &range)?;
    let (expr, enclosing) = without_parentheses(arg);
    let types = &mut program.table.type_table;
    let failed = Cell::new(false);
    let mut folded = None;
    let (input, pretty, diagnostic) = if let Expr::Array(array) = expr {
        let array = super::LiteralArray::parse(array)?;
        let (ty, elements) = array.typed_elements(types)?;
        if program.context.options.language.optimization_level >= 2
            && super::can_fold_elements(&array.element.kind)
        {
            folded = evaluate_elements(op, elements.iter().map(|(_, value)| Some(value)), &failed)?;
        }
        let pos = ObjectPosition::user(tokens.scalar_array_position(expr, enclosing)?);
        (
            super::LiteralArray::project_elements(ty, elements, pos).into(),
            array.render(true, true)?,
            array.render(false, true)?,
        )
    } else {
        let (field, pretty, diagnostic) = column(arg)?;
        (TableOperand::Column(field), pretty, diagnostic)
    };
    let result = result_type(op, types, input.ty(), tokens, &range)?;
    let ty = graph::insert_type(types, result.clone());
    let position = ObjectPosition::user(range);
    let mut call = ProjectValue::Call {
        registry: crate::frel::CALCITE,
        key: op.key(),
        arguments: vec![input],
        ty,
        position: position.clone(),
    };
    if matches!(result.kind, TypeKind::Decimal { .. }) {
        call = call.annotate_decimal(position);
    }
    let value = folded.map(|value| {
        if matches!(value, LiteralValue::Null {}) {
            return ProjectValue::Null(ty);
        }
        let required = graph::insert_type(
            types,
            SqlType {
                nullable: false,
                ..result
            },
        );
        ProjectValue::Call {
            registry: crate::frel::CALCITE,
            key: "SqlStdOperatorTable.CAST",
            arguments: vec![
                ProjectValue::Literal {
                    ty: required,
                    value,
                }
                .into(),
            ],
            ty,
            position: ObjectPosition::Absent {},
        }
    });
    let display = display(op, &pretty, &diagnostic);
    let before_evaluation = value.map(|v| std::mem::replace(&mut call, v));
    Ok(ProjectionExpression {
        reduced: before_evaluation.is_some(),
        before_evaluation,
        evaluation_failed: failed.get(),
        expression: (call, display.pretty, display.diagnostic),
    })
}
