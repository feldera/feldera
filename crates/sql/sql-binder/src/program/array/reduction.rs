//! Bind ELEMENT, ARRAY_MIN and ARRAY_MAX over constant array expressions.
use crate::{
    Expr, Failure,
    program::{
        ConstantFolding, ConstantOperand, graph,
        source::{DeclarationTokens, SqlDisplay},
    },
    unsupported,
};
use feldera_sql_rel_model::{
    TypeId, TypeTable,
    expression_objects::ExpressionObjects,
    expressions::ExprId,
    literals::{LiteralValue, compare_scalars},
    operators::{ArrayReduction, ArrayTransform, OperatorObject},
    program::Program,
    relation_metadata::Coordinates,
    type_name::{Spelling, format_type},
    types::{SqlType, TypeKind},
};
use std::cmp::Ordering;

pub(in crate::program) fn display(
    op: ArrayReduction,
    pretty: &str,
    diagnostic: &str,
) -> SqlDisplay {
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
    failed: &std::cell::Cell<bool>,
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
    if op == ArrayReduction::Element && args.len() > 1 {
        if args.iter().all(|id| graph.literal(*id).is_some()) {
            failed.set(true);
        }
        return Ok(None);
    }
    let mut selected: Option<&LiteralValue> = None;
    for id in args {
        let Some(literal) = graph.literal(*id) else {
            return Ok(None);
        };
        if matches!(literal.value, LiteralValue::Null {}) {
            continue;
        }
        if let Some(previous) = selected {
            let ordering = match (&literal.value, previous) {
                // Calcite orders UUID array elements by their unsigned bytes.
                (LiteralValue::Uuid { bytes: left }, LiteralValue::Uuid { bytes: right }) => {
                    Some(left.cmp(right))
                }
                (left, right) => compare_scalars(left, right),
            }
            .ok_or_else(|| unsupported("array element ordering requires runtime evaluation"))?;
            if (op == ArrayReduction::Minimum && ordering != Ordering::Less)
                || (op == ArrayReduction::Maximum && ordering != Ordering::Greater)
            {
                continue;
            }
        }
        selected = Some(&literal.value);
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
