//! Bind a one-based SQL array subscript.
use super::can_fold_elements;
use crate::{
    Expr, Failure,
    program::{ConstantOperand, graph, source::SqlDisplay},
    unsupported,
};
use feldera_sql_rel_model::{
    expression_objects::{ObjectKind, ObjectPosition},
    expressions::ExprId,
    literals::LiteralValue,
    operators::{ITEM_KEY, OperatorObject, array_item_result},
    program::Program,
    relation_metadata::Coordinates,
    types::{IntegerWidth, SqlType, TypeKind},
};
use sqlparser_064::ast::{AccessExpr, Subscript};

pub(in crate::program) fn subscript(expr: &Expr) -> Option<(&Expr, &Expr)> {
    let Expr::CompoundFieldAccess { root, access_chain } = expr else {
        return None;
    };
    let [AccessExpr::Subscript(Subscript::Index { index })] = access_chain.as_slice() else {
        return None;
    };
    Some((root, index))
}

/// The Rex executor accepts indices representable by a Java int without narrowing.
pub(in crate::program) fn fold_index(kind: &TypeKind) -> bool {
    matches!(
        kind,
        TypeKind::Null {}
            | TypeKind::Integer {
                signed: true,
                width: IntegerWidth::I8 | IntegerWidth::I16 | IntegerWidth::I32
            }
    )
}

pub(in crate::program) fn prevents_fold(
    array: &Expr,
    index: &Expr,
    scope: &crate::ColumnScope,
) -> bool {
    let Expr::Array(array) = crate::program::without_parentheses(array).0 else {
        return false;
    };
    let index = crate::program::without_parentheses(index).0;
    let wide = if let Ok(cell) = crate::program::literal::Cell::numeric_operand(index) {
        !fold_index(&cell.kind) && !matches!(cell.value, LiteralValue::Null {})
    } else {
        crate::bind(index, scope, 0).is_ok_and(|bound| {
            matches!(bound.ty.kind, crate::Kind::Integer { bits: 64 }) && !bound.ty.nullable
        })
    };
    wide && (super::LiteralArray::parse(array).is_ok_and(|a| can_fold_elements(&a.element.kind))
        || array.elem.iter().all(|arg| {
            crate::bind(arg, scope, 0)
                .is_ok_and(|e| matches!(e.ty.kind, crate::Kind::Integer { .. }))
        }))
}

/// Read only bound literal elements. Coercion has already selected their SQL types.
fn folded_value(program: &Program, array: ExprId, index: ExprId) -> Option<LiteralValue> {
    let graph = &program.expressions;
    let expr = |id: ExprId| &graph.expressions[id.0 as usize].kind;
    let ObjectKind::Literal { literal } = expr(index) else {
        return None;
    };
    let values = match expr(array) {
        ObjectKind::Literal { literal } if matches!(literal.value, LiteralValue::Null {}) => {
            return Some(LiteralValue::Null {});
        }
        ObjectKind::Call {
            operator,
            arguments,
        } if graph.operator_objects[graph.operators[operator.0 as usize].object.0 as usize]
            == OperatorObject::array_constructor() =>
        {
            arguments
        }
        _ => return None,
    };
    if !values
        .iter()
        .all(|id| matches!(expr(*id), ObjectKind::Literal { .. }))
    {
        return None;
    }
    let LiteralValue::Integer { value } = &literal.value else {
        return matches!(literal.value, LiteralValue::Null {}).then_some(LiteralValue::Null {});
    };
    if !fold_index(&program.table.type_table.types[literal.ty.0 as usize].kind) {
        return None;
    }
    let offset = value.parse::<usize>().ok().and_then(|i| i.checked_sub(1));
    let Some(id) = offset.and_then(|i| values.get(i)) else {
        return Some(LiteralValue::Null {});
    };
    let ObjectKind::Literal { literal } = expr(*id) else {
        return None;
    };
    Some(literal.value.clone())
}

pub(in crate::program) fn bind(
    program: &mut Program,
    array: &Expr,
    index: &Expr,
    position: Coordinates,
    fold: bool,
    mut operand: impl FnMut(&mut Program, &Expr) -> Result<ConstantOperand, Failure>,
) -> Result<ConstantOperand, Failure> {
    let start = program.expressions.expressions.len();
    let signatures = program.expressions.operators.len();
    let objects = program.expressions.operator_objects.len();
    let array = operand(program, array)?;
    let index = operand(program, index)?;
    let types = &mut program.table.type_table;
    let result = array_item_result(types, array.ty, index.ty)
        .ok_or_else(|| unsupported("expected an array and integer subscript"))?;
    let reduce = fold && can_fold_elements(&result.kind);
    let ty = graph::insert_type(types, result.clone());
    let value = reduce
        .then(|| folded_value(program, array.root, index.root))
        .flatten();
    let changed = value.is_some() || array.reduction_changed || index.reduction_changed;
    let (root, folded) = if let Some(value) = value {
        program.expressions.expressions.truncate(start);
        program.expressions.operators.truncate(signatures);
        program.expressions.operator_objects.truncate(objects);
        if matches!(value, LiteralValue::Null {}) {
            (graph::append_literal(program, ty, value), true)
        } else {
            let required = graph::insert_type(
                &mut program.table.type_table,
                SqlType {
                    nullable: false,
                    ..result
                },
            );
            let literal = graph::append_literal(program, required, value);
            (
                graph::append_calcite_call(
                    program,
                    "SqlStdOperatorTable.CAST",
                    vec![literal],
                    ty,
                    ObjectPosition::Absent {},
                ),
                false,
            )
        }
    } else {
        let position = ObjectPosition::user(position);
        let mut item = graph::append_calcite_call(
            program,
            ITEM_KEY,
            vec![array.root, index.root],
            ty,
            position.clone(),
        );
        if matches!(result.kind, TypeKind::Decimal { .. }) {
            item = graph::append_calcite_call(
                program,
                "SqlStdOperatorTable.CAST",
                vec![item],
                ty,
                position,
            );
        }
        (item, false)
    };
    let mut display = SqlDisplay::atom(format!(
        "{}[{}]",
        array.display.pretty, index.display.pretty
    ));
    display.diagnostic = format!("{}[{}]", array.display.diagnostic, index.display.diagnostic);
    Ok(ConstantOperand {
        root,
        ty,
        folded,
        reduction_changed: changed,
        display,
    })
}
