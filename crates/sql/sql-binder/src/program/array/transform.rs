//! Fold unary transformations after coercion to the array's common element type.
use super::{LiteralArray, can_fold_elements, element_value};
use crate::program::{
    ConstantFolding, ConstantOperand, ConstantScope, composite_null_cast, graph,
    literal::is_null_literal, source::SqlDisplay, without_parentheses,
};
use crate::{Expr, Failure, unsupported};
use feldera_sql_rel_model::{
    TypeId, TypeTable,
    expression_objects::ObjectPosition,
    literals::LiteralValue,
    operators::ArrayTransform,
    program::Program,
    relation_metadata::Coordinates,
    source::Origin,
    types::{SqlType, TypeKind},
};
use std::collections::HashSet;

pub(in crate::program) fn bind(
    operation: ArrayTransform,
    program: &mut Program,
    scope: &ConstantScope,
    args: &[&Expr],
    position: Coordinates,
    batch: ConstantFolding,
) -> Result<ConstantOperand, Failure> {
    let fold = matches!(batch, ConstantFolding::Enabled(_));
    let tokens = scope.tokens;
    let &[arg] = args else {
        return Err(unsupported("expected one array argument"));
    };
    let (arg, enclosing) = without_parentheses(arg);
    if let Expr::Array(constructor) = arg {
        let mut array = LiteralArray::parse_in(constructor, scope.array_context, fold)?;
        let display = display(
            operation,
            &array.render(true, true)?,
            &array.render(false, true)?,
        );
        // Calcite cannot reify an empty array as a reduced Rex literal.
        let empty_compact = operation == ArrayTransform::Compact
            && array
                .cells
                .iter()
                .all(|c| matches!(c.value, LiteralValue::Null {}));
        let reduce = fold && can_fold_elements(&array.element.kind) && !empty_compact;
        let (root, ty) = if reduce {
            apply(operation, &mut array)?;
            array.emit(program, ObjectPosition::Absent {})?
        } else {
            let location = tokens.scalar_array_position(arg, enclosing)?;
            let (argument, input) = array.emit(program, ObjectPosition::user(location))?;
            let ty = result_type(operation, &mut program.table.type_table, input)?;
            let root = graph::append_constant_call(
                program,
                operation.operator(),
                vec![argument],
                ty,
                ObjectPosition::user(position),
            );
            (root, ty)
        };
        return Ok(ConstantOperand {
            root,
            ty,
            display,
            folded: false,
            reduction_changed: reduce,
        });
    }
    if !is_null_literal(arg) && !matches!(arg, Expr::Cast { expr, .. } if is_null_literal(expr)) {
        let checkpoint = graph::ExpressionCheckpoint::new(program);
        let input = crate::program::constant_operand(program, scope, arg, batch)?;
        let ty = result_type(operation, &mut program.table.type_table, input.ty)?;
        let display = display(operation, &input.display.pretty, &input.display.diagnostic);
        if fold
            && let TypeKind::Array { element, .. } =
                program.table.type_table.types[ty.0 as usize].kind
            && can_fold_elements(&program.table.type_table.types[element.0 as usize].kind)
            && let Some(mut elements) = super::literal_elements(program, input.root)
        {
            match operation {
                ArrayTransform::Reverse => elements.reverse(),
                ArrayTransform::Compact => {
                    elements.retain(|v| !matches!(v.value, LiteralValue::Null {}))
                }
                ArrayTransform::Distinct => {
                    let mut seen = HashSet::new();
                    elements.retain(|v| seen.insert(v.value.clone()));
                }
            }
            if !elements.is_empty() {
                checkpoint.restore(program);
                let values = elements
                    .into_iter()
                    .map(|v| graph::append_literal(program, v.ty, v.value))
                    .collect();
                let root = graph::append_constant_call(
                    program,
                    feldera_sql_rel_model::operators::OperatorObject::array_constructor(),
                    values,
                    ty,
                    ObjectPosition::Absent {},
                );
                return Ok(ConstantOperand {
                    root,
                    ty,
                    display,
                    folded: false,
                    reduction_changed: true,
                });
            }
        }
        let root = graph::append_constant_call(
            program,
            operation.operator(),
            vec![input.root],
            ty,
            ObjectPosition::user(position),
        );
        return Ok(ConstantOperand {
            root,
            ty,
            display,
            folded: false,
            reduction_changed: input.reduction_changed,
        });
    }
    if !fold {
        return Err(unsupported("unreduced NULL array argument"));
    }
    let (ty, operand) = if is_null_literal(arg) {
        let ty = graph::insert_type(
            &mut program.table.type_table,
            SqlType {
                kind: TypeKind::Null {},
                nullable: true,
                origin: Origin::Absent {},
            },
        );
        (ty, SqlDisplay::atom("NULL".into()))
    } else {
        composite_null_cast(&mut program.table.type_table, scope.aliases, arg)?
            .ok_or_else(|| unsupported("expected an ARRAY constructor or NULL"))?
    };
    let ty = result_type(operation, &mut program.table.type_table, ty)?;
    Ok(ConstantOperand {
        root: graph::append_literal(program, ty, LiteralValue::Null {}),
        ty,
        display: display(operation, &operand.pretty, &operand.diagnostic),
        folded: true,
        reduction_changed: true,
    })
}

fn apply(operation: ArrayTransform, array: &mut LiteralArray) -> Result<(), Failure> {
    match operation {
        ArrayTransform::Reverse => array.cells.reverse(),
        ArrayTransform::Compact => {
            array
                .cells
                .retain(|cell| !matches!(cell.value, LiteralValue::Null {}));
            array.element.nullable = false;
        }
        ArrayTransform::Distinct => {
            let mut seen = HashSet::new();
            let mut distinct = Vec::new();
            for cell in array.cells.drain(..) {
                if seen.insert(element_value(&array.element.kind, &cell.value)?) {
                    distinct.push(cell);
                }
            }
            array.cells = distinct;
        }
    }
    Ok(())
}

pub(in crate::program) fn result_type(
    operation: ArrayTransform,
    types: &mut TypeTable,
    ty: TypeId,
) -> Result<TypeId, Failure> {
    let array = types.types[ty.0 as usize].clone();
    match (operation, &array.kind) {
        (
            ArrayTransform::Compact,
            TypeKind::Array {
                element,
                cardinality,
            },
        ) => {
            let mut component = types.types[element.0 as usize].clone();
            component.nullable = matches!(component.kind, TypeKind::Null {});
            let element = graph::insert_type(types, component);
            Ok(graph::insert_type(
                types,
                SqlType {
                    kind: TypeKind::Array {
                        element,
                        cardinality: *cardinality,
                    },
                    ..array
                },
            ))
        }
        (_, TypeKind::Array { .. } | TypeKind::Null {}) => Ok(ty),
        _ => Err(unsupported("expected an ARRAY or an untyped NULL")),
    }
}

fn display(operation: ArrayTransform, pretty: &str, diagnostic: &str) -> SqlDisplay {
    let name = operation.name();
    let mut display = SqlDisplay::atom(format!("{name}({pretty})"));
    display.diagnostic = format!("({name}({diagnostic}))");
    display
}
