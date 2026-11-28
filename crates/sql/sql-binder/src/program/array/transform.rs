//! Fold unary transformations after coercion to the array's common element type.
use super::{LiteralArray, can_fold_elements, element_value};
use crate::program::{
    ConstantOperand, composite_null_cast, graph,
    literal::is_null_literal,
    source::{DeclarationTokens, SqlDisplay},
    table::Aliases,
    without_parentheses,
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
use sqlparser_064::ast::Spanned;
use std::collections::HashSet;

pub(in crate::program) fn bind(
    operation: ArrayTransform,
    program: &mut Program,
    aliases: &Aliases,
    args: &[&Expr],
    tokens: &DeclarationTokens<'_>,
    position: Coordinates,
    fold: bool,
) -> Result<ConstantOperand, Failure> {
    let &[arg] = args else {
        return Err(unsupported("expected one array argument"));
    };
    let (arg, enclosing) = without_parentheses(arg);
    if let Expr::Array(constructor) = arg {
        let mut array = LiteralArray::parse(constructor)?;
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
            let location = tokens.scalar_array_position(arg.span(), enclosing)?;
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
        composite_null_cast(program, aliases, arg)?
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
