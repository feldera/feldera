//! Bind SORT_ARRAY and fold a literal constructor after element coercion.
use super::{LiteralArray, can_fold_elements, compare_elements};
use crate::{
    Expr, Failure, Value,
    program::{
        ConstantOperand, graph,
        graph::{ProjectValue, TableOperand},
        literal::{Cell, is_null_literal},
        source::{DeclarationTokens, SqlDisplay},
        table::ProjectionExpression,
        without_parentheses,
    },
    unsupported,
};
use feldera_sql_rel_model::{
    TypeId, TypeTable,
    expression_objects::ObjectPosition,
    expressions::ExprId,
    literals::{Literal, LiteralValue},
    operators::{OperatorObject, SORT_ARRAY_KEY},
    program::Program,
    relation_metadata::Coordinates,
    source::Origin,
    type_name::{Spelling, format_type},
    types::{SqlType, TypeKind},
};
use std::cmp::Ordering;

fn arguments<'a>(
    args: &[&'a Expr],
    tokens: &DeclarationTokens,
    position: &Coordinates,
) -> Result<(&'a Expr, Option<&'a Expr>), Failure> {
    match args {
        [array] => Ok((array, None)),
        [array, direction] => Ok((array, Some(direction))),
        _ => Err(tokens.compilation_error(
            position.clone(),
            "Invalid number of arguments to function 'SORT_ARRAY'. Was expecting 1 arguments"
                .into(),
        )),
    }
}

/// Validate the overload before enforcing Calcite's literal-only direction.
fn direction(
    program: &mut Program,
    array: TypeId,
    arg: Option<&Expr>,
    tokens: &DeclarationTokens,
    position: &Coordinates,
    resolve: impl FnOnce(&mut Program, &Expr) -> Result<TypeId, Failure>,
) -> Result<Option<bool>, Failure> {
    let flag = arg
        .map(|expr| {
            let expr = without_parentheses(expr).0;
            let ty = if let Ok(cell) = Cell::parse(expr) {
                graph::insert_type(&mut program.table.type_table, cell.sql_type())
            } else {
                resolve(program, expr)?
            };
            Ok::<_, Failure>((expr, ty))
        })
        .transpose()?;
    let types = &program.table.type_table;
    let valid_array = matches!(
        types.types[array.0 as usize].kind,
        TypeKind::Array { .. } | TypeKind::Null {}
    );
    let valid_flag = flag.is_none_or(|(_, ty)| {
        matches!(
            types.types[ty.0 as usize].kind,
            TypeKind::Boolean {} | TypeKind::Null {}
        )
    });
    if !valid_array || !valid_flag {
        let args = std::iter::once(array)
            .chain(flag.map(|(_, ty)| ty))
            .map(|ty| {
                format_type(types, ty, Spelling::Compact)
                    .map(|s| format!("<{s}>"))
                    .map_err(unsupported)
            })
            .collect::<Result<Vec<_>, _>>()?
            .join(", ");
        return Err(tokens.compilation_error(position.clone(), format!("Cannot apply 'SORT_ARRAY' to arguments of type 'SORT_ARRAY({args})'. Supported form(s): 'SORT_ARRAY(<ARRAY>)'\n'SORT_ARRAY(<ARRAY>, <BOOLEAN>)'")));
    }
    let Some((expr, _)) = flag else {
        return Ok(None);
    };
    if let Expr::Value(v) = expr
        && let Value::Boolean(ascending) = v.value
    {
        return Ok(Some(ascending));
    }
    if is_null_literal(expr) || matches!(expr, Expr::Cast {expr,..} if is_null_literal(expr)) {
        return Err(tokens.compilation_error(
            position.clone(),
            "Argument to function 'SORT_ARRAY' must not be NULL".into(),
        ));
    }
    if matches!(expr, Expr::Identifier(id) if id.quote_style.is_none() && id.value.eq_ignore_ascii_case("UNKNOWN"))
    {
        return Err(unsupported("SORT_ARRAY with an UNKNOWN direction"));
    }
    Err(tokens.compilation_error(
        position.clone(),
        "Argument to function 'SORT_ARRAY' must be a literal".into(),
    ))
}

fn direction_literal(types: &mut TypeTable, ascending: bool) -> (TypeId, LiteralValue) {
    let ty = graph::insert_type(
        types,
        SqlType {
            kind: TypeKind::Boolean {},
            nullable: false,
            origin: Origin::Absent {},
        },
    );
    (ty, LiteralValue::Boolean { value: ascending })
}

fn display(pretty: &str, diagnostic: &str, direction: Option<bool>) -> SqlDisplay {
    let flag = match direction {
        None => "",
        Some(true) => ", TRUE",
        Some(false) => ", FALSE",
    };
    let mut display = SqlDisplay::atom(format!("SORT_ARRAY({pretty}{flag})"));
    display.diagnostic = format!("(SORT_ARRAY({diagnostic}{flag}))");
    display
}

/// A reduced child may itself have produced the ARRAY constructor. Sort its
/// typed literals without changing a constructor used by another expression.
fn sorted_elements(
    program: &Program,
    array: ExprId,
    ascending: bool,
) -> Result<Option<Vec<Literal>>, Failure> {
    let graph = &program.expressions;
    let Some((operator, args)) = graph.scalar_call(array) else {
        return Ok(None);
    };
    if operator != &OperatorObject::array_constructor() {
        return Ok(None);
    }
    let mut elements = match args
        .iter()
        .map(|id| graph.literal(*id).cloned())
        .collect::<Option<Vec<_>>>()
    {
        Some(elements) => elements,
        None => return Ok(None),
    };
    sort_by_value(&mut elements, ascending, |literal| &literal.value)?;
    Ok(Some(elements))
}

fn sort_by_value<T>(
    elements: &mut [T],
    ascending: bool,
    value: impl Fn(&T) -> &LiteralValue,
) -> Result<(), Failure> {
    let mut comparable = true;
    elements.sort_by(|left, right| {
        let order = compare_elements(value(left), value(right)).unwrap_or_else(|| {
            comparable = false;
            Ordering::Equal
        });
        if ascending { order } else { order.reverse() }
    });
    if !comparable {
        return Err(unsupported("unsupported array element ordering"));
    }
    Ok(())
}

pub(in crate::program) fn bind(
    program: &mut Program,
    args: &[&Expr],
    tokens: &DeclarationTokens,
    position: Coordinates,
    fold: bool,
    mut operand: impl FnMut(&mut Program, &Expr) -> Result<ConstantOperand, Failure>,
) -> Result<ConstantOperand, Failure> {
    let (arg, flag) = arguments(args, tokens, &position)?;
    let checkpoint = graph::ExpressionCheckpoint::new(program);
    let mut array = operand(program, arg)?;
    let direction = direction(program, array.ty, flag, tokens, &position, |p, e| {
        operand(p, e).map(|v| v.ty)
    })?;
    array.display = display(&array.display.pretty, &array.display.diagnostic, direction);
    if fold {
        let graph = &program.expressions;
        if graph
            .literal(array.root)
            .is_some_and(|v| matches!(v.value, LiteralValue::Null {}))
        {
            array.reduction_changed = true;
            return Ok(array);
        }
        let types = &program.table.type_table.types;
        if let TypeKind::Array { element, .. } = types[array.ty.0 as usize].kind
            && can_fold_elements(&types[element.0 as usize].kind)
            && let Some(elements) = sorted_elements(program, array.root, direction.unwrap_or(true))?
        {
            checkpoint.restore(program);
            let elements = elements
                .into_iter()
                .map(|lit| graph::append_literal(program, lit.ty, lit.value))
                .collect();
            array.root = graph::append_constant_call(
                program,
                OperatorObject::array_constructor(),
                elements,
                array.ty,
                ObjectPosition::Absent {},
            );
            array.reduction_changed = true;
            return Ok(array);
        }
    }
    let mut args = vec![array.root];
    if let Some(ascending) = direction {
        let (ty, value) = direction_literal(&mut program.table.type_table, ascending);
        args.push(graph::append_literal(program, ty, value));
    }
    array.root = graph::append_calcite_call(
        program,
        SORT_ARRAY_KEY,
        args,
        array.ty,
        ObjectPosition::user(position),
    );
    array.folded = false;
    Ok(array)
}

pub(in crate::program) fn over_table(
    program: &mut Program,
    args: &[&Expr],
    tokens: &DeclarationTokens,
    position: Coordinates,
    bind: impl Fn(&mut Program, &Expr) -> Result<(ProjectValue, String, String), Failure>,
    resolve: impl FnOnce(&mut Program, &Expr) -> Result<TypeId, Failure>,
) -> Result<ProjectionExpression, Failure> {
    let (arg, flag) = arguments(args, tokens, &position)?;
    let (inner, enclosing) = without_parentheses(arg);
    let mut foldable = None;
    let (input, pretty, diagnostic): (TableOperand, _, _) = if let Expr::Array(array) = inner {
        let array = LiteralArray::parse(array)?;
        let (ty, elements) = array.typed_elements(&mut program.table.type_table)?;
        let source = ObjectPosition::user(tokens.scalar_array_position(inner, enclosing)?);
        if program.context.options.language.optimization_level >= 2
            && can_fold_elements(&array.element.kind)
        {
            foldable = Some(elements.clone());
        }
        let original = LiteralArray::project_elements(ty, elements, source);
        (
            original.into(),
            array.render(true, true)?,
            array.render(false, true)?,
        )
    } else {
        let (input, pretty, diagnostic) = bind(program, arg)?;
        (input.into(), pretty, diagnostic)
    };
    let ty = input.ty();
    let direction = direction(program, ty, flag, tokens, &position, resolve)?;
    let mut operands = vec![input];
    if let Some(ascending) = direction {
        let (ty, value) = direction_literal(&mut program.table.type_table, ascending);
        operands.push(ProjectValue::Literal { ty, value }.into());
    }
    let original = ProjectValue::Call {
        registry: crate::frel::CALCITE,
        key: SORT_ARRAY_KEY,
        arguments: operands,
        ty,
        position: ObjectPosition::user(position),
    };
    let (value, before_evaluation) = match foldable {
        Some(mut elements) => {
            sort_by_value(&mut elements, direction.unwrap_or(true), |(_, value)| value)?;
            (
                LiteralArray::project_elements(ty, elements, ObjectPosition::Absent {}),
                Some(original),
            )
        }
        None => (original, None),
    };
    let display = display(&pretty, &diagnostic, direction);
    Ok(ProjectionExpression {
        reduced: before_evaluation.is_some(),
        before_evaluation,
        evaluation_failed: false,
        expression: (value, display.pretty, display.diagnostic),
    })
}
