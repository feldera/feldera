//! ARRAY_SLICE is a Feldera runtime function. Even constant arguments can raise a runtime error.

use crate::{
    Expr, Failure,
    frel::FELDERA,
    program::{
        ConstantOperand, graph,
        graph::{ProjectInput, ProjectValue, TableOperand},
        literal::Cell,
        source::SqlDisplay,
        without_parentheses,
    },
    unsupported,
};
use feldera_sql_rel_model::{
    TypeId, TypeTable,
    expression_objects::ObjectPosition,
    operators::{ARRAY_SLICE_KEY, OperatorObject, array_slice_result},
    program::Program,
    relation_metadata::Coordinates,
};

fn arguments<'a>(args: &[&'a Expr]) -> Result<[&'a Expr; 3], Failure> {
    args.try_into()
        .map_err(|_| unsupported("ARRAY_SLICE requires an array, start and length"))
}

fn result_type(types: &mut TypeTable, args: [TypeId; 3]) -> Result<TypeId, Failure> {
    let ty = array_slice_result(types, args)
        .ok_or_else(|| unsupported("ARRAY_SLICE expects an ARRAY and two integers"))?;
    Ok(graph::insert_type(types, ty))
}

fn display([array, start, len]: [&str; 3]) -> String {
    format!("ARRAY_SLICE({array}, {start}, {len})")
}

pub(in crate::program) fn bind(
    program: &mut Program,
    args: &[&Expr],
    position: Coordinates,
    mut operand: impl FnMut(&mut Program, &Expr) -> Result<ConstantOperand, Failure>,
) -> Result<ConstantOperand, Failure> {
    let [array, start, length] = arguments(args)?;
    let values = [
        operand(program, array)?,
        operand(program, start)?,
        operand(program, length)?,
    ];
    let ty = result_type(
        &mut program.table.type_table,
        values.each_ref().map(|v| v.ty),
    )?;
    let root = graph::append_constant_call(
        program,
        OperatorObject::array_slice(),
        values.iter().map(|v| v.root).collect(),
        ty,
        ObjectPosition::user(position),
    );
    let mut sql = SqlDisplay::atom(display(
        values.each_ref().map(|v| v.display.pretty.as_str()),
    ));
    sql.diagnostic = display(values.each_ref().map(|v| v.display.diagnostic.as_str()));
    Ok(ConstantOperand {
        root,
        ty,
        display: sql,
        folded: false,
        reduction_changed: values.iter().any(|v| v.reduction_changed),
    })
}

pub(in crate::program) fn over_columns(
    types: &mut TypeTable,
    args: &[&Expr],
    column: impl Fn(&Expr) -> Result<ProjectInput, Failure>,
    render: impl Fn(ProjectInput) -> (String, String),
    position: Coordinates,
) -> Result<(ProjectValue, String, String), Failure> {
    let [array, start, length] = arguments(args)?;
    let input = column(array)?;
    let (array_sql, array_diagnostic) = render(input);
    let mut index = |expr: &Expr| {
        let (expr, _) = without_parentheses(expr);
        if matches!(expr, Expr::Identifier(_) | Expr::CompoundIdentifier(_)) {
            let field = column(expr)?;
            let (pretty, diagnostic) = render(field);
            return Ok((TableOperand::Column(field), pretty, diagnostic));
        }
        let cell = Cell::parse(expr)?;
        let ty = graph::insert_type(types, cell.sql_type());
        let sql = SqlDisplay::literal(&cell.text);
        Ok::<_, Failure>((
            TableOperand::Computed(Box::new(ProjectValue::Literal {
                ty,
                value: cell.value,
            })),
            sql.pretty,
            sql.diagnostic,
        ))
    };
    let (start, start_sql, start_diagnostic) = index(start)?;
    let (len, len_sql, len_diagnostic) = index(length)?;
    let ty = result_type(types, [input.ty, start.ty(), len.ty()])?;
    Ok((
        ProjectValue::Call {
            registry: FELDERA,
            key: ARRAY_SLICE_KEY,
            arguments: vec![TableOperand::Column(input), start, len],
            ty,
            position: ObjectPosition::user(position),
        },
        display([&array_sql, &start_sql, &len_sql]),
        display([&array_diagnostic, &start_diagnostic, &len_diagnostic]),
    ))
}
