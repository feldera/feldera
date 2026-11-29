//! Bind calls that Feldera retains for evaluation by the SQL runtime.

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
    TypeId, TypeTable, expression_objects::ObjectPosition, operators::RuntimeFunction,
    program::Program, relation_metadata::Coordinates,
};

fn arguments<'a>(function: RuntimeFunction, args: &[&'a Expr]) -> Result<[&'a Expr; 3], Failure> {
    args.try_into()
        .map_err(|_| unsupported(format!("{} expects three arguments", function.name())))
}

fn result_type(
    function: RuntimeFunction,
    types: &mut TypeTable,
    args: [TypeId; 3],
) -> Result<TypeId, Failure> {
    let ty = function
        .result(types, args)
        .ok_or_else(|| unsupported(format!("invalid argument types for {}", function.name())))?;
    Ok(graph::insert_type(types, ty))
}

fn display(function: RuntimeFunction, [first, second, third]: [&str; 3]) -> String {
    format!("{}({first}, {second}, {third})", function.name())
}

pub(super) fn bind(
    function: RuntimeFunction,
    program: &mut Program,
    args: &[&Expr],
    position: Coordinates,
    mut operand: impl FnMut(&mut Program, &Expr) -> Result<ConstantOperand, Failure>,
) -> Result<ConstantOperand, Failure> {
    let [first, second, third] = arguments(function, args)?;
    let values = [
        operand(program, first)?,
        operand(program, second)?,
        operand(program, third)?,
    ];
    let ty = result_type(
        function,
        &mut program.table.type_table,
        values.each_ref().map(|v| v.ty),
    )?;
    let root = graph::append_constant_call(
        program,
        function.operator(),
        values.iter().map(|v| v.root).collect(),
        ty,
        ObjectPosition::user(position),
    );
    let mut sql = SqlDisplay::atom(display(
        function,
        values.each_ref().map(|v| v.display.pretty.as_str()),
    ));
    sql.diagnostic = display(
        function,
        values.each_ref().map(|v| v.display.diagnostic.as_str()),
    );
    Ok(ConstantOperand {
        root,
        ty,
        display: sql,
        folded: false,
        reduction_changed: values.iter().any(|v| v.reduction_changed),
    })
}

pub(super) fn over_columns(
    function: RuntimeFunction,
    types: &mut TypeTable,
    args: &[&Expr],
    column: impl Fn(&Expr) -> Result<ProjectInput, Failure>,
    render: impl Fn(ProjectInput) -> (String, String),
    position: Coordinates,
) -> Result<(ProjectValue, String, String), Failure> {
    let [first, second, third] = arguments(function, args)?;
    let mut operand = |expr: &Expr| {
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
    let values = [operand(first)?, operand(second)?, operand(third)?];
    let ty = result_type(function, types, values.each_ref().map(|(v, _, _)| v.ty()))?;
    let pretty = display(function, values.each_ref().map(|(_, sql, _)| sql.as_str()));
    let diagnostic = display(function, values.each_ref().map(|(_, _, sql)| sql.as_str()));
    Ok((
        ProjectValue::Call {
            registry: FELDERA,
            key: function.key(),
            arguments: values.into_iter().map(|(value, _, _)| value).collect(),
            ty,
            position: ObjectPosition::user(position),
        },
        pretty,
        diagnostic,
    ))
}
