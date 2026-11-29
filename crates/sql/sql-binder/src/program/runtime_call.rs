//! Bind calls that Feldera retains for evaluation by the SQL runtime.

use crate::{
    Expr, Failure,
    frel::{CALCITE, FELDERA},
    program::{
        ConstantOperand, graph,
        graph::{ProjectInput, ProjectValue, TableOperand},
        literal::Cell,
        source::{DeclarationTokens, SqlDisplay},
        without_parentheses,
    },
    unsupported,
};
use feldera_sql_rel_model::{
    TypeId, TypeTable,
    expression_objects::ObjectPosition,
    operators::{OperatorObject, RuntimeFunction, TextFunction},
    program::Program,
    relation_metadata::Coordinates,
    types::TypeKind,
};

fn check_arity(function: RuntimeFunction, args: &[&Expr]) -> Result<(), Failure> {
    if args.len() != function.arity() {
        return Err(unsupported(format!(
            "{} expects {} arguments",
            function.name(),
            function.arity()
        )));
    }
    Ok(())
}

fn result_type(
    function: RuntimeFunction,
    types: &mut TypeTable,
    args: impl Iterator<Item = TypeId>,
    tokens: &DeclarationTokens,
    position: &Coordinates,
) -> Result<TypeId, Failure> {
    let args: Vec<_> = args.collect();
    let ty = function.result(types, &args).ok_or_else(|| {
        if function == RuntimeFunction::ArraysOverlap
            && args.iter().all(|id| {
                matches!(
                    types.types[id.0 as usize].kind,
                    TypeKind::Array { .. } | TypeKind::Null {}
                )
            })
        {
            tokens.compilation_error(
                position.clone(),
                "ARRAYS_OVERLAP requires two arrays with matching element types".into(),
            )
        } else {
            unsupported(format!("invalid argument types for {}", function.name()))
        }
    })?;
    Ok(graph::insert_type(types, ty))
}

fn display<'a>(name: &str, args: impl Iterator<Item = &'a str>) -> String {
    format!("{}({})", name, args.collect::<Vec<_>>().join(", "))
}

pub(super) fn bind(
    function: RuntimeFunction,
    program: &mut Program,
    args: &[&Expr],
    position: Coordinates,
    tokens: &DeclarationTokens,
    mut operand: impl FnMut(&mut Program, &Expr) -> Result<ConstantOperand, Failure>,
) -> Result<ConstantOperand, Failure> {
    check_arity(function, args)?;
    let values = args
        .iter()
        .map(|arg| operand(program, arg))
        .collect::<Result<Vec<_>, _>>()?;
    let ty = result_type(
        function,
        &mut program.table.type_table,
        values.iter().map(|v| v.ty),
        tokens,
        &position,
    )?;
    let position = ObjectPosition::user(position);
    let mut root = graph::append_constant_call(
        program,
        function.operator(),
        values.iter().map(|v| v.root).collect(),
        ty,
        position.clone(),
    );
    if matches!(
        program.table.type_table.types[ty.0 as usize].kind,
        TypeKind::Decimal { .. }
    ) {
        root = graph::append_constant_call(
            program,
            OperatorObject::Builtin {
                registry: CALCITE.into(),
                registry_version: "1".into(),
                key: "SqlStdOperatorTable.CAST".into(),
            },
            vec![root],
            ty,
            position,
        );
    }
    let mut sql = SqlDisplay::atom(display(
        function.name(),
        values.iter().map(|v| v.display.pretty.as_str()),
    ));
    sql.diagnostic = display(
        function.name(),
        values.iter().map(|v| v.display.diagnostic.as_str()),
    );
    Ok(ConstantOperand {
        root,
        ty,
        display: sql,
        folded: false,
        reduction_changed: values.iter().any(|v| v.reduction_changed),
    })
}

pub(super) enum ColumnFunction {
    Runtime(RuntimeFunction),
    Format(&'static TextFunction),
}

impl ColumnFunction {
    pub(super) fn named(name: &str) -> Option<Self> {
        RuntimeFunction::named(name).map(Self::Runtime).or_else(|| {
            TextFunction::named(name)
                .filter(|function| function.format_input().is_some())
                .map(Self::Format)
        })
    }
}

pub(super) fn over_columns(
    function: ColumnFunction,
    program: &mut Program,
    args: &[&Expr],
    column: impl Fn(&Expr) -> Result<ProjectInput, Failure>,
    render: impl Fn(ProjectInput) -> (String, String),
    position: Coordinates,
    tokens: &DeclarationTokens,
) -> Result<(ProjectValue, String, String), Failure> {
    if let ColumnFunction::Runtime(runtime) = function {
        check_arity(runtime, args)?;
    }
    let mut wrapped = false;
    let operand = |expr: &Expr| {
        let (expr, enclosing) = without_parentheses(expr);
        if matches!(expr, Expr::Identifier(_) | Expr::CompoundIdentifier(_)) {
            let field = column(expr)?;
            let (pretty, diagnostic) = render(field);
            return Ok((TableOperand::Column(field), pretty, diagnostic));
        }
        if let Expr::Array(array) = expr {
            return super::array::LiteralArray::parse(array)?.table_operand(
                &mut program.table.type_table,
                tokens.scalar_array_position(expr, enclosing)?,
            );
        }
        if matches!(expr, Expr::Cast { .. }) {
            let aliases = program
                .statements
                .iter()
                .filter_map(|stmt| match stmt {
                    feldera_sql_rel_model::statements::Statement::CreateType {
                        name, ty, ..
                    } => Some((name.name.clone(), *ty)),
                    _ => None,
                })
                .collect();
            if let Some((ty, sql)) = super::composite_null_cast(program, &aliases, expr)? {
                return Ok((TableOperand::Null(ty), sql.pretty, sql.diagnostic));
            }
        }
        let cell = Cell::parse(expr)?;
        if matches!(function, ColumnFunction::Format(_)) && cell.needs_non_bmp_wrapper() {
            wrapped = true;
            let (value, pretty, diagnostic) =
                cell.into_projection(&mut program.table.type_table, tokens, expr)?;
            return Ok((value.into(), pretty, diagnostic));
        }
        let ty = graph::insert_type(&mut program.table.type_table, cell.sql_type());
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
    let values = args
        .iter()
        .copied()
        .map(operand)
        .collect::<Result<Vec<_>, _>>()?;
    let types = &mut program.table.type_table;
    let argument_types = values.iter().map(|(arg, _, _)| arg.ty());
    let (name, key, ty) = match function {
        ColumnFunction::Runtime(runtime) => {
            let ty = result_type(runtime, types, argument_types, tokens, &position)?;
            (runtime.name(), runtime.key(), ty)
        }
        ColumnFunction::Format(format) => {
            let inputs = argument_types
                .map(|id| &types.types[id.0 as usize])
                .collect::<Vec<_>>();
            let ty = format
                .result(&inputs)
                .ok_or_else(|| unsupported(format!("unsupported {} signature", format.sql_name)))?;
            (format.sql_name, format.key, graph::insert_type(types, ty))
        }
    };
    let pretty = display(
        &super::text_function::display_name(name, wrapped, true),
        values.iter().map(|(_, sql, _)| sql.as_str()),
    );
    let diagnostic = display(
        &super::text_function::display_name(name, wrapped, false),
        values.iter().map(|(_, _, sql)| sql.as_str()),
    );
    let position = ObjectPosition::user(position);
    let mut call = ProjectValue::Call {
        registry: FELDERA,
        key,
        arguments: values.into_iter().map(|(value, _, _)| value).collect(),
        ty,
        position: position.clone(),
    };
    if matches!(
        program.table.type_table.types[ty.0 as usize].kind,
        TypeKind::Decimal { .. }
    ) {
        call = call.annotate_decimal(position);
    }
    Ok((call, pretty, diagnostic))
}
