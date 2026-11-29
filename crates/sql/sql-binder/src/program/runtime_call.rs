//! Bind calls that Feldera retains for evaluation by the SQL runtime.

use crate::{
    Expr, Failure,
    frel::{CALCITE, FELDERA},
    program::{
        ConstantOperand, graph,
        graph::{ProjectInput, ProjectValue, TableOperand},
        literal::Cell,
        source::{DeclarationTokens, SqlDisplay},
        table::ProjectionExpression,
        without_parentheses,
    },
    unsupported,
};
use feldera_sql_rel_model::{
    TypeId, TypeTable,
    expression_objects::{ObjectKind, ObjectPosition},
    literals::LiteralValue,
    operators::{JsonFunction, OperatorObject, RuntimeFunction, TextFunction},
    program::Program,
    relation_metadata::Coordinates,
    types::{SqlType, TypeKind},
};

fn check_arity(
    function: RuntimeFunction,
    args: &[&Expr],
    tokens: &DeclarationTokens,
    position: &Coordinates,
) -> Result<(), Failure> {
    if args.len() == function.arity() {
        return Ok(());
    }
    let message = format!(
        "{} expects {} argument{}",
        function.name(),
        function.arity(),
        if function.arity() == 1 { "" } else { "s" }
    );
    Err(match function {
        RuntimeFunction::Json(JsonFunction::TypeOf | JsonFunction::VariantNull) => {
            tokens.compilation_error(position.clone(), message)
        }
        _ => unsupported(message),
    })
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
        if function == RuntimeFunction::Json(JsonFunction::TypeOf) {
            tokens.compilation_error(position.clone(), "TYPEOF expects a VARIANT argument".into())
        } else if function == RuntimeFunction::ArraysOverlap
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

fn takes_json_text(function: RuntimeFunction) -> bool {
    matches!(
        function,
        RuntimeFunction::Json(JsonFunction::Parse | JsonFunction::TryParse)
    )
}

/// Coercion happens before the strict runtime function. Calcite keeps the
/// implicit CAST in the SQL text even when Rex has folded its argument.
fn json_text_type(types: &mut TypeTable, input: TypeId) -> Option<TypeId> {
    let ty = &types.types[input.0 as usize];
    if !matches!(
        ty.kind,
        TypeKind::Integer { .. } | TypeKind::Boolean {} | TypeKind::Decimal { .. }
    ) {
        return None;
    }
    let result = SqlType::varchar(ty.nullable);
    Some(graph::insert_type(types, result))
}

fn json_text_literal(literal: &LiteralValue) -> Option<LiteralValue> {
    let value = match literal {
        LiteralValue::Integer { value } => value.clone(),
        LiteralValue::Boolean { value } => if *value { "TRUE" } else { "FALSE" }.into(),
        LiteralValue::Null {} => return Some(LiteralValue::Null {}),
        _ => return None,
    };
    Some(LiteralValue::Character { value })
}

fn show_json_cast(pretty: &mut String, diagnostic: &mut String) {
    *pretty = format!("CAST({pretty} AS VARCHAR CHARACTER SET `UTF-8`)");
    *diagnostic = format!("CAST({diagnostic} AS VARCHAR)");
}

fn coerce_json_constant(
    program: &mut Program,
    value: &mut ConstantOperand,
    tokens: &DeclarationTokens,
    expr: &Expr,
) -> Result<(), Failure> {
    let Some(ty) = json_text_type(&mut program.table.type_table, value.ty) else {
        return Ok(());
    };
    let argument = &mut program.expressions.expressions[value.root.0 as usize];
    if program.context.options.language.optimization_level >= 2
        && let ObjectKind::Literal { literal } = &mut argument.kind
        && let Some(text) = json_text_literal(&literal.value)
    {
        literal.value = text;
        literal.ty = ty;
        argument.ty = ty;
        value.reduction_changed = true;
    } else {
        value.root = graph::append_constant_call(
            program,
            OperatorObject::Builtin {
                registry: CALCITE.into(),
                registry_version: "1".into(),
                key: "SqlStdOperatorTable.CAST".into(),
            },
            vec![value.root],
            ty,
            tokens.implicit_cast_position(expr)?,
        );
    }
    value.ty = ty;
    show_json_cast(&mut value.display.pretty, &mut value.display.diagnostic);
    Ok(())
}

/// The SQL-to-rel convertlet for TYPEOF resolves an untyped NULL before
/// optimization. A typed VARIANT, including SQL NULL, goes through sqllib.
fn untyped_null_name(
    program: &mut Program,
    function: RuntimeFunction,
    args: &[&Expr],
) -> Option<(TypeId, LiteralValue)> {
    if function != RuntimeFunction::Json(JsonFunction::TypeOf) {
        return None;
    }
    let cell = Cell::typeof_null(args)?;
    let ty = graph::insert_type(&mut program.table.type_table, cell.sql_type());
    Some((ty, cell.value))
}

pub(super) fn bind(
    function: RuntimeFunction,
    program: &mut Program,
    args: &[&Expr],
    position: Coordinates,
    tokens: &DeclarationTokens,
    mut operand: impl FnMut(&mut Program, &Expr) -> Result<ConstantOperand, Failure>,
) -> Result<ConstantOperand, Failure> {
    check_arity(function, args, tokens, &position)?;
    if let Some((ty, value)) = untyped_null_name(program, function, args) {
        return Ok(ConstantOperand {
            root: graph::append_literal(program, ty, value),
            ty,
            folded: true,
            reduction_changed: false,
            display: SqlDisplay::atom("TYPEOF(NULL)".into()),
        });
    }
    let values = args
        .iter()
        .map(|arg| {
            let mut value = operand(program, arg)?;
            if takes_json_text(function) {
                coerce_json_constant(program, &mut value, tokens, arg)?;
            }
            Ok::<_, Failure>(value)
        })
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
    let wrapped = function.registry() == FELDERA
        && matches!(function, RuntimeFunction::Json(_))
        && args
            .iter()
            .any(|arg| super::literal::has_supplementary_string(*arg));
    let mut sql = SqlDisplay::atom(display(
        &super::text_function::display_name(function.name(), wrapped, true),
        values.iter().map(|v| v.display.pretty.as_str()),
    ));
    sql.diagnostic = display(
        &super::text_function::display_name(function.name(), wrapped, false),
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
    column: &impl Fn(&Expr) -> Result<(ProjectInput, String, String), Failure>,
    position: Coordinates,
    tokens: &DeclarationTokens,
) -> Result<ProjectionExpression, Failure> {
    if let ColumnFunction::Runtime(runtime) = function {
        check_arity(runtime, args, tokens, &position)?;
        if let Some((ty, value)) = untyped_null_name(program, runtime, args) {
            return Ok(ProjectionExpression {
                expression: (
                    ProjectValue::Literal { ty, value },
                    "TYPEOF(NULL)".into(),
                    "TYPEOF(NULL)".into(),
                ),
                reduced: false,
                before_evaluation: None,
                evaluation_failed: false,
            });
        }
    }
    let mut wrapped = matches!(function, ColumnFunction::Runtime(runtime @ RuntimeFunction::Json(_)) if runtime.registry() == FELDERA)
        && args
            .iter()
            .any(|arg| super::literal::has_supplementary_string(*arg));
    let operand = |expr: &Expr| {
        let (expr, enclosing) = without_parentheses(expr);
        if matches!(expr, Expr::Identifier(_) | Expr::CompoundIdentifier(_)) {
            let (field, pretty, diagnostic) = column(expr)?;
            return Ok((TableOperand::Column(field), pretty, diagnostic));
        }
        if let Expr::Function(call) = expr
            && matches!(
                function,
                ColumnFunction::Runtime(RuntimeFunction::Json(_) | RuntimeFunction::Abs)
            )
        {
            let (name, args) = crate::scalar_args(call)?;
            if let Some(nested @ (RuntimeFunction::Json(_) | RuntimeFunction::Abs)) =
                RuntimeFunction::named(&name.to_ascii_uppercase())
            {
                use sqlparser_064::ast::Spanned;
                let (value, pretty, diagnostic) = over_columns(
                    ColumnFunction::Runtime(nested),
                    program,
                    &args,
                    column,
                    tokens.call_position(call.name.span(), enclosing)?,
                    tokens,
                )?
                .expression;
                return Ok((value.into(), pretty, diagnostic));
            }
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
        if matches!(
            function,
            ColumnFunction::Format(_) | ColumnFunction::Runtime(RuntimeFunction::Json(_))
        ) && cell.needs_non_bmp_wrapper()
        {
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
    let mut values = args
        .iter()
        .copied()
        .map(operand)
        .collect::<Result<Vec<_>, _>>()?;
    let types = &mut program.table.type_table;
    if let ColumnFunction::Runtime(runtime) = function
        && takes_json_text(runtime)
        && let [(arg, pretty, diagnostic)] = values.as_mut_slice()
        && let Some(ty) = json_text_type(types, arg.ty())
    {
        let folded = match &*arg {
            TableOperand::Null(_) => Some(LiteralValue::Null {}),
            TableOperand::Computed(value) => match value.as_ref() {
                ProjectValue::Literal { value, .. } => json_text_literal(value),
                _ => None,
            },
            _ => None,
        };
        *arg = match folded {
            Some(value) => ProjectValue::Literal { ty, value }.into(),
            None => ProjectValue::Call {
                registry: CALCITE,
                key: "SqlStdOperatorTable.CAST",
                arguments: vec![std::mem::replace(arg, TableOperand::Null(ty))],
                ty,
                position: tokens.implicit_cast_position(args[0])?,
            }
            .into(),
        };
        show_json_cast(pretty, diagnostic);
    }
    let reduction = if let ColumnFunction::Format(format) = function
        && let Some((target, name)) = format.format_input()
        && let [(_, pattern, pattern_diagnostic), (arg, pretty, diagnostic)] = values.as_mut_slice()
        && matches!(
            types.types[arg.ty().0 as usize].kind,
            TypeKind::Character { .. }
        ) {
        if !wrapped {
            *pretty = format!("CAST({pretty} AS {name})");
            *diagnostic = format!("CAST({diagnostic} AS {name})");
            if super::literal::is_null_literal(args[0]) {
                *pattern = "CAST(NULL AS VARCHAR CHARACTER SET `UTF-8`)".into();
                *pattern_diagnostic = "CAST(NULL AS VARCHAR)".into();
            }
        }
        coerce_format_input(
            types,
            arg,
            target,
            tokens.implicit_cast_position(args[1])?,
            program.context.options.language.optimization_level >= 2,
        )
    } else {
        DateReduction::Unchanged
    };
    let argument_types = values.iter().map(|(arg, _, _)| arg.ty());
    let (name, registry, key, ty) = match function {
        ColumnFunction::Runtime(runtime) => {
            let ty = result_type(runtime, types, argument_types, tokens, &position)?;
            (runtime.name(), runtime.registry(), runtime.key(), ty)
        }
        ColumnFunction::Format(format) => {
            let inputs = argument_types
                .map(|id| &types.types[id.0 as usize])
                .collect::<Vec<_>>();
            let ty = format
                .result(&inputs)
                .ok_or_else(|| unsupported(format!("unsupported {} signature", format.sql_name)))?;
            (
                format.sql_name,
                FELDERA,
                format.key,
                graph::insert_type(types, ty),
            )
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
        registry,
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
    let evaluation_failed = matches!(reduction, DateReduction::Failed);
    let before_evaluation = match reduction {
        DateReduction::Folded(unreduced) => {
            let mut original = call.clone();
            let ProjectValue::Call { arguments, .. } = &mut original else {
                unreachable!("format function call")
            };
            arguments[1] = unreduced;
            Some(original)
        }
        _ => None,
    };
    Ok(ProjectionExpression {
        expression: (call, pretty, diagnostic),
        reduced: before_evaluation.is_some(),
        before_evaluation,
        evaluation_failed,
    })
}

/// DATE participates in project-wide constant evaluation. A reducer that folds
/// one DATE cast retains the original in case another projected expression fails.
enum DateReduction {
    Unchanged,
    Folded(TableOperand),
    Failed,
}

fn coerce_format_input(
    types: &mut TypeTable,
    argument: &mut TableOperand,
    target: TypeKind,
    position: ObjectPosition,
    optimize: bool,
) -> DateReduction {
    let mut converted = types.types[argument.ty().0 as usize].clone();
    let in_batch = matches!(target, TypeKind::Date {});
    converted.kind = target;
    let ty = graph::insert_type(types, converted);
    let input = std::mem::replace(argument, TableOperand::Null(ty));
    let literal = match &input {
        TableOperand::Null(_) => return DateReduction::Unchanged,
        TableOperand::Computed(value) => match &**value {
            ProjectValue::Literal {
                value: LiteralValue::Null {},
                ..
            } => return DateReduction::Unchanged,
            ProjectValue::Literal {
                value: LiteralValue::Character { value },
                ..
            } => Some(value),
            _ => None,
        },
        _ => None,
    };
    let folded = literal.and_then(|text| {
        super::literal::temporal::coerce_text(&types.types[ty.0 as usize].kind, text, optimize)
    });
    let failed = optimize && in_batch && literal.is_some() && folded.is_none();
    let cast = || {
        ProjectValue::Call {
            registry: CALCITE,
            key: "SqlStdOperatorTable.CAST",
            arguments: vec![input],
            ty,
            position,
        }
        .into()
    };
    if let Some(value) = folded {
        *argument = ProjectValue::Literal { ty, value }.into();
        if in_batch {
            return DateReduction::Folded(cast());
        }
    } else {
        *argument = cast();
        if failed {
            return DateReduction::Failed;
        }
    }
    DateReduction::Unchanged
}
