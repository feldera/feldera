//! Bind calls that Feldera retains for evaluation by the SQL runtime.

use super::implicit_cast::{ArgumentReduction, ImplicitCast};

use crate::{
    Expr, Failure,
    frel::{CALCITE, FELDERA},
    program::{
        ConstantFolding, ConstantOperand, graph,
        graph::{ProjectValue, TableOperand},
        literal::Cell,
        source::{DeclarationTokens, SqlDisplay},
        table::ProjectionExpression,
        without_parentheses,
    },
    unsupported,
};
use feldera_sql_rel_model::{
    TypeId, TypeTable,
    expression_objects::ObjectPosition,
    literals::LiteralValue,
    operators::{Concatenation, JsonFunction, OperatorObject, RuntimeFunction, TextFunction},
    program::Program,
    relation_metadata::Coordinates,
    types::TypeKind,
};

fn check_arity(
    function: RuntimeFunction,
    args: &[&Expr],
    tokens: &DeclarationTokens,
    position: &Coordinates,
) -> Result<(), Failure> {
    if function.searches_array() {
        if args.len() != function.arity() {
            return Err(tokens.compilation_error(
                position.clone(),
                format!(
                    "Invalid number of arguments to function '{}'. Was expecting 2 arguments",
                    function.name().to_ascii_lowercase()
                ),
            ));
        }
        if super::literal::is_null_literal(args[0]) {
            return Err(tokens.compilation_error(
                tokens.literal_position(args[0])?,
                "Illegal use of 'NULL'".into(),
            ));
        }
    }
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
        RuntimeFunction::Sequence
        | RuntimeFunction::Json(_)
        | RuntimeFunction::ArrayFlatten
        | RuntimeFunction::BinaryText(_)
        | RuntimeFunction::FiniteOrNull
        | RuntimeFunction::DivNull => tokens.compilation_error(position.clone(), message),
        _ => unsupported(message),
    })
}

fn result_type(
    function: RuntimeFunction,
    types: &mut TypeTable,
    args: impl Iterator<Item = TypeId>,
    casts_nulls: bool,
    tokens: &DeclarationTokens,
    position: &Coordinates,
) -> Result<TypeId, Failure> {
    let mut args: Vec<_> = args.collect();
    // Validation types the bare NULL alongside its character sibling. The Rex
    // conversion retains an untyped NULL literal in the executable operands.
    if casts_nulls
        && function == RuntimeFunction::DivNull
        && let Some(&numeric) = args
            .iter()
            .find(|id| types.types[id.0 as usize].kind == TypeKind::DEFAULT_NUMERIC)
    {
        for id in &mut args {
            if matches!(types.types[id.0 as usize].kind, TypeKind::Null {}) {
                *id = numeric;
            }
        }
    }
    let result = function.result(types, &args);
    if function.searches_array() && result.is_none() {
        use feldera_sql_rel_model::type_name::{Spelling, format_type};
        let name = |ty, spelling| format_type(types, ty, spelling).map_err(unsupported);
        let message = if let TypeKind::Array { element, .. } = types.types[args[0].0 as usize].kind
        {
            let element_ty = &types.types[element.0 as usize].kind;
            let key_ty = &types.types[args[1].0 as usize].kind;
            let numeric = |ty: &TypeKind| {
                matches!(
                    ty,
                    TypeKind::Integer { .. } | TypeKind::Decimal { .. } | TypeKind::Float { .. }
                )
            };
            let incompatible = |ty: &TypeKind| {
                matches!(
                    ty,
                    TypeKind::Boolean {}
                        | TypeKind::Character { .. }
                        | TypeKind::Array { .. }
                        | TypeKind::Map { .. }
                )
            };
            if !(numeric(element_ty) && incompatible(key_ty)
                || numeric(key_ty) && incompatible(element_ty))
            {
                return Err(unsupported(format!(
                    "unsupported {} coercion",
                    function.name()
                )));
            }
            format!(
                "{} is not comparable to {}",
                name(element, Spelling::Compact)?,
                name(args[1], Spelling::Compact)?
            )
        } else {
            let op = function.name().to_ascii_lowercase();
            format!(
                "Cannot apply '{op}' to arguments of type '{op}(<{}>, <{}>)'. Supported form(s): <ARRAY> {op} <ARRAY>",
                name(args[0], Spelling::Signature)?,
                name(args[1], Spelling::Signature)?
            )
        };
        return Err(tokens.compilation_error(position.clone(), message));
    }
    let result = result.ok_or_else(|| {
        if let RuntimeFunction::Json(json) = function
            && json.takes_variant()
        {
            let message = if function.arity() == 1 {
                format!("{} expects a VARIANT argument", function.name())
            } else {
                format!("{} expects two VARIANT arguments", function.name())
            };
            tokens.compilation_error(position.clone(), message)
        } else if function == RuntimeFunction::ArrayFlatten {
            tokens.compilation_error(
                position.clone(),
                "ARRAY_FLATTEN expects an array of arrays".into(),
            )
        } else if let RuntimeFunction::BinaryText(op) = function {
            tokens.compilation_error(
                position.clone(),
                format!("{} expects a binary argument", op.name()),
            )
        } else if function == RuntimeFunction::FiniteOrNull {
            tokens.compilation_error(
                position.clone(),
                "FINITE_OR_NULL expects a REAL or DOUBLE argument".into(),
            )
        } else if function == RuntimeFunction::DivNull
            && (matches!(
                types.types[args[1].0 as usize].kind,
                TypeKind::Interval { .. }
            ) || args.iter().any(|id| {
                matches!(
                    types.types[id.0 as usize].kind,
                    TypeKind::Boolean {}
                        | TypeKind::Binary { .. }
                        | TypeKind::Array { .. }
                        | TypeKind::Variant {}
                        | TypeKind::Date {}
                        | TypeKind::Time { .. }
                        | TypeKind::Timestamp { .. }
                )
            }))
        {
            tokens.compilation_error(
                position.clone(),
                "DIV_NULL expects a numeric or interval dividend and a numeric divisor".into(),
            )
        } else if function == RuntimeFunction::Sequence {
            tokens.compilation_error(
                position.clone(),
                "SEQUENCE expects two signed integer bounds".into(),
            )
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
    let ty = result.resolve(|component| graph::insert_type(types, component));
    Ok(graph::insert_type(types, ty))
}

fn display<'a>(name: &str, args: impl Iterator<Item = &'a str>) -> String {
    format!("{}({})", name, args.collect::<Vec<_>>().join(", "))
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

fn uses_original_sql(function: RuntimeFunction, args: &[&Expr]) -> bool {
    function.registry() == FELDERA
        && matches!(
            function,
            RuntimeFunction::Json(_) | RuntimeFunction::Sequence | RuntimeFunction::BinaryText(_)
        )
        && args
            .iter()
            .any(|arg| super::literal::has_supplementary_string(*arg))
}

pub(super) fn bind(
    function: RuntimeFunction,
    program: &mut Program,
    args: &[&Expr],
    position: Coordinates,
    tokens: &DeclarationTokens,
    batch: ConstantFolding<'_>,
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
    let wrapped = uses_original_sql(function, args);
    let mut values = args
        .iter()
        .map(|arg| operand(program, arg))
        .collect::<Result<Vec<_>, _>>()?;
    let mut casts_nulls = false;
    if let Some(cast) = ImplicitCast::for_function(function) {
        casts_nulls =
            cast.casts_null_siblings(&program.table.type_table, values.iter().map(|v| v.ty));
        for (value, expr) in values.iter_mut().zip(args) {
            if !wrapped && casts_nulls && super::literal::is_null_literal(expr) {
                cast.display(&mut value.display.pretty, &mut value.display.diagnostic);
            } else {
                cast.coerce_constant(program, value, tokens, expr, batch, !wrapped)?;
            }
        }
    }
    let ty = result_type(
        function,
        &mut program.table.type_table,
        values.iter().map(|v| v.ty),
        casts_nulls,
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
    Text(&'static TextFunction),
    Concat(Concatenation),
}

impl ColumnFunction {
    pub(super) fn named(name: &str) -> Option<Self> {
        if name == "CONCAT" {
            return Some(Self::Concat(Concatenation::Function));
        }
        RuntimeFunction::named(name)
            .map(Self::Runtime)
            .or_else(|| TextFunction::named(name).map(Self::Text))
    }

    fn binds_nested(&self, expr: &Expr) -> bool {
        use super::table::closed::is_closed;
        match expr {
            Expr::Case { .. } => true,
            Expr::Value(_) => false,
            _ if matches!(self, Self::Text(_) | Self::Concat(_)) => Cell::parse(expr).is_err(),
            Expr::BinaryOp { .. } | Expr::Function(_) | Expr::UnaryOp { .. }
                if !is_closed(expr) =>
            {
                true
            }
            _ if matches!(self, Self::Runtime(op) if op.searches_array() ||
                matches!(op, RuntimeFunction::ArrayFlatten | RuntimeFunction::ArraySlice | RuntimeFunction::Abs | RuntimeFunction::ArraysOverlap)) =>
            {
                match expr {
                    Expr::Function(_) | Expr::BinaryOp { .. } => true,
                    Expr::Array(_) => !is_closed(expr),
                    Expr::Cast { .. } => !is_closed(expr) || Cell::parse(expr).is_err(),
                    _ => false,
                }
            }
            _ => false,
        }
    }
}

pub(super) fn over_columns(
    function: ColumnFunction,
    program: &mut Program,
    args: &[&Expr],
    references: super::table::ColumnReferences,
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
    let mut wrapped =
        matches!(function, ColumnFunction::Runtime(runtime) if uses_original_sql(runtime, args));
    let mut original_args = Vec::new();
    let mut evaluation_failed = false;
    let operand = |(index, argument): (usize, &Expr)| {
        let (expr, enclosing) = without_parentheses(argument);
        if matches!(expr, Expr::Identifier(_) | Expr::CompoundIdentifier(_)) {
            let (field, pretty, diagnostic) = references.bind(expr)?;
            return Ok((TableOperand::Column(field), pretty, diagnostic));
        }
        if function.binds_nested(expr) {
            let nested = super::table::bind_operand(program, argument, references, tokens)?;
            if let Some(original) = nested.before_evaluation {
                original_args.push((index, original.into()));
            }
            evaluation_failed |= nested.evaluation_failed;
            let (value, pretty, diagnostic) = nested.expression;
            return Ok((value.into(), pretty, diagnostic));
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
                let nested = over_columns(
                    ColumnFunction::Runtime(nested),
                    program,
                    &args,
                    references,
                    tokens.call_position(call.name.span(), enclosing)?,
                    tokens,
                )?;
                if let Some(original) = nested.before_evaluation {
                    original_args.push((index, original.into()));
                }
                evaluation_failed |= nested.evaluation_failed;
                let (value, pretty, diagnostic) = nested.expression;
                return Ok((value.into(), pretty, diagnostic));
            }
        }
        if matches!(function, ColumnFunction::Runtime(RuntimeFunction::DivNull))
            && matches!(expr, Expr::Interval(_))
        {
            let nested = super::table::closed::projection(
                program,
                expr,
                tokens,
                super::array::Context::NestedProjection,
            )?;
            if let Some(original) = nested.before_evaluation {
                original_args.push((index, original.into()));
            }
            evaluation_failed |= nested.evaluation_failed;
            let (value, pretty, diagnostic) = nested.expression;
            return Ok((value.into(), pretty, diagnostic));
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
            if let Some((ty, sql)) =
                super::composite_null_cast(&mut program.table.type_table, &aliases, expr)?
            {
                return Ok((TableOperand::Null(ty), sql.pretty, sql.diagnostic));
            }
        }
        if matches!(function, ColumnFunction::Runtime(RuntimeFunction::Sequence))
            && let Expr::Cast {
                data_type,
                expr: child,
                ..
            } = expr
            && let Ok((TypeKind::Integer { signed: false, .. }, _)) =
                super::table::null_cast_type(data_type)
            && Cell::parse(child).is_ok()
        {
            return Err(tokens.compilation_error(
                position.clone(),
                "SEQUENCE expects two signed integer bounds".into(),
            ));
        }
        let cell = Cell::parse(expr)?;
        if matches!(
            function,
            ColumnFunction::Text(_)
                | ColumnFunction::Runtime(
                    RuntimeFunction::Json(_)
                        | RuntimeFunction::Sequence
                        | RuntimeFunction::BinaryText(_)
                )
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
        .enumerate()
        .map(operand)
        .collect::<Result<Vec<_>, _>>()?;
    let types = &mut program.table.type_table;
    let optimize = program.context.options.language.optimization_level >= 2;
    let mut record_reduction = |index, reduction| match reduction {
        ArgumentReduction::Folded(arg) => original_args.push((index, arg)),
        ArgumentReduction::Failed => evaluation_failed = true,
        ArgumentReduction::Unchanged => {}
    };
    let mut casts_nulls = false;
    let cast = match function {
        ColumnFunction::Runtime(runtime) => ImplicitCast::for_function(runtime),
        ColumnFunction::Concat(Concatenation::Function) => Some(ImplicitCast::Varchar),
        ColumnFunction::Concat(_) => None,
        ColumnFunction::Text(_) => None,
    };
    if let Some(cast) = cast {
        casts_nulls = cast.casts_null_siblings(types, values.iter().map(|(arg, ..)| arg.ty()));
        for (index, (value, expr)) in values.iter_mut().zip(args).enumerate() {
            if matches!(function, ColumnFunction::Concat(_))
                && super::literal::is_null_literal(expr)
            {
                value.0 = TableOperand::Null(graph::insert_type(
                    types,
                    feldera_sql_rel_model::types::SqlType::varchar(true),
                ));
                continue;
            }
            if !wrapped && casts_nulls && super::literal::is_null_literal(expr) {
                cast.display(&mut value.1, &mut value.2);
                continue;
            }
            record_reduction(
                index,
                cast.coerce_table(types, value, tokens, expr, optimize, !wrapped)?,
            );
        }
    } else if let ColumnFunction::Text(format) = function
        && let Some((target, name)) = format.format_input()
        && let [(_, pattern, pattern_diagnostic), (arg, pretty, diagnostic)] = values.as_mut_slice()
        && matches!(
            types.types[arg.ty().0 as usize].kind,
            TypeKind::Character { .. }
        )
    {
        if !wrapped {
            *pretty = format!("CAST({pretty} AS {name})");
            *diagnostic = format!("CAST({diagnostic} AS {name})");
            if super::literal::is_null_literal(args[0]) {
                *pattern = "CAST(NULL AS VARCHAR CHARACTER SET `UTF-8`)".into();
                *pattern_diagnostic = "CAST(NULL AS VARCHAR)".into();
            }
        }
        record_reduction(
            1,
            coerce_format_input(
                types,
                arg,
                target,
                tokens.implicit_cast_position(args[1])?,
                optimize,
            ),
        );
    }
    let argument_types = values.iter().map(|(arg, _, _)| arg.ty());
    let (name, registry, key, ty) = match function {
        ColumnFunction::Runtime(runtime) => {
            let ty = result_type(
                runtime,
                types,
                argument_types,
                casts_nulls,
                tokens,
                &position,
            )?;
            (runtime.name(), runtime.registry(), runtime.key(), ty)
        }
        ColumnFunction::Concat(op) => {
            let operands = argument_types
                .map(|id| &types.types[id.0 as usize])
                .collect::<Vec<_>>();
            let result = op
                .result(&operands)
                .ok_or_else(|| unsupported("unsupported character concatenation signature"))?;
            (
                op.name(),
                CALCITE,
                op.key(),
                graph::insert_type(types, result),
            )
        }
        ColumnFunction::Text(format) => {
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
    let (pretty, diagnostic) = if let ColumnFunction::Concat(Concatenation::Infix) = function {
        let [(_, left, lhs), (_, right, rhs)] = values.as_slice() else {
            unreachable!("validated binary concatenation")
        };
        let right = if matches!(without_parentheses(args[1]).0, Expr::BinaryOp { .. }) {
            format!("({right})")
        } else {
            right.clone()
        };
        (format!("{left} || {right}"), format!("({lhs} || {rhs})"))
    } else {
        let pretty = display(
            &super::text_function::display_name(name, wrapped, true),
            values.iter().map(|(_, sql, _)| sql.as_str()),
        );
        let diagnostic = display(
            &super::text_function::display_name(name, wrapped, false),
            values.iter().map(|(_, _, sql)| sql.as_str()),
        );
        (pretty, diagnostic)
    };
    let position = ObjectPosition::user(position);
    let mut call = ProjectValue::Call {
        registry,
        key,
        arguments: values.into_iter().map(|(value, _, _)| value).collect(),
        ty,
        position: position.clone(),
    };
    let mut before_evaluation = None;
    if !original_args.is_empty() {
        let mut original = call.clone();
        let ProjectValue::Call { arguments, .. } = &mut original else {
            unreachable!("runtime function call")
        };
        for (index, arg) in original_args {
            arguments[index] = arg;
        }
        before_evaluation = Some(original);
    }
    if matches!(
        program.table.type_table.types[ty.0 as usize].kind,
        TypeKind::Decimal { .. }
    ) {
        call = call.annotate_decimal(position.clone());
        before_evaluation = before_evaluation.map(|value| value.annotate_decimal(position));
    }
    Ok(ProjectionExpression {
        expression: (call, pretty, diagnostic),
        reduced: before_evaluation.is_some(),
        before_evaluation,
        evaluation_failed,
    })
}

fn coerce_format_input(
    types: &mut TypeTable,
    argument: &mut TableOperand,
    target: TypeKind,
    position: ObjectPosition,
    optimize: bool,
) -> ArgumentReduction {
    let mut converted = types.types[argument.ty().0 as usize].clone();
    let in_batch = matches!(target, TypeKind::Date {});
    converted.kind = target;
    let ty = graph::insert_type(types, converted);
    let input = std::mem::replace(argument, TableOperand::Null(ty));
    let literal = match &input {
        TableOperand::Null(_) => return ArgumentReduction::Unchanged,
        TableOperand::Computed(value) => match &**value {
            ProjectValue::Literal {
                value: LiteralValue::Null {},
                ..
            } => return ArgumentReduction::Unchanged,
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
            return ArgumentReduction::Folded(cast());
        }
    } else {
        *argument = cast();
        if failed {
            return ArgumentReduction::Failed;
        }
    }
    ArgumentReduction::Unchanged
}
