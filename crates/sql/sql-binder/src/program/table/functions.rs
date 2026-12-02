//! Bind SQL function signatures and their isolated parameter environments.
use super::{
    Aliases, ColumnReferences, DeclarationTokens, ParsedStatement, Program, Statement,
    StatementText, TableColumn, TypeSpelling, Upstream, bind_field, declare_type, identifier,
};
use crate::program::{diagnostic_source, graph};
use crate::{DataType, Failure, SelectItem, parse_failure, relation_ident, unsupported};
use feldera_sql_rel_model::{
    TypeId, ValidationLimits,
    diagnostics::DiagnosticBoundary,
    expression_objects::{Environment, EnvironmentId, SourceContext},
    input_uses::{InputEnvironment, InputEnvironmentId, InputOwner},
    operators::{FunctionBody, FunctionParameter, FunctionSource, OperatorObject},
    source::{Origin, Source, SourceId},
    types::{SqlType, StructKind, TypeKind},
};
use sqlparser_064::ast::{CreateFunction, CreateFunctionBody, FunctionReturnType};
use std::{collections::HashSet, sync::LazyLock};

fn validate_name(
    kind: &str,
    ident: &crate::Ident,
    tokens: &DeclarationTokens,
) -> Result<(), Failure> {
    // Calcite resolves SQL identifier casing before applying Java's letter/digit rule.
    static LEGAL: LazyLock<regex::Regex> =
        LazyLock::new(|| regex::Regex::new(r"\A[\p{L}_][\p{L}\p{Nd}_]*\z").unwrap());
    let name = crate::resolved_name(ident);
    let reason = if feldera_sql_source::is_rust_reserved(&name) {
        "is reserved in Rust"
    } else if !LEGAL.is_match(&name) {
        "can contain only letters, digits, and '_', and must start with a letter or '_'"
    } else {
        return Ok(());
    };
    Err(tokens.located_error(
        tokens.coordinates(ident.span)?,
        "Illegal name",
        format!("{kind} name '{name}' {reason}"),
    ))
}

pub(super) fn register(
    program: &mut Program,
    parsed: &[ParsedStatement],
    declarations: &[DeclarationTokens],
    aliases: &Aliases,
) -> Result<(), Failure> {
    let mut names = HashSet::new();
    let mut statements = Vec::new();
    for (parsed, tokens) in parsed.iter().zip(declarations) {
        if let ParsedStatement::CreateAggregate(aggregate) = parsed {
            if !aggregate.or_replace && !aggregate.signature.if_not_exists {
                validate_name("Aggregate", &aggregate.signature.name, tokens)?;
                for parameter in &aggregate.signature.parameters {
                    validate_name("Parameter", &parameter.name, tokens)?;
                }
            }
            continue;
        }
        let ParsedStatement::Upstream(statement) = parsed else {
            continue;
        };
        let Upstream::CreateFunction(function) = statement.as_ref() else {
            continue;
        };
        let id = relation_ident(&function.name)?;
        if !names.insert(crate::resolved_name(id)) {
            return Err(unsupported(format!("duplicate function {}", id.value)));
        }
        statements.push(bind(program, function, tokens, aliases)?);
    }
    // Function and type declarations precede the generated system prelude.
    let index = program
        .statements
        .iter()
        .take_while(|s| matches!(s, Statement::CreateType { .. }))
        .count();
    let boundary = DiagnosticBoundary {
        context: Origin::Absent {},
        messages: vec![],
    };
    program.diagnostics.before.splice(
        index..index,
        std::iter::repeat_n(boundary, statements.len()),
    );
    program.statements.splice(index..index, statements);
    Ok(())
}

fn declared_type(
    program: &mut Program,
    aliases: &Aliases,
    data_type: &DataType,
) -> Result<(TypeId, TypeSpelling), Failure> {
    let (inner, nullable) = match data_type {
        DataType::Nullable(inner) => (inner.as_ref(), true),
        _ => (data_type, false),
    };
    let (ty, spelling) = declare_type(
        &mut program.table.type_table,
        aliases,
        inner,
        nullable,
        ValidationLimits::default().depth,
    )?;
    Ok((
        ty,
        TypeSpelling::render(|q| {
            format!(
                "{}{}",
                spelling.spelling(q),
                if nullable { "" } else { " NOT NULL" }
            )
        }),
    ))
}

fn bind(
    program: &mut Program,
    function: &CreateFunction,
    tokens: &DeclarationTokens,
    aliases: &Aliases,
) -> Result<Statement, Failure> {
    if function.or_replace || function.if_not_exists {
        return Err(unsupported("conditional SQL function declaration"));
    }
    let ident = relation_ident(&function.name)?;
    validate_name("Function", ident, tokens)?;
    let (name, spelling) = identifier(ident);
    let Some(FunctionReturnType::DataType(result)) = &function.return_type else {
        return Err(unsupported("expected a scalar return type"));
    };
    let (return_type, result) = declared_type(program, aliases, result)?;
    let mut parameters = Vec::new();
    let mut columns = Vec::new();
    let mut args = Vec::new();
    let mut source_args = Vec::new();
    for arg in function.args.iter().flatten() {
        let Some(ident) = &arg.name else {
            return Err(unsupported("expected a named function parameter"));
        };
        if arg.default_expr.is_some() || arg.mode.is_some() {
            return Err(unsupported("function parameter default or mode"));
        }
        validate_name("Parameter", ident, tokens)?;
        let (arg_name, arg_sql) = identifier(ident);
        if columns
            .iter()
            .any(|c: &TableColumn| c.name.name == arg_name.name)
        {
            return Err(unsupported(format!(
                "duplicate function parameter {}",
                arg_name.name
            )));
        }
        let (ty, ty_sql) = declared_type(program, aliases, &arg.data_type)?;
        args.push(TypeSpelling::render(|q| {
            format!("{} {}", arg_sql.spelling(q), ty_sql.spelling(q))
        }));
        source_args.push(format!(
            "\"{}\" {}",
            arg_name.name.replace('"', "\"\""),
            ty_sql.diagnostic
        ));
        parameters.push(FunctionParameter {
            name: arg_name.name.clone(),
            index: parameters.len() as u32,
            ty,
        });
        columns.push(TableColumn { name: arg_name, ty });
    }
    let mut declaration = TypeSpelling::render(|q| {
        format!(
            "CREATE FUNCTION {} ({}) RETURNS {}",
            spelling.spelling(q),
            args.iter()
                .map(|a| a.spelling(q))
                .collect::<Vec<_>>()
                .join(", "),
            result.spelling(q)
        )
    });
    let body = match &function.function_body {
        None => FunctionBody::External {},
        Some(CreateFunctionBody::AsBeforeOptions {
            link_symbol: None, ..
        }) => {
            let parameters_sql = if source_args.is_empty() {
                "__unused__ INT".into()
            } else {
                source_args.join(", ")
            };
            let text = format!(
                "CREATE TABLE FELDERA_SYNTHESIZED_TABLE({parameters_sql});\nCREATE VIEW FELDERA_SYNTHESIZED_VIEW AS SELECT\n{}\n\nFROM FELDERA_SYNTHESIZED_TABLE;",
                tokens.function_body_text()?
            );
            let (body, expression) = bind_body(program, &name.name, &columns, text, return_type)?;
            declaration.quoted.push_str(" AS ");
            declaration.quoted.push_str(&expression.quoted);
            declaration.diagnostic.push_str(" AS ");
            declaration.diagnostic.push_str(&expression.diagnostic);
            body
        }
        _ => return Err(unsupported("expected a scalar SQL function body")),
    };
    let diagnostic = diagnostic_source(&tokens.coordinates(ident.span)?, &spelling.diagnostic);
    let function = graph::insert_operator(
        program,
        OperatorObject::Function {
            name: name.name,
            return_type,
            parameters,
            generated: matches!(body, FunctionBody::ObjectSql { .. }),
            origin: diagnostic.origin.clone(),
            diagnostic,
            body,
        },
    );
    let source = StatementText {
        pretty: declaration.quoted,
        diagnostic: declaration.diagnostic,
        position: tokens.range()?,
    }
    .source("CREATE_FUNCTION");
    Ok(Statement::CreateFunction { source, function })
}

/// Bind in the same synthetic source that a checkpoint exposes to diagnostics.
/// Its input contains only the declared parameters, even for niladic functions.
fn bind_body(
    program: &mut Program,
    name: &str,
    columns: &[TableColumn],
    text: String,
    return_type: TypeId,
) -> Result<(FunctionBody, TypeSpelling), Failure> {
    let parsed = crate::parse_feldera(&text).map_err(parse_failure)?;
    let Some(ParsedStatement::Upstream(view)) = parsed.get(1) else {
        return Err(unsupported("expected generated function view"));
    };
    let Upstream::CreateView(view) = view.as_ref() else {
        return Err(unsupported("expected generated function view"));
    };
    let [SelectItem::UnnamedExpr(expr)] = view
        .query
        .body
        .as_select()
        .map(|s| s.projection.as_slice())
        .unwrap_or_default()
    else {
        return Err(unsupported("expected one SQL function expression"));
    };
    let lines: Vec<_> = feldera_sql_source::source_lines(&text).collect();
    let tokens = DeclarationTokens::single(&text, &lines)?;
    let projection = bind_field(
        program,
        expr,
        None,
        ColumnReferences {
            written_only: true,
            ..super::ColumnReferences::validated(columns, "feldera_synthesized_table")
        },
        &tokens,
        0,
    )?;
    let types = &mut program.table.type_table;
    let declared = &types.types[return_type.0 as usize];
    let actual = &types.types[projection.value.ty().0 as usize];
    if declared.kind != actual.kind || (actual.nullable && !declared.nullable) {
        return Err(unsupported(format!(
            "return type of SQL function {name} differs from its declaration"
        )));
    }
    let TypeKind::Row { fields, .. } =
        graph::row_kind(columns.iter().map(|c| (c.name.name.as_str(), c.ty)))
    else {
        unreachable!()
    };
    let row = graph::insert_type(
        types,
        SqlType {
            nullable: false,
            origin: Origin::Absent {},
            kind: TypeKind::Row {
                fields,
                struct_kind: StructKind::FullyQualified,
            },
        },
    );
    let source = SourceId(types.sources.len() as u32);
    types.sources.push(Source {
        name: format!("function {name} (generated)"),
        text,
    });
    let owner = InputOwner::Function {
        function: program.table.functions,
    };
    program.table.functions += 1;
    program.producers.function_rows.push(row);
    let input = InputEnvironmentId(program.table.environments.len() as u32);
    program
        .table
        .environments
        .push(InputEnvironment { owner, row });
    let environment = EnvironmentId(program.expressions.environments.len() as u32);
    program.expressions.environments.push(Environment {
        input,
        correlations: vec![],
        source: SourceContext::Present { source },
    });
    let root = graph::append_table_expression(program, input, &projection.value);
    let body = FunctionBody::ObjectSql {
        environment,
        root,
        source: FunctionSource::Captured { source },
    };
    Ok((
        body,
        TypeSpelling {
            quoted: projection.pretty,
            diagnostic: projection.diagnostic,
        },
    ))
}

/// Resolve a call to the same operator object as its declaration. Parameters
/// are evaluated in the caller's scope and the body keeps its own environment.
pub(super) fn call(
    program: &mut Program,
    name: &sqlparser_064::ast::Ident,
    args: &[&crate::Expr],
    scope: ColumnReferences,
    tokens: &DeclarationTokens,
    position: feldera_sql_rel_model::relation_metadata::Coordinates,
) -> Result<Option<(super::ProjectValue, String, String)>, Failure> {
    let (name, _) = identifier(name);
    let display = name.name.to_uppercase();
    let found = program
        .expressions
        .operator_objects
        .iter()
        .enumerate()
        .find_map(|(i, op)| match op {
            OperatorObject::Function {
                name: declared,
                parameters,
                return_type,
                ..
            } if declared == &name.name => Some((
                feldera_sql_rel_model::operators::OperatorObjectId(i as u32),
                parameters.iter().map(|p| p.ty).collect::<Vec<_>>(),
                *return_type,
            )),
            _ => None,
        });
    let Some((object, parameters, ty)) = found else {
        return Ok(None);
    };
    if args.len() != parameters.len() {
        return Err(unsupported(format!(
            "incorrect argument count for {}",
            name.name
        )));
    }
    let mut arguments = Vec::with_capacity(args.len());
    let mut pretty = Vec::with_capacity(args.len());
    let mut diagnostic = Vec::with_capacity(args.len());
    for (arg, parameter) in args.iter().zip(parameters) {
        let (value, arg_sql, arg_diagnostic) =
            super::bind_operand(program, arg, scope, tokens)?.expression;
        let types = &program.table.type_table.types;
        if types[value.ty().0 as usize].kind != types[parameter.0 as usize].kind
            || (types[value.ty().0 as usize].nullable && !types[parameter.0 as usize].nullable)
        {
            return Err(unsupported(format!(
                "argument type mismatch in function {}",
                name.name
            )));
        }
        arguments.push(value.into());
        pretty.push(arg_sql);
        diagnostic.push(arg_diagnostic);
    }
    Ok(Some((
        super::ProjectValue::Function {
            object,
            arguments,
            ty,
            position: feldera_sql_rel_model::expression_objects::ObjectPosition::user(position),
        },
        format!("{display}({})", pretty.join(", ")),
        format!("{display}({})", diagnostic.join(", ")),
    )))
}
