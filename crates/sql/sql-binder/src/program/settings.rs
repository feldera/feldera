//! Compile warning controls before binding any of the batch's declarations.
use super::{
    DeclarationTokens, Failure, ParsedStatement, Program, StatementText, Upstream, graph, table,
    unsupported,
};
use crate::{CompilerDiagnostic, Expr, Value};
use feldera_sql_rel_model::{
    diagnostics::{DiagnosticBoundary, WarningPolicy},
    expression_objects::ValueUse,
    input_uses::InputOwner,
    literals::LiteralValue,
    source::Origin,
    statements::Statement,
    types::{SqlType, TypeKind},
};
use sqlparser_064::ast::Set;
use std::collections::HashSet;

pub(super) fn register(
    program: &mut Program,
    statements: &[ParsedStatement],
    tokens: &[DeclarationTokens<'_>],
) -> Result<WarningPolicy, Failure> {
    let mut policy = WarningPolicy::default();
    let mut assigned = HashSet::new();
    let mut settings = Vec::new();
    for (statement, tokens) in statements.iter().zip(tokens) {
        let ParsedStatement::Upstream(statement) = statement else {
            continue;
        };
        let Upstream::Set(set) = statement.as_ref() else {
            continue;
        };
        let Set::SingleAssignment {
            scope: None,
            hivevar: false,
            variable,
            values,
        } = set
        else {
            return Err(unsupported("expected one SQL setting"));
        };
        let ident = crate::local_name(variable)?;
        let (name, spelling) = table::identifier(ident);
        if !WarningPolicy::supports(&name.name) || !assigned.insert(name.name.clone()) {
            return Err(unsupported("expected a distinct warning setting"));
        }
        let [Expr::Value(literal)] = values.as_slice() else {
            return Err(unsupported("expected a boolean warning setting"));
        };
        let Value::Boolean(enabled) = literal.value else {
            return Err(unsupported("expected a boolean warning setting"));
        };
        policy.set(&name.name, enabled);
        let ty = graph::insert_type(
            &mut program.table.type_table,
            SqlType {
                kind: TypeKind::Boolean {},
                nullable: false,
                origin: Origin::Absent {},
            },
        );
        let root = graph::append_literal(program, ty, LiteralValue::Boolean { value: enabled });
        let environment =
            graph::reserve_environment(program, |owner| matches!(owner, InputOwner::Constant {}))?;
        let values = program.expressions.value_uses.len() as u32;
        program.expressions.value_uses.push(ValueUse {
            environment,
            roots: vec![root],
        });
        let sql_value = if enabled { "TRUE" } else { "FALSE" };
        let mut source = StatementText {
            position: tokens.range()?,
            pretty: format!("SET {} = {sql_value}", spelling.spelling(true)),
            diagnostic: format!("SET {} = {sql_value}", spelling.spelling(false)),
        }
        .source("SET_OPTION");
        source.position_internal = None;
        settings.push(Statement::SetOption {
            source,
            name,
            values,
        });
    }
    program.diagnostics.before.splice(
        0..0,
        (0..settings.len()).map(|_| DiagnosticBoundary {
            context: Origin::Absent {},
            messages: Vec::new(),
        }),
    );
    program.statements.splice(0..0, settings);
    Ok(policy)
}

/// Apply SET to the warnings emitted at each phase of binding, keeping the
/// diagnostic order from the S1 timeline on both successful and failed binds.
pub(super) fn apply(
    program: &mut Program,
    policy: &WarningPolicy,
    failure: Option<Failure>,
) -> Result<(), Failure> {
    let failure = match failure {
        Some(failure) if failure.compiler_diagnostic.is_none() => return Err(failure),
        other => other,
    };
    let lines: Vec<_> = program
        .context
        .sources
        .lines
        .iter()
        .map(String::as_str)
        .collect();
    let mut messages = Vec::new();
    let mut terminal = Some("Stopping compilation due to errors");
    for (statement, boundary) in program
        .statements
        .iter()
        .zip(&mut program.diagnostics.before)
    {
        if policy.promotes()
            && !messages.is_empty()
            && matches!(statement, Statement::CreateTable { .. })
        {
            terminal = Some("aborting.");
            break;
        }
        boundary
            .messages
            .retain(|w| !policy.suppresses(&w.category));
        if failure.is_some() || policy.promotes() {
            for warning in &boundary.messages {
                messages.push(crate::schema::render_warning(
                    warning,
                    &lines,
                    !policy.promotes(),
                )?);
            }
        }
        if policy.promotes()
            && !messages.is_empty()
            && matches!(boundary.context, Origin::Absent {})
        {
            // Parser and type-spec warnings are reported before ordinary statements.
            terminal = None;
            break;
        }
        if policy.promotes()
            && let Statement::CreateTable { schema, .. } = statement
        {
            let schema = &program.catalog.schemas[*schema as usize];
            let properties = schema
                .table_properties()
                .map_err(|e| unsupported(e.message()))?;
            if let Some(warning) = schema.connector_warning(&properties)
                && !policy.suppresses(&warning.category)
            {
                messages.push(crate::schema::render_warning(&warning, &lines, false)?);
            }
        }
    }
    if let Some(mut failure) = failure {
        for mut d in failure
            .compiler_diagnostic
            .take()
            .map(|d| *d)
            .into_iter()
            .chain(failure.related_diagnostics.drain(..))
        {
            if d.warning && policy.suppresses(&d.error_type) {
                continue;
            }
            d.warning &= !policy.promotes();
            messages.push(d);
        }
        let mut diagnostics = messages.into_iter();
        failure.compiler_diagnostic = diagnostics.next().map(Box::new);
        failure.related_diagnostics = diagnostics.collect();
        return Err(failure);
    }
    if messages.is_empty() {
        return Ok(());
    }
    if let Some(message) = terminal {
        messages.push(
            CompilerDiagnostic::at(Default::default(), &[], false, "Compilation error", message)
                .map_err(unsupported)?,
        );
    }
    let mut diagnostics = messages.into_iter();
    let first = diagnostics.next().expect("promoted warning");
    Err(Failure {
        category: "promoted_warning",
        span: None,
        message: first.message.clone(),
        compiler_diagnostic: Some(Box::new(first)),
        related_diagnostics: diagnostics.collect(),
        diagnostic_span: None,
    })
}
