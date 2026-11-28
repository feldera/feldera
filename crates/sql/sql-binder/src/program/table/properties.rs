//! Bind table properties in declaration order and retain their source positions.

use super::super::{StatementText, source::DeclarationTokens, source_origin};
use crate::{CompilerDiagnostic, DiagnosticKind, Failure, projection_diagnostic, unsupported};
use feldera_sql_rel_model::catalog::{Property, PropertyError, TableProperties};
use sqlparser_064::{
    ast::{CreateTableOptions, Expr, Ident, ObjectNamePart, SqlOption, Value, ValueWithSpan},
    tokenizer::Span,
};
use std::collections::HashMap;

struct Entry<'a> {
    key: &'a Ident,
    value: &'a ValueWithSpan,
    text: &'a str,
}

impl<'a> Entry<'a> {
    fn parse(option: &'a SqlOption) -> Result<Self, Failure> {
        let SqlOption::KeyValue {
            key,
            value: Expr::Value(value),
        } = option
        else {
            return Err(unsupported("expected string literals in table properties"));
        };
        let [ObjectNamePart::Identifier(key)] = key.0.as_slice() else {
            return Err(unsupported("expected a literal property name"));
        };
        let Value::SingleQuotedString(text) = &value.value else {
            return Err(unsupported("expected a quoted table property value"));
        };
        if key.quote_style != Some('\'') {
            return Err(unsupported("expected a quoted table property name"));
        }
        Ok(Self { key, value, text })
    }

    fn catalog_property(&self, tokens: &DeclarationTokens<'_>) -> Result<Property, Failure> {
        Ok(Property {
            name: self.key.value.clone(),
            value: self.text.into(),
            key_position: source_origin(&tokens.coordinates(self.key.span)?),
            value_position: source_origin(&tokens.coordinates(self.value.span)?),
        })
    }
}

fn validate(entries: &[Entry<'_>], sql: &str) -> Result<(), Failure> {
    let mut messages = Vec::new();
    let mut first_span = None;
    let mut report = |span, kind, text: &str| {
        let diagnostic = projection_diagnostic(sql, span, kind, text)
            .ok_or_else(|| unsupported("invalid table property position"))?;
        messages.push(diagnostic);
        first_span.get_or_insert(span);
        Ok::<_, Failure>(())
    };
    // Duplicate checking precedes value checking. Each second declaration has
    // its own location, while Java reports the original declaration only once.
    let mut first = HashMap::<&str, (Span, bool)>::new();
    for entry in entries {
        use std::collections::hash_map::Entry;
        match first.entry(&entry.key.value) {
            Entry::Vacant(key) => {
                key.insert((entry.key.span, false));
            }
            Entry::Occupied(mut key) => {
                let message = format!("property '{}' already declared", entry.key.value);
                report(entry.key.span, DiagnosticKind::DuplicateKey, &message)?;
                let (previous, reported) = key.get_mut();
                if !*reported {
                    report(
                        *previous,
                        DiagnosticKind::DuplicateKey,
                        "Previous declaration",
                    )?;
                    *reported = true;
                }
            }
        }
    }
    let mut settings = TableProperties::default();
    let mut invalid_value = false;
    for entry in entries {
        match settings.apply(&entry.key.value, entry.text) {
            Ok(()) => (),
            Err(PropertyError::Unsupported(message)) => return Err(unsupported(message)),
            Err(PropertyError::Invalid(message)) => {
                report(entry.key.span, DiagnosticKind::CompilationError, &message)?;
                invalid_value = true;
                break;
            }
        }
    }
    let Some(span) = first_span else {
        return Ok(());
    };
    if !invalid_value {
        messages.push(
            CompilerDiagnostic::at(
                Default::default(),
                &[],
                false,
                "Compilation error",
                "Stopping compilation due to errors",
            )
            .map_err(unsupported)?,
        );
    }
    let mut messages = messages.into_iter();
    let primary = messages.next().expect("recorded first property error");
    Err(Failure {
        category: "invalid_table_property",
        message: primary.message.clone(),
        span: Some(crate::span(span)),
        compiler_diagnostic: Some(Box::new(primary)),
        related_diagnostics: messages.collect(),
        diagnostic_span: None,
    })
}

pub(super) fn bind(
    options: &CreateTableOptions,
    tokens: &DeclarationTokens<'_>,
    statement: &mut StatementText,
) -> Result<Option<Vec<Property>>, Failure> {
    let options = match options {
        CreateTableOptions::None => return Ok(None),
        CreateTableOptions::With(options) => options,
        _ => return Err(unsupported("expected table WITH properties")),
    };
    let entries = options
        .iter()
        .map(Entry::parse)
        .collect::<Result<Vec<_>, _>>()?;
    validate(&entries, tokens.sql)?;
    let clauses = entries
        .iter()
        .map(|e| format!("{} = {}", e.key, e.value))
        .collect::<Vec<_>>();
    let suffix = format!(" WITH ({})", clauses.join(", "));
    statement.pretty.push_str(&suffix);
    statement.diagnostic.push_str(&suffix);
    // The S1 writer orders the catalog map by name after printing the SQL.
    let mut properties = entries
        .iter()
        .map(|e| e.catalog_property(tokens))
        .collect::<Result<Vec<_>, _>>()?;
    properties.sort_unstable_by(|a, b| a.name.cmp(&b.name));
    Ok(Some(properties))
}
