//! Bind table properties in declaration order and retain their source positions.

use super::super::{source::DeclarationTokens, source_origin};
use crate::{CompilerDiagnostic, DiagnosticKind, Failure, projection_diagnostic, unsupported};
use feldera_sql_catalog::{ConfigDocument, ConnectorTarget};
use feldera_sql_rel_model::catalog::{Property, PropertyError, TableProperties};
use feldera_sql_rel_model::{diagnostics::FrontendWarning, source::Origin};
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

fn connector_position(
    origin: &feldera_sql_rel_model::relation_metadata::Coordinates,
    point: feldera_sql_catalog::Position,
) -> feldera_sql_source::SourceRange {
    if point.start_line_number == 0 {
        feldera_sql_source::SourceRange::default()
    } else {
        let line = origin.line as i32 + point.start_line_number as i32 - 1;
        let col = point.start_column as i32
            + if point.start_line_number == 1 {
                origin.column as i32
            } else {
                0
            };
        feldera_sql_source::SourceRange {
            start_line_number: line,
            end_line_number: line,
            start_column: col,
            end_column: col,
        }
    }
}

fn connector_diagnostics(
    entry: &Entry<'_>,
    tokens: &DeclarationTokens<'_>,
    target: ConnectorTarget<'_>,
    name: &str,
) -> Result<Vec<FrontendWarning>, Failure> {
    let document = ConfigDocument::parse(entry.text).map_err(unsupported)?;
    let validation = document
        .validate_connectors(target, name)
        .map_err(unsupported)?;
    let diagnostics = validation.diagnostics;
    let origin = tokens.coordinates(entry.value.span)?;
    let context = source_origin(&tokens.range()?);
    let mut warnings = Vec::new();
    let has_errors = validation.error.is_some() || diagnostics.iter().any(|d| !d.warning);
    let mut messages = Vec::new();
    let lines: Vec<_> = feldera_sql_source::source_lines(tokens.sql).collect();
    for d in diagnostics {
        let range = connector_position(&origin, d.position);
        if has_errors {
            messages.push(
                CompilerDiagnostic::at(range, &lines, d.warning, d.category, &d.message)
                    .map_err(unsupported)?,
            );
        } else {
            let position = if range.start_line_number == 0 {
                Origin::Absent {}
            } else {
                let point = feldera_sql_rel_model::source::Position {
                    line: range.start_line_number as u32,
                    column: range.start_column as u32,
                };
                Origin::Source {
                    source: super::super::USER,
                    start: point,
                    end: point,
                }
            };
            warnings.push(FrontendWarning {
                context: context.clone(),
                range: position,
                continuation: false,
                category: d.category.into(),
                message: d.message,
            });
        }
    }
    if has_errors {
        if let Some(error) = validation.error {
            let range = if let Some(point) = error.position {
                connector_position(&origin, point)
            } else {
                feldera_sql_source::SourceRange {
                    start_line_number: origin.line as i32,
                    start_column: origin.column as i32,
                    end_line_number: origin.end_line as i32,
                    end_column: origin.end_column as i32,
                }
            };
            messages.push(
                CompilerDiagnostic::at(range, &lines, false, error.category, &error.message)
                    .map_err(unsupported)?,
            );
        } else {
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
        let message = messages
            .iter()
            .find(|d| !d.warning)
            .expect("reported connector error")
            .message
            .clone();
        let mut messages = messages.into_iter();
        return Err(Failure {
            category: "invalid_connector",
            message,
            span: Some(crate::span(entry.value.span)),
            compiler_diagnostic: messages.next().map(Box::new),
            related_diagnostics: messages.collect(),
            diagnostic_span: None,
        });
    }
    Ok(warnings)
}

fn validate(
    entries: &[Entry<'_>],
    tokens: &DeclarationTokens<'_>,
    target: ConnectorTarget<'_>,
    name: &str,
) -> Result<Vec<FrontendWarning>, Failure> {
    let sql = tokens.sql;
    let mut warnings = Vec::new();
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
        if entry.key.value == "connectors" {
            warnings.extend(connector_diagnostics(entry, tokens, target, name)?);
            continue;
        }
        if !target.is_table() {
            return Err(unsupported("unsupported view property"));
        }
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
        return Ok(warnings);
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

pub(in crate::program) struct BoundProperties {
    pub(in crate::program) entries: Option<Vec<Property>>,
    pub(in crate::program) suffix: String,
    pub(in crate::program) warnings: Vec<FrontendWarning>,
}

pub(in crate::program) fn bind(
    options: &CreateTableOptions,
    tokens: &DeclarationTokens<'_>,
    target: ConnectorTarget<'_>,
    name: &str,
) -> Result<BoundProperties, Failure> {
    let options = match options {
        CreateTableOptions::None => {
            return Ok(BoundProperties {
                entries: None,
                suffix: String::new(),
                warnings: Vec::new(),
            });
        }
        CreateTableOptions::With(options) => options,
        _ => return Err(unsupported("expected table WITH properties")),
    };
    let entries = options
        .iter()
        .map(Entry::parse)
        .collect::<Result<Vec<_>, _>>()?;
    let warnings = validate(&entries, tokens, target, name)?;
    let clauses = entries
        .iter()
        .map(|e| format!("{} = {}", e.key, e.value))
        .collect::<Vec<_>>();
    let suffix = format!(" WITH ({})", clauses.join(", "));
    // The S1 writer orders the catalog map by name after printing the SQL.
    let mut properties = entries
        .iter()
        .map(|e| e.catalog_property(tokens))
        .collect::<Result<Vec<_>, _>>()?;
    properties.sort_unstable_by(|a, b| a.name.cmp(&b.name));
    Ok(BoundProperties {
        entries: Some(properties),
        suffix,
        warnings,
    })
}
