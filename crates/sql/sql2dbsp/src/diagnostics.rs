//! Render the public SQL messages saved in a compiler checkpoint.

use feldera_sql_source::SourceRange;
use serde::{ser::SerializeSeq, Deserialize, Serializer};
use serde_json::{json, Value};
use std::{collections::BTreeSet, error::Error, io::Write};

#[derive(Deserialize)]
struct Message<'a> {
    range: SourceRange,
    warning: bool,
    #[serde(rename = "type")]
    error_type: &'a str,
    message: &'a str,
}

impl Message<'_> {
    fn public(&self, lines: &[&str]) -> Result<Value, Box<dyn Error>> {
        let mut public = json!(self.range);
        public["warning"] = self.warning.into();
        public["error_type"] = self.error_type.into();
        public["message"] = self.message.into();
        public["snippet"] = self.range.snippet(lines)?.into();
        Ok(public)
    }
}

pub fn render(messages: &Value, source: &Value) -> Result<Value, Box<dyn Error>> {
    let lines = Vec::<&str>::deserialize(source)?;
    let messages = Vec::<Message>::deserialize(messages)?;
    messages
        .iter()
        .map(|message| message.public(&lines))
        .collect()
}

/// A wide source line can occur in many snippets. Keep only the current
/// rendered message while writing the public diagnostics array.
pub fn write(
    mut output: impl Write,
    messages: &Value,
    source: &Value,
) -> Result<(), Box<dyn Error>> {
    let lines = Vec::<&str>::deserialize(source)?;
    let messages = messages
        .as_array()
        .ok_or("expected an array of diagnostics")?;
    let mut serializer = serde_json::Serializer::new(&mut output);
    let mut array = serializer.serialize_seq(Some(messages.len()))?;
    for entry in messages {
        array.serialize_element(&Message::deserialize(entry)?.public(&lines)?)?;
    }
    array.end()?;
    writeln!(output)?;
    output.flush()?;
    Ok(())
}

/// Apply the SQL warning settings and publish front-end and optimizer messages
/// in compiler order. The writer materializes one source snippet at a time.
pub fn write_optimized(
    directory: &std::path::Path,
    mut messages: Value,
    lines: &Value,
    warnings: Vec<feldera_sql_expr::SimplifyWarning>,
    policy: &feldera_sql_rel_model::diagnostics::WarningPolicy,
) -> Result<(), Box<dyn Error>> {
    let entries = messages.as_array_mut().ok_or("missing diagnostics")?;
    // Several optimizer passes may visit one expression. The reference
    // compiler reports the first occurrence in this optimization context.
    let mut reported = BTreeSet::new();
    for warning in &warnings {
        if policy.suppresses(warning.kind) {
            continue;
        }
        if !reported.insert((warning.position, warning.kind, warning.message.as_str())) {
            continue;
        }
        if policy.promotes() {
            return Err(format!("{}: {}", warning.kind, warning.message).into());
        }
        entries.push(json!({
            "range": warning.position,
            "warning": true,
            "type": warning.kind,
            "message": warning.message,
        }));
    }
    let file = std::fs::File::create_new(directory.join("diagnostics.json"))?;
    write(std::io::BufWriter::new(file), &messages, lines)
}

/// Emit the structured message used by the platform for a raw SQL parse failure.
pub fn syntax(sql: &str) -> Result<Option<Value>, Box<dyn Error>> {
    let Some(diagnostic) = feldera_sql_parser::syntax_diagnostic(sql)? else {
        return Ok(None);
    };
    let index = feldera_sql_source::SourceIndex::from_lines(sql.split('\n'));
    let lines = index.lines();
    let range = diagnostic
        .span
        .and_then(|s| {
            let start = (s.start.line, s.start.column);
            let end = (s.end.line, s.end.column);
            if diagnostic.utf16_columns {
                SourceRange::from_utf16_span(start, end)
            } else {
                SourceRange::from_character_span(&index, start, end)
            }
        })
        .unwrap_or_default();
    let mut message = json!(range);
    message["warning"] = false.into();
    message["error_type"] = diagnostic.error_type.into();
    message["message"] = diagnostic.message.into();
    // Java keeps CR in source lines and drops trailing empty strings from split.
    let visible = lines
        .iter()
        .rposition(|line| !line.is_empty())
        .map_or(0, |i| i + 1);
    let lines = &lines[..visible];
    message["snippet"] = if diagnostic.utf16_columns {
        range.decoded_literal_snippet(lines)?
    } else {
        range.snippet(lines)?
    }
    .into();
    Ok(Some(message))
}

pub fn binding_messages(
    sql: &str,
    failure: &feldera_sql_binder::Failure,
) -> Result<Vec<Value>, Box<dyn Error>> {
    if failure.is_parse_error() {
        Ok(syntax(sql)?.into_iter().collect())
    } else {
        Ok(failure
            .compiler_diagnostics()
            .map(serde_json::to_value)
            .collect::<Result<_, _>>()?)
    }
}

/// Validate declarations before physical lowering inlines calls or removes unused tables.
pub fn initializer_errors(
    circuit: &feldera_sql_ir::Circuit,
    source: &str,
) -> Result<Vec<Value>, Box<dyn Error>> {
    use feldera_sql_ir::{Field, NodeId};
    use feldera_sql_opt::NondeterministicInitializer;

    let findings = feldera_sql_opt::nondeterministic_initializers(circuit)?;
    if findings.is_empty() {
        return Ok(Vec::new());
    }
    let lines = feldera_sql_source::source_lines(source.trim_end_matches('\n')).collect::<Vec<_>>();
    let operator = |id| {
        circuit
            .node(NodeId::Outer(id))
            .ok_or("missing initializer declaration")
    };
    let inner = |id| circuit.node(id).ok_or("missing function item");
    let mut errors = Vec::with_capacity(findings.len());
    for finding in findings {
        let (position, class, message) = match finding {
            NondeterministicInitializer::Function { declaration } => {
                let item = inner(operator(declaration)?.edge("item")?)?;
                let function = inner(item.edge("function")?)?;
                let name = function
                    .data("name")
                    .and_then(Value::as_str)
                    .ok_or("missing function name")?;
                (
                    function.field("position"),
                    "Non-deterministic UDF",
                    format!("Non-deterministic user-defined functions are not supported: '{name}'"),
                )
            }
            NondeterministicInitializer::Default { source, column } => {
                let Some(Field::Object(metadata)) = operator(source)?.field("metadata") else {
                    return Err("missing table metadata".into());
                };
                let Some(Field::Array(columns)) = metadata.get("columnMetadata") else {
                    return Err("missing column metadata".into());
                };
                let Some(Field::Object(column)) = columns.get(column) else {
                    return Err("missing default column".into());
                };
                let name = column
                    .get("name")
                    .ok_or("missing default column name")?
                    .identifier()?;
                (column.get("defaultValuePosition"), "Non-deterministic initializer",
                 format!("Default value for column '{name}' must be a compile-time constant.\nSee https://github.com/feldera/feldera/issues/2051"))
            }
        };
        let range = position
            .ok_or("missing initializer position")?
            .source_range()?;
        errors.push(
            Message {
                range,
                warning: false,
                error_type: class,
                message: &message,
            }
            .public(&lines)?,
        );
    }
    Ok(errors)
}

/// Advisory front-end result for editors. A valid SQL construct outside the
/// binder's coverage needs a different verdict from a located compiler error.
pub fn preview(
    mode: feldera_sql_binder::CompilationMode<'_>,
    sql: &str,
) -> Result<Value, Box<dyn Error>> {
    match mode.preview_schema_and_diagnostics(sql) {
        Ok((schema, messages)) => {
            Ok(json!({"advisory":true, "status":"bound", "schema":schema, "messages":messages}))
        }
        Err(failure) => {
            let messages = binding_messages(sql, &failure)?;
            if messages.is_empty() {
                Ok(
                    json!({"advisory":true, "status":"unsupported", "reason":failure.to_string(), "messages":[]}),
                )
            } else {
                Ok(json!({"advisory":true, "status":"error", "messages":messages}))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::syntax;

    #[test]
    fn quoted_array_grammar_and_literal_value_errors_use_different_sources() {
        let malformed = syntax("SELECT ARRAY '{1,{2}}'").unwrap().unwrap();
        assert_eq!(malformed["start_column"], 14);
        let sql = "\n  SELECT ARRAY '{0, X''?''}'";
        let invalid = syntax(sql).unwrap().unwrap();
        assert_eq!(invalid["start_line_number"], 1);
        assert_eq!(invalid["start_column"], 5);
        assert_eq!(invalid["end_column"], 8);
        assert_eq!(
            invalid["snippet"],
            "    1|\n          ^^^^\n    2|  SELECT ARRAY '{0, X''?''}'\n"
        );
    }

    #[test]
    fn duplicate_properties_report_redeclarations_before_value_errors() {
        let sql = "CREATE TABLE t(x INT) WITH (\n 'append_only'='bad',\n 'append_only'='true',\n 'append_only'='false')";
        let result = super::preview(feldera_sql_binder::Engine::Gen2.batch(), sql).unwrap();
        let messages = result["messages"].as_array().unwrap();
        let actual: Vec<_> = messages
            .iter()
            .map(|m| {
                (
                    m["error_type"].as_str().unwrap(),
                    m["start_line_number"].as_u64().unwrap(),
                )
            })
            .collect();
        assert_eq!(
            actual,
            [
                ("Duplicate key", 3),
                ("Duplicate key", 2),
                ("Duplicate key", 4),
                ("Compilation error", 2)
            ]
        );
        assert_eq!(messages[1]["message"], "Previous declaration");
        let result = super::preview(
            feldera_sql_binder::Engine::Gen2.batch(),
            &sql.replace("'bad'", "'true'"),
        )
        .unwrap();
        let last = result["messages"].as_array().unwrap().last().unwrap();
        assert_eq!(last["message"], "Stopping compilation due to errors");
        assert_eq!(last["snippet"], "");
    }

    #[test]
    fn repeated_column_attributes_report_the_second_declaration() {
        for (attributes, column, end) in [
            ("DEFAULT 1 DEFAULT (2+3)", 19, 23),
            ("PRIMARY KEY PRIMARY   KEY", 13, 25),
            ("LATENESS 1 LATENESS 2", 21, 21),
        ] {
            let sql = format!("CREATE TABLE t(x INT\n{attributes})");
            let msg = syntax(&sql).unwrap().expect("duplicate column attribute");
            assert_eq!(msg["error_type"], "Compilation error");
            assert_eq!(msg["start_line_number"], 2);
            assert_eq!(msg["start_column"], column, "{sql}");
            assert_eq!(msg["end_column"], end, "{sql}");
        }
    }

    #[test]
    fn eof_uses_the_last_utf16_column_and_the_original_source_lines() {
        for (tail, line, column) in [("", 1, 29), (" ", 1, 30), ("\r\n", 1, 31), ("\n\n", 2, 1)] {
            let source = format!("SELECT '🦀' FETCH FIRST 1 ROW{tail}");
            let message = syntax(&source).unwrap().unwrap();
            assert_eq!(message["start_line_number"], line);
            assert_eq!(message["start_column"], column, "{source:?}");
            if tail == "\n\n" {
                assert_eq!(message["snippet"], "");
            }
        }
    }
}
