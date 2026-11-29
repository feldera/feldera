//! Render the public SQL messages saved in a compiler checkpoint.

use feldera_sql_source::SourceRange;
use serde::Deserialize;
use serde_json::{json, Value};
use std::error::Error;

#[derive(Deserialize)]
struct Message<'a> {
    range: SourceRange,
    warning: bool,
    #[serde(rename = "type")]
    error_type: &'a str,
    message: &'a str,
}

pub fn render(messages: &Value, source: &Value) -> Result<Value, Box<dyn Error>> {
    let lines = Vec::<&str>::deserialize(source)?;
    let messages = Vec::<Message>::deserialize(messages)?;
    let mut result = Vec::with_capacity(messages.len());
    for message in messages {
        let mut public = json!(message.range);
        public["warning"] = message.warning.into();
        public["error_type"] = message.error_type.into();
        public["message"] = message.message.into();
        public["snippet"] = message.range.snippet(&lines)?.into();
        result.push(public);
    }
    Ok(result.into())
}

/// Emit the structured message used by the platform for a raw SQL parse failure.
pub fn syntax(sql: &str) -> Result<Option<Value>, Box<dyn Error>> {
    let Some(diagnostic) = feldera_sql_parser::syntax_diagnostic(sql)? else {
        return Ok(None);
    };
    let lines: Vec<_> = sql.split('\n').collect();
    let range = diagnostic
        .span
        .and_then(|s| {
            let start = (s.start.line, s.start.column);
            let end = (s.end.line, s.end.column);
            if diagnostic.utf16_columns {
                SourceRange::from_utf16_span(start, end)
            } else {
                SourceRange::from_character_span(&lines, start, end)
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

pub(super) fn binding_messages(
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
