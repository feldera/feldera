//! Validate the processor declaration embedded in an input or output connector.

use crate::{ConfigDocument, ConnectorError};
use regex::Regex;
use serde_json::Value;
use std::sync::LazyLock;

pub(super) enum Processor {
    Pre,
    Post,
}

impl Processor {
    fn name(&self) -> &'static str {
        match self {
            Self::Pre => "preprocessor",
            Self::Post => "postprocessor",
        }
    }

    pub(super) fn validate(
        &self,
        doc: &ConfigDocument,
        connector: &Value,
        path: &str,
        table: bool,
        object: &str,
    ) -> Option<ConnectorError> {
        let key = self.name();
        let config = connector.get(key)?;
        let pre = matches!(self, Self::Pre);
        let title = if pre { "Preprocessor" } else { "Postprocessor" };
        let error = |position, message| {
            Some(ConnectorError {
                position,
                category: "Compilation error",
                message,
            })
        };
        if pre != table {
            let kind = if pre { "table" } else { "view" };
            return error(
                None,
                format!("{key:?} property for {object} must be attached to a {kind}"),
            );
        }
        let path = format!("{path}/{key}");
        let Some(items) = config.as_array() else {
            return error(
                doc.locations.key(&path),
                format!("{key:?} property for {object} must be an array"),
            );
        };
        let [item] = items.as_slice() else {
            return error(
                doc.locations.key(&path),
                format!("{key:?} property for {object} must be an array with exactly 1 element"),
            );
        };
        let path = format!("{path}/0");
        let field = |key| doc.locations.value(&format!("{path}/{key}"));
        let Some(name) = item.get("name") else {
            return error(
                doc.locations.key(&path),
                format!("{title} must have a field \"name\""),
            );
        };
        let Some(name) = name.as_str() else {
            return error(
                field("name"),
                format!("{title} field \"name\" must be a string"),
            );
        };
        // Java's connector contract permits letters, decimal digits and underscores.
        // Identifiers such as a Rust keyword are accepted by the SQL validator.
        static IDENTIFIER: LazyLock<Regex> =
            LazyLock::new(|| Regex::new(r"\A[\p{L}_][\p{L}\p{Nd}_]*\z").unwrap());
        if !IDENTIFIER.is_match(name) {
            return error(
                field("name"),
                format!(
                    "The value of {title} field \"name\": {name:?} must be a legal Rust identifier"
                ),
            );
        }
        if pre {
            match item.get("message_oriented") {
                None => {
                    return error(
                        doc.locations.key(&path),
                        "Preprocessor must have a field \"message_oriented\"".into(),
                    )
                }
                Some(Value::Bool(_)) => {}
                Some(_) => {
                    return error(
                        field("message_oriented"),
                        "Preprocessor field \"message_oriented\" must be a Boolean value".into(),
                    )
                }
            }
        }
        if !item.get("config").is_some_and(Value::is_object) {
            return error(
                field("config"),
                format!("{title} field \"config\" must be a JSON object"),
            );
        }
        None
    }
}
