//! Disposable P0 experiment in compiler-local connector decoding. This is not
//! runtime configuration validation and does not connect to external services.

mod source;

use feldera_sql_catalog::{ConfigDocument, Position};
use serde::{Deserialize, Serialize};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Request {
    pub id: String,
    pub config_class: String,
    pub json: String,
    pub pointer: String,
    #[serde(default)]
    pub source: Option<source::Source>,
}

#[derive(Serialize)]
pub struct Response {
    pub id: String,
    pub compiler_bug: bool,
    pub warnings: Vec<Warning>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub accepted: Option<bool>,
}

#[derive(Serialize)]
pub struct Warning {
    pub warning: bool,
    pub continuation: bool,
    pub error_type: &'static str,
    pub message: String,
    pub position: Position,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub snippet: Option<String>,
}

pub struct Validator;
impl Validator {
    pub fn new() -> Result<Self, String> {
        Ok(Self)
    }

    pub fn validate(&self, request: Request) -> Result<Response, String> {
        if request.id.is_empty() {
            return Err("empty probe identity".into());
        }
        if !matches!(
            request.config_class.as_str(),
            "AvroEncoderConfig"
                | "AvroParserConfig"
                | "HttpOutputConfig"
                | "IcebergReaderConfig"
                | "KafkaInputConfig"
                | "PostgresReaderConfig"
        ) {
            return Err(format!(
                "unsupported P0 probe class {}",
                request.config_class
            ));
        }
        if request.json.len() > 1024 * 1024 {
            return Err("configuration exceeds 1 MiB prototype limit".into());
        }
        if request.source.as_ref().is_some_and(|source| {
            source.line == 0
                || source.column == 0
                || source.line > 1_000_000
                || source.column > 1_000_000
                || source.program.len() > 2 * 1024 * 1024
        }) {
            return Err("invalid or oversized SQL source origin".into());
        }
        let document = ConfigDocument::parse(&request.json)?;
        let mut warnings: Vec<_> = document
            .validate_config(&request.config_class, &request.pointer)?
            .into_iter()
            .map(|d| Warning {
                warning: d.warning,
                continuation: false,
                error_type: d.category,
                message: d.message,
                position: d.position,
                snippet: None,
            })
            .collect();
        let accepted = request.source.map(|source| source.apply(&mut warnings));
        Ok(Response {
            id: request.id,
            compiler_bug: false,
            warnings,
            accepted,
        })
    }
}
