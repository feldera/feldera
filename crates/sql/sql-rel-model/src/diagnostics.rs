//! Accepted frontend warnings interleaved with statement lowering. The timeline
//! contains no lowering diagnostics: those must be produced by the consumer.
use crate::{
    TypeId, TypeTable, ValidationError, ValidationLimits,
    source::{Origin, SourceId},
};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

type Result<T> = std::result::Result<T, ValidationError>;
fn require(condition: bool, message: &'static str) -> Result<()> {
    if condition {
        Ok(())
    } else {
        Err(ValidationError {
            path: "diagnostics".into(),
            message,
        })
    }
}

#[derive(Clone, Debug, Deserialize, Eq, JsonSchema, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct FrontendDiagnostics {
    pub before: Vec<DiagnosticBoundary>,
    pub after: DiagnosticBoundary,
}

#[derive(Clone, Debug, Deserialize, Eq, JsonSchema, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct DiagnosticBoundary {
    pub context: Origin,
    pub messages: Vec<FrontendWarning>,
}

#[derive(Clone, Debug, Deserialize, Eq, JsonSchema, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct FrontendWarning {
    pub context: Origin,
    pub range: Origin,
    pub continuation: bool,
    #[serde(rename = "type")]
    pub category: String,
    pub message: String,
}

pub fn floating_type(types: &TypeTable, ty: TypeId) -> Option<&'static str> {
    use crate::types::TypeKind;
    use std::collections::HashSet;

    // Multiple fields can reference the same type. Visit each definition once
    // even when nested map keys and values share their entire representation.
    let mut pending = vec![ty];
    let mut seen = HashSet::new();
    while let Some(next) = pending.pop() {
        if !seen.insert(next) {
            continue;
        }
        match &types.types[next.0 as usize].kind {
            TypeKind::Float { .. } => {
                return Some(match &types.types[ty.0 as usize].kind {
                    TypeKind::Float { flavor } => flavor.sql_name(),
                    TypeKind::Map { .. } => "MAP",
                    TypeKind::Array { .. } => "ARRAY",
                    _ => "ROW",
                });
            }
            TypeKind::Row { fields, .. } => pending.extend(fields.iter().map(|f| f.ty)),
            TypeKind::Array { element, .. } => pending.push(*element),
            TypeKind::Map { key, value } => pending.extend([key, value]),
            TypeKind::Named { representation, .. } => pending.push(*representation),
            _ => {}
        }
    }
    None
}

pub fn floating_subject(name: &str) -> String {
    match name {
        "ARRAY" | "ROW" | "MAP" => format!("{name} values containing floating point values"),
        _ => format!("floating point values of type {name}"),
    }
}

pub fn floating_equality_message(construct: &str, subject: &str) -> String {
    format!(
        "'{construct}' compares {subject} for equality.\nSee https://docs.feldera.com/sql/comparisons#comparing-floating-point-values"
    )
}

impl FrontendDiagnostics {
    pub(crate) fn validate(
        &self,
        statements: usize,
        types: &TypeTable,
        limits: ValidationLimits,
    ) -> Result<()> {
        require(
            self.before.len() == statements,
            "diagnostic boundaries differ from statement count",
        )?;
        let mut messages = limits.types;
        let mut bytes = limits.source_bytes;
        let lines: Vec<usize> = types.sources.first().map_or_else(Vec::new, |source| {
            source
                .text
                .split('\n')
                .map(|line| line.encode_utf16().count())
                .collect()
        });
        let origin = |value: &Origin| {
            require(
                value.source().is_none_or(|source| source == SourceId(0)),
                "diagnostics must use the user source",
            )?;
            types.origin(value, "diagnostics.origin")?;
            if let Origin::Source { start, end, .. } | Origin::Generated { start, end, .. } = value
            {
                for position in [start, end] {
                    if position.line != 0 {
                        let length = lines.get(position.line as usize - 1);
                        require(
                            length.is_some_and(|length| position.column as usize <= length + 1),
                            "diagnostic position is outside its source",
                        )?;
                    }
                }
            }
            Ok(())
        };
        for boundary in self.before.iter().chain(std::iter::once(&self.after)) {
            origin(&boundary.context)?;
            for warning in &boundary.messages {
                require(messages > 0, "frontend diagnostic count exceeds limit")?;
                messages -= 1;
                origin(&warning.context)?;
                origin(&warning.range)?;
                for text in [&warning.category, &warning.message] {
                    require(
                        text.len() <= bytes,
                        "frontend diagnostic text exceeds limit",
                    )?;
                    bytes -= text.len();
                }
            }
        }
        Ok(())
    }
}

/// SQL warning controls apply to a whole compilation batch. Silencing a class
/// takes precedence over promoting warnings to errors.
#[derive(Default)]
pub struct WarningPolicy {
    promote: bool,
    suppressed: std::collections::HashSet<String>,
}

impl WarningPolicy {
    const PREFIX: &str = "feldera_ignore_warning_";
    const PROMOTE: &str = "feldera_warnings_are_errors";

    pub fn supports(name: &str) -> bool {
        name == Self::PROMOTE || name.starts_with(Self::PREFIX)
    }

    pub fn set(&mut self, name: &str, enabled: bool) {
        if name == Self::PROMOTE {
            self.promote = enabled;
        } else if let Some(class) = name.strip_prefix(Self::PREFIX) {
            if enabled {
                self.suppressed.insert(class.to_owned());
            } else {
                self.suppressed.remove(class);
            }
        }
    }

    pub fn suppresses(&self, category: &str) -> bool {
        !self.suppressed.is_empty()
            && self
                .suppressed
                .contains(&category.to_lowercase().replace(' ', "_"))
    }

    pub fn promotes(&self) -> bool {
        self.promote
    }
}

impl crate::program::Program {
    /// The lowerer can replay boolean warning controls from a validated S1 program.
    pub fn warning_setting(
        &self,
        name: &str,
        values: u32,
    ) -> std::result::Result<bool, &'static str> {
        if !WarningPolicy::supports(name) {
            return Err("unsupported SQL setting");
        }
        Ok(self.setting_value(name, values)?.enabled())
    }
}
