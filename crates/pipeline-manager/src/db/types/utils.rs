use crate::db::error::DBError;
use crate::db::types::program::{ProgramConfig, ProgramInfo};
use crate::pipeline_env::validate_pipeline_env;
use feldera_types::config::{FtModel, PipelineConfig, RuntimeConfig};
use feldera_types::error::debug_detail;
use feldera_types::runtime_status::StorageStatusDetails;
use regex::Regex;
use serde::Serialize;
use std::fmt::Display;
use thiserror::Error as ThisError;
use tracing::{debug, error};

// Utility functions related to types which are stored in the database.
// The functions center around serialization, deserialization and validation.

/// Pattern for non-empty string containing lowercase (a-z), uppercase (A-Z),
/// number (0-9), underscore (_) or hyphen (-) characters.
pub(crate) const PATTERN_NON_EMPTY_ALPHANUMERIC_UNDERSCORE_HYPHEN: &str = r"^[a-zA-Z0-9_-]+$";

/// Description of the non-empty alphanumeric-underscore-hyphen pattern.
pub(crate) const PATTERN_NON_EMPTY_ALPHANUMERIC_UNDERSCORE_HYPHEN_DESCRIPTION: &str = "be non-empty and only \
contain lowercase (a-z), uppercase (A-Z), number (0-9), underscore (_) or hyphen (-) characters";

/// The pattern is almost the same as for Kubernetes label values but slightly stricter.
/// Pattern for non-empty string containing lowercase (a-z), uppercase (A-Z),
/// number (0-9), underscore (_) or hyphen (-) characters, but cannot start or end
/// with hyphen or underscore. In addition to Kubernetes label constraints, we do not
/// allow dot characters or empty strings.
pub const PATTERN_KUBERNETES_LABEL_VALUE: &str = r"^([A-Za-z0-9][-A-Za-z0-9_]*)?[A-Za-z0-9]$";

/// Description of the Kubernetes label value pattern.
pub const PATTERN_KUBERNETES_LABEL_VALUE_DESCRIPTION: &str = "be non-empty and only contain \
lowercase (a-z), uppercase (A-Z), number (0-9), underscore (_) or hyphen (-) characters, but \
cannot start or end with hyphen or underscore";

/// Maximum API key name length.
pub(crate) const MAXIMUM_API_KEY_NAME_LENGTH: usize = 100;

/// Maximum pipeline name length.
/// It is limited to 63 to make it fit in a Kubernetes label value.
pub(crate) const MAXIMUM_PIPELINE_NAME_LENGTH: usize = 63;

/// Maximum connector name length.
pub(crate) const MAXIMUM_CONNECTOR_NAME_LENGTH: usize = 100;

/// Checks the provided API key name is valid.
pub fn validate_api_key_name(name: &str) -> Result<(), DBError> {
    validate_name(
        name,
        MAXIMUM_API_KEY_NAME_LENGTH,
        PATTERN_NON_EMPTY_ALPHANUMERIC_UNDERSCORE_HYPHEN,
        PATTERN_NON_EMPTY_ALPHANUMERIC_UNDERSCORE_HYPHEN_DESCRIPTION,
    )
}

/// Checks the provided pipeline name is valid.
pub fn validate_pipeline_name(name: &str) -> Result<(), DBError> {
    validate_name(
        name,
        MAXIMUM_PIPELINE_NAME_LENGTH,
        PATTERN_KUBERNETES_LABEL_VALUE,
        PATTERN_KUBERNETES_LABEL_VALUE_DESCRIPTION,
    )
}

/// Checks the provided connector name is valid.
pub fn validate_connector_name(name: &str) -> Result<(), DBError> {
    validate_name(
        name,
        MAXIMUM_CONNECTOR_NAME_LENGTH,
        PATTERN_NON_EMPTY_ALPHANUMERIC_UNDERSCORE_HYPHEN,
        PATTERN_NON_EMPTY_ALPHANUMERIC_UNDERSCORE_HYPHEN_DESCRIPTION,
    )
}

/// Pattern that every tag must adhere to: one or more ASCII letters (a-z,
/// A-Z), digits (0-9), or one of space, `.`, `_`, `/`, `|`, `\`, `:`, `=` and
/// `-`.
pub const PATTERN_VALID_TAG: &str = r"^[a-zA-Z0-9 ._/|\\:=-]+$";

/// Maximum length of a single tag, in characters.
pub const MAXIMUM_TAG_LENGTH: usize = 50;

/// Maximum number of tags a single pipeline may carry.
pub const MAXIMUM_TAGS_PER_PIPELINE: usize = 50;

/// Maximum length of a pipeline description, in characters.
pub const MAXIMUM_DESCRIPTION_LENGTH: usize = 300;

/// Checks whether the provided name is valid.
/// The constraints are as follows:
/// - It cannot be empty
/// - It must be at most `length_limit` characters long
/// - It must contain characters that follow the `pattern`
pub(crate) fn validate_name(
    name: &str,
    length_limit: usize,
    pattern: &str,
    pattern_description: &str,
) -> Result<(), DBError> {
    if name.is_empty() {
        Err(DBError::EmptyName)
    } else if name.len() > length_limit {
        Err(DBError::TooLongName {
            name: name.to_string(),
            length: name.len(),
            maximum: length_limit,
        })
    } else {
        let re = Regex::new(pattern).expect("Pattern for name must be valid");
        if re.is_match(name) {
            Ok(())
        } else {
            Err(DBError::NameDoesNotMatchPattern {
                name: name.to_string(),
                pattern: pattern.to_string(),
                pattern_description: pattern_description.to_string(),
            })
        }
    }
}

/// Checks whether the provided description is valid: it must be at most
/// [`MAXIMUM_DESCRIPTION_LENGTH`] characters long. The content is otherwise
/// free-form.
pub fn validate_description(description: &str) -> Result<(), DBError> {
    let length = description.chars().count();
    if length > MAXIMUM_DESCRIPTION_LENGTH {
        Err(DBError::TooLongDescription {
            length,
            maximum: MAXIMUM_DESCRIPTION_LENGTH,
        })
    } else {
        Ok(())
    }
}

/// Checks whether the provided tags are valid. There may be at most
/// [`MAXIMUM_TAGS_PER_PIPELINE`] tags, and each tag:
/// - cannot be empty;
/// - must be at most [`MAXIMUM_TAG_LENGTH`] characters long;
/// - must contain only ASCII letters (a-z, A-Z), digits (0-9), or one of
///   space, `.`, `_`, `/`, `|`, `\`, `:`, `=` and `-`.
pub fn validate_tags(tags: &[String]) -> Result<(), DBError> {
    if tags.len() > MAXIMUM_TAGS_PER_PIPELINE {
        return Err(DBError::TooManyTags {
            count: tags.len(),
            maximum: MAXIMUM_TAGS_PER_PIPELINE,
        });
    }
    let re = Regex::new(PATTERN_VALID_TAG).expect("Pattern for tag must be valid");
    for tag in tags {
        // Check each rule in turn; the first violated rule names the error.
        let length = tag.chars().count();
        let violated_rule = if tag.is_empty() {
            Some("it cannot be empty".to_string())
        } else if length > MAXIMUM_TAG_LENGTH {
            Some(format!(
                "it is {length} characters long, but the maximum is {MAXIMUM_TAG_LENGTH}"
            ))
        } else if !re.is_match(tag) {
            Some(
                "it may contain only ASCII letters (a-z, A-Z), numbers (0-9), or one of space, \
                 '.', '_', '/', '|', '\\', ':', '=' and '-'"
                    .to_string(),
            )
        } else {
            None
        };
        if let Some(reason) = violated_rule {
            return Err(DBError::InvalidTag {
                tag: tag.clone(),
                reason,
            });
        }
    }
    Ok(())
}

/// Errors that can happen when deserializing a generic JSON value
/// to its actual object and performing any validation.
#[derive(Debug, Serialize, ThisError)]
pub enum ValidationError {
    #[error("could not deserialize due to: {0}")]
    DeserializationFailed(String),
    #[error("enterprise feature: {0}")]
    EnterpriseFeature(String),
    #[error("invalid pipeline environment: {0}")]
    InvalidPipelineEnv(String),
    #[error("invalid dev_tweaks: {0}")]
    InvalidDevTweaks(String),
    #[error("unsupported storage: {0}")]
    UnsupportedStorage(String),
    #[error("unsupported memory: {0}")]
    UnsupportedMemory(String),
    #[error("unsupported fault tolerance: {0}")]
    UnsupportedFaultTolerance(String),
}

/// Deserializes generic JSON value into [`RuntimeConfig`] and performs any additional validation.
/// It should log an error if it was not used to validate initial user input.
pub(crate) fn validate_runtime_config(
    value: &serde_json::Value,
    log_if_invalid: bool,
) -> Result<RuntimeConfig, ValidationError> {
    let deserialize_result = serde_json::from_value::<RuntimeConfig>(value.clone())
        .map_err(|e| ValidationError::DeserializationFailed(e.to_string()));
    match deserialize_result {
        Ok(runtime_config) => {
            #[cfg(not(feature = "feldera-enterprise"))]
            if runtime_config.fault_tolerance.is_enabled() {
                let e = ValidationError::EnterpriseFeature("fault tolerance".to_string());
                if log_if_invalid {
                    log_incompatible_json("runtime configuration", value, &e);
                }
                return Err(e);
            }
            // Exactly-once replay does not work across hosts.  No log here:
            // a stored config can have this combination from before the
            // check, and every read of its row would log it again.  The
            // runner reports it when the pipeline starts.
            if runtime_config.hosts > 1
                && runtime_config.fault_tolerance.model == Some(FtModel::ExactlyOnce)
            {
                let e = ValidationError::UnsupportedFaultTolerance(format!(
                    "multihost pipelines (hosts = {}) do not support exactly-once fault tolerance; \
                     set 'fault_tolerance.model' to 'at_least_once' or 'none', or set 'hosts' to 1",
                    runtime_config.hosts
                ));
                return Err(e);
            }
            if let Err(e) = validate_pipeline_env(&runtime_config.env) {
                let e = ValidationError::InvalidPipelineEnv(e);
                if log_if_invalid {
                    log_incompatible_json("runtime configuration", value, &e);
                }
                return Err(e);
            }
            if let Err(e) = runtime_config.dev_tweaks.validate() {
                let e = ValidationError::InvalidDevTweaks(e);
                if log_if_invalid {
                    log_incompatible_json("runtime configuration", value, &e);
                }
                return Err(e);
            }
            Ok(runtime_config)
        }
        Err(e) => {
            if log_if_invalid {
                log_incompatible_json("runtime configuration", value, &e);
            }
            Err(e)
        }
    }
}

/// Logs that a stored JSON `value` is no longer a valid `what`. The JSON can
/// hold connector configurations with data file paths, and the error can quote
/// a value of it, so both go to the `debug` level only.
pub(crate) fn log_incompatible_json(what: &str, value: &serde_json::Value, error: &impl Display) {
    error!(
        "Backward incompatibility detected: a stored JSON is no longer a valid {what} \
         (the JSON and the error are in the log at the debug level)"
    );
    debug!(
        "The stored JSON is no longer a valid {what}: {}",
        debug_detail(&format!("{error}; JSON: {value}"))
    );
}

/// Deserializes generic JSON value into [`ProgramConfig`] and performs any additional validation.
/// It should log an error if it was not used to validate initial user input.
pub(crate) fn validate_program_config(
    value: &serde_json::Value,
    log_if_invalid: bool,
) -> Result<ProgramConfig, ValidationError> {
    let deserialize_result = serde_json::from_value(value.clone())
        .map_err(|e| ValidationError::DeserializationFailed(e.to_string()));
    if let Err(e) = &deserialize_result
        && log_if_invalid
    {
        log_incompatible_json("program configuration", value, &e);
    }
    deserialize_result
}

/// Deserializes the generic JSON value into [`ProgramInfo`] and performs any additional validation.
pub(crate) fn validate_program_info(
    value: &serde_json::Value,
) -> Result<ProgramInfo, ValidationError> {
    // Reads the value in place: a copy of a large program information takes several GiB.
    let deserialize_result = <ProgramInfo as serde::Deserialize>::deserialize(value)
        .map_err(|e| ValidationError::DeserializationFailed(e.to_string()));
    if let Err(e) = &deserialize_result {
        log_incompatible_json("program information", value, &e);
    }
    deserialize_result
}

/// Deserializes the generic JSON value into [`PipelineConfig`] and performs any additional validation.
pub(crate) fn validate_deployment_config(
    value: &serde_json::Value,
) -> Result<PipelineConfig, ValidationError> {
    let deserialize_result = serde_json::from_value::<PipelineConfig>(value.clone())
        .map_err(|e| ValidationError::DeserializationFailed(e.to_string()));
    match deserialize_result {
        Ok(deployment_config) => {
            if let Err(e) = validate_pipeline_env(&deployment_config.global.env) {
                let e = ValidationError::InvalidPipelineEnv(e);
                log_incompatible_json("deployment configuration", value, &e);
                Err(e)
            } else {
                Ok(deployment_config)
            }
        }
        Err(e) => {
            log_incompatible_json("deployment configuration", value, &e);
            Err(e)
        }
    }
}

/// Deserializes the generic JSON value into [`StorageStatusDetails`] and performs any additional validation.
pub(crate) fn validate_storage_status_details(
    value: &serde_json::Value,
) -> Result<StorageStatusDetails, ValidationError> {
    let deserialize_result = serde_json::from_value(value.clone())
        .map_err(|e| ValidationError::DeserializationFailed(e.to_string()));
    if let Err(e) = &deserialize_result {
        log_incompatible_json("storage status details", value, &e);
    }
    deserialize_result
}

#[cfg(test)]
mod tests {
    use super::{
        MAXIMUM_API_KEY_NAME_LENGTH, MAXIMUM_CONNECTOR_NAME_LENGTH, MAXIMUM_DESCRIPTION_LENGTH,
        MAXIMUM_PIPELINE_NAME_LENGTH, MAXIMUM_TAG_LENGTH, MAXIMUM_TAGS_PER_PIPELINE,
        PATTERN_KUBERNETES_LABEL_VALUE, PATTERN_KUBERNETES_LABEL_VALUE_DESCRIPTION,
        PATTERN_NON_EMPTY_ALPHANUMERIC_UNDERSCORE_HYPHEN,
        PATTERN_NON_EMPTY_ALPHANUMERIC_UNDERSCORE_HYPHEN_DESCRIPTION, ValidationError,
        validate_api_key_name, validate_connector_name, validate_deployment_config,
        validate_description, validate_pipeline_name, validate_program_config,
        validate_program_info, validate_runtime_config, validate_tags,
    };
    use crate::db::error::DBError;
    use crate::db::types::program::{CompilationProfile, ProgramConfig, ProgramInfo};
    use feldera_types::config::{PipelineConfig, RuntimeConfig};
    use feldera_types::program_schema::ProgramSchema;
    use serde_json::json;

    #[test]
    fn test_valid_names() {
        // API key name
        let valid = vec![
            "a",
            "z",
            "A",
            "Z",
            "0",
            "9",
            "A-a",
            "A_a",
            "-",
            "_",
            "_-",
            "_a-",
            "exampleExample",
            "example-1",
            "example-of-this",
            "Aa0_-",
            "example_2",
            "Example",
            "EXAMPLE_example-example1234",
        ];
        for name in valid {
            assert!(validate_api_key_name(name).is_ok());
        }
        assert!(validate_api_key_name(&"a".repeat(MAXIMUM_API_KEY_NAME_LENGTH)).is_ok());
        assert!(validate_api_key_name(&"a".repeat(MAXIMUM_API_KEY_NAME_LENGTH - 1)).is_ok());

        // Pipeline name
        let valid = vec![
            "a",
            "z",
            "A",
            "Z",
            "0",
            "9",
            "A-a",
            "A_a",
            "exampleExample",
            "example-1",
            "example-of-this",
            "Aa0",
            "example_2",
            "Example",
            "EXAMPLE_example-example1234",
        ];
        for name in valid {
            assert!(validate_pipeline_name(name).is_ok());
        }
        assert!(validate_pipeline_name(&"a".repeat(MAXIMUM_PIPELINE_NAME_LENGTH)).is_ok());
        assert!(validate_pipeline_name(&"a".repeat(MAXIMUM_PIPELINE_NAME_LENGTH - 1)).is_ok());

        // Connector name
        let valid = vec![
            "a",
            "z",
            "A",
            "Z",
            "0",
            "9",
            "A-a",
            "A_a",
            "-",
            "_",
            "_-",
            "_a-",
            "exampleExample",
            "example-1",
            "example-of-this",
            "Aa0_-",
            "example_2",
            "Example",
            "EXAMPLE_example-example1234",
        ];
        for name in valid {
            assert!(validate_connector_name(name).is_ok());
        }
        assert!(validate_connector_name(&"a".repeat(MAXIMUM_CONNECTOR_NAME_LENGTH)).is_ok());
        assert!(validate_connector_name(&"a".repeat(MAXIMUM_CONNECTOR_NAME_LENGTH - 1)).is_ok());
    }

    #[test]
    fn test_invalid_names() {
        // API key name
        assert!(matches!(validate_api_key_name(""), Err(DBError::EmptyName)));
        let just_exceeds_max_string = "a".repeat(MAXIMUM_API_KEY_NAME_LENGTH + 1);
        assert!(
            matches!(validate_api_key_name(&just_exceeds_max_string), Err(DBError::TooLongName {
            name, length, maximum
        }) if name == just_exceeds_max_string && length == MAXIMUM_API_KEY_NAME_LENGTH + 1 && maximum == MAXIMUM_API_KEY_NAME_LENGTH)
        );
        let invalid_due_to_pattern =
            vec!["%", "$", "abc@", "example example", "a.b", ".", " ", "%20"];
        for invalid_name in invalid_due_to_pattern {
            assert!(
                matches!(validate_api_key_name(invalid_name), Err(DBError::NameDoesNotMatchPattern {
                    name,
                    pattern,
                    pattern_description,
                }) if name == invalid_name && pattern == PATTERN_NON_EMPTY_ALPHANUMERIC_UNDERSCORE_HYPHEN && pattern_description == PATTERN_NON_EMPTY_ALPHANUMERIC_UNDERSCORE_HYPHEN_DESCRIPTION)
            );
        }

        // Pipeline name
        assert!(matches!(
            validate_pipeline_name(""),
            Err(DBError::EmptyName)
        ));
        let just_exceeds_max_string = "a".repeat(MAXIMUM_PIPELINE_NAME_LENGTH + 1);
        assert!(
            matches!(validate_pipeline_name(&just_exceeds_max_string), Err(DBError::TooLongName {
            name, length, maximum
        }) if name == just_exceeds_max_string && length == MAXIMUM_PIPELINE_NAME_LENGTH + 1 && maximum == MAXIMUM_PIPELINE_NAME_LENGTH)
        );
        let invalid_due_to_pattern = vec![
            "%",
            "$",
            "abc@",
            "example example",
            " ",
            "%20",
            "-",
            "_",
            "_-",
            "_a-",
            "Aa0_-",
            "_Aa0-",
            "a.b",
            ".",
        ];
        for invalid_name in invalid_due_to_pattern {
            assert!(
                matches!(validate_pipeline_name(invalid_name), Err(DBError::NameDoesNotMatchPattern {
                    name,
                    pattern,
                    pattern_description,
                }) if name == invalid_name && pattern == PATTERN_KUBERNETES_LABEL_VALUE && pattern_description == PATTERN_KUBERNETES_LABEL_VALUE_DESCRIPTION)
            );
        }

        // Connector name
        assert!(matches!(
            validate_connector_name(""),
            Err(DBError::EmptyName)
        ));
        let just_exceeds_max_string = "a".repeat(MAXIMUM_CONNECTOR_NAME_LENGTH + 1);
        assert!(
            matches!(validate_connector_name(&just_exceeds_max_string), Err(DBError::TooLongName {
            name, length, maximum
        }) if name == just_exceeds_max_string && length == MAXIMUM_CONNECTOR_NAME_LENGTH + 1 && maximum == MAXIMUM_CONNECTOR_NAME_LENGTH)
        );
        let invalid_due_to_pattern =
            vec!["%", "$", "abc@", "example example", "a.b", ".", " ", "%20"];
        for invalid_name in invalid_due_to_pattern {
            assert!(
                matches!(validate_connector_name(invalid_name), Err(DBError::NameDoesNotMatchPattern {
                    name,
                    pattern,
                    pattern_description,
                }) if name == invalid_name && pattern == PATTERN_NON_EMPTY_ALPHANUMERIC_UNDERSCORE_HYPHEN && pattern_description == PATTERN_NON_EMPTY_ALPHANUMERIC_UNDERSCORE_HYPHEN_DESCRIPTION)
            );
        }
    }

    #[test]
    fn test_valid_tags() {
        let max_length = "a".repeat(MAXIMUM_TAG_LENGTH);
        let valid = vec![
            "a",
            "Z",
            "0",
            "prod",
            "team-billing",
            "env/staging",
            "a.b.c",
            "with space",
            "pipe|sep",
            "back\\slash",
            "key:value",
            "key=value",
            "Mixed-1_2/3|4.5:6=7 8",
            max_length.as_str(),
        ];
        for tag in valid {
            assert!(
                validate_tags(&[tag.to_string()]).is_ok(),
                "expected '{tag}' to be valid"
            );
        }
        // An empty list (no tags) is valid.
        assert!(validate_tags(&[]).is_ok());
        // Several valid tags together.
        assert!(validate_tags(&["a".to_string(), "b/c".to_string()]).is_ok());
        // Up to the maximum number of tags is valid.
        let max_tags: Vec<String> = (0..MAXIMUM_TAGS_PER_PIPELINE)
            .map(|i| format!("tag{i}"))
            .collect();
        assert!(validate_tags(&max_tags).is_ok());
    }

    #[test]
    fn test_invalid_tags() {
        // Empty tag.
        assert!(matches!(
            validate_tags(&["".to_string()]),
            Err(DBError::InvalidTag { tag, .. }) if tag.is_empty()
        ));
        // Too long.
        let too_long = "a".repeat(MAXIMUM_TAG_LENGTH + 1);
        assert!(matches!(
            validate_tags(std::slice::from_ref(&too_long)),
            Err(DBError::InvalidTag { tag, .. }) if tag == too_long
        ));
        // Disallowed characters.
        for invalid in ["%", "café", "a,b", "tab\tchar", "emoji😀", "a;b", "a@b"] {
            assert!(
                matches!(
                    validate_tags(&[invalid.to_string()]),
                    Err(DBError::InvalidTag { tag, .. }) if tag == invalid
                ),
                "expected '{invalid}' to be rejected"
            );
        }
        // A single bad tag among good ones is rejected.
        assert!(matches!(
            validate_tags(&["ok".to_string(), "bad,tag".to_string()]),
            Err(DBError::InvalidTag { tag, .. }) if tag == "bad,tag"
        ));
        // More than the maximum number of tags is rejected, even when every
        // individual tag is valid.
        let too_many: Vec<String> = (0..MAXIMUM_TAGS_PER_PIPELINE + 1)
            .map(|i| format!("tag{i}"))
            .collect();
        assert!(matches!(
            validate_tags(&too_many),
            Err(DBError::TooManyTags { count, maximum })
                if count == MAXIMUM_TAGS_PER_PIPELINE + 1 && maximum == MAXIMUM_TAGS_PER_PIPELINE
        ));
    }

    #[test]
    fn test_description_length() {
        // Empty and up-to-the-limit descriptions are accepted.
        assert!(validate_description("").is_ok());
        assert!(validate_description("a short description").is_ok());
        assert!(validate_description(&"a".repeat(MAXIMUM_DESCRIPTION_LENGTH)).is_ok());
        // Length is counted in characters, not bytes: a multi-byte string of
        // MAXIMUM_DESCRIPTION_LENGTH characters is still accepted.
        assert!(validate_description(&"é".repeat(MAXIMUM_DESCRIPTION_LENGTH)).is_ok());
        // One character over the limit is rejected.
        let too_long = "a".repeat(MAXIMUM_DESCRIPTION_LENGTH + 1);
        assert!(matches!(
            validate_description(&too_long),
            Err(DBError::TooLongDescription { length, maximum })
                if length == MAXIMUM_DESCRIPTION_LENGTH + 1 && maximum == MAXIMUM_DESCRIPTION_LENGTH
        ));
    }

    #[test]
    fn runtime_config_validation() {
        // RuntimeConfig -> JSON -> RuntimeConfig is the same as original
        let runtime_config = RuntimeConfig::default();
        let value = serde_json::to_value(runtime_config.clone()).unwrap();
        assert_eq!(
            runtime_config,
            validate_runtime_config(&value, true).unwrap()
        );

        // Invalid JSON for RuntimeConfig
        assert!(matches!(
            validate_runtime_config(&json!({ "workers": "not-a-number" }), true),
            Err(ValidationError::DeserializationFailed(_))
        ));

        #[cfg(feature = "feldera-enterprise")]
        assert!(
            validate_runtime_config(&json!({ "fault_tolerance": {} }), true)
                .unwrap()
                .fault_tolerance
                .model
                .is_some()
        );

        #[cfg(not(feature = "feldera-enterprise"))]
        assert!(matches!(
            validate_runtime_config(&json!({ "fault_tolerance": {} }), true),
            Err(ValidationError::EnterpriseFeature(s)) if s == "fault tolerance"
        ));

        // Multihost pipelines reject exactly-once fault tolerance, including
        // the default model, but accept at-least-once.
        #[cfg(feature = "feldera-enterprise")]
        {
            // The legacy strings both select the default model.
            for ft in [
                json!({ "model": "exactly_once" }),
                json!({}),
                json!("latest_checkpoint"),
                json!("initial_state"),
            ] {
                assert!(matches!(
                    validate_runtime_config(&json!({ "hosts": 2, "fault_tolerance": ft }), true),
                    Err(ValidationError::UnsupportedFaultTolerance(s))
                        if s.contains("do not support exactly-once")
                ));
            }
            for config in [
                json!({ "hosts": 2, "fault_tolerance": { "model": "at_least_once" } }),
                json!({ "hosts": 1, "fault_tolerance": { "model": "exactly_once" } }),
                json!({ "hosts": 2, "fault_tolerance": { "model": "none" } }),
                json!({ "hosts": 2, "fault_tolerance": null }),
                json!({ "hosts": 2 }),
            ] {
                validate_runtime_config(&config, true).unwrap();
            }
        }

        assert!(matches!(
            validate_runtime_config(&json!({ "env": { "TOKIO_WORKER_THREADS": "1" } }), true),
            Err(ValidationError::InvalidPipelineEnv(_))
        ));

        // A merge threshold above the bound is rejected; one at the bound is
        // accepted.
        assert!(matches!(
            validate_runtime_config(
                &json!({ "dev_tweaks": { "integral_merge_threshold_batches": 16 } }),
                true
            ),
            Err(ValidationError::InvalidDevTweaks(s)) if s.contains("integral_merge_threshold_batches")
        ));
        assert_eq!(
            validate_runtime_config(
                &json!({ "dev_tweaks": { "accumulator_merge_threshold_batches": 15 } }),
                true
            )
            .unwrap()
            .dev_tweaks
            .accumulator_merge_threshold_batches,
            Some(15)
        );
    }

    #[test]
    fn program_config_validation() {
        // ProgramConfig -> JSON -> ProgramConfig is the same as original
        let program_config = ProgramConfig {
            profile: Some(CompilationProfile::Unoptimized),
            cache: false,
            runtime_version: None,
            use_platform_compiler: false,
        };
        let value = serde_json::to_value(program_config.clone()).unwrap();
        assert_eq!(
            program_config,
            validate_program_config(&value, true).unwrap()
        );

        // Invalid JSON for ProgramConfig
        assert!(matches!(
            validate_program_config(&json!({ "profile": "non-existent-profile" }), true),
            Err(ValidationError::DeserializationFailed(_))
        ));
    }

    #[test]
    fn program_info_validation() {
        // ProgramInfo -> JSON -> ProgramInfo is the same as original
        let program_info = ProgramInfo {
            schema: serde_json::to_value(ProgramSchema {
                inputs: vec![],
                outputs: vec![],
            })
            .unwrap(),
            main_rust: "".to_string(),
            udf_stubs: "".to_string(),
            input_connectors: Default::default(),
            output_connectors: Default::default(),
            circuit_ir: None,
            dataflow: None,
        };
        let value = serde_json::to_value(program_info.clone()).unwrap();
        assert_eq!(program_info, validate_program_info(&value).unwrap());

        // Invalid JSON for ProgramInfo
        assert!(matches!(
            validate_program_info(&json!({ "main_rust": 123 })),
            Err(ValidationError::DeserializationFailed(_))
        ));
    }

    /// A lineage that this manager cannot read does not make the program information
    /// invalid, and is kept as it is.
    #[test]
    fn program_info_validation_ignores_lineage() {
        for lineage in [
            json!({"version": [2, 0], "relations": "a new shape"}),
            json!({"relations": 5}),
            json!([1, "a"]),
        ] {
            let value = json!({
                "schema": {"inputs": [], "outputs": []},
                "input_connectors": {},
                "output_connectors": {},
                "dataflow": {"calcite_plan": {}, "mir": {}, "lineage": lineage},
            });
            let program_info = validate_program_info(&value).unwrap();
            assert_eq!(program_info.dataflow.unwrap().lineage, Some(lineage));
        }
    }

    #[test]
    fn deployment_config_validation() {
        // PipelineConfig -> JSON -> PipelineConfig is the same as original
        let deployment_config = PipelineConfig {
            global: Default::default(),
            multihost: None,
            name: None,
            given_name: None,
            storage_config: None,
            secrets_dir: None,
            inputs: Default::default(),
            outputs: Default::default(),
            program_ir: None,
        };
        let value = serde_json::to_value(deployment_config.clone()).unwrap();
        assert_eq!(
            deployment_config,
            validate_deployment_config(&value).unwrap()
        );

        // Invalid JSON for PipelineConfig
        assert!(matches!(
            validate_deployment_config(&json!({ "name": 123 })),
            Err(ValidationError::DeserializationFailed(_))
        ));

        assert!(matches!(
            validate_deployment_config(
                &json!({ "workers": 8, "env": { "TOKIO_WORKER_THREADS": "1" } })
            ),
            Err(ValidationError::InvalidPipelineEnv(_))
        ));
    }
}

#[cfg(test)]
mod log_test {
    use super::validate_deployment_config;
    use crate::test_log_capture::Capture;

    /// A stored configuration that is no longer valid is not in the log at
    /// the `info` level and above: it can name data files.
    #[test]
    fn an_invalid_stored_config_is_logged_at_debug_only() {
        let value = serde_json::json!({
            "inputs": {"c": {"path": "/data/customer=record-2136/orders.csv"}},
            "workers": "not-a-number-2136",
        });
        let log = Capture::start();
        assert!(validate_deployment_config(&value).is_err());
        let other = log.info_and_above();
        assert!(other.contains("deployment configuration"), "{other}");
        assert!(!other.contains("2136"), "{other}");
        assert!(log.debug().contains("record-2136"), "{}", log.debug());
    }
}
