use crate::config::ConnectorConfig;
use crate::secret_redaction::{SecretRedactor, secret_redactor};
use crate::secret_ref::{MaybeSecretRef, MaybeSecretRefParseError, SecretRef};
use crate::sensitive::SensitiveValues;
use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::{Map, Value};
use std::collections::BTreeSet;
use std::env;
use std::fmt::Debug;
use std::fs;
use std::io::ErrorKind;
use std::path::Path;
use thiserror::Error as ThisError;

#[derive(Debug, Clone, PartialEq, Eq, ThisError)]
pub enum SecretRefDiscoveryError {
    #[error("{e}")]
    MaybeSecretRefParseFailed { e: MaybeSecretRefParseError },
    #[error("unable to serialize connector configuration: {error}")]
    SerializationFailed { error: String },
    #[error("unable to deserialize connector configuration (error omitted)")]
    DeserializationFailed,
}

/// Discovers the secret references of the connector configuration.
pub fn discover_secret_references_in_connector_config(
    connector_config: &serde_json::Value,
) -> Result<BTreeSet<SecretRef>, SecretRefDiscoveryError> {
    let mut result = BTreeSet::new();
    if let Some(transport_config_json) = connector_config
        .get("transport")
        .and_then(|v| v.get("config"))
    {
        result.extend(discover_secret_references_in_json(transport_config_json)?);
    }
    if let Some(format_config_json) = connector_config.get("format").and_then(|v| v.get("config")) {
        result.extend(discover_secret_references_in_json(format_config_json)?);
    }
    Ok(result)
}

/// Discovers recursively the secret references in the JSON.
fn discover_secret_references_in_json(
    value: &Value,
) -> Result<BTreeSet<SecretRef>, SecretRefDiscoveryError> {
    Ok(match value {
        Value::Null => BTreeSet::new(),
        Value::Bool(_b) => BTreeSet::new(),
        Value::Number(_n) => BTreeSet::new(),
        Value::String(s) => {
            if let MaybeSecretRef::SecretRef(secret_ref) = MaybeSecretRef::new(s.clone())
                .map_err(|e| SecretRefDiscoveryError::MaybeSecretRefParseFailed { e })?
            {
                BTreeSet::from([secret_ref])
            } else {
                BTreeSet::new()
            }
        }
        Value::Array(seq) => {
            let mut result = BTreeSet::new();
            for entry in seq.iter() {
                result.extend(discover_secret_references_in_json(entry)?)
            }
            result
        }
        Value::Object(mapping) => {
            let mut result = BTreeSet::new();
            for (_k, v) in mapping.into_iter() {
                result.extend(discover_secret_references_in_json(v)?);
            }
            result
        }
    })
}

/// Path of the default secrets directory.
pub fn default_secrets_directory() -> &'static Path {
    Path::new("/etc/feldera-secrets")
}

#[derive(Debug, Clone, PartialEq, Eq, ThisError)]
pub enum SecretRefResolutionError {
    #[error("{e}")]
    MaybeSecretRefParseFailed { e: MaybeSecretRefParseError },
    #[error(
        "secret reference '{secret_ref}' resolution failed: file '{path}' does exist but unable to read it due to: {error_kind}"
    )]
    CannotReadSecretFile {
        secret_ref: SecretRef,
        path: String,
        error_kind: ErrorKind,
    },
    #[error("secret reference '{secret_ref}' resolution failed: file '{path}' does not exist")]
    SecretFileDoesNotExist { secret_ref: SecretRef, path: String },
    #[error(
        "secret reference '{secret_ref}' resolution failed: path '{path}' is not a regular file"
    )]
    SecretPathIsNotRegularFile { secret_ref: SecretRef, path: String },
    #[error(
        "secret reference '{secret_ref}' resolution failed: cannot determine if '{path}' is an existing file due to: {error_kind}"
    )]
    SecretFileExistenceUnknown {
        secret_ref: SecretRef,
        path: String,
        error_kind: ErrorKind,
    },
    #[error(
        "environment variable reference '{env_ref}' resolution failed: environment variable '{name}' is not set"
    )]
    EnvVarNotSet { env_ref: SecretRef, name: String },
    #[error("secret resolution led to a duplicate key in the mapping, which should not happen")]
    DuplicateKeyInMapping,
    #[error("unable to serialize connector configuration: {error}")]
    SerializationFailed { error: String },
    #[error("unable to deserialize connector configuration (error omitted)")]
    DeserializationFailed,
}

/// Resolves the secret references of the connector configuration.
pub fn resolve_secret_references_in_connector_config(
    secrets_dir: &Path,
    connector_config: &ConnectorConfig,
) -> Result<ConnectorConfig, SecretRefResolutionError> {
    resolve_connector_config(secrets_dir, connector_config, None)
}

/// Resolves references and registers secrets and credentials in both redactors.
pub fn resolve_secret_references_in_connector_config_with(
    secrets_dir: &Path,
    connector_config: &ConnectorConfig,
    endpoint_redactor: &SecretRedactor,
) -> Result<ConnectorConfig, SecretRefResolutionError> {
    resolve_connector_config(secrets_dir, connector_config, Some(endpoint_redactor))
}

fn resolve_connector_config(
    secrets_dir: &Path,
    connector_config: &ConnectorConfig,
    endpoint_redactor: Option<&SecretRedactor>,
) -> Result<ConnectorConfig, SecretRefResolutionError> {
    let connector_config = connector_config.clone();
    let resolved = ConnectorConfig {
        transport: resolve_via_json(secrets_dir, &connector_config.transport, endpoint_redactor)?,
        format: resolve_via_json(secrets_dir, &connector_config.format, endpoint_redactor)?,
        ..connector_config
    };
    resolved.register_sensitive_values();
    if let Some(redactor) = endpoint_redactor {
        resolved.register_sensitive_values_in(redactor);
    }
    Ok(resolved)
}

/// Resolves secret references in `value`.
pub fn resolve_secret_references_via_json<T>(
    secrets_dir: &Path,
    value: &T,
) -> Result<T, SecretRefResolutionError>
where
    T: Serialize + DeserializeOwned,
{
    resolve_via_json(secrets_dir, value, None)
}

/// Resolves secret references in `value` and registers them in the endpoint redactor.
pub fn resolve_secret_references_via_json_with<T>(
    secrets_dir: &Path,
    value: &T,
    endpoint_redactor: &SecretRedactor,
) -> Result<T, SecretRefResolutionError>
where
    T: Serialize + DeserializeOwned,
{
    resolve_via_json(secrets_dir, value, Some(endpoint_redactor))
}

fn resolve_via_json<T>(
    secrets_dir: &Path,
    value: &T,
    endpoint_redactor: Option<&SecretRedactor>,
) -> Result<T, SecretRefResolutionError>
where
    T: Serialize + DeserializeOwned,
{
    let json_value =
        serde_json::to_value(value).map_err(|e| SecretRefResolutionError::SerializationFailed {
            error: e.to_string(),
        })?;
    let resolved_json =
        resolve_secret_references_in_json(secrets_dir, json_value, endpoint_redactor)?;
    serde_json::from_value(resolved_json)
        .map_err(|_e| SecretRefResolutionError::DeserializationFailed)
}

/// Resolves recursively the secret references in the JSON.
fn resolve_secret_references_in_json(
    secrets_dir: &Path,
    value: Value,
    endpoint_redactor: Option<&SecretRedactor>,
) -> Result<Value, SecretRefResolutionError> {
    Ok(match value {
        Value::Null => Value::Null,
        Value::Bool(b) => Value::Bool(b),
        Value::Number(n) => Value::Number(n),
        Value::String(s) => Value::String(resolve_potential_secret_reference_string(
            secrets_dir,
            s,
            endpoint_redactor,
        )?),
        Value::Array(seq) => Value::Array(
            seq.into_iter()
                .map(|v| resolve_secret_references_in_json(secrets_dir, v, endpoint_redactor))
                .collect::<Result<Vec<Value>, SecretRefResolutionError>>()?,
        ),
        Value::Object(mapping) => {
            let mut new_mapping = Map::new();
            for (k, v) in mapping.into_iter() {
                if let Some(_existing) = new_mapping.insert(
                    k,
                    resolve_secret_references_in_json(secrets_dir, v, endpoint_redactor)?,
                ) {
                    return Err(SecretRefResolutionError::DuplicateKeyInMapping);
                }
            }
            Value::Object(new_mapping)
        }
    })
}

/// Resolves a string which can potentially be a secret reference or an environment variable reference.
fn resolve_potential_secret_reference_string(
    secrets_dir: &Path,
    s: String,
    endpoint_redactor: Option<&SecretRedactor>,
) -> Result<String, SecretRefResolutionError> {
    match MaybeSecretRef::new(s) {
        Ok(maybe_secret_ref) => match maybe_secret_ref {
            MaybeSecretRef::String(plain_str) => Ok(plain_str),
            MaybeSecretRef::SecretRef(secret_ref) => {
                let reference = secret_ref.to_string();
                // A secret value is registered, so a diagnostic that copies it
                // shows the reference instead. An environment variable is
                // non-sensitive configuration by contract and is not: its
                // value can be a word that diagnostics use on purpose.
                let is_secret = matches!(secret_ref, SecretRef::Kubernetes { .. });
                let value = resolve_secret_reference(secrets_dir, secret_ref)?;
                if is_secret {
                    secret_redactor().register(&reference, &value);
                    if let Some(redactor) = endpoint_redactor {
                        redactor.register(&reference, &value);
                    }
                }
                Ok(value)
            }
        },
        Err(e) => Err(SecretRefResolutionError::MaybeSecretRefParseFailed { e }),
    }
}

/// Reads the value of `secret_ref`.
fn resolve_secret_reference(
    secrets_dir: &Path,
    secret_ref: SecretRef,
) -> Result<String, SecretRefResolutionError> {
    match secret_ref {
        SecretRef::Kubernetes {
            ref name,
            ref data_key,
        } => {
            // Secret reference: `${secret:kubernetes:<name>/<data key>}`
            // File location: `<secrets dir>/kubernetes/<name>/<data key>`
            let path = Path::new(secrets_dir)
                .join("kubernetes")
                .join(name)
                .join(data_key);

            // If the file does not exist or is not a regular file, produce a custom error
            // informing of this fact rather than generically stating we are unable to read.
            if path.is_file() {
                match fs::read_to_string(&path) {
                    Ok(content) => Ok(content),
                    Err(e) => {
                        Err(SecretRefResolutionError::CannotReadSecretFile {
                            secret_ref,
                            path: path.display().to_string(),
                            error_kind: e.kind(), // Only error kind to prevent displaying any of the secret content
                        })
                    }
                }
            } else {
                match path.try_exists() {
                    Ok(exists) => {
                        if exists {
                            Err(SecretRefResolutionError::SecretPathIsNotRegularFile {
                                secret_ref,
                                path: path.display().to_string(),
                            })
                        } else {
                            Err(SecretRefResolutionError::SecretFileDoesNotExist {
                                secret_ref,
                                path: path.display().to_string(),
                            })
                        }
                    }
                    Err(e) => Err(SecretRefResolutionError::SecretFileExistenceUnknown {
                        secret_ref,
                        path: path.display().to_string(),
                        error_kind: e.kind(), // Only error kind to prevent displaying any of the secret content
                    }),
                }
            }
        }
        SecretRef::EnvVar { ref name } => {
            // Environment variable reference: `${env:<name>}`
            // Resolved by reading the named environment variable from the process.
            let name = name.clone();
            match env::var(&name) {
                Ok(value) => Ok(value),
                Err(env::VarError::NotPresent) | Err(env::VarError::NotUnicode(_)) => {
                    Err(SecretRefResolutionError::EnvVarNotSet {
                        env_ref: secret_ref,
                        name,
                    })
                }
            }
        }
    }
}

#[cfg(test)]
#[deny(clippy::disallowed_methods)]
mod tests {
    use crate::config::{ConnectorConfig, TransportConfig};
    use crate::secret_redaction::{SecretRedactor, secret_redactor};
    use crate::secret_ref::{MaybeSecretRef, SecretRef};
    use crate::secret_resolver::{
        SecretRefResolutionError, discover_secret_references_in_connector_config,
        discover_secret_references_in_json, resolve_potential_secret_reference_string,
        resolve_secret_references_in_connector_config,
        resolve_secret_references_in_connector_config_with, resolve_secret_references_in_json,
    };
    use serde_json::json;
    use std::collections::BTreeSet;
    use std::fs::{File, create_dir_all};
    use std::io::Write;

    #[test]
    fn resolve_kubernetes_secret_success() {
        // Create file at: <tempdir>/kubernetes/a/b
        let dir = tempfile::tempdir().unwrap();
        let dir_path = dir.path();
        let name_dir = &dir_path.join("kubernetes").join("a");
        create_dir_all(name_dir).unwrap();
        let data_key_file_path = &name_dir.join("b");
        let mut file = File::create(data_key_file_path).unwrap();
        file.write_all(b"example").unwrap();

        // Resolve secret: ${secret:kubernetes:a/b}
        assert_eq!(
            resolve_potential_secret_reference_string(
                dir_path,
                "${secret:kubernetes:a/b}".to_string(),
                None,
            )
            .unwrap(),
            "example"
        );
    }

    /// A resolved value is registered, so a diagnostic shows its reference.
    #[test]
    fn resolved_value_is_registered_for_redaction() {
        let dir = tempfile::tempdir().unwrap();
        let name_dir = dir.path().join("kubernetes").join("registered");
        create_dir_all(&name_dir).unwrap();
        let value = "registered-secret-value-2136";
        File::create(name_dir.join("key"))
            .unwrap()
            .write_all(value.as_bytes())
            .unwrap();

        assert_eq!(
            resolve_potential_secret_reference_string(
                dir.path(),
                "${secret:kubernetes:registered/key}".to_string(),
                None,
            )
            .unwrap(),
            value
        );
        assert_eq!(
            secret_redactor().redact(&format!("connect {value} failed")),
            "connect ${secret:kubernetes:registered/key} failed"
        );
    }

    fn s2_config(token: &str) -> ConnectorConfig {
        serde_json::from_value(json!({
            "transport": {
                "name": "s2_input",
                "config": {"basin": "basin", "stream": "stream", "auth_token": token}
            }
        }))
        .unwrap()
    }

    #[test]
    fn endpoints_keep_their_own_secret_references() {
        let dir = tempfile::tempdir().unwrap();
        let value = "shared-resolver-endpoint-token";
        let secrets = dir.path().join("kubernetes/s2");
        create_dir_all(&secrets).unwrap();
        let first = SecretRedactor::new();
        let second = SecretRedactor::new();
        for (key, redactor) in [("first", &first), ("second", &second)] {
            std::fs::write(secrets.join(key), value).unwrap();
            let config = s2_config(&format!("${{secret:kubernetes:s2/{key}}}"));
            resolve_secret_references_in_connector_config_with(dir.path(), &config, redactor)
                .unwrap();
        }
        assert_eq!(first.redact(value), "${secret:kubernetes:s2/first}");
        assert_eq!(second.redact(value), "${secret:kubernetes:s2/second}");
        assert_eq!(
            secret_redactor().redact(value),
            "${secret:kubernetes:s2/first}"
        );
    }

    #[test]
    fn endpoint_registers_inline_credentials() {
        let dir = tempfile::tempdir().unwrap();
        let redactor = SecretRedactor::new();
        let value = "inline-resolver-endpoint-token";
        resolve_secret_references_in_connector_config_with(
            dir.path(),
            &s2_config(value),
            &redactor,
        )
        .unwrap();
        assert_eq!(redactor.redact(value), "[REDACTED]");
        assert_eq!(secret_redactor().redact(value), "[REDACTED]");
    }

    #[test]
    fn resolve_kubernetes_secret_max_size_success() {
        // Create file at: <tempdir>/kubernetes/a.../b...
        let dir = tempfile::tempdir().unwrap();
        let dir_path = dir.path();
        let name_dir = &dir_path.join("kubernetes").join("a".repeat(63));
        create_dir_all(name_dir).unwrap();
        let data_key_file_path = &name_dir.join("b".repeat(255));
        let mut file = File::create(data_key_file_path).unwrap();
        file.write_all(b"example").unwrap();

        // Resolve secret: ${secret:kubernetes:a.../b...}
        assert_eq!(
            resolve_potential_secret_reference_string(
                dir_path,
                format!(
                    "${{secret:kubernetes:{}/{}}}",
                    "a".repeat(63),
                    "b".repeat(255)
                ),
                None,
            )
            .unwrap(),
            "example"
        );
    }

    #[test]
    fn resolve_kubernetes_secret_path_not_a_file() {
        // Create directory at: <tempdir>/kubernetes/a/b
        let dir = tempfile::tempdir().unwrap();
        let dir_path = dir.path();
        let data_key_file_path = &dir_path.join("kubernetes").join("a").join("b");
        create_dir_all(data_key_file_path).unwrap();

        // Resolve secret: ${secret:kubernetes:a/b}
        let MaybeSecretRef::SecretRef(secret_ref) =
            MaybeSecretRef::new("${secret:kubernetes:a/b}".to_string()).unwrap()
        else {
            unreachable!();
        };
        assert_eq!(
            resolve_potential_secret_reference_string(
                dir_path,
                "${secret:kubernetes:a/b}".to_string(),
                None,
            )
            .unwrap_err(),
            SecretRefResolutionError::SecretPathIsNotRegularFile {
                secret_ref,
                path: data_key_file_path.display().to_string()
            }
        );
    }

    #[test]
    fn resolve_kubernetes_secret_file_does_not_exist() {
        // Do not create file at: <tempdir>/kubernetes/a/b
        let dir = tempfile::tempdir().unwrap();
        let dir_path = dir.path();
        let name_dir = &dir_path.join("kubernetes").join("a");
        create_dir_all(name_dir).unwrap();
        let data_key_file_path = &name_dir.join("b");

        // Resolve secret: ${secret:kubernetes:a/b}
        let MaybeSecretRef::SecretRef(secret_ref) =
            MaybeSecretRef::new("${secret:kubernetes:a/b}".to_string()).unwrap()
        else {
            unreachable!();
        };
        assert_eq!(
            resolve_potential_secret_reference_string(
                dir_path,
                "${secret:kubernetes:a/b}".to_string(),
                None,
            )
            .unwrap_err(),
            SecretRefResolutionError::SecretFileDoesNotExist {
                secret_ref,
                path: data_key_file_path.display().to_string()
            }
        );
    }

    #[test]
    fn resolve_secret_ref_cannot_read_file() {
        // Create file with non UTF-8 content at: <tempdir>/kubernetes/a/b
        let dir = tempfile::tempdir().unwrap();
        let dir_path = dir.path();
        let name_dir = &dir_path.join("kubernetes").join("a");
        create_dir_all(name_dir).unwrap();
        let data_key_file_path = &name_dir.join("b");
        let mut file = File::create(data_key_file_path).unwrap();
        file.write_all(&[255, 255]).unwrap();

        // Resolve secret: ${secret:kubernetes:a/b}
        let MaybeSecretRef::SecretRef(secret_ref) =
            MaybeSecretRef::new("${secret:kubernetes:a/b}".to_string()).unwrap()
        else {
            unreachable!();
        };
        assert_eq!(
            resolve_potential_secret_reference_string(
                dir_path,
                "${secret:kubernetes:a/b}".to_string(),
                None,
            )
            .unwrap_err(),
            SecretRefResolutionError::CannotReadSecretFile {
                secret_ref,
                path: data_key_file_path.display().to_string(),
                error_kind: std::io::ErrorKind::InvalidData
            }
        );
    }

    #[test]
    fn secret_resolution_json() {
        // Create file at:
        // - <tempdir>/kubernetes/a/b
        // - <tempdir>/kubernetes/c/d
        let dir = tempfile::tempdir().unwrap();
        let dir_path = dir.path();
        let name_dir = &dir_path.join("kubernetes").join("a");
        create_dir_all(name_dir).unwrap();
        let data_key_file_path = &name_dir.join("b");
        let mut file = File::create(data_key_file_path).unwrap();
        file.write_all(b"secret-value-1").unwrap();
        let name_dir = &dir_path.join("kubernetes").join("c");
        create_dir_all(name_dir).unwrap();
        let data_key_file_path = &name_dir.join("d");
        let mut file = File::create(data_key_file_path).unwrap();
        file.write_all(b"secret-value-2").unwrap();

        // Resolve secrets in JSON
        let input = json!({
            "a": null,
            "b": "false,",
            "c": 123,
            "d": "val1",
            "e": [
                1,
                "2"
            ],
            "f": {
                "f1": 1,
                "f2": "val2"
            },
            "g": "val3",
            "${secret:kubernetes:a/b}": 123,
            "${secret:kubernetes:e/f}": 456,
            "s1": "${secret:kubernetes:a/b}",
            "s2": [
                "${secret:kubernetes:a/b}"
            ],
            "s3": {
                "s31": "${secret:kubernetes:a/b}",
                "s32": [
                    "${secret:kubernetes:a/b}",
                    "${secret:kubernetes:c/d}"
                ]
            },
            "s4": "${secret:kubernetes:c/d}"
        });

        let expectation = json!({
            "a": null,
            "b": "false,",
            "c": 123,
            "d": "val1",
            "e": [
                1,
                "2"
            ],
            "f": {
                "f1": 1,
                "f2": "val2"
            },
            "g": "val3",
            "${secret:kubernetes:a/b}": 123,
            "${secret:kubernetes:e/f}": 456,
            "s1": "secret-value-1",
            "s2": [
                "secret-value-1"
            ],
            "s3": {
                "s31": "secret-value-1",
                "s32": [
                    "secret-value-1",
                    "secret-value-2"
                ]
            },
            "s4": "secret-value-2"
        });
        assert_eq!(
            resolve_secret_references_in_json(dir_path, input.clone(), None).unwrap(),
            expectation
        );
        assert_eq!(
            discover_secret_references_in_json(&input).unwrap(),
            BTreeSet::from([
                SecretRef::Kubernetes {
                    name: "a".to_string(),
                    data_key: "b".to_string(),
                },
                SecretRef::Kubernetes {
                    name: "c".to_string(),
                    data_key: "d".to_string(),
                },
            ])
        );
        assert_eq!(
            discover_secret_references_in_json(&expectation).unwrap(),
            BTreeSet::from([])
        );
    }

    #[test]
    fn secret_resolution_connector_config() {
        // Create file at:
        // - <tempdir>/kubernetes/a/b
        // - <tempdir>/kubernetes/c/d
        let dir = tempfile::tempdir().unwrap();
        let dir_path = dir.path();
        let name_dir = &dir_path.join("kubernetes").join("a");
        create_dir_all(name_dir).unwrap();
        let data_key_file_path = &name_dir.join("b");
        let mut file = File::create(data_key_file_path).unwrap();
        file.write_all(b"secret-value-1").unwrap();
        let name_dir = &dir_path.join("kubernetes").join("c");
        create_dir_all(name_dir).unwrap();
        let data_key_file_path = &name_dir.join("d");
        let mut file = File::create(data_key_file_path).unwrap();
        file.write_all(b"secret-value-2").unwrap();

        // Resolve a connector configuration
        let connector_config_json = json!({
            "transport": {
              "name": "datagen",
              "config": {
                "plan": [{
                    "limit": 2,
                    "fields": {
                        "col1": { "values": [1, 2] },
                        "col2": { "values": ["${secret:kubernetes:a/b}", "${secret:kubernetes:c/d}"] }
                    }
                }]
              }
            },
            "format": {
              "name": "json",
              "config": {
                "example": "${secret:kubernetes:a/b}"
              }
            },
            "index": "${secret:kubernetes:e/f}"
        });
        assert_eq!(
            discover_secret_references_in_connector_config(&connector_config_json).unwrap(),
            BTreeSet::from([
                SecretRef::Kubernetes {
                    name: "a".to_string(),
                    data_key: "b".to_string(),
                },
                SecretRef::Kubernetes {
                    name: "c".to_string(),
                    data_key: "d".to_string(),
                },
            ])
        );

        let connector_config: ConnectorConfig =
            serde_json::from_value(connector_config_json).unwrap();

        let connector_config_secrets_resolved =
            resolve_secret_references_in_connector_config(dir_path, &connector_config).unwrap();

        // Transport configuration resolution
        let TransportConfig::Datagen(datagen_input_config) =
            connector_config_secrets_resolved.transport
        else {
            unreachable!();
        };
        assert_eq!(
            datagen_input_config.plan[0].fields["col2"]
                .values
                .as_ref()
                .unwrap(),
            &vec![json!("secret-value-1"), json!("secret-value-2")]
        );

        // Format configuration resolution
        let Some(format_config) = connector_config_secrets_resolved.format else {
            unreachable!();
        };
        assert_eq!(format_config.config, json!({"example": "secret-value-1"}));

        // Other fields should not be resolved
        assert_eq!(
            connector_config.index,
            Some("${secret:kubernetes:e/f}".to_string())
        );
    }

    /// An environment variable value is not registered.
    #[test]
    fn env_var_value_is_not_registered_for_redaction() {
        const VARIABLE: &str = "FELDERA_TEST_ENV_NOT_REGISTERED";
        // Set the environment before starting a child, without mutating the
        // process environment shared with the other tests and library threads.
        if std::env::var(VARIABLE).as_deref() != Ok("env-word-not-redacted") {
            let status = std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "secret_resolver::tests::env_var_value_is_not_registered_for_redaction",
                ])
                .env(VARIABLE, "env-word-not-redacted")
                .status()
                .unwrap();
            assert!(status.success());
            return;
        }
        let dir = tempfile::tempdir().unwrap();
        let redactor = SecretRedactor::new();
        assert_eq!(
            resolve_potential_secret_reference_string(
                dir.path(),
                "${env:FELDERA_TEST_ENV_NOT_REGISTERED}".to_string(),
                Some(&redactor),
            )
            .unwrap(),
            "env-word-not-redacted"
        );
        assert_eq!(
            redactor.redact("env-word-not-redacted"),
            "env-word-not-redacted"
        );
        assert_eq!(
            secret_redactor().redact("a env-word-not-redacted b"),
            "a env-word-not-redacted b"
        );
    }

    #[test]
    fn resolve_env_var_success() {
        // Set the environment variable
        unsafe {
            std::env::set_var("FELDERA_TEST_ENV_VAR_ABC123", "my_value");
        }

        let dir = tempfile::tempdir().unwrap();
        assert_eq!(
            resolve_potential_secret_reference_string(
                dir.path(),
                "${env:FELDERA_TEST_ENV_VAR_ABC123}".to_string(),
                None,
            )
            .unwrap(),
            "my_value"
        );

        unsafe {
            std::env::remove_var("FELDERA_TEST_ENV_VAR_ABC123");
        }
    }

    #[test]
    fn resolve_env_var_not_set() {
        let dir = tempfile::tempdir().unwrap();
        let env_ref_str = "${env:FELDERA_TEST_ENV_VAR_NOT_SET_XYZ}";
        unsafe {
            std::env::remove_var("FELDERA_TEST_ENV_VAR_NOT_SET_XYZ");
        }

        let MaybeSecretRef::SecretRef(expected_ref) =
            crate::secret_ref::MaybeSecretRef::new(env_ref_str.to_string()).unwrap()
        else {
            unreachable!();
        };

        assert_eq!(
            resolve_potential_secret_reference_string(dir.path(), env_ref_str.to_string(), None)
                .unwrap_err(),
            SecretRefResolutionError::EnvVarNotSet {
                env_ref: expected_ref,
                name: "FELDERA_TEST_ENV_VAR_NOT_SET_XYZ".to_string(),
            }
        );
    }

    #[test]
    fn resolve_env_var_in_connector_config() {
        unsafe {
            std::env::set_var("FELDERA_TEST_CONN_VAR_A", "resolved_value_a");
            std::env::set_var("FELDERA_TEST_CONN_VAR_B", "resolved_value_b");
        }

        let connector_config_json = json!({
            "transport": {
              "name": "datagen",
              "config": {
                "plan": [{
                    "limit": 2,
                    "fields": {
                        "col1": { "values": [1, 2] },
                        "col2": { "values": ["${env:FELDERA_TEST_CONN_VAR_A}", "${env:FELDERA_TEST_CONN_VAR_B}"] }
                    }
                }]
              }
            },
            "format": {
              "name": "json",
              "config": {
                "example": "${env:FELDERA_TEST_CONN_VAR_A}"
              }
            }
        });

        let connector_config: ConnectorConfig =
            serde_json::from_value(connector_config_json).unwrap();

        let dir = tempfile::tempdir().unwrap();
        let resolved =
            resolve_secret_references_in_connector_config(dir.path(), &connector_config).unwrap();

        let TransportConfig::Datagen(datagen_input_config) = resolved.transport else {
            unreachable!();
        };
        assert_eq!(
            datagen_input_config.plan[0].fields["col2"]
                .values
                .as_ref()
                .unwrap(),
            &vec![json!("resolved_value_a"), json!("resolved_value_b")]
        );

        let Some(format_config) = resolved.format else {
            unreachable!();
        };
        assert_eq!(format_config.config, json!({"example": "resolved_value_a"}));

        unsafe {
            std::env::remove_var("FELDERA_TEST_CONN_VAR_A");
            std::env::remove_var("FELDERA_TEST_CONN_VAR_B");
        }
    }
}
