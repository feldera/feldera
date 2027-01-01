//! Reads the PEM options of [`TlsConfig`], which the Postgres and Redis
//! connectors share.
//!
//! Each option is inline (`ssl_ca_pem`) or in a file (`ssl_ca_location`).
//! When both are set, the inline value wins.

use anyhow::{Context, Result as AnyResult};
use feldera_types::secret::Secret;
use feldera_types::transport::tls::TlsConfig;
use rustls::pki_types::{CertificateDer, PrivateKeyDer};

/// Returns the PEM text of an option that is inline or in a file, or `None`
/// if neither is set.
fn resolve_pem(
    inline: &Option<String>,
    location: &Option<String>,
    inline_name: &str,
    location_name: &str,
    endpoint_name: &str,
) -> AnyResult<Option<String>> {
    match (inline, location) {
        (Some(pem), Some(_)) => {
            tracing::warn!(
                "{endpoint_name}: both `{inline_name}` and `{location_name}` are provided; using `{inline_name}`"
            );
            Ok(Some(pem.clone()))
        }
        (Some(pem), None) => Ok(Some(pem.clone())),
        (None, Some(location)) => std::fs::read_to_string(location)
            .with_context(|| {
                format!("{endpoint_name}: failed to read `{location_name}` file '{location}'")
            })
            .map(Some),
        (None, None) => Ok(None),
    }
}

/// Returns the CA certificates (`ssl_ca_pem` or `ssl_ca_location`).
pub(crate) fn resolve_ca_pem(config: &TlsConfig, endpoint_name: &str) -> AnyResult<Option<String>> {
    resolve_pem(
        &config.ssl_ca_pem,
        &config.ssl_ca_location,
        "ssl_ca_pem",
        "ssl_ca_location",
        endpoint_name,
    )
}

/// Returns the client certificate (`ssl_client_pem` or `ssl_client_location`).
pub(crate) fn resolve_client_cert_pem(
    config: &TlsConfig,
    endpoint_name: &str,
) -> AnyResult<Option<String>> {
    resolve_pem(
        &config.ssl_client_pem,
        &config.ssl_client_location,
        "ssl_client_pem",
        "ssl_client_location",
        endpoint_name,
    )
}

/// Returns the client private key (`ssl_client_key` or
/// `ssl_client_key_location`).
pub(crate) fn resolve_client_key_pem(
    config: &TlsConfig,
    endpoint_name: &str,
) -> AnyResult<Option<Secret>> {
    let inline = config
        .ssl_client_key
        .as_ref()
        .map(|key| key.expose_secret().to_string());
    Ok(resolve_pem(
        &inline,
        &config.ssl_client_key_location,
        "ssl_client_key",
        "ssl_client_key_location",
        endpoint_name,
    )?
    .map(Secret::from))
}

/// Returns the certificates of `ssl_certificate_chain_location`, which extend
/// the client certificate.
pub(crate) fn resolve_chain_pem(
    config: &TlsConfig,
    endpoint_name: &str,
) -> AnyResult<Option<String>> {
    resolve_pem(
        &None,
        &config.ssl_certificate_chain_location,
        "",
        "ssl_certificate_chain_location",
        endpoint_name,
    )
}

/// Parses every certificate in `pem`. Fails if there is none.
pub(crate) fn parse_certs(pem: &str, what: &str) -> AnyResult<Vec<CertificateDer<'static>>> {
    let certs: Result<Vec<_>, _> = rustls_pemfile::certs(&mut pem.as_bytes()).collect();
    let certs = certs.with_context(|| format!("failed to parse {what} as PEM certificates"))?;
    if certs.is_empty() {
        anyhow::bail!("{what} contains no certificates");
    }
    Ok(certs)
}

/// Parses the first private key in `pem`.
pub(crate) fn parse_private_key(pem: &Secret) -> AnyResult<PrivateKeyDer<'static>> {
    // Only the PEM parser reads the secret to build the rustls key.
    // This call does not format or log it. Parse errors report only a
    // PEM marker line or a base64 error kind and omit the decoded key bytes.
    rustls_pemfile::private_key(&mut pem.expose_secret().as_bytes())
        .context("failed to parse client private key as PEM")?
        .context("client private key PEM contains no key")
}

#[cfg(test)]
#[deny(clippy::disallowed_methods)]
mod tests {
    use super::*;

    #[test]
    fn test_resolve_ca_pem_none_by_default() {
        assert!(
            resolve_ca_pem(&TlsConfig::default(), "test")
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn test_resolve_ca_pem_inline() {
        let pem = resolve_ca_pem(
            &TlsConfig {
                ssl_ca_pem: Some("inline-pem".to_string()),
                ..Default::default()
            },
            "test",
        )
        .unwrap();
        assert_eq!(pem.as_deref(), Some("inline-pem"));
    }

    #[test]
    fn test_resolve_ca_pem_reads_location() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("ca.pem");
        let contents = "-----BEGIN CERTIFICATE-----\nfromfile\n-----END CERTIFICATE-----";
        std::fs::write(&path, contents).unwrap();

        let pem = resolve_ca_pem(
            &TlsConfig {
                ssl_ca_location: Some(path.to_string_lossy().into_owned()),
                ..Default::default()
            },
            "test",
        )
        .unwrap();
        assert_eq!(pem.as_deref(), Some(contents));
    }

    #[test]
    fn test_resolve_ca_pem_inline_takes_precedence() {
        let pem = resolve_ca_pem(
            &TlsConfig {
                ssl_ca_pem: Some("inline-pem".to_string()),
                ssl_ca_location: Some("/does/not/exist.pem".to_string()),
                ..Default::default()
            },
            "test",
        )
        .unwrap();
        assert_eq!(pem.as_deref(), Some("inline-pem"));
    }

    #[test]
    fn test_resolve_ca_pem_missing_file_errors() {
        let err = resolve_ca_pem(
            &TlsConfig {
                ssl_ca_location: Some("/does/not/exist.pem".to_string()),
                ..Default::default()
            },
            "test",
        )
        .unwrap_err();
        assert_eq!(
            err.to_string(),
            "test: failed to read `ssl_ca_location` file '/does/not/exist.pem'"
        );
    }

    #[test]
    fn test_parse_private_key_error_hides_the_input() {
        let err = parse_private_key(&Secret::new("not-a-key-secret-2136")).unwrap_err();
        assert!(!format!("{err:#}").contains("secret-2136"), "{err:#}");
    }
}
