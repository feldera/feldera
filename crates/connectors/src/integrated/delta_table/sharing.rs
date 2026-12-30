//! Client for the directory-based access mode of the Delta Sharing protocol.
//!
//! In this mode the sharing server does not serve the data. It tells the
//! connector where the table is stored and issues temporary credentials for
//! that location, and the connector reads the Delta table from the object
//! store. Each arrow has a label that says what it carries: the dotted arrow,
//! labeled `files`, carries the table data, and the solid arrows carry a
//! token, a location, or a storage credential.
//!
//! ```text
//! ┌────────────────┐  access token   ┌────────────────┐
//! │ Token endpoint ├────────────────►│ SharingClient  │
//! └────────────────┘                 └───────┬────────┘
//!                                            │ location,
//!                                            │ credentials
//!                                            ▼
//!                               ┌───────────────────────────┐
//!                               │ SharingCredentialProvider │
//!                               └─────────────┬─────────────┘
//!                                             │ credential
//!                                             ▼
//! ┌────────────────┐     files       ┌────────────────┐
//! │  Delta table   │◄┄┄┄┄┄┄┄┄┄┄┄┄┄┄┄┄┤  Object store  │
//! └────────────────┘                 └────────────────┘
//! ```
//!
//! The token endpoint takes part only when the connector authenticates with a
//! client certificate. With the other two methods the bearer token comes from
//! the connector configuration or from a file.
//!
//! The location comes from the server, so [`TableLocation::parse`] accepts
//! only a URL in one of the three object stores. A server cannot point the
//! connector at the local file system.

use crate::util::truncate_ellipse;
use anyhow::{Context, Result as AnyResult, anyhow, bail};
use async_trait::async_trait;
use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use deltalake::aws::storage::S3ObjectStoreFactory;
use deltalake::logstore::object_store::aws::{AmazonS3ConfigKey, AwsCredential};
use deltalake::logstore::object_store::azure::{
    AzureConfigKey, AzureCredential, MicrosoftAzureBuilder, split_sas,
};
use deltalake::logstore::object_store::client::SpawnedReqwestConnector;
use deltalake::logstore::object_store::gcp::{
    GcpCredential, GoogleCloudStorageBuilder, GoogleConfigKey,
};
use deltalake::logstore::object_store::{
    CredentialProvider, Error as ObjectStoreError, ObjectStore, ObjectStoreScheme,
    Result as ObjectStoreResult,
};
use deltalake::logstore::{IORuntime, StorageConfig};
use deltalake::table::normalize_table_url;
use feldera_adapterlib::utils::backoff::calculate_backoff_delay;
use feldera_types::display_url::url_without_credentials;
use feldera_types::transport::delta_table::{DeltaSharingAuth, DeltaSharingConfig};
use jiff::Timestamp;
use reqwest::{Client, RequestBuilder, Response, StatusCode, header};
use serde::Deserialize;
use std::collections::HashMap;
use std::fmt::{Debug, Formatter};
use std::str::FromStr;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::Mutex;
use tokio::time::sleep;
use tracing::warn;
use url::Url;

/// How long before a token or a storage credential expires the connector
/// replaces it.
const EXPIRY_MARGIN: Duration = Duration::from_secs(60);

const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
const REQUEST_TIMEOUT: Duration = Duration::from_secs(60);

/// The lifetime that the connector assumes for storage credentials for which
/// the server gives no expiration time. It is the shortest lifetime of
/// temporary credentials in AWS.
const DEFAULT_CREDENTIAL_LIFETIME: Duration = Duration::from_secs(15 * 60);

/// How the connector sends a request again when the server is not reachable
/// or answers with HTTP 429 or 5xx.
#[derive(Clone, Copy)]
struct RetryPolicy {
    /// Returns the delay before a retry. The argument is the number of
    /// retries before it.
    delay: fn(u32) -> Duration,
    /// No attempt starts later than this after the first attempt.
    timeout: Duration,
}

/// The connector waits about one minute for the server before it reports an
/// error. The delays are those of the other requests of the connector.
const RETRY_POLICY: RetryPolicy = RetryPolicy {
    delay: calculate_backoff_delay,
    timeout: Duration::from_secs(60),
};

/// The most bytes of an error answer that an error message quotes. An error
/// answer can be a full HTML page.
const MAX_ERROR_BODY_LEN: usize = 1024;

/// What the connector tells the server that it can read.
///
/// The connector reads the table from storage, where delta-rs checks the
/// table features. This list only keeps the server from refusing the metadata
/// request for a table that uses one of them.
const CAPABILITIES: &str = "responseformat=delta,parquet;readerfeatures=deletionvectors,\
    columnmapping,timestampntz,v2checkpoint,vacuumprotocolcheck,typewidening,\
    typewidening-preview,varianttype,varianttype-preview";

/// Returns how long a value that expires after `lifetime` stays in use.
///
/// The value is replaced [`EXPIRY_MARGIN`] before it expires. A value that
/// lives less than twice that margin is replaced after half of its lifetime.
fn usable_for(lifetime: Duration) -> Duration {
    lifetime.saturating_sub(EXPIRY_MARGIN).max(lifetime / 2)
}

/// A token or a credential, with the time at which the connector replaces it.
struct Cached<T> {
    value: T,
    /// `None` if the value does not expire.
    replace_at: Option<Instant>,
}

impl<T> Cached<T> {
    fn new(value: T, lifetime: Option<Duration>) -> Self {
        Self {
            value,
            replace_at: lifetime.map(|lifetime| Instant::now() + usable_for(lifetime)),
        }
    }

    fn is_usable(&self) -> bool {
        self.replace_at.is_none_or(|at| Instant::now() < at)
    }
}

/// Returns the text of `error` and of its causes.
fn error_chain(error: &dyn std::error::Error) -> String {
    let mut text = error.to_string();
    let mut next = error.source();
    while let Some(cause) = next {
        text.push_str(&format!(": {cause}"));
        next = cause.source();
    }
    text
}

/// Sends the request that `build` returns, and sends it again after a delay
/// if the server is not reachable or answers with HTTP 429 or 5xx.
///
/// Each failed attempt but the last one is logged as a warning. An error of
/// the HTTP client does not name the URL of the request, which can hold
/// credentials: the caller names the server.
///
/// # Arguments
///
/// * `request` - what the request is, for the warnings.
/// * `build` - makes the request. It is called once for each attempt.
/// * `policy` - the delays between the attempts, and when the attempts stop.
///
/// # Returns
///
/// The answer of the server, which can be an error answer, or the error of
/// the last attempt if no answer arrived.
async fn send_with_retries(
    request: &str,
    build: impl Fn() -> RequestBuilder,
    policy: RetryPolicy,
) -> Result<Response, reqwest::Error> {
    let start = Instant::now();
    let mut retries = 0;
    loop {
        let result = build().send().await.map_err(reqwest::Error::without_url);
        let reason = match &result {
            Ok(response)
                if response.status() != StatusCode::TOO_MANY_REQUESTS
                    && !response.status().is_server_error() =>
            {
                return result;
            }
            Ok(response) => format!("HTTP {}", response.status()),
            Err(e) => error_chain(e),
        };
        let delay = (policy.delay)(retries);
        if start.elapsed() + delay > policy.timeout {
            return result;
        }
        warn!("{request} failed: {reason}; retrying in {delay:?}");
        sleep(delay).await;
        retries += 1;
    }
}

/// Describes an error answer for an error message: the status and the start
/// of the body.
async fn error_text(response: Response) -> String {
    let status = response.status();
    let body = response.text().await.unwrap_or_default();
    let body = body.split_whitespace().collect::<Vec<_>>().join(" ");
    let body = truncate_ellipse(&body, MAX_ERROR_BODY_LEN, "...");
    if body.is_empty() {
        format!("HTTP {status}")
    } else {
        format!("HTTP {status}: {body}")
    }
}

/// Returns the `iss`, `sub`, and `aud` claims of `token` as text for an error
/// message, or `None` if `token` is not a JSON Web Token with such claims.
fn token_claims(token: &str) -> Option<String> {
    let mut parts = token.split('.');
    let (_header, payload, _signature) = (parts.next()?, parts.next()?, parts.next()?);
    if parts.next().is_some() {
        return None;
    }
    let payload = URL_SAFE_NO_PAD.decode(payload.trim_end_matches('=')).ok()?;
    let claims: serde_json::Map<String, serde_json::Value> =
        serde_json::from_slice(&payload).ok()?;
    let shown: Vec<String> = ["iss", "sub", "aud"]
        .iter()
        .filter_map(|name| claims.get(*name).map(|value| format!("{name}={value}")))
        .collect();
    (!shown.is_empty()).then(|| shown.join(", "))
}

/// The answer of an OAuth token endpoint to a client credentials request.
#[derive(Deserialize)]
struct TokenResponse {
    access_token: String,
    /// Lifetime of the token in seconds.
    expires_in: Option<u64>,
}

/// Gets access tokens from an OAuth token endpoint with the client
/// credentials grant, to which the TLS client certificate of the HTTP client
/// is the credential (RFC 8705).
struct TokenEndpoint {
    url: Url,
    client_id: String,
    token: Mutex<Option<Cached<String>>>,
}

impl TokenEndpoint {
    /// Returns an access token.
    ///
    /// # Arguments
    ///
    /// * `http` - the HTTP client, which holds the client certificate.
    /// * `renew` - request a new token even if the current one has not
    ///   expired.
    /// * `retry` - see [`send_with_retries`].
    async fn access_token(
        &self,
        http: &Client,
        renew: bool,
        retry: RetryPolicy,
    ) -> AnyResult<String> {
        let mut token = self.token.lock().await;
        if !renew
            && let Some(token) = token.as_ref()
            && token.is_usable()
        {
            return Ok(token.value.clone());
        }

        let form = [
            ("grant_type", "client_credentials"),
            ("client_id", self.client_id.as_str()),
        ];
        let shown_url = url_without_credentials(self.url.as_str());
        let request = format!("request to the token endpoint '{shown_url}'");
        let response =
            send_with_retries(&request, || http.post(self.url.clone()).form(&form), retry)
                .await
                .map_err(|e| anyhow!("{request} failed: {:#}", anyhow!(e)))?;
        if !response.status().is_success() {
            bail!(
                "the token endpoint '{shown_url}' refused the client credentials request of \
                 client '{}': {}",
                self.client_id,
                error_text(response).await
            );
        }
        let body = response
            .bytes()
            .await
            .map_err(reqwest::Error::without_url)
            .with_context(|| {
                format!("error reading the answer of the token endpoint '{shown_url}'")
            })?;
        let answer: TokenResponse = serde_json::from_slice(&body).with_context(|| {
            format!("the answer of the token endpoint '{shown_url}' is not an OAuth token response")
        })?;

        let fresh = Cached::new(
            answer.access_token,
            answer.expires_in.map(Duration::from_secs),
        );
        let value = fresh.value.clone();
        *token = Some(fresh);
        Ok(value)
    }
}

/// Where the bearer token for the sharing server comes from.
enum TokenSource {
    /// The token in the connector configuration.
    Fixed(String),
    /// A file that is read again for each request, because its writer
    /// replaces the token before it expires.
    File(String),
    Endpoint(TokenEndpoint),
}

/// The part of the table metadata that directory-based access needs.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct TableMetadata {
    location: Option<String>,
    #[serde(default)]
    auxiliary_locations: Option<Vec<String>>,
    #[serde(default)]
    access_modes: Option<Vec<String>>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct MetadataLine {
    meta_data: Option<TableMetadata>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct AwsTempCredentials {
    access_key_id: String,
    secret_access_key: String,
    session_token: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct AzureUserDelegationSas {
    sas_token: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct GcpOauthToken {
    oauth_token: String,
}

/// Temporary credentials for the storage location of a table, in one of the
/// three forms of the protocol.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct TemporaryCredentials {
    aws_temp_credentials: Option<AwsTempCredentials>,
    azure_user_delegation_sas: Option<AzureUserDelegationSas>,
    gcp_oauth_token: Option<GcpOauthToken>,
    /// Milliseconds since the Unix epoch. See [`TemporaryCredentials::lifetime`]
    /// for credentials without it.
    expiration_time: Option<i64>,
}

#[derive(Deserialize)]
struct TemporaryCredentialsResponse {
    credentials: TemporaryCredentials,
}

impl TemporaryCredentials {
    /// Returns the time until the credentials expire.
    ///
    /// If the server did not set an expiration time, this is
    /// [`DEFAULT_CREDENTIAL_LIFETIME`]. Thus, the connector does not keep
    /// credentials that can expire at a time that it does not know.
    fn lifetime(&self) -> Duration {
        match self.expiration_time {
            Some(expiration) => {
                let millis = expiration.saturating_sub(Timestamp::now().as_millisecond());
                Duration::from_millis(millis.max(0) as u64)
            }
            None => DEFAULT_CREDENTIAL_LIFETIME,
        }
    }

    fn into_aws(self) -> AnyResult<AwsCredential> {
        let aws = self.aws_temp_credentials.ok_or_else(|| {
            anyhow!("the server returned no AWS credentials for an Amazon S3 location")
        })?;
        Ok(AwsCredential {
            key_id: aws.access_key_id,
            secret_key: aws.secret_access_key,
            token: Some(aws.session_token),
        })
    }

    fn into_azure(self) -> AnyResult<AzureCredential> {
        let sas = self
            .azure_user_delegation_sas
            .ok_or_else(|| anyhow!("the server returned no SAS token for an Azure location"))?;
        let pairs = split_sas(&sas.sas_token)
            .map_err(|e| anyhow!("the server returned an invalid SAS token: {e}"))?;
        Ok(AzureCredential::SASToken(pairs))
    }

    fn into_gcp(self) -> AnyResult<GcpCredential> {
        let token = self.gcp_oauth_token.ok_or_else(|| {
            anyhow!("the server returned no OAuth token for a Google Cloud Storage location")
        })?;
        Ok(GcpCredential {
            bearer: token.oauth_token,
        })
    }
}

/// The storage location of a shared table.
#[derive(Debug)]
struct TableLocation {
    /// The location as the server names it. A credential request repeats
    /// this text.
    name: String,
    /// The location as the URL of a Delta table.
    url: Url,
    /// The kind of object store that `url` names.
    scheme: ObjectStoreScheme,
}

impl TableLocation {
    /// Checks the storage location that the server returned.
    ///
    /// The location must be a URL in Amazon S3, Azure Blob Storage, or Google
    /// Cloud Storage. Every other location is refused, which includes a path
    /// in the local file system.
    ///
    /// # Arguments
    ///
    /// * `location` - the location as the server names it.
    ///
    /// # Returns
    ///
    /// The location, or `None` if the connector cannot read from it.
    fn parse(location: &str) -> Option<Self> {
        let url = Url::parse(location).ok()?;
        // delta-rs opens a table only through the URL schemes of the object
        // stores, and not through an `https` URL of the same store.
        if matches!(url.scheme(), "http" | "https") {
            return None;
        }
        let (scheme, _path) = ObjectStoreScheme::parse(&url).ok()?;
        matches!(
            scheme,
            ObjectStoreScheme::AmazonS3
                | ObjectStoreScheme::MicrosoftAzure
                | ObjectStoreScheme::GoogleCloudStorage
        )
        .then(|| Self {
            name: location.to_string(),
            url: normalize_table_url(&url),
            scheme,
        })
    }
}

/// Client for one table on a Delta Sharing server.
pub(crate) struct SharingClient {
    http: Client,
    /// `<endpoint>/shares/<share>/schemas/<schema>/tables/<table>`.
    table_url: Url,
    /// `<share>.<schema>.<table>`, for error messages.
    table_name: String,
    /// The endpoint of the server without credentials, for error messages.
    server: String,
    token_source: TokenSource,
    retry: RetryPolicy,
}

impl Debug for SharingClient {
    /// Formats the client without its token.
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SharingClient")
            .field(
                "table_url",
                &url_without_credentials(self.table_url.as_str()),
            )
            .finish_non_exhaustive()
    }
}

impl SharingClient {
    /// Creates a client for the table that `config` names.
    ///
    /// # Arguments
    ///
    /// * `config` - the Delta Sharing settings of the connector.
    ///
    /// # Returns
    ///
    /// The client, or an error if the client certificate or its key is not
    /// valid PEM.
    pub(crate) fn new(config: &DeltaSharingConfig) -> AnyResult<Self> {
        Self::with_http_client(config, Client::builder().https_only(true), RETRY_POLICY)
    }

    /// Creates a client on top of `http`, to which it adds the timeouts and
    /// the client certificate.
    fn with_http_client(
        config: &DeltaSharingConfig,
        http: reqwest::ClientBuilder,
        retry: RetryPolicy,
    ) -> AnyResult<Self> {
        crate::ensure_default_crypto_provider();
        let mut http = http
            .connect_timeout(CONNECT_TIMEOUT)
            .timeout(REQUEST_TIMEOUT)
            .user_agent(concat!("feldera-delta-sharing/", env!("CARGO_PKG_VERSION")));

        let token_source = match &config.auth {
            DeltaSharingAuth::BearerToken(token) => TokenSource::Fixed(token.clone()),
            DeltaSharingAuth::TokenFile(path) => TokenSource::File(path.clone()),
            DeltaSharingAuth::ClientCertificate {
                token_endpoint,
                client_id,
                client_pem,
                client_key,
            } => {
                let identity =
                    reqwest::Identity::from_pem(format!("{client_key}\n{client_pem}").as_bytes())
                        .context(
                        "'delta_sharing_client_pem' and 'delta_sharing_client_key' are not a \
                     certificate chain and a private key in PEM format",
                    )?;
                http = http.identity(identity);
                TokenSource::Endpoint(TokenEndpoint {
                    url: token_endpoint.clone(),
                    client_id: client_id.clone(),
                    token: Mutex::new(None),
                })
            }
        };

        let server = url_without_credentials(config.endpoint.as_str());
        let mut table_url = config.endpoint.clone();
        table_url
            .path_segments_mut()
            .map_err(|()| anyhow!("invalid 'delta_sharing_endpoint' URL '{server}'"))?
            .pop_if_empty()
            .extend([
                "shares",
                &config.share,
                "schemas",
                &config.schema,
                "tables",
                &config.table,
            ]);

        Ok(Self {
            http: http
                .build()
                .context("error creating the HTTP client for the Delta Sharing server")?,
            table_url,
            table_name: format!("{}.{}.{}", config.share, config.schema, config.table),
            server,
            token_source,
            retry,
        })
    }

    /// Returns the bearer token for the next request to the sharing server.
    ///
    /// # Arguments
    ///
    /// * `renew` - get a new access token from the token endpoint even if the
    ///   current one has not expired. The other token sources ignore it.
    async fn bearer_token(&self, renew: bool) -> AnyResult<String> {
        match &self.token_source {
            TokenSource::Fixed(token) => Ok(token.clone()),
            TokenSource::File(path) => {
                let token = tokio::fs::read_to_string(path).await.with_context(|| {
                    format!("error reading 'delta_sharing_token_file' '{path}'")
                })?;
                let token = token.trim();
                if token.is_empty() {
                    bail!("'delta_sharing_token_file' '{path}' is empty");
                }
                Ok(token.to_string())
            }
            TokenSource::Endpoint(endpoint) => {
                endpoint.access_token(&self.http, renew, self.retry).await
            }
        }
    }

    /// Sends a request to the sharing server with the bearer token.
    ///
    /// If the server answers HTTP 401 and the token is not fixed, the client
    /// gets the token again and sends the request one more time.
    ///
    /// # Arguments
    ///
    /// * `operation` - what the request does, for error messages.
    /// * `build` - makes the request without its token.
    ///
    /// # Returns
    ///
    /// The body of a successful answer.
    async fn send(
        &self,
        operation: &str,
        build: impl Fn(&Client) -> RequestBuilder,
    ) -> AnyResult<bytes::Bytes> {
        let request = format!(
            "Delta Sharing request to {operation} of table '{}' on server '{}'",
            self.table_name, self.server
        );
        let failed = |reason: String| anyhow!("{request} failed: {reason}");

        let mut renew = false;
        loop {
            let token = self.bearer_token(renew).await?;
            let response = send_with_retries(
                &request,
                || build(&self.http).bearer_auth(&token),
                self.retry,
            )
            .await
            .map_err(|e| failed(format!("{:#}", anyhow!(e))))?;

            let status = response.status();
            if status.is_success() {
                return response
                    .bytes()
                    .await
                    .map_err(|e| failed(format!("error reading the answer: {}", e.without_url())));
            }
            if status == StatusCode::UNAUTHORIZED
                && !renew
                && !matches!(self.token_source, TokenSource::Fixed(_))
            {
                renew = true;
                continue;
            }

            let mut reason = error_text(response).await;
            if matches!(status, StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN)
                && let Some(claims) = token_claims(&token)
            {
                reason.push_str(&format!(" (claims of the token: {claims})"));
            }
            return Err(failed(reason));
        }
    }

    /// Returns the URL of the REST resource `leaf` of the table.
    fn resource_url(&self, leaf: &str) -> Url {
        let mut url = self.table_url.clone();
        url.path_segments_mut()
            .expect("the table URL was built with path segments")
            .push(leaf);
        url
    }

    /// Asks the server where the table is stored.
    ///
    /// # Returns
    ///
    /// The storage location of the table, or an error if the server does not
    /// offer directory-based access to the table, or if the table has files
    /// in more than one location.
    async fn table_location(&self) -> AnyResult<TableLocation> {
        let url = self.resource_url("metadata");
        let body = self
            .send("read the metadata", |http| {
                http.get(url.clone())
                    .header("delta-sharing-capabilities", CAPABILITIES)
            })
            .await?;

        let metadata = body
            .split(|byte| *byte == b'\n')
            .filter_map(|line| serde_json::from_slice::<MetadataLine>(line).ok())
            .find_map(|line| line.meta_data)
            .ok_or_else(|| {
                anyhow!(
                    "the Delta Sharing server returned no metadata for table '{}'",
                    self.table_name
                )
            })?;

        let access_modes = metadata.access_modes.unwrap_or_default();
        if !access_modes
            .iter()
            .any(|mode| mode.eq_ignore_ascii_case("dir"))
        {
            bail!(
                "the Delta Sharing server does not offer directory-based access to table '{}' \
                 (access modes of the table: {}); the connector cannot read a table through \
                 pre-signed URLs",
                self.table_name,
                if access_modes.is_empty() {
                    "url".to_string()
                } else {
                    access_modes.join(", ")
                }
            );
        }
        if metadata
            .auxiliary_locations
            .is_some_and(|locations| !locations.is_empty())
        {
            bail!(
                "table '{}' has files outside its root directory (auxiliary locations), \
                 which the connector does not support",
                self.table_name
            );
        }
        let location = metadata.location.ok_or_else(|| {
            anyhow!(
                "the Delta Sharing server returned no storage location for table '{}'",
                self.table_name
            )
        })?;
        TableLocation::parse(&location).ok_or_else(|| {
            anyhow!(
                "the storage location '{location}' of table '{}' is not supported: the \
                 connector reads shared tables from Amazon S3 ('s3://'), Azure Blob Storage \
                 ('abfss://'), and Google Cloud Storage ('gs://')",
                self.table_name
            )
        })
    }

    /// Asks the server for temporary credentials for `location`, the storage
    /// location of the table as the server names it.
    async fn temporary_credentials(&self, location: &str) -> AnyResult<TemporaryCredentials> {
        let url = self.resource_url("temporary-table-credentials");
        let request = serde_json::json!({ "location": location }).to_string();
        let body = self
            .send("get storage credentials", |http| {
                http.post(url.clone())
                    .header(header::CONTENT_TYPE, "application/json; charset=utf-8")
                    .body(request.clone())
            })
            .await?;
        let response: TemporaryCredentialsResponse =
            serde_json::from_slice(&body).with_context(|| {
                format!(
                    "the Delta Sharing server returned invalid storage credentials for table '{}'",
                    self.table_name
                )
            })?;
        Ok(response.credentials)
    }
}

/// Gives an object store the temporary credentials that the sharing server
/// issues for a table, and replaces them before they expire.
struct SharingCredentialProvider<C> {
    client: Arc<SharingClient>,
    /// The storage location of the table as the server names it.
    location: String,
    /// Takes the credential of this object store out of the server's answer.
    convert: fn(TemporaryCredentials) -> AnyResult<C>,
    credential: Mutex<Option<Cached<Arc<C>>>>,
}

impl<C> SharingCredentialProvider<C> {
    fn new(
        client: Arc<SharingClient>,
        location: String,
        convert: fn(TemporaryCredentials) -> AnyResult<C>,
    ) -> Arc<Self> {
        Arc::new(Self {
            client,
            location,
            convert,
            credential: Mutex::new(None),
        })
    }
}

impl<C> Debug for SharingCredentialProvider<C> {
    /// Formats the provider without its credential.
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SharingCredentialProvider")
            .field("table", &self.client.table_name)
            .finish_non_exhaustive()
    }
}

#[async_trait]
impl<C: Send + Sync> CredentialProvider for SharingCredentialProvider<C> {
    type Credential = C;

    async fn get_credential(&self) -> ObjectStoreResult<Arc<C>> {
        let mut credential = self.credential.lock().await;
        if let Some(credential) = credential.as_ref()
            && credential.is_usable()
        {
            return Ok(credential.value.clone());
        }

        let fresh = async {
            let temporary = self.client.temporary_credentials(&self.location).await?;
            let lifetime = temporary.lifetime();
            Ok(Cached::new(
                Arc::new((self.convert)(temporary)?),
                Some(lifetime),
            ))
        }
        .await
        .map_err(|e: anyhow::Error| ObjectStoreError::Generic {
            store: "DeltaSharing",
            source: e.into(),
        })?;
        let value = fresh.value.clone();
        *credential = Some(fresh);
        Ok(value)
    }
}

/// The object store that holds a shared table.
pub(crate) struct SharedTableStorage {
    /// The store, with `/` at the root of the bucket or container.
    pub(crate) store: Arc<dyn ObjectStore>,
    /// The URL of the table directory in that store.
    pub(crate) location: Url,
}

/// Returns true if the object store reads the region of an S3 bucket from
/// `name`, the name of a storage option or of an environment variable in
/// uppercase or lowercase.
fn is_s3_region_key(name: &str) -> bool {
    matches!(
        AmazonS3ConfigKey::from_str(&name.to_ascii_lowercase()),
        Ok(AmazonS3ConfigKey::Region | AmazonS3ConfigKey::DefaultRegion)
    )
}

/// Returns true if `options` or the environment give the region of an S3
/// bucket.
///
/// # Arguments
///
/// * `options` - the storage options of the connector.
/// * `env_names` - the names of the environment variables that are set.
fn s3_region_is_set(
    options: &HashMap<String, String>,
    env_names: impl IntoIterator<Item = String>,
) -> bool {
    options.keys().any(|key| is_s3_region_key(key))
        || env_names.into_iter().any(|name| is_s3_region_key(&name))
}

/// Opens the object store that holds the table of `client`.
///
/// # Arguments
///
/// * `client` - the client for the table.
/// * `storage_options` - the storage options of the connector, such as
///   `aws_region` and the HTTP client settings.
/// * `io_runtime` - the runtime on which the object store sends its requests.
///
/// # Returns
///
/// The store and the location of the table. The store gets its credentials
/// from the sharing server and replaces them before they expire.
pub(crate) async fn open_storage(
    client: Arc<SharingClient>,
    storage_options: &HashMap<String, String>,
    io_runtime: IORuntime,
) -> AnyResult<SharedTableStorage> {
    let TableLocation {
        name: location_name,
        url: location,
        scheme,
    } = client.table_location().await?;
    let config = StorageConfig::parse_options(storage_options.clone())
        .map_err(|e| anyhow!("invalid storage options: {e}"))?
        .with_io_runtime(io_runtime);
    let build_error = |e: &dyn std::fmt::Display| {
        anyhow!("error opening the object store for the storage location '{location}': {e}")
    };

    let store: Arc<dyn ObjectStore> = match scheme {
        ObjectStoreScheme::AmazonS3 => {
            let env_names = std::env::vars_os().filter_map(|(name, _)| name.into_string().ok());
            if !s3_region_is_set(storage_options, env_names) {
                bail!(
                    "table '{}' is in Amazon S3 ('{location}'): set 'aws_region' to the \
                     region of the bucket",
                    client.table_name
                );
            }
            let provider = SharingCredentialProvider::new(
                client.clone(),
                location_name,
                TemporaryCredentials::into_aws,
            );
            let (store, _prefix) = S3ObjectStoreFactory::default()
                .build_object_store(&location, &config, Some(provider))
                .map_err(|e| build_error(&e))?;
            store
        }
        ObjectStoreScheme::MicrosoftAzure => {
            let provider = SharingCredentialProvider::new(
                client.clone(),
                location_name,
                TemporaryCredentials::into_azure,
            );
            let mut builder = MicrosoftAzureBuilder::new()
                .with_url(location.to_string())
                .with_retry(config.retry.clone())
                .with_credentials(provider);
            if let Some(runtime) = &config.runtime {
                builder =
                    builder.with_http_connector(SpawnedReqwestConnector::new(runtime.get_handle()));
            }
            for (key, value) in config.raw() {
                if let Ok(key) = AzureConfigKey::from_str(&key.to_ascii_lowercase()) {
                    builder = builder.with_config(key, value.clone());
                }
            }
            Arc::new(builder.build().map_err(|e| build_error(&e))?)
        }
        ObjectStoreScheme::GoogleCloudStorage => {
            let provider = SharingCredentialProvider::new(
                client.clone(),
                location_name,
                TemporaryCredentials::into_gcp,
            );
            let mut builder = GoogleCloudStorageBuilder::new()
                .with_url(location.to_string())
                .with_retry(config.retry.clone())
                .with_credentials(provider);
            if let Some(runtime) = &config.runtime {
                builder =
                    builder.with_http_connector(SpawnedReqwestConnector::new(runtime.get_handle()));
            }
            for (key, value) in config.raw() {
                if let Ok(key) = GoogleConfigKey::from_str(&key.to_ascii_lowercase()) {
                    builder = builder.with_config(key, value.clone());
                }
            }
            Arc::new(builder.build().map_err(|e| build_error(&e))?)
        }
        _ => unreachable!("TableLocation::parse accepts only the three object stores"),
    };

    Ok(SharedTableStorage { store, location })
}

#[cfg(test)]
#[deny(clippy::disallowed_methods)]
mod test;
