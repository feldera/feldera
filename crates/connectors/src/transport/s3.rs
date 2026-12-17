use super::InputReaderCommand;
use crate::transport::InputEndpoint;
use crate::{
    InputBuffer, InputConsumer, InputReader, Parser, TransportInputEndpoint, format::StreamSplitter,
};
use anyhow::anyhow;
use anyhow::{Error as AnyError, Result as AnyResult, bail};
use async_channel::{Receiver, SendError, Sender, bounded, unbounded};
use aws_sdk_s3::error::{ProvideErrorMetadata, SdkError};
use aws_sdk_s3::operation::{get_object::GetObjectOutput, list_objects_v2::ListObjectsV2Error};
use chrono::{DateTime, Utc};
use feldera_adapterlib::diagnostic::ConnectorDiagnostic;
use feldera_adapterlib::{
    PipelineState,
    format::BufferSize,
    transport::{Resume, Watermark, parse_resume_info},
};
use feldera_storage::tokio::TOKIO;
use feldera_types::adapter_stats::ConnectorHealth;
use feldera_types::error::debug_detail;
use feldera_types::secret_redaction::SecretRedactor;
use feldera_types::transport::s3::S3InputConfig;
use feldera_types::{config::FtModel, program_schema::Relation};
use futures::future::join_all;
#[cfg(any(test, feature = "testing"))]
use mockall::automock;
use serde::{Deserialize, Serialize};
use std::time::Duration;
use std::{
    collections::{BTreeMap, VecDeque},
    hash::Hasher,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    thread,
};
use tokio::sync::Mutex;
use tokio::sync::watch::{Receiver as WatchReceiver, channel as watch_channel, error::RecvError};
use tracing::{Instrument, error, info_span};

/// How long to wait before retry number `retries` (counting from 0) of a
/// failed request: 100 ms, doubled for each retry, at most 20 s.
fn retry_backoff(retries: u32) -> Duration {
    const MAX: Duration = Duration::from_secs(20);
    // 2^8 * 100 ms is already more than `MAX`, so a larger shift changes
    // nothing, and the cap keeps the shift from overflowing.
    Duration::from_millis(100 << retries.min(16)).min(MAX)
}

/// Whether a failed object listing can succeed if it is tried again.
///
/// The SDK already retried throttling, server errors, and connection failures
/// a few times, so these errors come here only during a longer outage.  A
/// client error, such as a missing bucket, wrong credentials, or a wrong
/// region, comes back on each try, except for the few that pass with time.
fn listing_error_is_transient(error: &AnyError) -> bool {
    let Some(error) = error.downcast_ref::<SdkError<ListObjectsV2Error>>() else {
        // Nothing shows that the error is permanent.
        return true;
    };
    match error {
        SdkError::ConstructionFailure(_) => false,
        SdkError::ServiceError(context) => {
            let status = context.raw().status().as_u16();
            status >= 500
                || matches!(status, 408 | 429)
                || matches!(
                    context.err().code(),
                    Some("RequestTimeout" | "ExpiredToken" | "RequestTimeTooSkewed")
                )
        }
        // Timeouts, connection failures, and responses that could not be read.
        _ => true,
    }
}

/// A one-line description of a failed object listing, such as
/// `HTTP 403 AccessDenied: Access Denied` for an error that the store
/// returned, or the chain of causes for any other error.
fn listing_error_message(error: &AnyError) -> String {
    if let Some(SdkError::ServiceError(context)) =
        error.downcast_ref::<SdkError<ListObjectsV2Error>>()
    {
        let status = context.raw().status().as_u16();
        let service_error = context.err();
        match (service_error.code(), service_error.message()) {
            (Some(code), Some(message)) => return format!("HTTP {status} {code}: {message}"),
            (Some(code), None) => return format!("HTTP {status} {code}"),
            _ => return format!("HTTP {status}: {error:#}"),
        }
    }
    format!("{error:#}")
}

/// The part of [`listing_error_message`] that is safe for the log at `info`
/// and above: the HTTP status and the error code. The message of the store can
/// quote a key or a prefix, which can hold partition values.
fn listing_error_summary(error: &AnyError) -> String {
    if let Some(SdkError::ServiceError(context)) =
        error.downcast_ref::<SdkError<ListObjectsV2Error>>()
    {
        let status = context.raw().status().as_u16();
        return match context.err().code() {
            Some(code) => format!("HTTP {status} {code}"),
            None => format!("HTTP {status}"),
        };
    }
    "the store did not answer".to_string()
}

/// Number of object paths in the queue.
/// Must be small, since these paths are considered in-progress and
/// written as part of step metadata.
const OBJECT_QUEUE_LEN: usize = 8;

pub struct S3InputEndpoint {
    redactor: Arc<SecretRedactor>,
    config: Arc<S3InputConfig>,
}

impl S3InputEndpoint {
    pub fn new(config: S3InputConfig, redactor: Arc<SecretRedactor>) -> AnyResult<Self> {
        Self::validate(&config).map_err(|e| ConnectorDiagnostic::from_anyhow(e, &redactor))?;
        Ok(Self {
            config: Arc::new(config),
            redactor,
        })
    }

    fn validate(config: &S3InputConfig) -> AnyResult<()> {
        if !config.no_sign_request {
            match (&config.aws_access_key_id, &config.aws_secret_access_key) {
                (None, None) => {
                    tracing::info!(
                        "both 'aws_access_key_id' and 'aws_secret_access_key' are not set; reading credentials from the environment"
                    );
                }
                (Some(_), None) => bail!(
                    "'aws_access_key_id' set but 'aws_secret_access_key' not set; either set both or unset both to read from the environment"
                ),
                (None, Some(_)) => bail!(
                    "'aws_secret_access_key' set but 'aws_access_key_id' not set; either set both or unset both to read from the environment"
                ),
                _ => {}
            }
        }

        if config.key.is_none() && config.prefix.is_none() {
            bail!("either 'key' or 'prefix' property must be specified");
        }

        if config.key.is_some() && config.prefix.is_some() {
            bail!(
                "connector configuration specifies both 'key' and 'prefix' properties; please specify only one"
            );
        }

        if config.max_concurrent_fetches == 0 {
            bail!(
                "invalid 'max_concurrent_fetches' value: 'max_concurrent_fetches' must be greater than 0"
            );
        }

        Ok(())
    }
}

/// 0-based index of the key in the list of keys retrieved from S3.
type KeyIndex = u64;

/// Describes a key that has been partially processed.
#[derive(Debug, Serialize, Deserialize, Clone)]
struct PartiallyProcessedKey {
    /// Key
    key: String,

    /// All records before this offset have been ingested.
    /// None means tha the entire key was processed.
    completed_offset: Option<u64>,
}

struct PartiallyProcessedKeysInner {
    by_index: BTreeMap<KeyIndex, PartiallyProcessedKey>,
    by_key: BTreeMap<String, KeyIndex>,
}

impl PartiallyProcessedKeysInner {
    /// Remove key. Panics if the key is not present.
    fn remove_key(&mut self, key_index: KeyIndex) {
        let key = &self.by_index.get(&key_index).unwrap().key;

        self.by_key.remove(key);
        self.by_index.remove(&key_index);
    }

    /// Insert a new key. Assigns the next sequential index after the last index in the map to the new key.
    fn insert_key(&mut self, key: PartiallyProcessedKey) -> KeyIndex {
        let key_index = self
            .by_index
            .last_key_value()
            .map(|(k, _)| *k + 1)
            .unwrap_or(0);

        self.by_key.insert(key.key.clone(), key_index);
        self.by_index.insert(key_index, key);

        key_index
    }

    /// Remove keys from the start of the map such that all previous keys have been fully processed.
    /// Keeps at least one fully processed key, so we can use it as a starting point for listing
    /// objects after recovery.
    fn cleanup(&mut self) {
        while self.by_index.len() >= 2 {
            let mut iter = self.by_index.iter();
            if iter.next().unwrap().1.completed_offset.is_none()
                && iter.next().unwrap().1.completed_offset.is_none()
            {
                self.remove_key(*self.by_index.first_key_value().unwrap().0);
            } else {
                return;
            }
        }
    }
}

/// Information about partially processed keys.
///
/// Used to restore connector state from a checkpoint.
#[derive(Clone)]
struct PartiallyProcessedKeys {
    inner: Arc<Mutex<PartiallyProcessedKeysInner>>,
}

impl PartiallyProcessedKeys {
    fn new() -> Self {
        Self {
            inner: Arc::new(Mutex::new(PartiallyProcessedKeysInner {
                by_index: BTreeMap::new(),
                by_key: BTreeMap::new(),
            })),
        }
    }

    async fn by_index(&self) -> BTreeMap<KeyIndex, PartiallyProcessedKey> {
        self.inner.lock().await.by_index.clone()
    }

    fn from_by_index(by_index: BTreeMap<KeyIndex, PartiallyProcessedKey>) -> Self {
        let by_key = by_index
            .iter()
            .map(|(key_index, key)| (key.key.clone(), *key_index))
            .collect();

        Self {
            inner: Arc::new(Mutex::new(PartiallyProcessedKeysInner { by_index, by_key })),
        }
    }

    /// Update completed_offset of an _existing_ key.
    /// Prune completed keys if possible.
    async fn update(&self, key_index: KeyIndex, completed_offset: Option<u64>) {
        let mut inner = self.inner.lock().await;

        inner.by_index.get_mut(&key_index).unwrap().completed_offset = completed_offset;
        inner.cleanup();
    }

    /// Return existing key index or create a new entry for the specified key.
    async fn get_or_add_key(&self, key: &str) -> KeyIndex {
        let mut inner = self.inner.lock().await;

        if let Some(key_index) = inner.by_key.get(key) {
            *key_index
        } else {
            inner.insert_key(PartiallyProcessedKey {
                key: key.to_string(),
                completed_offset: Some(0),
            })
        }
    }

    /// Lookup key by index.
    async fn get_key(&self, key_index: KeyIndex) -> Option<PartiallyProcessedKey> {
        self.inner.lock().await.by_index.get(&key_index).cloned()
    }

    /// Returns the key to start listing from or None to start from the beginning.
    /// Called when recovering connector state from a checkpoint.
    async fn start_after(&self) -> Option<String> {
        let inner = self.inner.lock().await;

        if let Some((_, key)) = inner.by_index.first_key_value() {
            if key.completed_offset.is_none() {
                Some(key.key.clone())
            } else {
                None
            }
        } else {
            None
        }
    }
}

#[derive(Serialize, Deserialize)]
pub(crate) struct Metadata {
    partially_processed_keys: BTreeMap<KeyIndex, PartiallyProcessedKey>,
}

impl InputEndpoint for S3InputEndpoint {
    fn fault_tolerance(&self) -> Option<FtModel> {
        Some(FtModel::ExactlyOnce)
    }
}

impl TransportInputEndpoint for S3InputEndpoint {
    fn open(
        &self,
        consumer: Box<dyn crate::InputConsumer>,
        parser: Box<dyn Parser>,
        _schema: Relation,
        seek: Option<serde_json::Value>,
    ) -> anyhow::Result<Box<dyn crate::InputReader>> {
        Ok(Box::new(
            S3InputReader::new(&self.config, consumer, parser, seek, self.redactor.clone())
                .map_err(|e| ConnectorDiagnostic::from_anyhow(e, &self.redactor))?,
        ))
    }
}

// This wrapper around the S3 SDK client allows us to
// mock it for tests (using the mockall crate).
//
// See: https://docs.aws.amazon.com/sdk-for-rust/latest/dg/testing.html
//
// The automock macro generates a `MockS3Client` that we use during tests.
pub(crate) struct S3Client {
    inner: aws_sdk_s3::Client,
}

#[cfg_attr(any(test, feature = "testing"), automock)]
#[async_trait::async_trait]
impl S3Api for S3Client {
    async fn get_object_keys(
        &self,
        bucket: &str,
        prefix: &str,
        start_after: Option<String>,
        continuation_token: Option<String>,
    ) -> anyhow::Result<(Vec<String>, Option<String>)> {
        let res: (Vec<String>, Option<String>) = self
            .inner
            .list_objects_v2()
            .bucket(bucket)
            .prefix(prefix)
            .set_start_after(start_after)
            .set_continuation_token(continuation_token)
            .send()
            .await
            .map(|output| {
                (
                    output
                        .contents()
                        .iter()
                        .map(|object| {
                            object
                                .key()
                                .expect("Objects should always have a key")
                                .to_string()
                        })
                        .collect(),
                    output.next_continuation_token,
                )
            })?;
        Ok(res)
    }

    async fn get_object(
        &self,
        bucket: &str,
        key: &str,
        start: u64,
        end: Option<u64>,
    ) -> anyhow::Result<GetObjectOutput> {
        Ok(self
            .inner
            .get_object()
            .bucket(bucket)
            .key(key)
            .set_range(match (start, end) {
                (0, None) => None,
                (0, Some(end)) => Some(format!("bytes=-{end}")),
                (start, Some(end)) => Some(format!("bytes={start}-{end}")),
                (start, None) => Some(format!("bytes={start}-")),
            })
            .send()
            .await?)
    }
}

#[async_trait::async_trait]
pub(crate) trait S3Api: Send + Sync {
    /// Get all object keys inside a bucket
    async fn get_object_keys(
        &self,
        bucket: &str,
        prefix: &str,
        start_after: Option<String>,
        continuation_token: Option<String>,
    ) -> anyhow::Result<(Vec<String>, Option<String>)>;

    /// Fetch an object by key within a bucket
    async fn get_object(
        &self,
        bucket: &str,
        key: &str,
        start: u64,
        end: Option<u64>,
    ) -> anyhow::Result<GetObjectOutput>;
}

pub(crate) struct S3InputReader {
    sender: Sender<InputReaderCommand>,
}

impl InputReader for S3InputReader {
    fn as_any(self: Arc<Self>) -> Arc<dyn std::any::Any + Send + Sync> {
        self
    }

    fn request(&self, command: InputReaderCommand) {
        let _ = self.sender.send_blocking(command);
    }

    fn is_closed(&self) -> bool {
        self.sender.is_closed()
    }
}

impl Drop for S3InputReader {
    fn drop(&mut self) {
        self.disconnect();
    }
}

struct QueuedBuffer {
    key_index: KeyIndex,
    key: String,
    start_offset: u64,
    end_offset: Option<u64>,
    buffer: Option<Box<dyn InputBuffer>>,
    timestamp: DateTime<Utc>,
}

impl S3InputReader {
    fn new(
        config: &Arc<S3InputConfig>,
        consumer: Box<dyn InputConsumer>,
        parser: Box<dyn Parser>,
        seek: Option<serde_json::Value>,
        redactor: Arc<SecretRedactor>,
    ) -> AnyResult<S3InputReader> {
        let resume_info = if let Some(resume_info) = seek {
            Some(parse_resume_info::<Metadata>(&resume_info)?)
        } else {
            None
        };

        let s3_config = to_s3_config(config);
        let client = Arc::new(S3Client {
            inner: aws_sdk_s3::Client::from_conf(s3_config),
        }) as Arc<dyn S3Api>;
        Ok(Self::new_inner(
            config,
            consumer,
            parser,
            client,
            resume_info,
            redactor,
        ))
    }

    pub(crate) fn new_inner(
        config: &Arc<S3InputConfig>,
        consumer: Box<dyn InputConsumer>,
        parser: Box<dyn Parser>,
        s3_client: Arc<dyn S3Api>,
        resume_info: Option<Metadata>,
        redactor: Arc<SecretRedactor>,
    ) -> S3InputReader {
        let (sender, receiver) = unbounded();
        thread::Builder::new()
            .name("s3-input-tokio-wrapper".to_string())
            .spawn({
                let config = config.clone();
                move || {
                    let span = info_span!("s3_input", bucket = config.bucket_name.clone());
                    TOKIO.block_on(async {
                        let _ = Self::worker_task(
                            s3_client,
                            config,
                            consumer,
                            parser,
                            receiver,
                            resume_info,
                            redactor,
                        )
                        .instrument(span)
                        .await;
                    })
                }
            })
            .expect("failed to create S3 input connector tokio wrapper thread");
        S3InputReader { sender }
    }

    async fn worker_task(
        client: Arc<dyn S3Api>,
        config: Arc<S3InputConfig>,
        consumer: Box<dyn InputConsumer>,
        parser: Box<dyn Parser>,
        command_receiver: Receiver<InputReaderCommand>,
        resume_info: Option<Metadata>,
        redactor: Arc<SecretRedactor>,
    ) -> anyhow::Result<()> {
        let mut command_receiver = BufferedReceiver::new(command_receiver);
        let mut partially_processed_keys = PartiallyProcessedKeys::new();

        if let Some(resume_info) = resume_info {
            partially_processed_keys =
                PartiallyProcessedKeys::from_by_index(resume_info.partially_processed_keys);
        }

        let (tx, rx) = bounded(OBJECT_QUEUE_LEN);
        let config_clone = config.clone();
        let client_clone = client.clone();
        let consumer_clone = consumer.clone();
        let list_redactor = redactor.clone();

        let partially_processed_keys_clone = partially_processed_keys.clone();

        // Set when the listing fails for good.  The connector then reports a
        // fatal error and not end of input, because it did not read every
        // object.
        let listing_failed = Arc::new(AtomicBool::new(false));
        let listing_failed_clone = listing_failed.clone();

        // This task fetches object list and sends it to the channel created above.
        tokio::spawn(async move {
            let initial_start_after = partially_processed_keys_clone.start_after().await;
            let mut start_after = initial_start_after.clone();
            let mut continuation_token = None;
            // The last key that the listing sent to the readers.
            let mut last_listed: Option<String> = None;
            let mut retries = 0;
            loop {
                let (objects_to_fetch, next_token): (Vec<String>, Option<String>) = if let Some(
                    prefix,
                ) =
                    &config_clone.prefix
                {
                    let result = client_clone
                        .get_object_keys(
                            &config_clone.bucket_name,
                            prefix,
                            start_after.clone(),
                            continuation_token.clone(),
                        )
                        .await;
                    match result {
                        Ok(ret) => {
                            if retries > 0 {
                                retries = 0;
                                consumer_clone.update_connector_health(ConnectorHealth::healthy());
                            }
                            start_after = None;
                            ret
                        }
                        Err(e) => {
                            let message = list_redactor
                                .redact(&listing_error_message(&e))
                                .into_owned();
                            error!(
                                "Could not fetch object keys: {}; the error text is in the log at the debug level",
                                listing_error_summary(&e)
                            );
                            tracing::debug!(
                                target: feldera_types::constants::USER_DATA_LOG_TARGET,
                                "Could not fetch object keys: {}",
                                debug_detail(&message)
                            );
                            if listing_error_is_transient(&e) && retries < config_clone.max_retries
                            {
                                // Resume after the last key listed, not with the
                                // continuation token, which the store can reject
                                // when it is old.  Keys come in order, so no object
                                // is lost or listed twice.
                                continuation_token = None;
                                start_after = last_listed.clone().or(initial_start_after.clone());
                                consumer_clone.update_connector_health(ConnectorHealth::unhealthy(
                                    &format!(
                                        "error retrieving object list: {message}; retrying ({}/{})",
                                        retries + 1,
                                        config_clone.max_retries
                                    ),
                                ));
                                tokio::time::sleep(retry_backoff(retries)).await;
                                retries += 1;
                                continue;
                            }
                            listing_failed_clone.store(true, Ordering::Release);
                            // `message` is already redacted.
                            consumer_clone.report_diagnostic(
                                true,
                                ConnectorDiagnostic::from_anyhow(
                                    anyhow!("error retrieving object list: {message}"),
                                    &list_redactor,
                                ),
                                None,
                            );
                            break;
                        }
                    }
                } else {
                    // We checked that either key or prefix is set.
                    (vec![config_clone.key.as_ref().unwrap().clone()], None)
                };
                continuation_token = next_token;
                for key in objects_to_fetch {
                    // Assign sequential index to the key. The key can already be in
                    // `partially_processed_keys_clone`. In this case, an existing index
                    // is returned.
                    let key_index = partially_processed_keys_clone.get_or_add_key(&key).await;
                    tx.send(key_index).await?;
                    last_listed = Some(key);
                }
                if continuation_token.is_none() {
                    break;
                }
            }
            drop(tx); // We're done. Close the channel.
            Ok::<(), SendError<_>>(())
        });

        let (status_sender, status_receiver) = watch_channel(PipelineState::Paused);

        let queue = Arc::new(Mutex::new(VecDeque::<QueuedBuffer>::new()));

        let mut join_handles = Vec::new();

        let bucket_name = config.bucket_name.clone();
        let max_retries = config.max_retries;

        // Spawn reader tasks that dequeue object names from the channel, fetch and parse them.
        for _i in 0..config.max_concurrent_fetches {
            let rx = rx.clone();
            let client = client.clone();
            let bucket_name = bucket_name.clone();
            let mut parser = parser.fork();
            let consumer = consumer.clone();
            let redactor = redactor.clone();
            let queue = queue.clone();
            let mut status_receiver = status_receiver.clone();
            let partially_processed_keys = partially_processed_keys.clone();

            let handle = tokio::task::spawn(async move {
                let mut splitter: StreamSplitter = StreamSplitter::new(parser.splitter());

                'outer: loop {
                    let msg = { rx.recv().await };

                    match msg {
                        Ok(key_index) => {
                            if wait_running(&mut status_receiver).await.is_err() {
                                // channel closed
                                return;
                            }

                            let Some(partially_processed_key) =
                                partially_processed_keys.get_key(key_index).await
                            else {
                                // Only this object is skipped, so the error is not
                                // fatal.
                                consumer.report_diagnostic(
                                    false,
                                    ConnectorDiagnostic::from_anyhow(
                                        anyhow!("internal error: invalid key index {key_index}"),
                                        &redactor,
                                    ),
                                    Some("s3-key"),
                                );
                                continue;
                            };

                            let Some(mut start_offset) = partially_processed_key.completed_offset
                            else {
                                // completed_offset is None - key has been fully processed.
                                continue;
                            };

                            // Retry fetching the object for `max_retries`, with exponential
                            // backoff.
                            // If we still fail after that, return the error.
                            async fn retry_fetching_object(
                                client: Arc<dyn S3Api>,
                                bucket_name: &str,
                                key: &str,
                                start_offset: u64,
                                end: Option<u64>,
                                max_retries: u32,
                            ) -> Result<GetObjectOutput, anyhow::Error>
                            {
                                let mut retry_counter = 0;

                                loop {
                                    match client
                                        .get_object(bucket_name, key, start_offset, end)
                                        .await
                                    {
                                        Ok(object) => return Ok(object),
                                        Err(e) => {
                                            if retry_counter < max_retries {
                                                let backoff_duration = retry_backoff(retry_counter);
                                                // The key can hold partition values, and the
                                                // error can quote the key.
                                                tracing::warn!(
                                                    "could not fetch an object from bucket '{bucket_name}'; retrying ({retry_counter}/{max_retries}) in {backoff_duration:?}; the object key and the error text are in the log at the debug level",
                                                );
                                                tracing::debug!(
                                                    target: feldera_types::constants::USER_DATA_LOG_TARGET,
                                                    "{}",
                                                    debug_detail(&format!(
                                                        "could not fetch object '{key}': {e:?}"
                                                    ))
                                                );
                                                tokio::time::sleep(backoff_duration).await;
                                                retry_counter += 1;
                                                continue;
                                            }

                                            return Err(e);
                                        }
                                    }
                                }
                            }

                            let mut object = None;

                            // Initially, set the restarting offset, the offset used when
                            // re-fetching the object, to the start_offset.
                            // On subsequent retries, we might have already made progress, and
                            // shouldn't start from scratch.
                            let mut latest_start_offset = start_offset;
                            let mut latest_buf = Vec::new();
                            let mut reading_errors = 0;

                            splitter.seek(start_offset);
                            let mut eoi = false;
                            while !eoi {
                                if wait_running(&mut status_receiver).await.is_err() {
                                    // channel closed
                                    return;
                                }

                                // Use the time when we start reading the next chunk of the object as the timestamp
                                // for all buffers derived from this chunk.
                                let timestamp = Utc::now();

                                // Flag to indicate if we had a connection failure and reconnected when reading the object.
                                let mut reconnected = false;
                                let mut recovery_buffer = None;

                                'object_read: loop {
                                    if object.is_none() {
                                        match retry_fetching_object(
                                            client.clone(),
                                            &bucket_name,
                                            &partially_processed_key.key,
                                            latest_start_offset,
                                            None,
                                            max_retries,
                                        )
                                        .await
                                        {
                                            Ok(obj) => object = Some(obj),
                                            Err(e) => {
                                                consumer.report_diagnostic(
                                                    false,
                                                    ConnectorDiagnostic::from_anyhow(
                                                        anyhow!(
                                                            "could not fetch object '{}': {e:?}",
                                                            partially_processed_key.key
                                                        ),
                                                        &redactor,
                                                    ),
                                                    Some("s3-obj-fetch"),
                                                );

                                                // Mark key as fully processed.
                                                partially_processed_keys
                                                    .update(key_index, None)
                                                    .await;

                                                continue 'outer;
                                            }
                                        };

                                        reconnected = true;
                                    }

                                    match object.as_mut().unwrap().body.next().await {
                                        Some(Err(e)) => {
                                            reading_errors += 1;

                                            let error_offset =
                                                latest_start_offset + latest_buf.len() as u64;
                                            tracing::warn!(
                                                "error reading an object at offset '{error_offset}'; retrying: ({reading_errors}/{max_retries}); the object key and the error text are in the log at the debug level",
                                            );
                                            tracing::debug!(
                                                target: feldera_types::constants::USER_DATA_LOG_TARGET,
                                                "{}",
                                                debug_detail(&redactor.redact(&format!(
                                                    "error reading object '{}' at offset '{error_offset}': {e:?}",
                                                    partially_processed_key.key
                                                )))
                                            );

                                            if reading_errors > max_retries {
                                                consumer.report_diagnostic(
                                                    false,
                                                    ConnectorDiagnostic::from_anyhow(anyhow!(
                                                        "error reading object '{}' at offset '{error_offset}': {e:?}; max retries '{max_retries}' exceeded, this object is partially processed",
                                                        partially_processed_key.key,
                                                    ), &redactor),
                                                    Some("s3-obj-read"),
                                                );

                                                // Mark key as fully processed.
                                                partially_processed_keys
                                                    .update(key_index, None)
                                                    .await;
                                                continue 'outer;
                                            }

                                            // This object has failed, we need to re-establish the
                                            // connection.
                                            object = None;

                                            continue 'object_read;
                                        }
                                        Some(Ok(bytes)) => {
                                            let latest_len = latest_buf.len();

                                            // This is a bit of a sanity check.
                                            // We want to ensure that the next chunk we read after reconnecting, is the
                                            // same as the previous "good" chunk before the error.
                                            //
                                            // WARN: This (`latest_buf`) increases the memory consumption as we will be holding this previous chunk in memory.
                                            // Typically, this seems to be around 8 KB.
                                            if reconnected {
                                                let min = latest_len.min(bytes.len());
                                                if latest_buf[..min] != bytes[..min] {
                                                    consumer.report_diagnostic(
                                                            false,
                                                            ConnectorDiagnostic::from_anyhow(anyhow!(
                                                                "error when reading object after prior failure; object '{}': bytes at offset `{latest_start_offset}..{}` do not match after reconnection; did the object change?",
                                                                partially_processed_key.key,
                                                                latest_start_offset + min as u64
                                                            ), &redactor),
                                                            Some("s3-obj-read"),
                                                        );

                                                    // As the object may have changed, mark it as fully processed and skip it.
                                                    partially_processed_keys
                                                        .update(key_index, None)
                                                        .await;
                                                    continue 'outer;
                                                }

                                                reconnected = false;
                                                recovery_buffer =
                                                    Some(Vec::with_capacity(2 * latest_len));
                                            }

                                            // Buffer bytes until we have new data.
                                            if let Some(mut buf) = recovery_buffer.take() {
                                                buf.extend_from_slice(&bytes);
                                                if buf.len() > latest_len {
                                                    splitter.append(&buf[latest_len..]);

                                                    latest_start_offset += latest_len as u64;
                                                    latest_buf = buf.split_off(latest_len);
                                                } else {
                                                    // Put the buffer back.
                                                    recovery_buffer = Some(buf);
                                                }

                                                continue 'object_read;
                                            }

                                            latest_start_offset += latest_len as u64;
                                            latest_buf = bytes.to_vec();

                                            splitter.append(&latest_buf);
                                        }
                                        None => eoi = true,
                                    };
                                    break 'object_read;
                                }

                                loop {
                                    start_offset = splitter.position();
                                    let Some(chunk) = splitter.next(eoi) else {
                                        break;
                                    };
                                    let (buffer, errors) = parser.parse(chunk, None);
                                    let errors = errors
                                        .into_iter()
                                        .map(|e| {
                                            e.map_description(|desc| {
                                                format!(
                                                    "error parsing object '{}': {desc}",
                                                    partially_processed_key.key
                                                )
                                            })
                                        })
                                        .collect::<Vec<_>>();
                                    let end_offset = splitter.position();

                                    consumer.parse_errors(errors);

                                    if !buffer.is_empty() {
                                        // Count in queue order because a completion token is an offset in the count.
                                        let mut queue = queue.lock().await;
                                        consumer.buffered(buffer.len());
                                        queue.push_back(QueuedBuffer {
                                            key_index,
                                            key: partially_processed_key.key.clone(),
                                            start_offset,
                                            end_offset: Some(end_offset),
                                            buffer: Some(buffer.unwrap()),
                                            timestamp,
                                        });
                                    }
                                }
                            }
                            // Queue empty buffer with end_offset = None marking the key as fully processed.
                            queue.lock().await.push_back(QueuedBuffer {
                                key_index,
                                key: partially_processed_key.key.clone(),
                                start_offset: splitter.position(),
                                end_offset: None,
                                buffer: None,
                                timestamp: Utc::now(),
                            });
                        }
                        Err(_) => break, // Channel closed
                    }
                }
            });
            join_handles.push(handle);
        }

        // Wait for end of input.
        let consumer_clone = consumer.clone();
        tokio::task::spawn(async move {
            _ = join_all(join_handles).await;
            // All reader threads terminated means that we either reached the end of input, the
            // listing failed, or the connector is terminating.
            if !listing_failed.load(Ordering::Acquire)
                && *status_receiver.borrow() != PipelineState::Terminated
            {
                consumer_clone.eoi();
            }
        });

        loop {
            match command_receiver.recv().await {
                Some(InputReaderCommand::Replay { .. }) => {
                    panic!(
                        "replay command is not supported by the S3 input connector; this is a bug, please report it to developers"
                    )
                }
                Some(InputReaderCommand::Extend) => {
                    let _ = status_sender.send_replace(PipelineState::Running);
                }
                Some(InputReaderCommand::Pause) => {
                    let _ = status_sender.send_replace(PipelineState::Paused);
                }
                Some(InputReaderCommand::Queue {
                    checkpoint_requested,
                }) => {
                    let mut total = BufferSize::empty();
                    let mut hasher = consumer.hasher();
                    let mut watermarks = Vec::new();

                    while total.records < consumer.max_batch_size() {
                        let Some(QueuedBuffer {
                            key_index,
                            key,
                            start_offset,
                            end_offset,
                            mut buffer,
                            timestamp,
                        }) = queue.lock().await.pop_front()
                        else {
                            break;
                        };

                        let Some(mut prefix) =
                            buffer.take_some(consumer.max_batch_size() - total.records)
                        else {
                            partially_processed_keys.update(key_index, end_offset).await;
                            continue;
                        };

                        total += prefix.len();
                        if let Some(hasher) = hasher.as_mut() {
                            prefix.hash(hasher);
                        }
                        if let Err(error) = prefix.flush() {
                            consumer.report_diagnostic(
                                true,
                                ConnectorDiagnostic::from_anyhow(error, &redactor),
                                None,
                            );
                        }
                        watermarks.push(Watermark::new(timestamp, None));

                        if buffer.is_empty() {
                            partially_processed_keys.update(key_index, end_offset).await;
                            if checkpoint_requested {
                                break;
                            }
                        } else {
                            queue.lock().await.push_front(QueuedBuffer {
                                key_index,
                                key,
                                start_offset,
                                end_offset,
                                buffer,
                                timestamp,
                            });
                        }
                    }

                    // We store the latest fully ingested offsets in `resume`. Partially
                    consumer.extended(
                        total,
                        Some(Resume::new_metadata_only(
                            serde_json::to_value(&Metadata {
                                partially_processed_keys: partially_processed_keys.by_index().await,
                            })
                            .unwrap(),
                            hasher.map(|h| h.finish()),
                        )),
                        watermarks,
                    );
                }
                Some(InputReaderCommand::Disconnect) | None => return Ok(()),
            };
        }
    }
}

/// Block until the state is `Running`.
async fn wait_running(receiver: &mut WatchReceiver<PipelineState>) -> Result<(), RecvError> {
    // An error indicates that the channel was closed.  It's ok to ignore
    // the error as this situation will be handled by the top-level select,
    // which will abort the worker thread.
    receiver
        .wait_for(|state| state == &PipelineState::Running)
        .await
        .map(|_| ())
}

/// Wraps [Receiver] with a one-message buffer, to allow received messages to be
/// put back and received again later.
struct BufferedReceiver<T> {
    receiver: Receiver<T>,
    buffer: Option<T>,
}

impl<T> BufferedReceiver<T> {
    fn new(receiver: Receiver<T>) -> Self {
        Self {
            receiver,
            buffer: None,
        }
    }

    async fn recv(&mut self) -> Option<T> {
        match self.buffer.take() {
            Some(value) => Some(value),
            None => self.receiver.recv().await.ok(),
        }
    }
}

fn to_s3_config(config: &Arc<S3InputConfig>) -> aws_sdk_s3::Config {
    let mut config_builder =
        aws_sdk_s3::Config::builder().region(aws_types::region::Region::new(config.region.clone()));

    if let Some(endpoint) = &config.endpoint_url {
        config_builder = config_builder.endpoint_url(endpoint);
    }

    if config.no_sign_request {
        return config_builder.build();
    }

    if let (Some(access_key), Some(secret_key)) =
        (&config.aws_access_key_id, &config.aws_secret_access_key)
    {
        let credentials = aws_sdk_s3::config::Credentials::new(
            access_key,
            secret_key.expose_secret(),
            None,
            None,
            "credential-provider",
        );

        config_builder.credentials_provider(credentials).build()
    } else {
        let provider = TOKIO.block_on(async {
            aws_config::default_provider::credentials::default_provider().await
        });

        config_builder.credentials_provider(provider).build()
    }
}

#[cfg(any(test, feature = "testing"))]
pub mod test {
    use crate::{
        InputConsumer, InputReader,
        preprocess::PassthroughPreprocessorFactory,
        test::{engine_test, parser, published_schema, run_async_on},
        transport::s3::{Metadata, MockS3Client, PartiallyProcessedKey, S3InputReader},
    };
    use anyhow::anyhow;
    use arrow::{array::AsArray, datatypes::Int64Type};
    use aws_sdk_s3::{
        config::http::HttpResponse,
        error::{ErrorMetadata, SdkError},
        operation::{
            get_object::{GetObjectError, GetObjectOutput},
            list_objects_v2::ListObjectsV2Error,
        },
        primitives::{ByteStream, SdkBody},
        types::error::builders::{NoSuchBucketBuilder, NoSuchKeyBuilder},
    };
    use feldera_adapterlib::{
        format::{BufferSize, MessageOrientedPreprocessedParser, ParseError, Parser},
        preprocess::{PreprocessorFactory, PreprocessorWatchdog},
        test::{
            ConnectorTestEngine, ErrorCallback, InputOptions, MockInputConsumer, MockInputParser,
            TestCollection, Updates, wait, wait_for_rows_within,
        },
        transport::{Resume, Watermark},
    };
    use feldera_types::{
        adapter_stats::{ConnectorHealth, ConnectorHealthStatus},
        config::{FtModel, InputEndpointConfig, TransportConfig},
        coordination::Completion,
        preprocess::PreprocessorConfig,
        program_schema::{ColumnType, Field, Relation},
        secret_redaction::SecretRedactor,
    };
    use mockall::predicate::eq;
    use std::{
        collections::BTreeMap,
        sync::{
            Arc, OnceLock,
            atomic::{AtomicUsize, Ordering},
        },
        time::Duration,
    };

    /// How long a case waits for an error that the connector must report.
    const ERROR_TIMEOUT: Duration = Duration::from_secs(60);

    /// How long a case waits for the rows of the objects.
    const ROWS_TIMEOUT_MS: u64 = 10_000;

    /// The table that the cases read into: one BIGINT column, `i`.
    pub fn relation() -> Relation {
        Relation::new(
            "s3_input".into(),
            vec![Field::new("i".into(), ColumnType::bigint(false))],
            false,
            BTreeMap::new(),
        )
    }

    /// An endpoint that lists the objects of the bucket `test-bucket` with an empty prefix.
    const MULTI_KEY_CONFIG: &str = r#"
{
  "stream": "test_input",
  "transport": {
    "name": "s3_input",
    "config": {
      "aws_access_key_id": "FAKE_ACCESS_KEY",
      "aws_secret_access_key": "FAKE_SECRET",
      "bucket_name": "test-bucket",
      "region": "us-west-1",
      "prefix": ""
    }
  },
  "format": { "name": "csv" }
}"#;

    /// An endpoint that reads the object `obj1`.
    const SINGLE_KEY_CONFIG: &str = r#"
{
  "stream": "test_input",
  "transport": {
    "name": "s3_input",
    "config": {
      "aws_access_key_id": "FAKE_ACCESS_KEY",
      "aws_secret_access_key": "FAKE_SECRET",
      "bucket_name": "test-bucket",
      "region": "us-west-1",
      "key": "obj1"
    }
  },
  "format": { "name": "csv" }
}"#;

    /// An endpoint that reads newline-delimited JSON from the object `obj1`; `lines: single`
    /// selects the line splitter that takes as many records as it can.
    const NDJSON_SINGLE_KEY_CONFIG: &str = r#"
{
  "stream": "test_input",
  "transport": {
    "name": "s3_input",
    "config": {
      "aws_access_key_id": "FAKE_ACCESS_KEY",
      "aws_secret_access_key": "FAKE_SECRET",
      "bucket_name": "test-bucket",
      "region": "us-west-1",
      "key": "obj1"
    }
  },
  "format": { "name": "json", "config": { "update_format": "raw", "array": false, "lines": "single" } }
}"#;

    /// A reader over a mock S3 client, and the mocks that it feeds.
    struct Setup {
        reader: Box<dyn InputReader>,
        consumer: MockInputConsumer,
        parser: MockInputParser,
        collection: Box<dyn TestCollection>,
    }

    /// Builds a reader of `config` over `mock`, with `on_error` already installed, and with the
    /// parser behind a message-oriented preprocessor if `preprocess`.
    ///
    /// The reader lists objects as soon as it starts, so the error callback must be in place
    /// first, or the case can miss an error that the listing reports.
    fn setup(
        engine: &dyn ConnectorTestEngine,
        config: &str,
        mock: MockS3Client,
        on_error: ErrorCallback,
        preprocess: bool,
        redactor: Arc<SecretRedactor>,
    ) -> Setup {
        setup_resuming(engine, config, mock, on_error, preprocess, redactor, None)
    }

    /// Like [`setup`], but the reader resumes from the checkpoint `resume`.
    fn setup_resuming(
        engine: &dyn ConnectorTestEngine,
        config: &str,
        mock: MockS3Client,
        on_error: ErrorCallback,
        preprocess: bool,
        redactor: Arc<SecretRedactor>,
        resume: Option<Metadata>,
    ) -> Setup {
        let config: InputEndpointConfig = serde_json::from_str(config).unwrap();
        let TransportConfig::S3Input(transport) = config.connector_config.transport.clone() else {
            panic!("the configuration is not of an S3 input");
        };
        let collection = engine
            .input_collection(&relation(), &InputOptions::default())
            .unwrap();
        let parser = parser(
            collection.as_ref(),
            &config.connector_config.format.unwrap(),
        );
        let consumer = MockInputConsumer::new();
        consumer.on_error(Some(on_error));
        let endpoint_parser: Box<dyn Parser> = if preprocess {
            let preprocessor_config = PreprocessorConfig {
                name: "passthrough".to_string(),
                message_oriented: true,
                config: serde_json::Value::Null,
                max_allowed_call_duration: None,
            };
            let preprocessor = PassthroughPreprocessorFactory
                .create(&preprocessor_config)
                .unwrap();
            Box::new(MessageOrientedPreprocessedParser::new(
                preprocessor,
                Box::new(parser.clone()),
                PreprocessorWatchdog::new(&preprocessor_config),
            ))
        } else {
            Box::new(parser.clone())
        };
        let reader = Box::new(S3InputReader::new_inner(
            &Arc::new(transport),
            Box::new(consumer.clone()),
            endpoint_parser,
            Arc::new(mock),
            resume,
            redactor,
        ));
        Setup {
            reader,
            consumer,
            parser,
            collection,
        }
    }

    /// Returns the rows of [`relation`] whose `i` is in `values`, each inserted once.
    fn rows(values: impl Iterator<Item = i64>) -> Updates {
        let rows: Vec<String> = values.map(|i| format!(r#"{{"i": {i}}}"#)).collect();
        let rows: Vec<(i64, &str)> = rows.iter().map(|row| (1, row.as_str())).collect();
        Updates::from_json(published_schema(&relation()), &rows).unwrap()
    }

    /// Returns an object whose body is `body`.
    fn object(body: impl Into<SdkBody>) -> GetObjectOutput {
        GetObjectOutput::builder()
            .body(ByteStream::from(body.into()))
            .build()
    }

    /// Checks that a reader of `config` over `mock` delivers nothing before it starts, and then
    /// inserts the rows of `values`, in any order.
    fn check(
        engine: &dyn ConnectorTestEngine,
        config: &str,
        mock: MockS3Client,
        values: impl Iterator<Item = i64>,
    ) {
        let expected = rows(values);
        let setup = setup(
            engine,
            config,
            mock,
            Box::new(|_, _| ()),
            false,
            Arc::default(),
        );
        assert!(setup.parser.state().data.is_empty());
        assert!(!setup.consumer.state().eoi);

        setup.reader.extend();
        let updates = wait_for_rows_within(
            setup.collection.as_ref(),
            expected.len(),
            ROWS_TIMEOUT_MS,
            || setup.reader.queue(false),
        );
        assert!(updates.weights().iter().all(|weight| *weight == 1));
        assert_eq!(updates.zset().unwrap(), expected.zset().unwrap());
    }

    /// An endpoint with a key reads that object.
    #[engine_test]
    pub fn single_key_read(engine: &dyn ConnectorTestEngine) {
        let mut mock = MockS3Client::default();
        mock.expect_get_object_keys()
            .with(eq("test-bucket"), eq(""), eq(&None), eq(&None))
            .return_once(|_, _, _, _| Ok((vec!["obj1".to_string()], None)));
        mock.expect_get_object()
            .with(eq("test-bucket"), eq("obj1"), eq(0), eq(&None))
            .return_once(|_, _, _, _| Ok(object("1\n2\n3\n")));
        check(engine, SINGLE_KEY_CONFIG, mock, 1..4);
    }

    /// A preprocessor makes `parse` return a nested buffer, and the endpoint hands the circuit at
    /// most `max_batch_size` records per step, so one parsed buffer must survive a split across
    /// steps; records lost at the split would keep the pipeline from completing.
    ///
    /// Newline-delimited JSON splits with a line splitter that takes as many records as it can,
    /// so one nested element holds many records and a step boundary falls inside it.
    #[engine_test]
    pub fn preprocessed_read_split_across_batches(engine: &dyn ConnectorTestEngine) {
        const RECORDS: i64 = 100;
        // Not a divisor of RECORDS, so the last step is short too.
        const MAX_BATCH_SIZE: usize = 7;
        let body: String = (1..=RECORDS).map(|i| format!("{{\"i\":{i}}}\n")).collect();
        let mut mock = MockS3Client::default();
        mock.expect_get_object_keys()
            .with(eq("test-bucket"), eq(""), eq(&None), eq(&None))
            .return_once(|_, _, _, _| Ok((vec!["obj1".to_string()], None)));
        mock.expect_get_object()
            .with(eq("test-bucket"), eq("obj1"), eq(0), eq(&None))
            .return_once(move |_, _, _, _| Ok(object(body)));

        let setup = setup(
            engine,
            NDJSON_SINGLE_KEY_CONFIG,
            mock,
            Box::new(|_, _| ()),
            true,
            Arc::default(),
        );
        setup.consumer.set_max_batch_size(MAX_BATCH_SIZE);
        setup.reader.extend();
        let updates = wait_for_rows_within(
            setup.collection.as_ref(),
            RECORDS as usize,
            ROWS_TIMEOUT_MS,
            || setup.reader.queue(false),
        );
        assert!(updates.weights().iter().all(|weight| *weight == 1));
        assert_eq!(updates.zset().unwrap(), rows(1..=RECORDS).zset().unwrap());
    }

    /// An endpoint with a prefix reads the object it lists.
    #[engine_test]
    pub fn single_object_with_prefix_read(engine: &dyn ConnectorTestEngine) {
        let mut mock = MockS3Client::default();
        mock.expect_get_object_keys()
            .with(eq("test-bucket"), eq(""), eq(&None), eq(&None))
            .return_once(|_, _, _, _| Ok((vec!["obj1".to_string()], None)));
        mock.expect_get_object()
            .with(eq("test-bucket"), eq("obj1"), eq(0), eq(&None))
            .return_once(|_, _, _, _| Ok(object("1\n2\n3\n")));
        check(engine, MULTI_KEY_CONFIG, mock, 1..4);
    }

    /// An endpoint follows a listing's continuation token and reads the objects of both pages.
    #[engine_test]
    pub fn multi_object_read_with_continuation(engine: &dyn ConnectorTestEngine) {
        let mut mock = MockS3Client::default();
        mock.expect_get_object_keys()
            .with(eq("test-bucket"), eq(""), eq(&None), eq(&None))
            .return_once(|_, _, _, _| {
                Ok((vec!["obj1".to_string()], Some("next_token".to_string())))
            });
        mock.expect_get_object_keys()
            .with(
                eq("test-bucket"),
                eq(""),
                eq(&None),
                eq(Some("next_token".to_string())),
            )
            .return_once(|_, _, _, _| Ok((vec!["obj2".to_string()], None)));
        mock.expect_get_object()
            .with(eq("test-bucket"), eq("obj1"), eq(0), eq(&None))
            .return_once(|_, _, _, _| Ok(object("1\n2\n3\n")));
        mock.expect_get_object()
            .with(eq("test-bucket"), eq("obj2"), eq(0), eq(&None))
            .return_once(|_, _, _, _| Ok(object("4\n5\n6\n")));
        check(engine, MULTI_KEY_CONFIG, mock, 1..7);
    }

    /// How long the reader that counts first waits in `buffered()`. It holds the queue lock
    /// during the wait, so with the fix the other reader cannot queue and the wait runs out.
    const FIRST_COUNT_TIMEOUT: Duration = Duration::from_secs(2);

    /// A consumer that records the first counted buffer, and holds its reader inside
    /// `buffered()` until the other reader queued a buffer or the wait runs out.
    #[derive(Clone)]
    struct CountOrderConsumer {
        inner: MockInputConsumer,
        first: Arc<OnceLock<usize>>,
        release: crossbeam::channel::Receiver<()>,
    }

    impl InputConsumer for CountOrderConsumer {
        fn buffered(&self, amt: BufferSize) {
            if !amt.is_empty() && self.first.set(amt.records).is_ok() {
                let _ =
                    tokio::task::block_in_place(|| self.release.recv_timeout(FIRST_COUNT_TIMEOUT));
            }
        }

        fn parse_errors(&self, errors: Vec<ParseError>) {
            self.inner.parse_errors(errors);
        }

        fn max_batch_size(&self) -> usize {
            self.inner.max_batch_size()
        }

        fn pipeline_fault_tolerance(&self) -> Option<FtModel> {
            self.inner.pipeline_fault_tolerance()
        }

        fn replayed(&self, amt: BufferSize, hash: u64) {
            self.inner.replayed(amt, hash);
        }

        fn extended(&self, amt: BufferSize, resume: Option<Resume>, watermarks: Vec<Watermark>) {
            self.inner.extended(amt, resume, watermarks);
        }

        fn eoi(&self) {
            self.inner.eoi();
        }

        fn request_step(&self) {
            self.inner.request_step();
        }

        fn start_transaction(&self, label: Option<&str>) {
            self.inner.start_transaction(label);
        }

        fn commit_transaction(&self) {
            self.inner.commit_transaction();
        }

        fn completion_watcher(&self) -> Option<tokio::sync::watch::Receiver<Completion>> {
            self.inner.completion_watcher()
        }

        fn error(&self, fatal: bool, error: anyhow::Error, tag: Option<&'static str>) {
            self.inner.error(fatal, error, tag);
        }

        fn update_connector_health(&self, health: ConnectorHealth) {
            self.inner.update_connector_health(health);
        }
    }

    /// With two readers, the buffer that is counted first is queued first, so a completion
    /// token names the records that the circuit takes first.
    #[engine_test]
    pub fn first_counted_object_is_queued_first(engine: &dyn ConnectorTestEngine) {
        let config: InputEndpointConfig = serde_json::from_str(NDJSON_SINGLE_KEY_CONFIG).unwrap();
        let TransportConfig::S3Input(mut transport) = config.connector_config.transport else {
            unreachable!()
        };
        transport.key = None;
        transport.prefix = Some(String::new());
        transport.max_concurrent_fetches = 2;
        let collection = engine
            .input_collection(&relation(), &InputOptions::default())
            .unwrap();
        let parser = parser(
            collection.as_ref(),
            &config.connector_config.format.unwrap(),
        );

        let (third_fetch, third_fetched) = std::sync::mpsc::channel();
        let mut mock = MockS3Client::default();
        mock.expect_get_object_keys()
            .return_once(|_, _, _, _| Ok((vec!["a".into(), "b".into(), "c".into()], None)));
        mock.expect_get_object().returning(move |_, key, _, _| {
            let count = match key {
                "a" => 1,
                "b" => 2,
                "c" => {
                    let _ = third_fetch.send(());
                    3
                }
                _ => panic!("unexpected object key {key}"),
            };
            Ok(object(format!("{{\"i\":{count}}}\n").repeat(count)))
        });

        run_async_on(3, async {
            let (sender, receiver) = async_channel::unbounded();
            let reader = S3InputReader { sender };
            // Dropping the only sender releases the reader even if the test panics.
            let (release, paused) = crossbeam::channel::bounded(0);
            let first = Arc::new(OnceLock::new());
            let inner = MockInputConsumer::new();
            inner.set_max_batch_size(1);
            let consumer = CountOrderConsumer {
                inner,
                first: first.clone(),
                release: paused,
            };
            let worker = tokio::spawn(S3InputReader::worker_task(
                Arc::new(mock),
                Arc::new(transport),
                Box::new(consumer),
                Box::new(parser),
                receiver,
                None,
                Arc::default(),
            ));

            reader.extend();
            // With two readers, the third fetch requires one reader to finish its first object.
            third_fetched
                .recv_timeout(Duration::from_millis(ROWS_TIMEOUT_MS))
                .expect("neither reader fetched the third object");
            drop(release);
            reader.queue(false);
            drop(reader);
            tokio::time::timeout(ERROR_TIMEOUT, worker)
                .await
                .expect("the S3 worker did not disconnect")
                .unwrap()
                .unwrap();
            let count = *first.get().expect("the reader did not count a buffer");
            let updates = collection.updates().unwrap();
            let values = updates
                .rows()
                .column(0)
                .as_primitive::<Int64Type>()
                .values();
            assert_eq!(
                values.first().copied(),
                Some(count as i64),
                "the first counted object had {count} rows"
            );
        });
    }

    /// An endpoint reads a thousand objects of one record each.
    #[engine_test]
    pub fn multi_object_read(engine: &dyn ConnectorTestEngine) {
        let mut mock = MockS3Client::default();
        let objects: Vec<String> = (0..1000).map(|i| format!("obj{i}")).collect();
        for (i, key) in objects.iter().enumerate() {
            mock.expect_get_object()
                .with(eq("test-bucket"), eq(key.clone()), eq(0), eq(&None))
                .return_once(move |_, _, _, _| Ok(object(format!("{i}\n"))));
        }
        mock.expect_get_object_keys()
            .with(eq("test-bucket"), eq(""), eq(&None), eq(&None))
            .return_once(|_, _, _, _| Ok((objects, None)));
        let setup = setup(
            engine,
            MULTI_KEY_CONFIG,
            mock,
            Box::new(|_, _| ()),
            false,
            Arc::default(),
        );
        setup.reader.extend();
        let updates =
            wait_for_rows_within(setup.collection.as_ref(), 1000, ROWS_TIMEOUT_MS, || {
                setup.reader.queue(false)
            });
        assert!(updates.weights().iter().all(|weight| *weight == 1));
        assert_eq!(updates.zset().unwrap(), rows(0..1000).zset().unwrap());
    }

    /// An error that the SDK reports for a listing that the store answered with HTTP `status`.
    fn service_error(status: u16, error: ListObjectsV2Error) -> anyhow::Error {
        SdkError::<ListObjectsV2Error>::service_error(
            error,
            HttpResponse::new(status.try_into().unwrap(), SdkBody::empty()),
        )
        .into()
    }

    /// A listing error with only an error code, as S3 reports most of them.
    fn coded(code: &str) -> ListObjectsV2Error {
        ListObjectsV2Error::generic(ErrorMetadata::builder().code(code).build())
    }

    #[test]
    fn the_listing_error_summary_has_no_message() {
        use crate::transport::s3::listing_error_summary;

        let message = ListObjectsV2Error::generic(
            ErrorMetadata::builder()
                .code("AccessDenied")
                .message("denied for prefix customer=2136/")
                .build(),
        );
        let summary = listing_error_summary(&service_error(403, message));
        assert_eq!(summary, "HTTP 403 AccessDenied");
        let summary = listing_error_summary(&anyhow!("no route to customer=2136/"));
        assert!(!summary.contains("2136"), "{summary}");
    }

    #[test]
    fn listing_error_classification() {
        // Only `cargo test` builds this case, so a module import would be unused elsewhere.
        use crate::transport::s3::listing_error_is_transient;

        let no_such_bucket =
            || ListObjectsV2Error::NoSuchBucket(NoSuchBucketBuilder::default().build());
        for (error, transient) in [
            (service_error(404, no_such_bucket()), false),
            (service_error(403, coded("AccessDenied")), false),
            (service_error(301, coded("PermanentRedirect")), false),
            (service_error(400, coded("InvalidArgument")), false),
            (service_error(400, coded("RequestTimeout")), true),
            (service_error(400, coded("ExpiredToken")), true),
            (service_error(403, coded("RequestTimeTooSkewed")), true),
            (service_error(408, coded("RequestTimeout")), true),
            (service_error(429, coded("TooManyRequests")), true),
            (service_error(500, coded("InternalError")), true),
            (service_error(503, coded("SlowDown")), true),
            (
                SdkError::<ListObjectsV2Error>::construction_failure("bad endpoint").into(),
                false,
            ),
            (
                SdkError::<ListObjectsV2Error>::timeout_error("timed out").into(),
                true,
            ),
            (anyhow!("not from the SDK"), true),
        ] {
            assert_eq!(listing_error_is_transient(&error), transient, "{error:?}");
        }
    }

    /// Checks that a listing that fails with `error` is a fatal error at once, with no retry,
    /// and that the error names `name`.
    fn check_permanent_listing_error(
        engine: &dyn ConnectorTestEngine,
        error: fn() -> anyhow::Error,
        name: &str,
    ) {
        let mut mock = MockS3Client::default();
        let calls = Arc::new(AtomicUsize::new(0));
        mock.expect_get_object_keys()
            .with(eq("test-bucket"), eq(""), eq(&None), eq(&None))
            .returning({
                let calls = calls.clone();
                move |_, _, _, _| {
                    calls.fetch_add(1, Ordering::Relaxed);
                    Err(error())
                }
            });
        let (sender, receiver) = std::sync::mpsc::channel();
        let setup = setup(
            engine,
            &one_retry_config(),
            mock,
            // The receiver may be gone when the reader reports during teardown.
            Box::new(move |fatal, error| {
                let _ = sender.send((fatal, format!("{error}")));
            }),
            false,
            Arc::default(),
        );
        setup.reader.extend();
        let (fatal, message) = receiver
            .recv_timeout(ERROR_TIMEOUT)
            .expect("the connector reports no error for a failed listing");
        assert!(fatal, "the listing error is not fatal: {message}");
        assert!(message.contains(name), "{message}");
        assert_eq!(calls.load(Ordering::Relaxed), 1, "the listing was retried");
    }

    /// A missing bucket is a fatal error at once.
    #[engine_test]
    pub fn list_object_read_error(engine: &dyn ConnectorTestEngine) {
        check_permanent_listing_error(
            engine,
            || {
                service_error(
                    404,
                    ListObjectsV2Error::NoSuchBucket(NoSuchBucketBuilder::default().build()),
                )
            },
            "NoSuchBucket",
        );
    }

    /// A missing bucket is fatal and the listing error uses its endpoint reference.
    #[engine_test]
    pub fn list_failure_redacts_endpoint_bucket(engine: &dyn ConnectorTestEngine) {
        let bucket = "test-bucket";
        let reference = "${secret:kubernetes:s3/bucket}";
        let redactor = Arc::new(SecretRedactor::new());
        redactor.register(reference, bucket);
        let mut mock = MockS3Client::default();
        mock.expect_get_object_keys()
            .with(eq(bucket), eq(""), eq(&None), eq(&None))
            .return_once(|bucket, _, _, _| {
                let error = NoSuchBucketBuilder::default().message(bucket).build();
                Err(service_error(404, ListObjectsV2Error::NoSuchBucket(error)))
            });
        let (on_error, receiver) = error_channel();
        let setup = setup(engine, MULTI_KEY_CONFIG, mock, on_error, false, redactor);
        setup.reader.extend();
        let (fatal, message) = receiver
            .recv_timeout(ERROR_TIMEOUT)
            .expect("the connector reports no error for a missing bucket");
        assert!(fatal);
        assert!(message.contains("NoSuchBucket"), "{message}");
        assert!(message.contains(reference), "{message}");
        assert!(!message.contains(bucket), "{message}");
    }

    /// The health description of a listing that is retried uses the endpoint reference too.
    #[engine_test]
    pub fn list_retry_redacts_endpoint_bucket(engine: &dyn ConnectorTestEngine) {
        let bucket = "test-bucket";
        let reference = "${secret:kubernetes:s3/bucket}";
        let redactor = Arc::new(SecretRedactor::new());
        redactor.register(reference, bucket);
        let mut mock = MockS3Client::default();
        let mut sequence = mockall::Sequence::new();
        mock.expect_get_object_keys()
            .with(eq(bucket), eq(""), eq(&None), eq(&None))
            .times(1)
            .in_sequence(&mut sequence)
            .returning(|bucket, _, _, _| {
                let metadata = ErrorMetadata::builder()
                    .code("SlowDown")
                    .message(format!("slow down on {bucket}"))
                    .build();
                Err(service_error(503, ListObjectsV2Error::generic(metadata)))
            });
        mock.expect_get_object_keys()
            .with(eq(bucket), eq(""), eq(&None), eq(&None))
            .times(1)
            .in_sequence(&mut sequence)
            .returning(|_, _, _, _| Ok((vec![], None)));
        let (on_error, receiver) = error_channel();
        let setup = setup(engine, &one_retry_config(), mock, on_error, false, redactor);
        setup.reader.extend();
        wait(
            || setup.consumer.state().eoi,
            ERROR_TIMEOUT.as_millis() as u64,
        )
        .expect("the connector does not finish the listing");
        assert_eq!(receiver.try_recv().ok(), None);
        let health = setup.consumer.state().health.clone();
        let description = health[0].description.as_deref().unwrap_or_default();
        assert!(description.contains("SlowDown"), "{description}");
        assert!(description.contains(reference), "{description}");
        assert!(!description.contains(bucket), "{description}");
    }

    #[test]
    fn retry_backoff_doubles_up_to_20_seconds() {
        // Only `cargo test` builds this case, so a module import would be unused elsewhere.
        use crate::transport::s3::retry_backoff;

        let millis = |retries| retry_backoff(retries).as_millis();
        assert_eq!(
            (0..9).map(millis).collect::<Vec<_>>(),
            [100, 200, 400, 800, 1600, 3200, 6400, 12800, 20000]
        );
        // A large `max_retries` must not overflow.
        assert_eq!(millis(64), 20000);
        assert_eq!(millis(u32::MAX), 20000);
    }

    /// An object whose first fetch fails is fetched again after a short wait, and its rows
    /// arrive.
    #[engine_test]
    pub fn get_object_retry(engine: &dyn ConnectorTestEngine) {
        let mut mock = MockS3Client::default();
        mock.expect_get_object_keys()
            .with(eq("test-bucket"), eq(""), eq(&None), eq(&None))
            .return_once(|_, _, _, _| Ok((vec!["obj1".to_string()], None)));
        let mut sequence = mockall::Sequence::new();
        mock.expect_get_object()
            .with(eq("test-bucket"), eq("obj1"), eq(0), eq(&None))
            .times(1)
            .in_sequence(&mut sequence)
            .returning(|_, _, _, _| Err(anyhow!("connection reset")));
        mock.expect_get_object()
            .with(eq("test-bucket"), eq("obj1"), eq(0), eq(&None))
            .times(1)
            .in_sequence(&mut sequence)
            .returning(|_, _, _, _| Ok(object("1\n2\n")));
        // The first retry waits 100 ms, far less than the time that `check` gives the rows.
        check(engine, MULTI_KEY_CONFIG, mock, 1..3);
    }

    /// A listing that the store refuses is a fatal error at once.
    #[engine_test]
    pub fn list_object_access_denied(engine: &dyn ConnectorTestEngine) {
        check_permanent_listing_error(
            engine,
            || service_error(403, coded("AccessDenied")),
            "AccessDenied",
        );
    }

    /// [`MULTI_KEY_CONFIG`] that retries `max_retries` times.
    fn retry_config(max_retries: u32) -> String {
        let config = MULTI_KEY_CONFIG.replace(
            r#""prefix": """#,
            &format!(r#""prefix": "", "max_retries": {max_retries}"#),
        );
        assert_ne!(config, MULTI_KEY_CONFIG);
        config
    }

    /// [`MULTI_KEY_CONFIG`] that retries once, so that the cases that retry run fast.
    fn one_retry_config() -> String {
        retry_config(1)
    }

    /// An error that a retry can fix.
    fn timeout() -> anyhow::Error {
        SdkError::<ListObjectsV2Error>::timeout_error("timed out").into()
    }

    /// An error callback that sends each error to the returned receiver, as `(fatal, message)`.
    fn error_channel() -> (ErrorCallback, std::sync::mpsc::Receiver<(bool, String)>) {
        let (sender, receiver) = std::sync::mpsc::channel();
        (
            // The receiver may be gone when the reader reports during teardown.
            Box::new(move |fatal, error| {
                let _ = sender.send((fatal, format!("{error}")));
            }),
            receiver,
        )
    }

    /// Whether `health` is unhealthy.
    fn is_unhealthy(health: &ConnectorHealth) -> bool {
        matches!(health.status, ConnectorHealthStatus::Unhealthy)
    }

    /// A listing that fails in the middle is retried after the last key that it listed, without
    /// the continuation token, and every object arrives once, with no error.
    #[engine_test]
    pub fn list_object_retry(engine: &dyn ConnectorTestEngine) {
        let mut mock = MockS3Client::default();
        mock.expect_get_object_keys()
            .with(eq("test-bucket"), eq(""), eq(&None), eq(&None))
            .return_once(|_, _, _, _| Ok((vec!["obj1".to_string()], Some("token".to_string()))));
        mock.expect_get_object_keys()
            .with(
                eq("test-bucket"),
                eq(""),
                eq(&None),
                eq(Some("token".to_string())),
            )
            .return_once(|_, _, _, _| Err(timeout()));
        mock.expect_get_object_keys()
            .with(
                eq("test-bucket"),
                eq(""),
                eq(Some("obj1".to_string())),
                eq(&None),
            )
            .return_once(|_, _, _, _| Ok((vec!["obj2".to_string()], None)));
        mock.expect_get_object()
            .with(eq("test-bucket"), eq("obj1"), eq(0), eq(&None))
            .return_once(|_, _, _, _| Ok(object("1\n")));
        mock.expect_get_object()
            .with(eq("test-bucket"), eq("obj2"), eq(0), eq(&None))
            .return_once(|_, _, _, _| Ok(object("2\n")));
        let (sender, receiver) = std::sync::mpsc::channel();
        let setup = setup(
            engine,
            &one_retry_config(),
            mock,
            Box::new(move |fatal, error| {
                let _ = sender.send((fatal, format!("{error}")));
            }),
            false,
            Arc::default(),
        );
        setup.reader.extend();
        let updates = wait_for_rows_within(setup.collection.as_ref(), 2, ROWS_TIMEOUT_MS, || {
            setup.reader.queue(false)
        });
        assert!(updates.weights().iter().all(|weight| *weight == 1));
        assert_eq!(updates.zset().unwrap(), rows(1..3).zset().unwrap());
        assert_eq!(receiver.try_recv().ok(), None);

        // Unhealthy while it retries, with the readable error, then healthy again.
        let health = setup.consumer.state().health.clone();
        assert_eq!(health.len(), 2, "{health:?}");
        assert!(is_unhealthy(&health[0]), "{health:?}");
        let description = health[0].description.as_deref().unwrap_or_default();
        assert!(
            description.contains("request has timed out: timed out") && !description.contains('\n'),
            "{description}"
        );
        assert!(!is_unhealthy(&health[1]), "{health:?}");
    }

    /// A successful page resets the retries, so each of two failures gets all of them.
    #[engine_test]
    pub fn list_object_retry_budget_resets(engine: &dyn ConnectorTestEngine) {
        let mut mock = MockS3Client::default();
        let mut sequence = mockall::Sequence::new();
        mock.expect_get_object_keys()
            .with(eq("test-bucket"), eq(""), eq(&None), eq(&None))
            .times(1)
            .in_sequence(&mut sequence)
            .returning(|_, _, _, _| Err(timeout()));
        mock.expect_get_object_keys()
            .with(eq("test-bucket"), eq(""), eq(&None), eq(&None))
            .times(1)
            .in_sequence(&mut sequence)
            .returning(|_, _, _, _| Ok((vec!["obj1".to_string()], Some("token".to_string()))));
        mock.expect_get_object_keys()
            .with(
                eq("test-bucket"),
                eq(""),
                eq(&None),
                eq(Some("token".to_string())),
            )
            .times(1)
            .in_sequence(&mut sequence)
            .returning(|_, _, _, _| Err(timeout()));
        mock.expect_get_object_keys()
            .with(
                eq("test-bucket"),
                eq(""),
                eq(Some("obj1".to_string())),
                eq(&None),
            )
            .times(1)
            .in_sequence(&mut sequence)
            .returning(|_, _, _, _| Ok((vec!["obj2".to_string()], None)));
        mock.expect_get_object()
            .with(eq("test-bucket"), eq("obj1"), eq(0), eq(&None))
            .return_once(|_, _, _, _| Ok(object("1\n")));
        mock.expect_get_object()
            .with(eq("test-bucket"), eq("obj2"), eq(0), eq(&None))
            .return_once(|_, _, _, _| Ok(object("2\n")));
        let (on_error, receiver) = error_channel();
        let setup = setup(
            engine,
            &one_retry_config(),
            mock,
            on_error,
            false,
            Arc::default(),
        );
        setup.reader.extend();
        let updates = wait_for_rows_within(setup.collection.as_ref(), 2, ROWS_TIMEOUT_MS, || {
            setup.reader.queue(false)
        });
        assert_eq!(updates.zset().unwrap(), rows(1..3).zset().unwrap());
        assert_eq!(receiver.try_recv().ok(), None);
    }

    /// A permanent error on a retry is fatal at once, and the connector does not report end of
    /// input.
    #[engine_test]
    pub fn list_object_transient_then_permanent(engine: &dyn ConnectorTestEngine) {
        let mut mock = MockS3Client::default();
        let calls = Arc::new(AtomicUsize::new(0));
        mock.expect_get_object_keys()
            .with(eq("test-bucket"), eq(""), eq(&None), eq(&None))
            .returning({
                let calls = calls.clone();
                move |_, _, _, _| match calls.fetch_add(1, Ordering::Relaxed) {
                    0 => Err(timeout()),
                    _ => Err(service_error(
                        403,
                        ListObjectsV2Error::generic(
                            ErrorMetadata::builder()
                                .code("AccessDenied")
                                .message("Access Denied")
                                .build(),
                        ),
                    )),
                }
            });
        let (on_error, receiver) = error_channel();
        let setup = setup(
            engine,
            &retry_config(3),
            mock,
            on_error,
            false,
            Arc::default(),
        );
        setup.reader.extend();
        let (fatal, message) = receiver
            .recv_timeout(ERROR_TIMEOUT)
            .expect("the connector reports no error for a failed listing");
        assert!(fatal, "the listing error is not fatal: {message}");
        // One line, with the status and the code, and without the raw response.
        assert_eq!(
            message,
            "error retrieving object list: HTTP 403 AccessDenied: Access Denied"
        );
        assert_eq!(
            calls.load(Ordering::Relaxed),
            2,
            "the permanent error was retried"
        );

        // Give the connector time to report end of input, which it must not do.
        std::thread::sleep(Duration::from_millis(500));
        assert!(!setup.consumer.state().eoi);
    }

    /// A connector that resumes from a checkpoint lists after the last object that it finished.
    /// A retry before it lists any key starts there again, not from the beginning.
    #[engine_test]
    pub fn list_object_retry_after_resume(engine: &dyn ConnectorTestEngine) {
        let mut mock = MockS3Client::default();
        let mut sequence = mockall::Sequence::new();
        for fail in [true, false] {
            mock.expect_get_object_keys()
                .with(
                    eq("test-bucket"),
                    eq(""),
                    eq(Some("obj0".to_string())),
                    eq(&None),
                )
                .times(1)
                .in_sequence(&mut sequence)
                .returning(move |_, _, _, _| {
                    if fail {
                        Err(timeout())
                    } else {
                        Ok((vec!["obj1".to_string()], None))
                    }
                });
        }
        mock.expect_get_object()
            .with(eq("test-bucket"), eq("obj1"), eq(0), eq(&None))
            .return_once(|_, _, _, _| Ok(object("1\n")));
        let resume = Metadata {
            partially_processed_keys: [(
                0,
                PartiallyProcessedKey {
                    key: "obj0".to_string(),
                    completed_offset: None,
                },
            )]
            .into(),
        };
        let (on_error, receiver) = error_channel();
        let setup = setup_resuming(
            engine,
            &one_retry_config(),
            mock,
            on_error,
            false,
            Arc::default(),
            Some(resume),
        );
        setup.reader.extend();
        let updates = wait_for_rows_within(setup.collection.as_ref(), 1, ROWS_TIMEOUT_MS, || {
            setup.reader.queue(false)
        });
        assert_eq!(updates.zset().unwrap(), rows(1..2).zset().unwrap());
        assert_eq!(receiver.try_recv().ok(), None);
    }

    /// A listing that still fails after its retries is a fatal error, and the connector does not
    /// report end of input, because it did not read every object.
    #[engine_test]
    pub fn list_object_retries_exhausted(engine: &dyn ConnectorTestEngine) {
        let mut mock = MockS3Client::default();
        mock.expect_get_object_keys()
            .with(eq("test-bucket"), eq(""), eq(&None), eq(&None))
            .times(2)
            .returning(|_, _, _, _| Err(anyhow!("connection reset")));
        let (sender, receiver) = std::sync::mpsc::channel();
        let setup = setup(
            engine,
            &one_retry_config(),
            mock,
            Box::new(move |fatal, error| {
                let _ = sender.send((fatal, format!("{error}")));
            }),
            false,
            Arc::default(),
        );
        setup.reader.extend();
        let (fatal, error) = receiver
            .recv_timeout(ERROR_TIMEOUT)
            .expect("the connector reports no error for a failed listing");
        assert!(fatal, "the listing error is not fatal: {error}");
        assert!(error.contains("connection reset"), "{error}");

        // Give the connector time to report end of input, as it did before the fix.
        std::thread::sleep(Duration::from_millis(500));
        assert!(!setup.consumer.state().eoi);
    }

    /// An object that fails to read is skipped, and the next object still arrives.
    #[engine_test]
    pub fn get_object_read_error(engine: &dyn ConnectorTestEngine) {
        let mut mock = MockS3Client::default();
        mock.expect_get_object_keys()
            .with(eq("test-bucket"), eq(""), eq(&None), eq(&None))
            .return_once(|_, _, _, _| {
                Ok((vec!["obj1".to_string()], Some("next_token".to_string())))
            });
        mock.expect_get_object_keys()
            .with(
                eq("test-bucket"),
                eq(""),
                eq(&None),
                eq(Some("next_token".to_string())),
            )
            .return_once(|_, _, _, _| Ok((vec!["obj2".to_string()], None)));
        mock.expect_get_object()
            .with(eq("test-bucket"), eq("obj1"), eq(0), eq(&None))
            .return_once(|_, _, _, _| {
                Err(GetObjectError::NoSuchKey(NoSuchKeyBuilder::default().build()).into())
            });
        mock.expect_get_object()
            .with(eq("test-bucket"), eq("obj2"), eq(0), eq(&None))
            .return_once(|_, _, _, _| Ok(object("4\n5\n6\n")));
        check(engine, MULTI_KEY_CONFIG, mock, 4..7);
    }
}
