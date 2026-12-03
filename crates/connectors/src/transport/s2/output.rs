use super::log_diagnostic;
use anyhow::{Context, Error as AnyError, Result as AnyResult, anyhow};
use feldera_adapterlib::diagnostic::ConnectorDiagnostic;
use feldera_adapterlib::transport::{OutputEndpoint, OutputEndpointCallbacks};
use feldera_storage::tokio::TOKIO;
use feldera_types::{secret_redaction::SecretRedactor, transport::s2::S2OutputConfig};
use s2_sdk::{
    S2, S2Stream,
    types::{
        AccountEndpoint, AppendInput, AppendRecord, AppendRecordBatch, BasinEndpoint,
        RECORD_BATCH_MAX, RetryConfig, S2Config, S2Endpoints,
    },
};
use std::num::NonZeroU32;
use std::sync::Arc;
use std::time::Duration;
use tracing::{Instrument, error, info_span, span::EnteredSpan};

pub struct S2OutputEndpoint {
    display_basin: String,
    display_stream: String,
    redactor: Arc<SecretRedactor>,
    s2_stream: Arc<S2Stream>,
}

impl S2OutputEndpoint {
    pub fn new(config: S2OutputConfig, redactor: Arc<SecretRedactor>) -> Result<Self, AnyError> {
        let display_basin = redactor.redact(&config.basin).into_owned();
        let display_stream = redactor.redact(&config.stream).into_owned();
        let s2_stream = TOKIO
            .block_on(
                async {
                    let retry_config = RetryConfig::new()
                        .with_max_attempts(NonZeroU32::new(10).unwrap())
                        .with_min_base_delay(Duration::from_millis(100))
                        .with_max_base_delay(Duration::from_secs(10));

                    let mut s2_config =
                        S2Config::new(config.auth_token.expose_secret().to_string())
                            .with_connection_timeout(Duration::from_secs(10))
                            .with_request_timeout(Duration::from_secs(30))
                            .with_retry(retry_config);

                    if let Some(ref endpoint) = config.endpoint {
                        let endpoints = S2Endpoints::new(
                            AccountEndpoint::new(endpoint)?,
                            BasinEndpoint::new(endpoint)?,
                        )?;
                        s2_config = s2_config.with_endpoints(endpoints);
                    }

                    let client = S2::new(s2_config)?;
                    let basin = client.basin(config.basin.parse().map_err(|e| anyhow!("{e}"))?);
                    Ok::<_, AnyError>(
                        basin.stream(config.stream.parse().map_err(|e| anyhow!("{e}"))?),
                    )
                }
                .instrument(info_span!(
                    "s2_output_init",
                    basin = %display_basin,
                    stream = %display_stream,
                )),
            )
            .map_err(|e| {
                error!(
                    basin = %display_basin,
                    stream = %display_stream,
                    "S2 output init failed: {}", log_diagnostic(&e, &redactor)
                );
                let error = e.context(format!(
                    "S2 output initialization failed for stream '{}' in basin '{}'",
                    config.stream, config.basin,
                ));
                AnyError::new(ConnectorDiagnostic::from_anyhow(error, &redactor))
            })?;

        Ok(Self {
            display_basin,
            display_stream,
            redactor,
            s2_stream: Arc::new(s2_stream),
        })
    }

    fn span(&self) -> EnteredSpan {
        info_span!(
            "s2_output",
            basin = %self.display_basin,
            stream = %self.display_stream,
        )
        .entered()
    }

    fn append_buffer(&self, buffer: &[u8]) -> AnyResult<()> {
        // TODO: each batch is appended and awaited synchronously (one round-trip
        // per batch). For higher throughput, pipeline appends and drain acks at
        // flush/disconnect. Not a correctness issue for the non-FT output path.
        let _guard = self.span();
        let s2_stream = self.s2_stream.clone();

        // The output format emits one record per line. Split the buffer into
        // individual S2 records and append them as native S2 batches, honoring
        // the SDK's per-batch record-count limit.
        let records = buffer
            .split(|&b| b == b'\n')
            .filter(|line| !line.is_empty())
            .map(|line| {
                AppendRecord::new(line.to_vec())
                    .context("s2: failed to create AppendRecord from line")
            })
            .collect::<AnyResult<Vec<_>>>()?;

        if records.is_empty() {
            return Ok(());
        }

        TOKIO
            .block_on(async move {
                for chunk in records.chunks(RECORD_BATCH_MAX.count) {
                    let batch = AppendRecordBatch::try_from_iter(chunk.iter().cloned())
                        .map_err(|e| anyhow!("s2: failed to create AppendRecordBatch: {e}"))?;
                    s2_stream
                        .append(AppendInput::new(batch))
                        .await
                        .map_err(|e| anyhow!("s2: failed to append records: {e}"))?;
                }
                Ok::<_, AnyError>(())
            })
            .inspect_err(|e| {
                error!(
                    "S2 push_buffer failed: {}",
                    log_diagnostic(e, &self.redactor)
                );
            })
    }
}

impl OutputEndpoint for S2OutputEndpoint {
    fn connect(&mut self, _callbacks: Arc<dyn OutputEndpointCallbacks>) -> AnyResult<()> {
        Ok(())
    }

    fn max_buffer_size_bytes(&self) -> usize {
        // S2 enforces a 1MB metered size limit per AppendRecordBatch.
        // Use a conservative limit to leave room for framing overhead.
        1_000_000
    }

    fn push_buffer(&mut self, buffer: &[u8]) -> AnyResult<()> {
        self.append_buffer(buffer)
            .map_err(|e| AnyError::new(ConnectorDiagnostic::from_anyhow(e, &self.redactor)))
    }

    fn push_key(
        &mut self,
        _key: Option<&[u8]>,
        _val: Option<&[u8]>,
        _headers: &[(&str, Option<&[u8]>)],
    ) -> AnyResult<()> {
        Err(AnyError::new(ConnectorDiagnostic::fixed(
            "s2: push_key is not supported; S2 is not a key-value store",
        )))
    }

    fn is_fault_tolerant(&self) -> bool {
        false
    }
}
