use super::{HealthTracker, open_s2_stream, report_retry};
use anyhow::{Context, Error as AnyError, Result as AnyResult, anyhow};
use feldera_adapterlib::diagnostic::ConnectorDiagnostic;
use feldera_adapterlib::transport::{
    OutputBatchType, OutputEndpoint, OutputEndpointCallbacks, Step,
};
use feldera_storage::tokio::TOKIO;
use feldera_types::{secret_redaction::SecretRedactor, transport::s2::S2OutputConfig};
use s2_sdk::{
    S2, S2Stream,
    producer::{AppendSessionStatus, Producer, ProducerConfig},
    types::{AppendRecord, Bytes, RetryConfig},
};
use std::sync::Arc;
use tokio_util::sync::CancellationToken;
use tracing::{debug, error, info_span, span::EnteredSpan};

#[derive(Default, Clone, Copy, PartialEq, Eq)]
enum StepState {
    /// No records submitted in the current step yet.
    #[default]
    Idle,
    /// At least one record was submitted in the current step.
    Active,
    /// A transport failure occurred in the current step; suppress further
    /// producer reopens until the next `batch_start`.
    Failed,
}

pub struct S2OutputEndpoint {
    config: S2OutputConfig,
    redactor: Arc<SecretRedactor>,
    client: S2,
    s2_stream: S2Stream,
    callbacks: Option<Arc<dyn OutputEndpointCallbacks>>,
    health: Arc<HealthTracker>,
    producer: Option<Producer>,
    step_state: StepState,
    shutdown: CancellationToken,
}

impl S2OutputEndpoint {
    pub fn new(
        config: S2OutputConfig,
        redactor: Arc<SecretRedactor>,
        shutdown: CancellationToken,
    ) -> Result<Self, AnyError> {
        let _guard = info_span!(
            "s2_output_init",
            basin = %redactor.redact(&config.basin),
            stream = %redactor.redact(&config.stream),
        )
        .entered();

        let (client, s2_stream) = open_s2_stream(
            &config.basin,
            &config.stream,
            &config.auth_token,
            config.endpoint.as_deref(),
        )
        .map_err(|e| {
            let error = e.context(format!(
                "S2 output initialization failed for stream '{}' in basin '{}'",
                config.stream, config.basin,
            ));
            let diag = ConnectorDiagnostic::from_anyhow(error, &redactor);
            error!("{diag}");
            AnyError::new(diag)
        })?;

        Ok(Self {
            config,
            redactor,
            client,
            s2_stream,
            callbacks: None,
            health: Arc::new(HealthTracker::default()),
            producer: None,
            step_state: StepState::Idle,
            shutdown,
        })
    }

    fn span(&self) -> EnteredSpan {
        info_span!(
            "s2_output",
            basin = %self.redactor.redact(&self.config.basin),
            stream = %self.redactor.redact(&self.config.stream),
        )
        .entered()
    }

    fn abort_and_close(&mut self) {
        if let Some(producer) = self.producer.take() {
            producer.abort();
        }
        self.client.close();
    }

    fn clear_if_closed(&mut self) {
        if self.producer.as_ref().is_some_and(|p| !p.state().is_open()) {
            self.producer = None;
        }
    }

    fn mark_healthy(&self) {
        if let Some(callbacks) = self.callbacks.as_ref() {
            self.health
                .mark_healthy(|h| callbacks.update_connector_health(h));
        }
    }

    fn finish_op(&mut self, op: &str, result: Result<(), SubmitError>) -> AnyResult<()> {
        match result {
            Ok(()) => Ok(()),
            Err(SubmitError::Shutdown) => {
                self.abort_and_close();
                debug!("S2 {op} interrupted by pipeline shutdown");
                Err(AnyError::new(ConnectorDiagnostic::from_anyhow(
                    anyhow!("s2: {op} interrupted by pipeline shutdown"),
                    &self.redactor,
                )))
            }
            Err(SubmitError::Append(e)) => {
                let diag = ConnectorDiagnostic::from_anyhow(e, &self.redactor);
                error!("S2 {op} failed: {diag}");
                Err(AnyError::new(diag))
            }
        }
    }

    fn append_buffer(&mut self, buffer: &[u8]) -> AnyResult<()> {
        let _guard = self.span();
        if buffer.iter().all(|&b| b == b'\n') {
            return Ok(());
        }
        if self.shutdown.is_cancelled() {
            return self.finish_op("append", Err(SubmitError::Shutdown));
        }
        if self.step_state == StepState::Failed {
            return self.finish_op(
                "append",
                Err(SubmitError::Append(anyhow!(
                    "s2: skipping append after earlier failure in this step"
                ))),
            );
        }

        if let Some(existing) = self.producer.as_ref() {
            match existing.state().status {
                AppendSessionStatus::Open => {}
                AppendSessionStatus::Failed(err) if self.step_state == StepState::Active => {
                    self.producer = None;
                    self.step_state = StepState::Failed;
                    self.mark_healthy();
                    return self.finish_op(
                        "append",
                        Err(SubmitError::Append(anyhow!(
                            "s2: failed to append records: {err}"
                        ))),
                    );
                }
                AppendSessionStatus::Failed(_)
                | AppendSessionStatus::Closing
                | AppendSessionStatus::Closed => {
                    // No records from this step were submitted on the dead/idle producer;
                    // discard it and open a fresh one below.
                    self.producer = None;
                }
            }
        }

        let records = match parse_output_records(buffer) {
            Ok(records) => records,
            Err(e) => return self.finish_op("append", Err(SubmitError::Append(e))),
        };
        let shutdown = self.shutdown.clone();
        let result = TOKIO.block_on(async {
            if self.producer.is_none() {
                let producer = self
                    .s2_stream
                    .producer(ProducerConfig::new())
                    .map_err(|e| {
                        self.step_state = StepState::Failed;
                        SubmitError::Append(anyhow!("s2: failed to open S2 producer: {e}"))
                    })?;
                self.producer = Some(producer);
            }

            for record in records {
                let res = {
                    let producer = self.producer.as_ref().expect("producer initialized above");
                    shutdown.run_until_cancelled(producer.submit(record)).await
                };
                match res {
                    None => return Err(SubmitError::Shutdown),
                    Some(Ok(_ticket)) => {
                        self.step_state = StepState::Active;
                    }
                    Some(Err(e)) => {
                        self.clear_if_closed();
                        self.step_state = StepState::Failed;
                        self.mark_healthy();
                        return Err(SubmitError::Append(anyhow!(
                            "s2: failed to append records: {e}"
                        )));
                    }
                }
            }
            Ok(())
        });

        self.finish_op("append", result)
    }

    fn flush_batch(&mut self) -> AnyResult<()> {
        let _guard = self.span();
        let step_state = std::mem::take(&mut self.step_state);
        if step_state != StepState::Active {
            self.clear_if_closed();
            self.mark_healthy();
            return Ok(());
        }
        let Some(producer) = self.producer.as_ref() else {
            self.mark_healthy();
            return Ok(());
        };
        if self.shutdown.is_cancelled() {
            return self.finish_op("flush", Err(SubmitError::Shutdown));
        }

        let shutdown = self.shutdown.clone();
        let result = TOKIO.block_on(async {
            match shutdown.run_until_cancelled(producer.flush()).await {
                None => Err(SubmitError::Shutdown),
                Some(Ok(())) => Ok(()),
                Some(Err(e)) => Err(SubmitError::Append(anyhow!(
                    "s2: failed to flush records: {e}"
                ))),
            }
        });
        self.clear_if_closed();
        // Once a step ends—whether it flushed or gave up and reported an error—no
        // retry is in flight anymore, so clear any retry-induced Unhealthy state.
        if !matches!(result, Err(SubmitError::Shutdown)) {
            self.mark_healthy();
        }
        self.finish_op("flush", result)
    }
}

impl Drop for S2OutputEndpoint {
    fn drop(&mut self) {
        self.abort_and_close();
    }
}

/// Split a newline-delimited buffer into validated [`AppendRecord`]s before submitting.
pub(super) fn parse_output_records(buffer: &[u8]) -> AnyResult<Vec<AppendRecord>> {
    if buffer.iter().all(|&b| b == b'\n') {
        return Ok(Vec::new());
    }
    let payload = Bytes::copy_from_slice(buffer);
    let mut records = Vec::new();
    for line in payload.split(|&b| b == b'\n') {
        if !line.is_empty() {
            let record = AppendRecord::new(payload.slice_ref(line));
            record
                .validate()
                .context("s2: failed to validate AppendRecord from line")?;
            records.push(record);
        }
    }
    Ok(records)
}

impl OutputEndpoint for S2OutputEndpoint {
    fn connect(&mut self, callbacks: Arc<dyn OutputEndpointCallbacks>) -> AnyResult<()> {
        let retry_callbacks = callbacks.clone();
        let retry_redactor = self.redactor.clone();
        let retry_health = self.health.clone();
        self.s2_stream = self
            .s2_stream
            .with_retry(RetryConfig::new().with_on_retry(move |event| {
                report_retry(event, &retry_redactor, &retry_health, |h| {
                    retry_callbacks.update_connector_health(h);
                });
            }))
            .map_err(|e| {
                AnyError::new(ConnectorDiagnostic::from_anyhow(
                    anyhow!("{e}"),
                    &self.redactor,
                ))
            })?;
        self.callbacks = Some(callbacks);
        Ok(())
    }

    fn max_buffer_size_bytes(&self) -> usize {
        // Keep encoder buffers under S2's 1 MiB metered batch limit (8 B overhead/record).
        1_000_000
    }

    fn batch_start(&mut self, _step: Step, _batch_type: OutputBatchType) -> AnyResult<()> {
        self.step_state = StepState::Idle;
        Ok(())
    }

    fn push_buffer(&mut self, buffer: &[u8]) -> AnyResult<()> {
        self.append_buffer(buffer)
    }

    fn batch_end(&mut self) -> AnyResult<()> {
        self.flush_batch()
    }

    fn push_key(
        &mut self,
        _key: Option<&[u8]>,
        _val: Option<&[u8]>,
        _headers: &[(&str, Option<&[u8]>)],
    ) -> AnyResult<()> {
        Err(AnyError::new(ConnectorDiagnostic::fixed(
            "s2: push_key is not supported; use a format that calls push_buffer (e.g. JSON or CSV)",
        )))
    }

    fn is_fault_tolerant(&self) -> bool {
        false
    }

    fn memory(&self) -> usize {
        self.producer
            .as_ref()
            .map_or(0, |p| p.state().unacked_bytes)
    }
}

enum SubmitError {
    Shutdown,
    Append(AnyError),
}

#[cfg(test)]
mod tests {
    use super::*;
    use feldera_adapterlib::metrics::ConnectorMetrics;
    use feldera_types::adapter_stats::{ConnectorHealth, ConnectorHealthStatus};
    use std::sync::Mutex;

    #[derive(Default)]
    struct HealthCallbacks(Mutex<Vec<ConnectorHealthStatus>>);

    impl OutputEndpointCallbacks for HealthCallbacks {
        fn error(&self, _fatal: bool, _error: AnyError, _tag: Option<&'static str>) {}
        fn update_connector_health(&self, health: ConnectorHealth) {
            self.0.lock().unwrap().push(health.status);
        }
        fn set_custom_metrics(&self, _metrics: Arc<dyn ConnectorMetrics>) {}
    }

    #[test]
    fn failed_producer_suppresses_mid_step_reopen_and_resets_next_step() {
        let callbacks = Arc::new(HealthCallbacks::default());
        let mut endpoint = S2OutputEndpoint::new(
            S2OutputConfig {
                basin: "test-basin".to_string(),
                stream: "test-stream".to_string(),
                auth_token: "tok_test123".into(),
                endpoint: Some("http://127.0.0.1:1".to_string()),
            },
            Arc::default(),
            CancellationToken::new(),
        )
        .unwrap();
        endpoint.connect(callbacks.clone()).unwrap();

        endpoint.batch_start(0, OutputBatchType::Delta).unwrap();
        endpoint.push_buffer(b"{\"id\":1}\n").unwrap();
        assert!(endpoint.memory() > 0);

        // Simulate a retry marking the connector unhealthy before the batch gives up.
        endpoint
            .health
            .mark_unhealthy(|h| callbacks.update_connector_health(h), "retrying");

        // Abort while unacked -> atomic `Failed(Aborted)` with `unacked_bytes == 0`.
        endpoint.producer.as_ref().unwrap().abort();
        assert_eq!(endpoint.memory(), 0);

        let err1 = endpoint.push_buffer(b"{\"id\":2}\n").unwrap_err();
        assert!(
            err1.to_string().contains("failed to append records"),
            "unexpected error: {err1}"
        );
        assert!(endpoint.producer.is_none());
        // Dropping the batch ends retries, so health returns to Healthy.
        assert!(matches!(
            callbacks.0.lock().unwrap().last(),
            Some(ConnectorHealthStatus::Healthy)
        ));

        let err2 = endpoint.push_buffer(b"{\"id\":3}\n").unwrap_err();
        assert!(
            err2.to_string()
                .contains("skipping append after earlier failure in this step"),
            "unexpected error: {err2}"
        );
        assert!(endpoint.producer.is_none());

        endpoint.batch_end().unwrap();
        endpoint.batch_start(1, OutputBatchType::Delta).unwrap();
        endpoint.push_buffer(b"{\"id\":4}\n").unwrap();
        assert!(endpoint.producer.is_some());
        assert!(endpoint.memory() > 0);

        // An idle producer that fails between steps (step_state == Idle) must neither
        // fail an empty step nor block reopening on the next step's first push.
        endpoint.batch_start(2, OutputBatchType::Delta).unwrap();
        endpoint.producer.as_ref().unwrap().abort();
        endpoint.batch_end().unwrap();
        assert!(endpoint.producer.is_none());

        endpoint.batch_start(3, OutputBatchType::Delta).unwrap();
        endpoint.push_buffer(b"{\"id\":5}\n").unwrap();
        endpoint.batch_start(4, OutputBatchType::Delta).unwrap();
        endpoint.producer.as_ref().unwrap().abort();
        endpoint.push_buffer(b"{\"id\":6}\n").unwrap();
        assert!(endpoint.producer.is_some());
        assert!(endpoint.memory() > 0);
    }
}
