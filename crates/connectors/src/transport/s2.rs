//! Native S2 input and output transports.

use anyhow::{Result as AnyResult, anyhow};
use feldera_adapterlib::diagnostic::ConnectorDiagnostic;
use feldera_types::{
    adapter_stats::ConnectorHealth, secret::Secret, secret_redaction::SecretRedactor,
};
use s2_sdk::{
    S2, S2Stream,
    types::{BasinName, RetryConfig, RetryEvent, S2Config, S2Endpoints, StreamName},
};
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

mod input;
mod output;
#[cfg(any(test, feature = "testing"))]
pub mod test;

pub use input::S2InputEndpoint;
#[cfg(any(test, feature = "testing"))]
pub(crate) use input::{S2CheckpointMetadata as S2Metadata, S2Reader};
pub use output::S2OutputEndpoint;

const CONNECTION_TIMEOUT: Duration = Duration::from_secs(10);
const REQUEST_TIMEOUT: Duration = Duration::from_secs(30);
const RETRY_MAX_ATTEMPTS: u32 = 10;
const RETRY_MIN_BASE_DELAY: Duration = Duration::from_millis(100);
const RETRY_MAX_BASE_DELAY: Duration = Duration::from_secs(10);

fn retry_error(event: &RetryEvent) -> anyhow::Error {
    match event.max_attempts() {
        Some(max) => anyhow!(
            "S2 {} attempt {}/{} failed (retrying in {:?}): {}",
            event.operation(),
            event.attempt(),
            max,
            event.delay(),
            event.error()
        ),
        None => anyhow!(
            "S2 {} attempt {} failed (retrying in {:?}): {}",
            event.operation(),
            event.attempt(),
            event.delay(),
            event.error()
        ),
    }
}

fn report_retry(
    event: &RetryEvent,
    redactor: &SecretRedactor,
    health: &HealthTracker,
    report_health: impl FnOnce(ConnectorHealth),
) {
    let diag = ConnectorDiagnostic::from_anyhow(retry_error(event), redactor);
    tracing::warn!("{}", diag.message());
    health.mark_unhealthy(report_health, diag.message());
}

/// Tracks whether the connector is currently unhealthy so recovery emits
/// [`ConnectorHealth::healthy`] once per outage.
///
/// The mutex is held across health publication so an older `Unhealthy` retry
/// report cannot overwrite a newer `Healthy` recovery; `unhealthy` avoids
/// locking on the steady-state healthy hot path.
#[derive(Default)]
struct HealthTracker {
    state: Mutex<bool>,
    unhealthy: AtomicBool,
}

impl HealthTracker {
    fn mark_unhealthy(&self, report: impl FnOnce(ConnectorHealth), description: &str) {
        let mut unhealthy = self.state.lock().unwrap();
        *unhealthy = true;
        self.unhealthy.store(true, Ordering::Release);
        report(ConnectorHealth::unhealthy(description));
    }

    fn mark_healthy(&self, report: impl FnOnce(ConnectorHealth)) {
        if !self.unhealthy.load(Ordering::Acquire) {
            return;
        }
        let mut unhealthy = self.state.lock().unwrap();
        if std::mem::replace(&mut *unhealthy, false) {
            self.unhealthy.store(false, Ordering::Release);
            report(ConnectorHealth::healthy());
        }
    }
}

pub(crate) fn open_s2_stream(
    basin: &str,
    stream: &str,
    auth_token: &Secret,
    endpoint: Option<&str>,
) -> AnyResult<(S2, S2Stream)> {
    let retry_config = RetryConfig::new()
        .with_max_attempts(RETRY_MAX_ATTEMPTS)
        .with_min_base_delay(RETRY_MIN_BASE_DELAY)
        .with_max_base_delay(RETRY_MAX_BASE_DELAY);

    let mut s2_config = S2Config::new(auth_token.expose_secret())
        .with_connection_timeout(CONNECTION_TIMEOUT)
        .with_request_timeout(REQUEST_TIMEOUT)
        .with_retry(retry_config);

    if let Some(endpoint) = endpoint {
        s2_config = s2_config.with_endpoints(S2Endpoints::single(endpoint)?);
    }

    let client = S2::new(s2_config)?;
    let basin_name: BasinName = basin.parse().map_err(|e| anyhow!("{e}"))?;
    let stream_name: StreamName = stream.parse().map_err(|e| anyhow!("{e}"))?;
    let s2_stream = client.basin(basin_name).stream(stream_name);
    Ok((client, s2_stream))
}

#[cfg(test)]
mod tests {
    use super::*;
    use feldera_types::adapter_stats::ConnectorHealthStatus;
    use s2_sdk::error::{ErrorCode, ServerError};

    #[test]
    fn report_retry_formats_redacts_and_tracks_health() {
        let secret_host = "private-cell.example";
        let reference = "${secret:kubernetes:s2/host}";
        let redactor = SecretRedactor::new();
        redactor.register(reference, secret_host);
        let health = HealthTracker::default();
        let mut statuses = Vec::new();

        let bounded = RetryEvent::new(
            "producer",
            2,
            Duration::from_millis(250),
            ServerError::from_error_code(
                ErrorCode::Unavailable,
                format!("backend {secret_host} unavailable"),
            ),
        )
        .with_basin("test-basin".parse().unwrap())
        .with_stream("test-stream".parse().unwrap())
        .with_max_attempts(10);
        report_retry(&bounded, &redactor, &health, |h| statuses.push(h));
        assert!(matches!(
            statuses[0].status,
            ConnectorHealthStatus::Unhealthy
        ));
        let desc0 = statuses[0].description.as_deref().unwrap();
        assert!(
            desc0.starts_with("S2 producer attempt 2/10 failed (retrying in 250ms): "),
            "{desc0}"
        );
        assert!(
            desc0.contains(reference) && !desc0.contains(secret_host),
            "{desc0}"
        );

        let unbounded = RetryEvent::new(
            "read_session",
            3,
            Duration::from_secs(1),
            ServerError::from_error_code(ErrorCode::RateLimited, "slow down"),
        );
        report_retry(&unbounded, &redactor, &health, |h| statuses.push(h));
        let desc1 = statuses[1].description.as_deref().unwrap();
        assert!(
            desc1.starts_with("S2 read_session attempt 3 failed (retrying in 1s): "),
            "{desc1}"
        );

        // Recovery emits Healthy once and suppresses duplicate healthy updates.
        health.mark_healthy(|h| statuses.push(h));
        health.mark_healthy(|h| statuses.push(h));
        assert_eq!(statuses.len(), 3);
        assert!(matches!(statuses[2].status, ConnectorHealthStatus::Healthy));
    }
}
