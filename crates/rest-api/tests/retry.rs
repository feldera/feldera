//! End-to-end tests for the client's retry layer: requests go to a local mock
//! server that scripts one HTTP response per connection.
#![deny(clippy::disallowed_methods)]

#[path = "../src/retry/mock_server.rs"]
mod mock_server;

use std::sync::atomic::Ordering;
use std::time::Duration;

use feldera_rest_api::{Client, RetryPolicy};
use feldera_types::transport::clock::ClockAdvanceRequest;
use mock_server::{http_response, http_response_with, mock_server};

/// 503 whose wording proves the api-server never connected to the pipeline.
fn unreachable_connect_503() -> String {
    http_response(
        "503 Service Unavailable",
        r#"{"message": "Error sending HTTP request to pipeline: Failed to connect to host: Timeout while establishing connection", "error_code": "PipelineInteractionUnreachable", "details": {}}"#,
    )
}

/// 503 where the exchange timed out mid-flight: possibly already applied.
fn unreachable_timeout_503() -> String {
    http_response(
        "503 Service Unavailable",
        r#"{"message": "Error sending HTTP request to pipeline: timeout (5s) was reached", "error_code": "PipelineInteractionUnreachable", "details": {}}"#,
    )
}

/// Retries at once, so that only the scripted answers decide how many requests arrive.
fn prompt_policy(max_retries: u32) -> RetryPolicy {
    RetryPolicy {
        max_retries,
        initial_backoff: Duration::ZERO,
        max_backoff: Duration::ZERO,
        unhealthy_backoff: Duration::ZERO,
    }
}

fn client(baseurl: &str, policy: RetryPolicy) -> Client {
    // reqwest is built without a rustls provider, so the process default
    // decides which one it uses.
    let _ = rustls::crypto::CryptoProvider::install_default(
        rustls::crypto::aws_lc_rs::default_provider(),
    );
    Client::new_with_client(baseurl, reqwest::Client::new(), policy)
}

/// A GET is retried past a transient 503 and succeeds on the second attempt.
#[tokio::test]
async fn get_retries_transient_503_then_succeeds() {
    let (baseurl, requests) = mock_server(vec![
        http_response("503 Service Unavailable", "{}"),
        http_response("200 OK", "[]"),
    ])
    .await;
    let response = client(&baseurl, prompt_policy(3))
        .list_api_keys()
        .send()
        .await;
    assert!(response.is_ok(), "{response:?}");
    assert_eq!(requests.load(Ordering::SeqCst), 2);
}

/// The final failure surfaces once retries are exhausted.
#[tokio::test]
async fn get_exhausts_retries_and_surfaces_error() {
    let (baseurl, requests) = mock_server(vec![
        http_response("503 Service Unavailable", "{}"),
        http_response("503 Service Unavailable", "{}"),
    ])
    .await;
    let response = client(&baseurl, prompt_policy(1))
        .list_api_keys()
        .send()
        .await;
    assert!(response.is_err());
    assert_eq!(requests.load(Ordering::SeqCst), 2);
}

/// `max_retries: 0` disables retrying entirely.
#[tokio::test]
async fn zero_retries_sends_exactly_one_request() {
    let (baseurl, requests) =
        mock_server(vec![http_response("503 Service Unavailable", "{}")]).await;
    let response = client(&baseurl, RetryPolicy::none())
        .list_api_keys()
        .send()
        .await;
    assert!(response.is_err());
    assert_eq!(requests.load(Ordering::SeqCst), 1);
}

/// An idempotent GET is retried after the connection drops mid-exchange
/// (the server closes without sending a response).
#[tokio::test]
async fn get_retries_dropped_connection() {
    let (baseurl, requests) = mock_server(vec![
        String::new(), // accept, then close without responding
        http_response("200 OK", "[]"),
    ])
    .await;
    let response = client(&baseurl, prompt_policy(3))
        .list_api_keys()
        .send()
        .await;
    assert!(response.is_ok(), "{response:?}");
    assert_eq!(requests.load(Ordering::SeqCst), 2);
}

/// A `Retry-After` header on a retryable response keeps the retry flow
/// intact. The wait-selection arithmetic itself is unit-tested in
/// `retry::tests::next_wait_selection` — no timing assertions here.
#[tokio::test]
async fn retry_after_header_is_accepted() {
    let (baseurl, requests) = mock_server(vec![
        http_response_with("503 Service Unavailable", "Retry-After: 0\r\n", "{}"),
        http_response("200 OK", "[]"),
    ])
    .await;
    let response = client(&baseurl, prompt_policy(3))
        .list_api_keys()
        .send()
        .await;
    assert!(response.is_ok(), "{response:?}");
    assert_eq!(requests.load(Ordering::SeqCst), 2);
}

/// A non-idempotent POST must not repeat a 503 that may already have been
/// applied; the inspected response is rebuilt and still parses.
#[tokio::test]
async fn non_idempotent_post_returns_ambiguous_503_unretried() {
    let (baseurl, requests) = mock_server(vec![unreachable_timeout_503()]).await;
    let response = client(&baseurl, prompt_policy(3))
        .clock_advance()
        .pipeline_name("p")
        .body(ClockAdvanceRequest {
            delta_ms: Some(100),
        })
        .send()
        .await;
    match response {
        Err(feldera_rest_api::Error::ErrorResponse(e)) => {
            assert_eq!(e.error_code, "PipelineInteractionUnreachable");
        }
        other => panic!("expected ErrorResponse, got {other:?}"),
    }
    assert_eq!(requests.load(Ordering::SeqCst), 1);
}

/// A non-idempotent POST is retried when the 503 proves the request never
/// reached the pipeline.
#[tokio::test]
async fn non_idempotent_post_retries_connect_phase_503() {
    let (baseurl, requests) = mock_server(vec![
        unreachable_connect_503(),
        http_response(
            "200 OK",
            r#"{"now_ms": 1000, "now": "1970-01-01 00:00:01"}"#,
        ),
    ])
    .await;
    let response = client(&baseurl, prompt_policy(3))
        .clock_advance()
        .pipeline_name("p")
        .body(ClockAdvanceRequest {
            delta_ms: Some(100),
        })
        .send()
        .await
        .unwrap();
    assert_eq!(response.now_ms, 1000);
    assert_eq!(requests.load(Ordering::SeqCst), 2);
}
