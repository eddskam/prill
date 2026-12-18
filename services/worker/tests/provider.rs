//! The Messages API client against the in-process mock: success, retries,
//! non-retryable errors and timeouts.

use std::time::Duration;

use crucible_proto::events::v1::FailureKind;
use mock_llm::Behaviour;
use worker::provider::{MOCK_EXPECTED_HEADER, MessagesClient, RetryPolicy};

async fn mock(b: Behaviour) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, mock_llm::router(b)).await.unwrap() });
    url
}

fn instant() -> Behaviour {
    Behaviour { min_latency: Duration::ZERO, max_latency: Duration::ZERO, ..Behaviour::default() }
}

fn retry(max_attempts: u32) -> RetryPolicy {
    RetryPolicy {
        max_attempts,
        base_backoff: Duration::from_millis(10),
        max_backoff: Duration::from_millis(50),
    }
}

#[test]
fn worker_and_mock_agree_on_the_expected_answer_header() {
    assert_eq!(MOCK_EXPECTED_HEADER, mock_llm::EXPECTED_HEADER);
}

#[tokio::test]
async fn completes_and_reports_usage() {
    let url = mock(Behaviour { accuracy: 1.0, ..instant() }).await;
    let client = MessagesClient::mock(&url, Duration::from_secs(5), retry(3)).unwrap();
    let c = client.complete("mock-a", "What is 2 + 2?", 64, Some("4")).await.unwrap();
    assert_eq!(c.text, "4");
    assert_eq!(c.calls, 1);
    assert!(c.input_tokens > 0 && c.output_tokens > 0);
}

#[tokio::test]
async fn retries_transient_errors_then_gives_up() {
    let url = mock(Behaviour { error_rate: 1.0, ..instant() }).await;
    let client = MessagesClient::mock(&url, Duration::from_secs(5), retry(3)).unwrap();
    let f = client.complete("mock-a", "hi", 64, None).await.unwrap_err();
    assert_eq!(f.calls, 3, "429/500/529 are retried up to the limit");
    assert!(matches!(f.kind, FailureKind::RateLimited | FailureKind::ProviderError), "{:?}", f.kind);
}

#[tokio::test]
async fn client_errors_are_not_retried() {
    let url = mock(instant()).await;
    let client = MessagesClient::mock(&url, Duration::from_secs(5), retry(3)).unwrap();
    // max_tokens = 0 is rejected with 400 invalid_request_error.
    let f = client.complete("mock-a", "hi", 0, None).await.unwrap_err();
    assert_eq!((f.kind, f.calls), (FailureKind::InvalidRequest, 1));
    assert!(f.message.starts_with("400"), "{}", f.message);
}

#[tokio::test]
async fn slow_responses_time_out() {
    let url = mock(Behaviour {
        min_latency: Duration::from_secs(2),
        max_latency: Duration::from_secs(2),
        ..Behaviour::default()
    })
    .await;
    let client = MessagesClient::mock(&url, Duration::from_millis(200), retry(2)).unwrap();
    let f = client.complete("mock-a", "hi", 64, None).await.unwrap_err();
    assert_eq!((f.kind, f.calls), (FailureKind::Timeout, 2));
}

#[tokio::test]
async fn unreachable_provider_is_a_provider_error() {
    let port = crucible_testkit::free_port();
    let client =
        MessagesClient::mock(&format!("http://127.0.0.1:{port}"), Duration::from_secs(1), retry(2)).unwrap();
    let f = client.complete("mock-a", "hi", 64, None).await.unwrap_err();
    assert_eq!((f.kind, f.calls), (FailureKind::ProviderError, 2));
}
