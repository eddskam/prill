//! Model calls: against the in-process mock (success, retries, errors,
//! timeouts), and against fake Anthropic and OpenAI servers that record
//! what they were sent and answer what each test needs (thinking blocks,
//! refusals, cut-off answers).

use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::http::{HeaderMap, StatusCode};
use axum::response::IntoResponse;
use axum::routing::post;
use mock_llm::Behaviour;
use prill_proto::catalog::v1::Provider;
use prill_proto::events::v1::{FailureKind, TargetModel};
use serde_json::{Value, json};
use worker::limiter::{Hold, Limiter};
use worker::provider::{
    Call, Completion, Endpoints, MOCK_EXPECTED_HEADER, MOCK_VERDICT_HEADER, ProviderFailure, Providers,
    RetryPolicy,
};

async fn serve(router: axum::Router) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    url
}

async fn mock(b: Behaviour) -> String {
    serve(mock_llm::router(b)).await
}

type Seen = Arc<Mutex<Vec<(HeaderMap, Value)>>>;

/// A fake provider: answers every request on `path` with `status` and
/// `body`, and records the requests.
async fn fake(
    path: &'static str,
    status: u16,
    body: Value,
    headers: &[(&'static str, &'static str)],
) -> (String, Seen) {
    let seen: Seen = Arc::default();
    let headers: Vec<_> = headers.to_vec();
    let router = axum::Router::new().route(
        path,
        post({
            let seen = seen.clone();
            move |h: HeaderMap, axum::Json(req): axum::Json<Value>| {
                let seen = seen.clone();
                let (body, headers) = (body.clone(), headers.clone());
                async move {
                    seen.lock().unwrap().push((h, req));
                    let mut res = (StatusCode::from_u16(status).unwrap(), axum::Json(body)).into_response();
                    for (k, v) in headers {
                        res.headers_mut().insert(k, v.parse().unwrap());
                    }
                    res
                }
            }
        }),
    );
    (serve(router).await, seen)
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

fn providers(endpoints: &Endpoints, timeout: Duration, attempts: u32) -> Providers {
    Providers::new(endpoints, timeout, retry(attempts), Arc::new(Limiter::disabled())).unwrap()
}

fn model(provider: Provider, name: &str) -> TargetModel {
    TargetModel {
        provider_model_id: "02000000-0000-7000-8000-000000000000".into(),
        provider: provider as i32,
        model_name: name.into(),
        ..Default::default()
    }
}

async fn complete(
    p: &Providers,
    m: &TargetModel,
    max_tokens: u32,
    expected: Option<&str>,
) -> Result<Completion, ProviderFailure> {
    let call =
        Call { model: m, prompt: "What is 2 + 2?", max_tokens, mock_expected: expected, mock_verdict: None };
    p.complete(call, &Hold::new()).await
}

#[test]
fn worker_and_mock_agree_on_their_headers() {
    assert_eq!(MOCK_EXPECTED_HEADER, mock_llm::EXPECTED_HEADER);
    assert_eq!(MOCK_VERDICT_HEADER, mock_llm::VERDICT_HEADER);
}

// ---------- the mock ----------

#[tokio::test]
async fn completes_and_reports_usage() {
    let url = mock(Behaviour { accuracy: 1.0, ..instant() }).await;
    let p = providers(&Endpoints::mock_only(&url), Duration::from_secs(5), 3);
    let c = complete(&p, &model(Provider::Mock, "mock-a"), 64, Some("4")).await.unwrap();
    assert_eq!(c.text, "4");
    assert_eq!(c.calls, 1);
    assert!(c.input_tokens > 0 && c.output_tokens > 0);
}

#[tokio::test]
async fn retries_transient_errors_then_gives_up() {
    let url = mock(Behaviour { error_rate: 1.0, ..instant() }).await;
    let p = providers(&Endpoints::mock_only(&url), Duration::from_secs(5), 3);
    let f = complete(&p, &model(Provider::Mock, "mock-a"), 64, None).await.unwrap_err();
    assert_eq!(f.calls, 3, "429/500/529 are retried up to the limit");
    assert!(matches!(f.kind, FailureKind::RateLimited | FailureKind::ProviderError), "{:?}", f.kind);
}

#[tokio::test]
async fn client_errors_are_not_retried() {
    let url = mock(instant()).await;
    let p = providers(&Endpoints::mock_only(&url), Duration::from_secs(5), 3);
    // max_tokens = 0 is rejected with 400 invalid_request_error.
    let f = complete(&p, &model(Provider::Mock, "mock-a"), 0, None).await.unwrap_err();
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
    let p = providers(&Endpoints::mock_only(&url), Duration::from_millis(200), 2);
    let f = complete(&p, &model(Provider::Mock, "mock-a"), 64, None).await.unwrap_err();
    assert_eq!((f.kind, f.calls), (FailureKind::Timeout, 2));
}

#[tokio::test]
async fn unreachable_provider_is_a_provider_error() {
    let port = prill_testkit::free_port();
    let p = providers(&Endpoints::mock_only(format!("http://127.0.0.1:{port}")), Duration::from_secs(1), 2);
    let f = complete(&p, &model(Provider::Mock, "mock-a"), 64, None).await.unwrap_err();
    assert_eq!((f.kind, f.calls), (FailureKind::ProviderError, 2));
}

#[tokio::test]
async fn a_provider_without_a_key_fails_at_once() {
    let p = providers(&Endpoints::mock_only("http://127.0.0.1:9"), Duration::from_secs(1), 3);
    for (provider, var) in [
        (Provider::Anthropic, "ANTHROPIC_API_KEY"),
        (Provider::Openai, "OPENAI_API_KEY"),
        (Provider::Ollama, "OLLAMA_URL"),
    ] {
        let f = complete(&p, &model(provider, "m"), 64, None).await.unwrap_err();
        assert_eq!((f.kind, f.calls), (FailureKind::InvalidRequest, 0));
        assert!(f.message.contains(var), "{}", f.message);
    }
}

// ---------- Anthropic (Messages API) ----------

fn anthropic(url: &str) -> Endpoints {
    Endpoints {
        anthropic_url: url.into(),
        anthropic_key: Some("sk-ant-test".into()),
        ..Endpoints::mock_only("http://127.0.0.1:9")
    }
}

fn message(content: Value, stop_reason: &str) -> Value {
    json!({
        "id": "msg_1", "type": "message", "role": "assistant", "model": "claude-test",
        "content": content, "stop_reason": stop_reason,
        "usage": {"input_tokens": 12, "output_tokens": 34},
    })
}

#[tokio::test]
async fn anthropic_requests_carry_the_key_and_skip_thinking_in_answers() {
    let reply = message(
        json!([{"type": "thinking", "thinking": "", "signature": "x"}, {"type": "text", "text": "4"}]),
        "end_turn",
    );
    let (url, seen) = fake("/v1/messages", 200, reply, &[]).await;
    let p = providers(&anthropic(&url), Duration::from_secs(5), 1);
    // The expected answer is for the mock only: never sent to a real provider.
    let c = complete(&p, &model(Provider::Anthropic, "claude-test"), 256, Some("4")).await.unwrap();
    assert_eq!((c.text.as_str(), c.input_tokens, c.output_tokens), ("4", 12, 34));

    let (headers, body) = seen.lock().unwrap()[0].clone();
    assert_eq!(headers["x-api-key"], "sk-ant-test");
    assert_eq!(headers["anthropic-version"], "2023-06-01");
    assert!(headers.get(MOCK_EXPECTED_HEADER).is_none());
    assert_eq!(
        body,
        json!({
            "model": "claude-test", "max_tokens": 256,
            "messages": [{"role": "user", "content": "What is 2 + 2?"}],
        }),
        "no fallbacks, no sampling settings: the model as it ships"
    );
}

#[tokio::test]
async fn anthropic_refusals_and_empty_cutoffs_are_their_own_failures() {
    let (url, _) = fake("/v1/messages", 200, message(json!([]), "refusal"), &[]).await;
    let p = providers(&anthropic(&url), Duration::from_secs(5), 3);
    let f = complete(&p, &model(Provider::Anthropic, "claude-test"), 64, None).await.unwrap_err();
    assert_eq!((f.kind, f.calls), (FailureKind::Refused, 1), "not retried");

    let thinking_only = json!([{"type": "thinking", "thinking": "", "signature": "x"}]);
    let (url, _) = fake("/v1/messages", 200, message(thinking_only, "max_tokens"), &[]).await;
    let p = providers(&anthropic(&url), Duration::from_secs(5), 3);
    let f = complete(&p, &model(Provider::Anthropic, "claude-test"), 64, None).await.unwrap_err();
    assert_eq!((f.kind, f.calls), (FailureKind::NoAnswer, 1));

    // A cut-off answer with some text is still the answer.
    let (url, _) = fake(
        "/v1/messages",
        200,
        message(json!([{"type": "text", "text": "The answer is"}]), "max_tokens"),
        &[],
    )
    .await;
    let p = providers(&anthropic(&url), Duration::from_secs(5), 3);
    let c = complete(&p, &model(Provider::Anthropic, "claude-test"), 64, None).await.unwrap();
    assert_eq!(c.text, "The answer is");
}

#[tokio::test]
async fn anthropic_overloads_are_retried_with_the_error_message() {
    let err = json!({"type": "error", "error": {"type": "overloaded_error", "message": "Overloaded"}});
    let (url, seen) = fake("/v1/messages", 529, err, &[]).await;
    let p = providers(&anthropic(&url), Duration::from_secs(5), 2);
    let f = complete(&p, &model(Provider::Anthropic, "claude-test"), 64, None).await.unwrap_err();
    assert_eq!((f.kind, f.calls, f.message.as_str()), (FailureKind::ProviderError, 2, "529 Overloaded"));
    assert_eq!(seen.lock().unwrap().len(), 2);
}

// ---------- OpenAI and Ollama (Chat Completions) ----------

fn chat(content: Option<&str>, refusal: Option<&str>, finish: &str) -> Value {
    json!({
        "id": "chatcmpl-1", "object": "chat.completion",
        "choices": [{"index": 0, "message": {"role": "assistant", "content": content, "refusal": refusal}, "finish_reason": finish}],
        "usage": {"prompt_tokens": 9, "completion_tokens": 3, "total_tokens": 12},
    })
}

#[tokio::test]
async fn openai_requests_use_a_bearer_key_and_max_completion_tokens() {
    let (url, seen) = fake("/v1/chat/completions", 200, chat(Some("4"), None, "stop"), &[]).await;
    let endpoints = Endpoints {
        openai_url: url,
        openai_key: Some("sk-test".into()),
        ..Endpoints::mock_only("http://127.0.0.1:9")
    };
    let p = providers(&endpoints, Duration::from_secs(5), 1);
    let c = complete(&p, &model(Provider::Openai, "gpt-test"), 128, None).await.unwrap();
    assert_eq!((c.text.as_str(), c.input_tokens, c.output_tokens), ("4", 9, 3));
    let (headers, body) = seen.lock().unwrap()[0].clone();
    assert_eq!(headers["authorization"], "Bearer sk-test");
    assert_eq!(body["max_completion_tokens"], 128);
    assert_eq!(body["messages"][0]["content"], "What is 2 + 2?");
}

#[tokio::test]
async fn ollama_needs_no_key_and_reads_max_tokens() {
    let (url, seen) = fake("/v1/chat/completions", 200, chat(Some("4"), None, "stop"), &[]).await;
    let endpoints = Endpoints { ollama_url: Some(url), ..Endpoints::mock_only("http://127.0.0.1:9") };
    let p = providers(&endpoints, Duration::from_secs(5), 1);
    complete(&p, &model(Provider::Ollama, "llama-test"), 128, None).await.unwrap();
    let (headers, body) = seen.lock().unwrap()[0].clone();
    assert!(headers.get("authorization").is_none());
    assert_eq!(body["max_tokens"], 128);
}

#[tokio::test]
async fn chat_refusals_filters_and_cutoffs() {
    let ollama =
        |url: String| Endpoints { ollama_url: Some(url), ..Endpoints::mock_only("http://127.0.0.1:9") };
    for (reply, kind) in [
        (chat(None, Some("I can't help with that."), "stop"), FailureKind::Refused),
        (chat(Some(""), None, "content_filter"), FailureKind::Refused),
        (chat(Some(""), None, "length"), FailureKind::NoAnswer),
    ] {
        let (url, _) = fake("/v1/chat/completions", 200, reply, &[]).await;
        let p = providers(&ollama(url), Duration::from_secs(5), 3);
        let f = complete(&p, &model(Provider::Ollama, "m"), 64, None).await.unwrap_err();
        assert_eq!((f.kind, f.calls), (kind, 1));
    }
}

#[tokio::test]
async fn retry_after_ms_is_honoured() {
    let err = json!({"error": {"message": "Rate limit reached", "type": "requests"}});
    let (url, seen) = fake("/v1/chat/completions", 429, err, &[("retry-after-ms", "300")]).await;
    let endpoints = Endpoints { ollama_url: Some(url), ..Endpoints::mock_only("http://127.0.0.1:9") };
    let p = Providers::new(
        &endpoints,
        Duration::from_secs(5),
        RetryPolicy {
            max_attempts: 2,
            base_backoff: Duration::from_millis(1),
            max_backoff: Duration::from_secs(5),
        },
        Arc::new(Limiter::disabled()),
    )
    .unwrap();
    let started = std::time::Instant::now();
    let f = complete(&p, &model(Provider::Ollama, "m"), 64, None).await.unwrap_err();
    assert_eq!((f.kind, f.calls), (FailureKind::RateLimited, 2));
    assert!(started.elapsed() >= Duration::from_millis(300), "waited the server's 300 ms, not 1 ms");
    assert_eq!(f.message, "429 Rate limit reached");
    assert_eq!(seen.lock().unwrap().len(), 2);
}
