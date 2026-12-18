//! Model calls over the Messages API wire format.
//!
//! The mock speaks the same format as Anthropic's API, so the request,
//! retry and error-classification code here is the code real providers will
//! use; Day 10 adds their base URLs, keys and rate limits.

use std::time::{Duration, Instant};

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use crucible_proto::catalog::v1::Provider;
use crucible_proto::events::v1::FailureKind;
use reqwest::StatusCode;
use serde::Deserialize;
use serde_json::json;

/// Header the mock reads the expected answer from. Must match
/// `mock_llm::EXPECTED_HEADER` (checked by a test).
pub const MOCK_EXPECTED_HEADER: &str = "x-mock-expected-b64";
const API_VERSION: &str = "2023-06-01";

#[derive(Debug, Clone)]
pub struct Completion {
    pub text: String,
    pub input_tokens: u32,
    pub output_tokens: u32,
    pub calls: u32,
    pub latency: Duration,
}

#[derive(Debug, Clone)]
pub struct ProviderFailure {
    pub kind: FailureKind,
    pub message: String,
    pub calls: u32,
}

#[derive(Debug, Clone)]
pub struct RetryPolicy {
    pub max_attempts: u32,
    pub base_backoff: Duration,
    /// Cap on how long a `retry-after` header can make us wait.
    pub max_backoff: Duration,
}

impl Default for RetryPolicy {
    fn default() -> Self {
        RetryPolicy {
            max_attempts: 3,
            base_backoff: Duration::from_millis(200),
            max_backoff: Duration::from_secs(5),
        }
    }
}

/// A client for one Messages-API-compatible endpoint.
#[derive(Debug, Clone)]
pub struct MessagesClient {
    http: reqwest::Client,
    base_url: String,
    api_key: Option<String>,
    retry: RetryPolicy,
    /// Only the mock gets the expected answer.
    send_expected: bool,
}

impl MessagesClient {
    pub fn mock(base_url: &str, timeout: Duration, retry: RetryPolicy) -> reqwest::Result<Self> {
        Ok(MessagesClient {
            http: reqwest::Client::builder().timeout(timeout).build()?,
            base_url: base_url.trim_end_matches('/').to_owned(),
            api_key: None,
            retry,
            send_expected: true,
        })
    }

    pub async fn complete(
        &self,
        model: &str,
        prompt: &str,
        max_tokens: u32,
        expected: Option<&str>,
    ) -> Result<Completion, ProviderFailure> {
        let body = json!({
            "model": model,
            "max_tokens": max_tokens,
            "messages": [{"role": "user", "content": prompt}],
        });
        let started = Instant::now();
        let mut attempt = 0;
        loop {
            attempt += 1;
            let mut req = self
                .http
                .post(format!("{}/v1/messages", self.base_url))
                .header("anthropic-version", API_VERSION)
                .json(&body);
            if let Some(key) = &self.api_key {
                req = req.header("x-api-key", key);
            }
            if self.send_expected
                && let Some(e) = expected
            {
                req = req.header(MOCK_EXPECTED_HEADER, STANDARD.encode(e));
            }

            let failure = match req.send().await {
                Ok(resp) if resp.status().is_success() => {
                    return match resp.json::<MessagesResponse>().await {
                        Ok(r) => Ok(Completion {
                            text: r.text(),
                            input_tokens: r.usage.input_tokens,
                            output_tokens: r.usage.output_tokens,
                            calls: attempt,
                            latency: started.elapsed(),
                        }),
                        Err(e) => Err(ProviderFailure {
                            kind: FailureKind::ProviderError,
                            message: format!("unreadable response: {e}"),
                            calls: attempt,
                        }),
                    };
                }
                Ok(resp) => classify_status(resp).await,
                Err(e) if e.is_timeout() => {
                    Attempt::retry(FailureKind::Timeout, "provider timed out".into(), None)
                }
                Err(e) => Attempt::retry(FailureKind::ProviderError, format!("request failed: {e}"), None),
            };

            if !failure.retryable || attempt >= self.retry.max_attempts {
                return Err(ProviderFailure { kind: failure.kind, message: failure.message, calls: attempt });
            }
            tokio::time::sleep(self.backoff(attempt, failure.retry_after)).await;
        }
    }

    /// Exponential backoff with jitter, or the server's `retry-after`.
    fn backoff(&self, attempt: u32, retry_after: Option<Duration>) -> Duration {
        let exp = self.retry.base_backoff.saturating_mul(1 << (attempt - 1).min(10));
        let jitter = exp.mul_f64(fastrand::f64() * 0.5);
        retry_after.unwrap_or(exp + jitter).min(self.retry.max_backoff)
    }
}

struct Attempt {
    kind: FailureKind,
    message: String,
    retryable: bool,
    retry_after: Option<Duration>,
}

impl Attempt {
    fn retry(kind: FailureKind, message: String, retry_after: Option<Duration>) -> Self {
        Attempt { kind, message, retryable: true, retry_after }
    }
}

async fn classify_status(resp: reqwest::Response) -> Attempt {
    let status = resp.status();
    let retry_after = resp
        .headers()
        .get("retry-after")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.trim().parse::<u64>().ok())
        .map(Duration::from_secs);
    let detail = resp
        .json::<ErrorResponse>()
        .await
        .map(|e| e.error.message)
        .unwrap_or_else(|_| status.canonical_reason().unwrap_or("error").to_owned());
    let message = format!("{} {}", status.as_u16(), detail);
    match status {
        StatusCode::TOO_MANY_REQUESTS => Attempt::retry(FailureKind::RateLimited, message, retry_after),
        StatusCode::REQUEST_TIMEOUT => Attempt::retry(FailureKind::Timeout, message, retry_after),
        // 529 is the API's "overloaded".
        s if s.is_server_error() || s.as_u16() == 529 => {
            Attempt::retry(FailureKind::ProviderError, message, retry_after)
        }
        _ => Attempt { kind: FailureKind::InvalidRequest, message, retryable: false, retry_after: None },
    }
}

#[derive(Debug, Deserialize)]
struct MessagesResponse {
    content: Vec<ContentBlock>,
    usage: ApiUsage,
}

impl MessagesResponse {
    fn text(&self) -> String {
        self.content.iter().filter(|b| b.kind == "text").filter_map(|b| b.text.as_deref()).collect()
    }
}

#[derive(Debug, Deserialize)]
struct ContentBlock {
    #[serde(rename = "type")]
    kind: String,
    #[serde(default)]
    text: Option<String>,
}

#[derive(Debug, Deserialize)]
struct ApiUsage {
    input_tokens: u32,
    output_tokens: u32,
}

#[derive(Debug, Deserialize)]
struct ErrorResponse {
    error: ApiError,
}

#[derive(Debug, Deserialize)]
struct ApiError {
    message: String,
}

/// Routes a task to the client for its provider.
#[derive(Debug, Clone)]
pub struct Providers {
    pub mock: MessagesClient,
}

impl Providers {
    pub async fn complete(
        &self,
        provider: Provider,
        model: &str,
        prompt: &str,
        max_tokens: u32,
        expected: Option<&str>,
    ) -> Result<Completion, ProviderFailure> {
        match provider {
            Provider::Mock => self.mock.complete(model, prompt, max_tokens, expected).await,
            other => Err(ProviderFailure {
                kind: FailureKind::InvalidRequest,
                message: format!("no adapter for provider {} yet", other.as_str_name()),
                calls: 0,
            }),
        }
    }
}
