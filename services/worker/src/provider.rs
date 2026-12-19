//! Model calls: one retry loop, two wire formats.
//!
//! - **Messages** (`POST /v1/messages`): Anthropic, and the mock, which
//!   speaks the same format so the mock exercises this exact code.
//! - **Chat Completions** (`POST /v1/chat/completions`): OpenAI, and Ollama
//!   through its OpenAI-compatible endpoint.
//!
//! Every HTTP attempt first takes a request and its tokens from the shared
//! rate limiter. Only text counts as the answer: thinking blocks are
//! skipped. A refusal and an answer cut off before any text are failures of
//! their own kinds, not retried: retrying wouldn't change the model's mind.
//!
//! No fallback to another model, ever: an eval measures the model it names.

use std::sync::Arc;
use std::time::{Duration, Instant};

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use prill_proto::catalog::v1::Provider;
use prill_proto::events::v1::{FailureKind, TargetModel};
use reqwest::StatusCode;
use serde::Deserialize;
use serde_json::json;

use crate::limiter::{Hold, Limiter, estimate_tokens};

/// Header the mock reads the expected answer from. Must match
/// `mock_llm::EXPECTED_HEADER` (checked by a test).
pub const MOCK_EXPECTED_HEADER: &str = "x-mock-expected-b64";
/// Header the mock answers verbatim, as an LLM judge's verdict. Must match
/// `mock_llm::VERDICT_HEADER`.
pub const MOCK_VERDICT_HEADER: &str = "x-mock-verdict-b64";
const ANTHROPIC_VERSION: &str = "2023-06-01";
/// The longest a 429 can pause a model for every worker.
const MAX_PAUSE: Duration = Duration::from_secs(60);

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
    /// Cap on how long a `retry-after` header can make one call wait.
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

/// Where each provider is, and its key. Keys live only in the Worker's
/// environment: never in a database or a Kafka message.
#[derive(Clone)]
pub struct Endpoints {
    pub mock_url: String,
    pub anthropic_url: String,
    pub anthropic_key: Option<String>,
    pub openai_url: String,
    pub openai_key: Option<String>,
    /// `None`: no Ollama on this worker.
    pub ollama_url: Option<String>,
}

impl std::fmt::Debug for Endpoints {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Endpoints")
            .field("mock_url", &self.mock_url)
            .field("anthropic", &self.anthropic_key.is_some())
            .field("openai", &self.openai_key.is_some())
            .field("ollama_url", &self.ollama_url)
            .finish_non_exhaustive()
    }
}

impl Endpoints {
    pub fn mock_only(mock_url: impl Into<String>) -> Self {
        Endpoints {
            mock_url: mock_url.into(),
            anthropic_url: "https://api.anthropic.com".into(),
            anthropic_key: None,
            openai_url: "https://api.openai.com".into(),
            openai_key: None,
            ollama_url: None,
        }
    }
}

/// One model call.
#[derive(Debug, Clone, Copy)]
pub struct Call<'a> {
    pub model: &'a TargetModel,
    pub prompt: &'a str,
    pub max_tokens: u32,
    /// The mock answers this correctly for roughly its `accuracy` of prompts.
    pub mock_expected: Option<&'a str>,
    /// The mock answers exactly this (a judge's verdict).
    pub mock_verdict: Option<&'a str>,
}

/// Routes calls to the client for their provider.
#[derive(Clone)]
pub struct Providers {
    http: reqwest::Client,
    retry: RetryPolicy,
    limiter: Arc<Limiter>,
    mock: Endpoint,
    anthropic: Option<Endpoint>,
    openai: Option<Endpoint>,
    ollama: Option<Endpoint>,
}

impl std::fmt::Debug for Providers {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // Not the endpoints: they hold API keys.
        f.debug_struct("Providers")
            .field("anthropic", &self.anthropic.is_some())
            .field("openai", &self.openai.is_some())
            .field("ollama", &self.ollama.is_some())
            .finish_non_exhaustive()
    }
}

impl Providers {
    pub fn new(
        endpoints: &Endpoints,
        timeout: Duration,
        retry: RetryPolicy,
        limiter: Arc<Limiter>,
    ) -> reqwest::Result<Self> {
        let base = |url: &str| url.trim_end_matches('/').to_owned();
        Ok(Providers {
            http: reqwest::Client::builder().timeout(timeout).build()?,
            retry,
            limiter,
            mock: Endpoint {
                wire: Wire::Messages,
                url: base(&endpoints.mock_url),
                auth: Auth::None,
                mock: true,
            },
            anthropic: endpoints.anthropic_key.as_ref().map(|key| Endpoint {
                wire: Wire::Messages,
                url: base(&endpoints.anthropic_url),
                auth: Auth::XApiKey(key.clone()),
                mock: false,
            }),
            openai: endpoints.openai_key.as_ref().map(|key| Endpoint {
                wire: Wire::Chat { max_tokens_field: "max_completion_tokens" },
                url: base(&endpoints.openai_url),
                auth: Auth::Bearer(key.clone()),
                mock: false,
            }),
            ollama: endpoints.ollama_url.as_ref().map(|url| Endpoint {
                wire: Wire::Chat { max_tokens_field: "max_tokens" },
                url: base(url),
                auth: Auth::None,
                mock: false,
            }),
        })
    }

    /// Calls the model, retrying what's worth retrying.
    pub async fn complete(&self, call: Call<'_>, hold: &Hold) -> Result<Completion, ProviderFailure> {
        let provider = Provider::try_from(call.model.provider).unwrap_or(Provider::Unspecified);
        let endpoint = match provider {
            Provider::Mock => Some(&self.mock),
            Provider::Anthropic => self.anthropic.as_ref(),
            Provider::Openai => self.openai.as_ref(),
            Provider::Ollama => self.ollama.as_ref(),
            Provider::Unspecified => None,
        };
        let Some(endpoint) = endpoint else {
            let missing = match provider {
                Provider::Anthropic => "ANTHROPIC_API_KEY isn't set on this worker",
                Provider::Openai => "OPENAI_API_KEY isn't set on this worker",
                Provider::Ollama => "OLLAMA_URL isn't set on this worker",
                _ => "unknown provider",
            };
            return Err(ProviderFailure {
                kind: FailureKind::InvalidRequest,
                message: missing.into(),
                calls: 0,
            });
        };

        let reserve = estimate_tokens(call.prompt) + u64::from(call.max_tokens);
        let started = Instant::now();
        let mut attempt = 0;
        loop {
            attempt += 1;
            let permit = self.limiter.acquire(call.model, reserve, hold).await;
            let failure = match endpoint.send(&self.http, &call).await {
                Ok(reply) => {
                    let used = u64::from(reply.input_tokens) + u64::from(reply.output_tokens);
                    self.limiter.settle(permit, used).await;
                    return reply.into_completion(attempt, started.elapsed());
                }
                Err(failure) => failure,
            };
            // A failed call used little or none of what it reserved.
            self.limiter.settle(permit, 0).await;
            if failure.kind == FailureKind::RateLimited && !endpoint.mock {
                // Everyone backs off, not just this worker. (The mock's 429s
                // are random fault injection, not a quota.)
                let wait = failure.retry_after.unwrap_or_else(|| self.backoff(attempt, None));
                self.limiter.pause(&call.model.provider_model_id, wait.min(MAX_PAUSE)).await;
            }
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

#[derive(Debug, Clone)]
enum Wire {
    Messages,
    /// OpenAI renamed `max_tokens` to `max_completion_tokens`; Ollama's
    /// compatible endpoint reads the old name.
    Chat {
        max_tokens_field: &'static str,
    },
}

#[derive(Clone)]
enum Auth {
    None,
    XApiKey(String),
    Bearer(String),
}

#[derive(Clone)]
struct Endpoint {
    wire: Wire,
    /// Without the `/v1/...` path.
    url: String,
    auth: Auth,
    mock: bool,
}

#[derive(Debug)]
enum Stop {
    Complete,
    Refused,
    MaxTokens,
}

#[derive(Debug)]
struct Reply {
    text: String,
    input_tokens: u32,
    output_tokens: u32,
    stop: Stop,
}

impl Reply {
    fn into_completion(self, calls: u32, latency: Duration) -> Result<Completion, ProviderFailure> {
        let fail = |kind, message: &str| Err(ProviderFailure { kind, message: message.into(), calls });
        match self.stop {
            Stop::Refused => fail(FailureKind::Refused, "the model declined to answer"),
            Stop::MaxTokens if self.text.trim().is_empty() => fail(
                FailureKind::NoAnswer,
                "the model used all of max_output_tokens before writing an answer",
            ),
            // A cut-off answer is still the model's answer: it gets scored.
            _ => Ok(Completion {
                text: self.text,
                input_tokens: self.input_tokens,
                output_tokens: self.output_tokens,
                calls,
                latency,
            }),
        }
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

impl Endpoint {
    async fn send(&self, http: &reqwest::Client, call: &Call<'_>) -> Result<Reply, Attempt> {
        let messages = json!([{"role": "user", "content": call.prompt}]);
        let mut req = match &self.wire {
            Wire::Messages => http
                .post(format!("{}/v1/messages", self.url))
                .header("anthropic-version", ANTHROPIC_VERSION)
                .json(&json!({
                    "model": call.model.model_name,
                    "max_tokens": call.max_tokens,
                    "messages": messages,
                })),
            Wire::Chat { max_tokens_field } => {
                let mut body = json!({"model": call.model.model_name, "messages": messages});
                body[*max_tokens_field] = json!(call.max_tokens);
                http.post(format!("{}/v1/chat/completions", self.url)).json(&body)
            }
        };
        req = match &self.auth {
            Auth::None => req,
            Auth::XApiKey(key) => req.header("x-api-key", key),
            Auth::Bearer(key) => req.bearer_auth(key),
        };
        if self.mock {
            if let Some(e) = call.mock_expected {
                req = req.header(MOCK_EXPECTED_HEADER, STANDARD.encode(e));
            }
            if let Some(v) = call.mock_verdict {
                req = req.header(MOCK_VERDICT_HEADER, STANDARD.encode(v));
            }
        }

        let resp = match req.send().await {
            Ok(resp) => resp,
            Err(e) if e.is_timeout() => {
                return Err(Attempt::retry(FailureKind::Timeout, "provider timed out".into(), None));
            }
            Err(e) => {
                return Err(Attempt::retry(FailureKind::ProviderError, format!("request failed: {e}"), None));
            }
        };
        if !resp.status().is_success() {
            return Err(classify_status(resp).await);
        }
        let unreadable = |e: reqwest::Error| Attempt {
            kind: FailureKind::ProviderError,
            message: format!("unreadable response: {e}"),
            retryable: false,
            retry_after: None,
        };
        match self.wire {
            Wire::Messages => resp.json::<MessagesResponse>().await.map(Reply::from).map_err(unreadable),
            Wire::Chat { .. } => resp.json::<ChatResponse>().await.map(Reply::from).map_err(unreadable),
        }
    }
}

async fn classify_status(resp: reqwest::Response) -> Attempt {
    let status = resp.status();
    let header = |name: &str| {
        resp.headers().get(name).and_then(|v| v.to_str().ok()).and_then(|v| v.trim().parse::<f64>().ok())
    };
    let retry_after = header("retry-after-ms")
        .map(|ms| Duration::from_secs_f64(ms.max(0.0) / 1000.0))
        .or_else(|| header("retry-after").map(|s| Duration::from_secs_f64(s.max(0.0))));
    let detail = resp
        .json::<ErrorResponse>()
        .await
        .map(|e| e.error.message)
        .unwrap_or_else(|_| status.canonical_reason().unwrap_or("error").to_owned());
    let message = format!("{} {}", status.as_u16(), detail);
    match status {
        StatusCode::TOO_MANY_REQUESTS => Attempt::retry(FailureKind::RateLimited, message, retry_after),
        StatusCode::REQUEST_TIMEOUT => Attempt::retry(FailureKind::Timeout, message, retry_after),
        // 529 is Anthropic's "overloaded".
        s if s.is_server_error() || s.as_u16() == 529 => {
            Attempt::retry(FailureKind::ProviderError, message, retry_after)
        }
        _ => Attempt { kind: FailureKind::InvalidRequest, message, retryable: false, retry_after: None },
    }
}

// ---------- Messages API ----------

#[derive(Debug, Deserialize)]
struct MessagesResponse {
    content: Vec<ContentBlock>,
    usage: MessagesUsage,
    #[serde(default)]
    stop_reason: Option<String>,
}

#[derive(Debug, Deserialize)]
struct ContentBlock {
    #[serde(rename = "type")]
    kind: String,
    #[serde(default)]
    text: Option<String>,
}

#[derive(Debug, Deserialize)]
struct MessagesUsage {
    input_tokens: u32,
    output_tokens: u32,
}

impl From<MessagesResponse> for Reply {
    fn from(r: MessagesResponse) -> Self {
        Reply {
            // Thinking blocks (and any other kind) aren't the answer.
            text: r.content.iter().filter(|b| b.kind == "text").filter_map(|b| b.text.as_deref()).collect(),
            input_tokens: r.usage.input_tokens,
            output_tokens: r.usage.output_tokens,
            stop: match r.stop_reason.as_deref() {
                Some("refusal") => Stop::Refused,
                Some("max_tokens") => Stop::MaxTokens,
                _ => Stop::Complete,
            },
        }
    }
}

// ---------- Chat Completions API ----------

#[derive(Debug, Deserialize)]
struct ChatResponse {
    choices: Vec<ChatChoice>,
    #[serde(default)]
    usage: Option<ChatUsage>,
}

#[derive(Debug, Deserialize)]
struct ChatChoice {
    message: ChatMessage,
    #[serde(default)]
    finish_reason: Option<String>,
}

#[derive(Debug, Deserialize)]
struct ChatMessage {
    #[serde(default)]
    content: Option<String>,
    #[serde(default)]
    refusal: Option<String>,
}

#[derive(Debug, Default, Deserialize)]
struct ChatUsage {
    #[serde(default)]
    prompt_tokens: u32,
    #[serde(default)]
    completion_tokens: u32,
}

impl From<ChatResponse> for Reply {
    fn from(r: ChatResponse) -> Self {
        let usage = r.usage.unwrap_or_default();
        let (text, refusal, finish) = match r.choices.into_iter().next() {
            Some(c) => (c.message.content.unwrap_or_default(), c.message.refusal, c.finish_reason),
            None => (String::new(), None, None),
        };
        Reply {
            text,
            input_tokens: usage.prompt_tokens,
            output_tokens: usage.completion_tokens,
            stop: match (refusal, finish.as_deref()) {
                (Some(_), _) | (_, Some("content_filter")) => Stop::Refused,
                (_, Some("length")) => Stop::MaxTokens,
                _ => Stop::Complete,
            },
        }
    }
}

#[derive(Debug, Deserialize)]
struct ErrorResponse {
    error: ApiError,
}

#[derive(Debug, Deserialize)]
struct ApiError {
    message: String,
}
