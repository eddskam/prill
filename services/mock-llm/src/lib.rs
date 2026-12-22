//! A stand-in LLM provider that speaks the shape of Anthropic's Messages API
//! (`POST /v1/messages`), so Workers exercise their real HTTP client, retry
//! and error handling without API keys or cost.
//!
//! Behaviour is predictable: the answer and the latency are a pure function
//! of (model, prompt), so the same run gives the same scores every time.
//! Errors, when enabled, are random per request, so retries can succeed.
//!
//! The Mock adapter in the Worker sends the sample's expected answer in the
//! `x-mock-expected-b64` header; the mock answers it correctly for roughly
//! `accuracy` of prompts and wrongly otherwise. Real adapters never send it.
//!
//! As an LLM judge, the mock answers the `x-mock-verdict-b64` header
//! verbatim: the Worker puts the verdict a careful judge would give there.
//!
//! A prompt containing `hang_marker` (when set) is never answered: the
//! request just waits, as a stuck provider would. Tests and the chaos script
//! use it to exercise workers' leases.

use std::collections::HashMap;
use std::time::Duration;

use axum::extract::State;
use axum::http::{HeaderMap, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use serde::Deserialize;
use serde_json::{Value, json};

pub const EXPECTED_HEADER: &str = "x-mock-expected-b64";
pub const VERDICT_HEADER: &str = "x-mock-verdict-b64";

#[derive(Debug, Clone)]
pub struct Behaviour {
    /// Fraction of prompts answered correctly when the expected answer is known.
    pub accuracy: f64,
    /// Accuracy of particular models, by name, in place of `accuracy`.
    pub model_accuracy: HashMap<String, f64>,
    pub min_latency: Duration,
    pub max_latency: Duration,
    /// Fraction of requests that fail with 429, 500 or 529 (random per request).
    pub error_rate: f64,
    /// Prompts containing this are never answered.
    pub hang_marker: Option<String>,
}

/// The default `hang_marker` of the binary (`MOCK_HANG_MARKER`).
pub const DEFAULT_HANG_MARKER: &str = "[mock:hang]";
/// How long a hung request waits: longer than any client will.
const HANG: Duration = Duration::from_secs(24 * 60 * 60);

impl Default for Behaviour {
    fn default() -> Self {
        Behaviour {
            accuracy: 0.8,
            model_accuracy: HashMap::new(),
            min_latency: Duration::from_millis(50),
            max_latency: Duration::from_millis(400),
            error_rate: 0.0,
            hang_marker: None,
        }
    }
}

pub fn router(behaviour: Behaviour) -> Router {
    Router::new()
        .route("/v1/messages", post(messages))
        .route("/healthz", get(|| async { "ok" }))
        .with_state(behaviour)
}

#[derive(Debug, Deserialize)]
struct MessagesRequest {
    model: String,
    max_tokens: u32,
    messages: Vec<InputMessage>,
}

#[derive(Debug, Deserialize)]
struct InputMessage {
    role: String,
    content: Content,
}

#[derive(Debug, Deserialize)]
#[serde(untagged)]
enum Content {
    Text(String),
    Blocks(Vec<Block>),
}

#[derive(Debug, Deserialize)]
struct Block {
    #[serde(default)]
    text: Option<String>,
}

async fn messages(State(b): State<Behaviour>, headers: HeaderMap, body: axum::body::Bytes) -> Response {
    let req: MessagesRequest = match serde_json::from_slice(&body) {
        Ok(r) => r,
        Err(e) => {
            return error(StatusCode::BAD_REQUEST, "invalid_request_error", &format!("invalid body: {e}"));
        }
    };
    if req.model.trim().is_empty() || req.max_tokens == 0 {
        return error(
            StatusCode::BAD_REQUEST,
            "invalid_request_error",
            "model and max_tokens >= 1 are required",
        );
    }
    let Some(last) = req.messages.last().filter(|m| m.role == "user") else {
        return error(
            StatusCode::BAD_REQUEST,
            "invalid_request_error",
            "the last message must be from the user",
        );
    };
    let prompt = match &last.content {
        Content::Text(t) => t.clone(),
        Content::Blocks(blocks) => {
            blocks.iter().filter_map(|b| b.text.as_deref()).collect::<Vec<_>>().join("\n")
        }
    };

    if b.hang_marker.as_deref().is_some_and(|m| !m.is_empty() && prompt.contains(m)) {
        tracing::debug!("hanging on purpose");
        tokio::time::sleep(HANG).await;
    }

    if b.error_rate > 0.0 && fastrand::f64() < b.error_rate {
        return match fastrand::u8(0..3) {
            0 => {
                let mut r = error(StatusCode::TOO_MANY_REQUESTS, "rate_limit_error", "mock rate limit");
                r.headers_mut().insert("retry-after", HeaderValue::from_static("1"));
                r
            }
            1 => error(StatusCode::INTERNAL_SERVER_ERROR, "api_error", "mock internal error"),
            _ => error(StatusCode::from_u16(529).expect("valid"), "overloaded_error", "mock overloaded"),
        };
    }

    let seed = fnv1a(&[req.model.as_bytes(), b"\0", prompt.as_bytes()]);
    tokio::time::sleep(latency(&b, seed)).await;

    let header = |name: &str| {
        headers
            .get(name)
            .and_then(|v| STANDARD.decode(v.as_bytes()).ok())
            .and_then(|bytes| String::from_utf8(bytes).ok())
    };
    let mut answer = match header(VERDICT_HEADER) {
        Some(verdict) => verdict,
        None => {
            let accuracy = b.model_accuracy.get(&req.model).copied().unwrap_or(b.accuracy);
            answer(accuracy, seed, &prompt, header(EXPECTED_HEADER).as_deref())
        }
    };
    // Roughly 4 characters per token, like real tokenizers on English text.
    let max_chars = (req.max_tokens as usize).saturating_mul(4);
    let stop_reason = if answer.chars().count() > max_chars {
        answer = answer.chars().take(max_chars).collect();
        "max_tokens"
    } else {
        "end_turn"
    };

    Json(json!({
        "id": format!("msg_mock_{seed:016x}"),
        "type": "message",
        "role": "assistant",
        "model": req.model,
        "content": [{"type": "text", "text": answer}],
        "stop_reason": stop_reason,
        "stop_sequence": Value::Null,
        "usage": {"input_tokens": tokens(&prompt), "output_tokens": tokens(&answer)},
    }))
    .into_response()
}

fn answer(accuracy: f64, seed: u64, prompt: &str, expected: Option<&str>) -> String {
    let Some(expected) = expected else {
        let head: String = prompt.chars().take(60).collect();
        return format!("Mock answer to: {head}");
    };
    // An independent slice of the seed, mapped to [0, 1).
    let roll = (seed >> 11) as f64 / (1u64 << 53) as f64;
    if roll < accuracy {
        return expected.to_owned();
    }
    match expected.trim().parse::<i64>() {
        // Wrong numbers look like real arithmetic slips.
        Ok(n) => (n + 1 + (seed % 5) as i64).to_string(),
        Err(_) => "I'm not sure.".to_owned(),
    }
}

fn latency(b: &Behaviour, seed: u64) -> Duration {
    let min = b.min_latency.as_millis() as u64;
    let max = (b.max_latency.as_millis() as u64).max(min);
    Duration::from_millis(min + seed % (max - min + 1))
}

fn tokens(s: &str) -> u64 {
    (s.chars().count() as u64).div_ceil(4).max(1)
}

/// FNV-1a: tiny, and stable across Rust releases (unlike `DefaultHasher`).
fn fnv1a(parts: &[&[u8]]) -> u64 {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for part in parts {
        for byte in *part {
            h ^= u64::from(*byte);
            h = h.wrapping_mul(0x0100_0000_01b3);
        }
    }
    h
}

fn error(status: StatusCode, kind: &str, message: &str) -> Response {
    (status, Json(json!({"type": "error", "error": {"type": kind, "message": message}}))).into_response()
}

#[cfg(test)]
mod tests {
    use axum::body::Body;
    use axum::http::Request;
    use http_body_util::BodyExt;
    use tower::ServiceExt;

    use super::*;

    fn fast() -> Behaviour {
        Behaviour { min_latency: Duration::ZERO, max_latency: Duration::ZERO, ..Behaviour::default() }
    }

    async fn call(b: Behaviour, body: Value, expected: Option<&str>) -> (StatusCode, Value) {
        let mut req = Request::post("/v1/messages").header("content-type", "application/json");
        if let Some(e) = expected {
            req = req.header(EXPECTED_HEADER, STANDARD.encode(e));
        }
        let res = router(b).oneshot(req.body(Body::from(body.to_string())).unwrap()).await.unwrap();
        let status = res.status();
        let bytes = res.into_body().collect().await.unwrap().to_bytes();
        (status, serde_json::from_slice(&bytes).unwrap())
    }

    fn body(model: &str, prompt: &str) -> Value {
        json!({"model": model, "max_tokens": 64, "messages": [{"role": "user", "content": prompt}]})
    }

    #[tokio::test]
    async fn answers_in_the_messages_api_shape_and_deterministically() {
        let (status, a) = call(fast(), body("mock-echo", "What is 2 + 2?"), Some("4")).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(a["type"], "message");
        assert_eq!(a["content"][0]["type"], "text");
        assert!(a["usage"]["input_tokens"].as_u64().unwrap() >= 1);
        let (_, b) = call(fast(), body("mock-echo", "What is 2 + 2?"), Some("4")).await;
        assert_eq!(a, b, "same model and prompt must give the same answer");
    }

    #[tokio::test]
    async fn accuracy_is_close_to_the_configured_fraction() {
        let b = Behaviour { accuracy: 0.8, ..fast() };
        let mut correct = 0;
        for i in 0..400 {
            let want = (i + 1).to_string();
            let (_, r) = call(b.clone(), body("mock-echo", &format!("What is {i} + 1?")), Some(&want)).await;
            if r["content"][0]["text"] == want.as_str() {
                correct += 1;
            }
        }
        assert!((280..=360).contains(&correct), "{correct}/400 correct");
    }

    #[tokio::test]
    async fn a_model_can_have_its_own_accuracy() {
        let b = Behaviour {
            accuracy: 1.0,
            model_accuracy: HashMap::from([("mock-sloppy".into(), 0.0)]),
            ..fast()
        };
        let (_, good) = call(b.clone(), body("mock-echo", "What is 2 + 2?"), Some("4")).await;
        let (_, bad) = call(b, body("mock-sloppy", "What is 2 + 2?"), Some("4")).await;
        assert_eq!(good["content"][0]["text"], "4");
        assert_ne!(bad["content"][0]["text"], "4");
    }

    #[tokio::test]
    async fn models_disagree_and_unknown_answers_are_echoed() {
        let b = Behaviour { accuracy: 0.5, ..fast() };
        let mut differ = 0;
        for i in 0..50 {
            let p = format!("Q{i}");
            let (_, x) = call(b.clone(), body("mock-a", &p), Some("yes")).await;
            let (_, y) = call(b.clone(), body("mock-b", &p), Some("yes")).await;
            differ += usize::from(x["content"][0]["text"] != y["content"][0]["text"]);
        }
        assert!(differ > 0, "different models should get different prompts wrong");
        let (_, r) = call(fast(), body("mock-echo", "Name a colour"), None).await;
        assert_eq!(r["content"][0]["text"], "Mock answer to: Name a colour");
    }

    #[tokio::test]
    async fn rejects_bad_requests_with_the_api_error_shape() {
        let (status, r) = call(fast(), json!({"model": "m", "max_tokens": 0, "messages": []}), None).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(r["error"]["type"], "invalid_request_error");
        let (status, _) = call(fast(), json!({"nope": true}), None).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
    }

    #[tokio::test]
    async fn prompts_with_the_hang_marker_are_never_answered() {
        let b = Behaviour { hang_marker: Some("[hang]".into()), ..fast() };
        let (status, _) = call(b.clone(), body("m", "plain"), None).await;
        assert_eq!(status, StatusCode::OK);
        let hung =
            tokio::time::timeout(Duration::from_millis(300), call(b, body("m", "x [hang] y"), None)).await;
        assert!(hung.is_err(), "a marked prompt gets no answer");
    }

    #[tokio::test]
    async fn as_a_judge_it_answers_the_verdict_header() {
        let verdict = r#"{"pass": true, "score": 1.0, "reason": "ok"}"#;
        let req = Request::post("/v1/messages")
            .header("content-type", "application/json")
            .header(VERDICT_HEADER, STANDARD.encode(verdict))
            .header(EXPECTED_HEADER, STANDARD.encode("ignored"));
        let body =
            json!({"model": "m", "max_tokens": 512, "messages": [{"role": "user", "content": "grade"}]});
        let res = router(Behaviour { accuracy: 0.0, ..fast() })
            .oneshot(req.body(Body::from(body.to_string())).unwrap())
            .await
            .unwrap();
        let bytes = res.into_body().collect().await.unwrap().to_bytes();
        let r: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(r["content"][0]["text"], verdict);
    }

    #[tokio::test]
    async fn injected_errors_and_max_tokens() {
        let (status, r) = call(Behaviour { error_rate: 1.0, ..fast() }, body("m", "hi"), None).await;
        assert!([429, 500, 529].contains(&status.as_u16()), "{status}");
        assert_eq!(r["type"], "error");

        let long = json!({"model": "m", "max_tokens": 2, "messages": [{"role": "user", "content": "x"}]});
        let (_, r) = call(fast(), long, None).await;
        assert_eq!(r["stop_reason"], "max_tokens");
        assert_eq!(r["content"][0]["text"].as_str().unwrap().chars().count(), 8);
    }
}
