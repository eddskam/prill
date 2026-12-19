//! The shared rate limiter against a real Redis: concurrent callers never
//! get more than the bucket allows, unused tokens come back, the Catalog's
//! live limits win over the task's copy, and a 429 pauses every caller.

use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::http::StatusCode;
use axum::response::IntoResponse;
use axum::routing::post;
use prill_common::flags;
use prill_proto::catalog::v1::Provider;
use prill_proto::events::v1::{FailureKind, TargetModel};
use prill_testkit::TestRedis;
use worker::limiter::{Hold, Limiter};
use worker::provider::{Call, Endpoints, Providers, RetryPolicy};

fn model(id: &str, rpm: u32, tpm: u32) -> TargetModel {
    TargetModel {
        provider_model_id: id.into(),
        provider: Provider::Mock as i32,
        model_name: "m".into(),
        rpm_limit: rpm,
        tpm_limit: tpm,
    }
}

async fn redis_set(url: &str, key: &str, value: &str) {
    let mut conn = redis::Client::open(url).unwrap().get_multiplexed_async_connection().await.unwrap();
    redis::cmd("SET").arg(key).arg(value).query_async::<()>(&mut conn).await.unwrap();
}

/// The token-bucket bound: by time `t` after the first grant, at most
/// `capacity + capacity * t / period` units can have been granted.
fn check_bound(grants: &mut [(Instant, u64)], capacity: u64, period: Duration, what: &str) {
    grants.sort_by_key(|g| g.0);
    let t0 = grants[0].0;
    let mut total = 0;
    for (at, units) in grants.iter() {
        total += units;
        let allowed = capacity as f64 * (1.0 + at.duration_since(t0).as_secs_f64() / period.as_secs_f64());
        // A few ms of slack: Redis's clock and ours tick separately.
        assert!(
            total as f64 <= allowed + capacity as f64 * 0.02 + 1.0,
            "{what}: {total} granted by {:?}, allowed {allowed:.1}",
            at.duration_since(t0)
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn concurrent_callers_never_exceed_the_buckets() {
    let redis = TestRedis::start().await;
    let period = Duration::from_millis(1000);
    // A few random shapes: rate, callers, and how many tokens each call takes.
    let mut rng = fastrand::Rng::with_seed(7);
    for case in 0..3 {
        let rpm = rng.u32(10..40);
        let tpm = rng.u32(200..2_000);
        let callers = rng.usize(2..8);
        let calls_each = rng.usize(4..10);
        let id = format!("model-{case}");
        let limiter = Arc::new(Limiter::new(Some(&redis.url), period).unwrap());
        let started = Instant::now();
        let mut handles = Vec::new();
        for c in 0..callers {
            let (limiter, m) = (limiter.clone(), model(&id, rpm, tpm));
            let mut rng = fastrand::Rng::with_seed(case * 100 + c as u64);
            handles.push(tokio::spawn(async move {
                let mut grants = Vec::new();
                for _ in 0..calls_each {
                    let tokens = rng.u64(1..=u64::from(tpm) / 4);
                    let permit = limiter.acquire(&m, tokens, &Hold::new()).await;
                    grants.push((Instant::now(), tokens));
                    limiter.settle(permit, tokens).await;
                }
                grants
            }));
        }
        let mut grants = Vec::new();
        for h in handles {
            grants.extend(h.await.unwrap());
        }
        let mut requests: Vec<_> = grants.iter().map(|g| (g.0, 1)).collect();
        check_bound(&mut requests, u64::from(rpm), period, &format!("case {case} requests"));
        check_bound(&mut grants, u64::from(tpm), period, &format!("case {case} tokens"));
        // And it doesn't wait for nothing: everything is done within a
        // period of what the slower bucket needed.
        let n = (callers * calls_each) as f64;
        let needed = ((n - f64::from(rpm)) / f64::from(rpm)).max(0.0);
        assert!(
            started.elapsed() < period.mul_f64(needed + 3.0),
            "case {case}: {n} calls at {rpm}/period took {:?}",
            started.elapsed()
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn unused_tokens_come_back() {
    let redis = TestRedis::start().await;
    let limiter = Limiter::new(Some(&redis.url), Duration::from_secs(60)).unwrap();
    let m = model("refunds", 0, 1_000);
    let hold = Hold::new();
    let permit = limiter.acquire(&m, 800, &hold).await;
    limiter.settle(permit, 100).await;
    // 1,000 - 800 + 700 back = 900 left. Without the refund this would wait
    // most of a minute.
    let started = Instant::now();
    let permit = limiter.acquire(&m, 900, &hold).await;
    assert!(started.elapsed() < Duration::from_millis(500), "{:?}", started.elapsed());
    limiter.settle(permit, 900).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn the_catalogs_limits_win_over_the_tasks_copy() {
    let redis = TestRedis::start().await;
    let limiter = Limiter::new(Some(&redis.url), Duration::from_millis(1000)).unwrap();
    // The task says 1,000 a period; the admin has since cut it to 2.
    let m = model("live", 1_000, 0);
    redis_set(&redis.url, &flags::model_limits("live"), "2 0").await;
    let hold = Hold::new();
    let started = Instant::now();
    for _ in 0..4 {
        let p = limiter.acquire(&m, 1, &hold).await;
        limiter.settle(p, 1).await;
    }
    // 2 at once, then one every 500 ms.
    assert!(started.elapsed() >= Duration::from_millis(900), "{:?}", started.elapsed());
}

#[tokio::test(flavor = "multi_thread")]
async fn waiting_for_tokens_renews_the_hold() {
    let redis = TestRedis::start().await;
    let limiter = Limiter::new(Some(&redis.url), Duration::from_millis(1000)).unwrap();
    let m = model("hold", 1, 0);
    let hold = Hold::new();
    let p = limiter.acquire(&m, 1, &hold).await;
    limiter.settle(p, 1).await;
    let before = hold.since();
    let p = limiter.acquire(&m, 1, &hold).await; // waits about a second
    limiter.settle(p, 1).await;
    assert!(
        hold.since().duration_since(before) >= Duration::from_millis(500),
        "the wait counted as progress"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_429_pauses_the_model_for_every_worker() {
    let redis = TestRedis::start().await;
    // A provider that's out of quota for 2 seconds.
    let router = axum::Router::new().route(
        "/v1/messages",
        post(|| async {
            let body = serde_json::json!({"type": "error", "error": {"type": "rate_limit_error", "message": "slow down"}});
            let mut res = (StatusCode::TOO_MANY_REQUESTS, axum::Json(body)).into_response();
            res.headers_mut().insert("retry-after", "2".parse().unwrap());
            res
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });

    let endpoints = Endpoints {
        anthropic_url: url,
        anthropic_key: Some("k".into()),
        ..Endpoints::mock_only("http://127.0.0.1:9")
    };
    let limiter = Arc::new(Limiter::new(Some(&redis.url), Duration::from_secs(60)).unwrap());
    let one_try = RetryPolicy { max_attempts: 1, ..RetryPolicy::default() };
    let p = Providers::new(&endpoints, Duration::from_secs(5), one_try, limiter).unwrap();
    let m = TargetModel { provider: Provider::Anthropic as i32, ..model("paused", 1_000, 0) };
    let call = Call { model: &m, prompt: "hi", max_tokens: 16, mock_expected: None, mock_verdict: None };
    let f = p.complete(call, &Hold::new()).await.unwrap_err();
    assert_eq!(f.kind, FailureKind::RateLimited);

    // Another worker (its own limiter) now waits out the pause.
    let other = Limiter::new(Some(&redis.url), Duration::from_secs(60)).unwrap();
    let started = Instant::now();
    let permit = other.acquire(&model("paused", 1_000, 0), 1, &Hold::new()).await;
    other.settle(permit, 1).await;
    assert!(started.elapsed() >= Duration::from_millis(1500), "{:?}", started.elapsed());
}
