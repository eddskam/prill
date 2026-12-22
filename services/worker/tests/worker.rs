//! The Worker end to end: tasks on a real Redpanda, the in-process mock
//! LLM, results read back from Kafka, and committed offsets checked.

use std::collections::HashMap;
use std::time::Duration;

use mock_llm::Behaviour;
use prill_messaging::rdkafka::consumer::{BaseConsumer, Consumer};
use prill_messaging::rdkafka::{Offset, TopicPartitionList};
use prill_messaging::{LEASES_TOPIC, RESULTS_TOPIC, TASKS_TOPIC};
use prill_proto::catalog::v1::{Provider, ScorerType};
use prill_proto::events::v1 as ev;
use prill_testkit::{TestRedpanda, eventually};
use tokio_util::sync::CancellationToken;
use worker::config::Settings;

async fn mock(b: Behaviour) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, mock_llm::router(b)).await.unwrap() });
    url
}

fn task(
    provider: Provider,
    scorer: ScorerType,
    config: &str,
    prompt: &str,
    expected: Option<&str>,
) -> ev::EvalTask {
    let id = uuid::Uuid::now_v7().to_string();
    ev::EvalTask {
        task_id: id.clone(),
        run_id: "01000000-0000-7000-8000-000000000000".into(),
        attempt: 1,
        sample_id: id,
        sample_ordinal: 0,
        model: Some(ev::TargetModel {
            provider_model_id: "02000000-0000-7000-8000-000000000000".into(),
            provider: provider as i32,
            model_name: "mock-a".into(),
            ..Default::default()
        }),
        prompt: prompt.into(),
        expected: expected.map(Into::into),
        scorer: Some(ev::ScorerSpec { r#type: scorer as i32, config_json: config.into(), judge: None }),
        max_output_tokens: 64,
        created_at_ms: 0,
    }
}

/// Sum of the group's committed offsets over all partitions of a topic,
/// i.e. how many messages it has fully handled.
fn committed(brokers: &str, group: &str, topic: &str, partitions: i32) -> i64 {
    let c: BaseConsumer = prill_messaging::rdkafka::ClientConfig::new()
        .set("bootstrap.servers", brokers)
        .set("group.id", group)
        .create()
        .unwrap();
    let mut tpl = TopicPartitionList::new();
    for p in 0..partitions {
        tpl.add_partition_offset(topic, p, Offset::Invalid).unwrap();
    }
    c.committed_offsets(tpl, Duration::from_secs(5))
        .unwrap()
        .elements()
        .iter()
        .map(|e| match e.offset() {
            Offset::Offset(n) => n,
            _ => 0,
        })
        .sum()
}

#[tokio::test(flavor = "multi_thread")]
async fn runs_scores_and_acknowledges_tasks() {
    let kafka = TestRedpanda::start().await;
    let url = mock(Behaviour {
        accuracy: 0.5,
        model_accuracy: Default::default(),
        min_latency: Duration::ZERO,
        max_latency: Duration::from_millis(30),
        error_rate: 0.0,
        hang_marker: None,
    })
    .await;
    prill_messaging::ensure_topics(
        &kafka.brokers,
        &[TASKS_TOPIC, RESULTS_TOPIC],
        12,
        Duration::from_secs(60),
    )
    .await
    .unwrap();

    let mut settings = Settings::new(&kafka.brokers, &url);
    settings.concurrency = 8;
    let worker_id = settings.worker_id.clone();
    let shutdown = CancellationToken::new();
    let running = tokio::spawn(worker::worker::run(settings, shutdown.clone()));

    let mut tasks: Vec<ev::EvalTask> = (0..20)
        .map(|i| {
            let (q, a) = (format!("What is {i} + {i}?"), (2 * i).to_string());
            task(Provider::Mock, ScorerType::ExactMatch, "", &q, Some(&a))
        })
        .collect();
    let regex = task(Provider::Mock, ScorerType::Regex, r#"{"pattern":"^[0-9]+$"}"#, "Seven?", Some("7"));
    let schema = task(
        Provider::Mock,
        ScorerType::JsonSchema,
        r#"{"schema":{"type":"object","required":["answer"]}}"#,
        "Answer as JSON",
        Some(r#"{"answer": 56}"#),
    );
    let judge = task(
        Provider::Mock,
        ScorerType::LlmJudge,
        r#"{"judge_provider_model_id":"03000000-0000-7000-8000-000000000000","rubric":"ok?"}"#,
        "Judge me",
        None,
    );
    // A judge model is named: the mock grades the answer against the reference.
    let mut judged = task(
        Provider::Mock,
        ScorerType::LlmJudge,
        r#"{"judge_provider_model_id":"03000000-0000-7000-8000-000000000000","rubric":"Is it right?"}"#,
        "What is 3 + 3?",
        Some("6"),
    );
    judged.scorer.as_mut().unwrap().judge = Some(ev::TargetModel {
        provider_model_id: "03000000-0000-7000-8000-000000000000".into(),
        provider: Provider::Mock as i32,
        model_name: "mock-judge".into(),
        ..Default::default()
    });
    let real = task(Provider::Anthropic, ScorerType::ExactMatch, "", "Hello", Some("Hi"));
    tasks.extend([regex.clone(), schema.clone(), judge.clone(), judged.clone(), real.clone()]);

    let producer = prill_messaging::producer(&kafka.brokers, "test").unwrap();
    for t in &tasks {
        let sent =
            prill_messaging::publish(&producer, TASKS_TOPIC, &t.task_id, prill_messaging::EVAL_TASK_TYPE, t)
                .unwrap();
        prill_messaging::delivered(sent).await.unwrap();
    }
    // A message of the wrong type is skipped, not retried forever.
    let junk = ev::EvalResult::default();
    let sent =
        prill_messaging::publish(&producer, TASKS_TOPIC, "junk", prill_messaging::EVAL_RESULT_TYPE, &junk)
            .unwrap();
    prill_messaging::delivered(sent).await.unwrap();

    let consumer = prill_messaging::consumer(&kafka.brokers, "test-results", "test").unwrap();
    consumer.subscribe(&[RESULTS_TOPIC]).unwrap();
    let mut results: HashMap<String, ev::EvalResult> = HashMap::new();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
    while results.len() < tasks.len() && tokio::time::Instant::now() < deadline {
        if let Ok(Ok(m)) = tokio::time::timeout(Duration::from_secs(2), consumer.recv()).await {
            let r: ev::EvalResult = prill_messaging::decode(&m, prill_messaging::EVAL_RESULT_TYPE).unwrap();
            results.insert(r.task_id.clone(), r);
        }
    }
    assert_eq!(results.len(), tasks.len(), "one result per task");

    let success = |t: &ev::EvalTask| match &results[&t.task_id].outcome {
        Some(ev::eval_result::Outcome::Success(s)) => s.clone(),
        other => panic!("expected success for {}, got {other:?}", t.prompt),
    };
    let failure = |t: &ev::EvalTask| match &results[&t.task_id].outcome {
        Some(ev::eval_result::Outcome::Failure(f)) => f.clone(),
        other => panic!("expected failure for {}, got {other:?}", t.prompt),
    };

    let mut passed = 0;
    for t in &tasks[..20] {
        let s = success(t);
        let score = s.score.unwrap();
        assert_eq!(score.passed, s.output == t.expected.clone().unwrap(), "{}: {}", t.prompt, score.detail);
        assert_eq!(s.provider_calls, 1);
        assert!(s.usage.unwrap().input_tokens > 0);
        let r = &results[&t.task_id];
        assert_eq!(r.worker_id, worker_id);
        assert_eq!(
            (&r.prompt, &r.expected),
            (&t.prompt, &t.expected),
            "the task's prompt travels with its result"
        );
        passed += usize::from(score.passed);
    }
    assert!((1..20).contains(&passed), "a 50%-accurate mock passes some, not all: {passed}/20");

    assert!(success(&regex).score.unwrap().passed, "any number matches ^[0-9]+$");
    let s = success(&schema);
    assert_eq!(s.score.unwrap().passed, s.output == r#"{"answer": 56}"#);
    let f = failure(&judge);
    assert_eq!((f.kind, f.provider_calls), (ev::FailureKind::ScorerError as i32, 0), "no model call wasted");
    let s = success(&judged);
    let score = s.score.unwrap();
    assert_eq!(score.passed, s.output == "6", "the mock judge grades by the reference");
    assert!(score.detail.contains("reference answer"), "the judge's reason is kept: {}", score.detail);
    assert!(s.judge_usage.unwrap().input_tokens > 0, "the judge's tokens are reported");
    let f = failure(&real);
    assert_eq!(f.kind, ev::FailureKind::InvalidRequest as i32);
    assert!(f.message.contains("ANTHROPIC_API_KEY"), "{}", f.message);

    // Offsets advance only after results are published: all 25 messages,
    // the junk one included, end up committed.
    let total = (tasks.len() + 1) as i64;
    let brokers = kafka.brokers.clone();
    eventually(Duration::from_secs(20), "offsets to be committed", || {
        let brokers = brokers.clone();
        async move {
            let n = tokio::task::spawn_blocking(move || committed(&brokers, "workers", TASKS_TOPIC, 12))
                .await
                .unwrap();
            (n == total).then_some(())
        }
    })
    .await;

    shutdown.cancel();
    running.await.unwrap().unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn claims_heartbeats_and_skips() {
    let (kafka, redis) = tokio::join!(TestRedpanda::start(), prill_testkit::TestRedis::start());
    let url = mock(Behaviour {
        min_latency: Duration::ZERO,
        max_latency: Duration::from_millis(20),
        hang_marker: Some("[hang]".into()),
        ..Behaviour::default()
    })
    .await;
    prill_messaging::ensure_topics(
        &kafka.brokers,
        &[TASKS_TOPIC, RESULTS_TOPIC, LEASES_TOPIC],
        12,
        Duration::from_secs(60),
    )
    .await
    .unwrap();

    let mut settings = Settings::new(&kafka.brokers, &url);
    settings.concurrency = 4;
    settings.redis_url = Some(redis.url.clone());
    settings.provider_timeout = Duration::from_millis(1500);
    settings.provider_max_attempts = 1;
    settings.heartbeat_interval = Duration::from_millis(200);
    settings.max_hold = Duration::from_millis(1000);
    let shutdown = CancellationToken::new();
    let running = tokio::spawn(worker::worker::run(settings, shutdown.clone()));

    let exact = |q: &str| task(Provider::Mock, ScorerType::ExactMatch, "", q, Some("4"));
    let normal = exact("What is 2 + 2?");
    // The provider never answers this one; the worker renews its lease
    // while it waits, but only for max_hold.
    let stuck = exact("What is 2 + 2? [hang]");
    // Its run was cancelled: skipped without a claim or a model call.
    let mut cancelled = exact("What is 2 + 2?");
    cancelled.run_id = uuid::Uuid::now_v7().to_string();
    // This attempt has already reached workers 3 times without a result.
    let poison = exact("What is 2 + 2?");

    let mut conn =
        redis::Client::open(redis.url.as_str()).unwrap().get_multiplexed_async_connection().await.unwrap();
    let set = |key: String, value: &'static str| redis::cmd("SET").arg(key).arg(value).to_owned();
    set(prill_common::flags::run_cancelled(&cancelled.run_id), "1")
        .query_async::<()>(&mut conn)
        .await
        .unwrap();
    set(prill_common::flags::deliveries(&poison.task_id, 1), "3").query_async::<()>(&mut conn).await.unwrap();

    let leases = prill_messaging::consumer(&kafka.brokers, "test-leases", "test").unwrap();
    leases.subscribe(&[LEASES_TOPIC]).unwrap();
    let results = prill_messaging::consumer(&kafka.brokers, "test-results", "test").unwrap();
    results.subscribe(&[RESULTS_TOPIC]).unwrap();

    let producer = prill_messaging::producer(&kafka.brokers, "test").unwrap();
    let all = [&normal, &stuck, &cancelled, &poison];
    for t in all {
        let sent =
            prill_messaging::publish(&producer, TASKS_TOPIC, &t.task_id, prill_messaging::EVAL_TASK_TYPE, t)
                .unwrap();
        prill_messaging::delivered(sent).await.unwrap();
    }

    // Results: the normal task's, and the stuck one's timeout. Nothing for
    // the cancelled or over-delivered tasks.
    let mut got: HashMap<String, ev::EvalResult> = HashMap::new();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    while tokio::time::Instant::now() < deadline {
        if let Ok(Ok(m)) = tokio::time::timeout(Duration::from_secs(2), results.recv()).await {
            let r: ev::EvalResult = prill_messaging::decode(&m, prill_messaging::EVAL_RESULT_TYPE).unwrap();
            got.insert(r.task_id.clone(), r);
        } else if got.len() >= 2 {
            break;
        }
    }
    assert_eq!(got.len(), 2, "{:?}", got.keys().collect::<Vec<_>>());
    assert!(matches!(got[&normal.task_id].outcome, Some(ev::eval_result::Outcome::Success(_))));
    match &got[&stuck.task_id].outcome {
        Some(ev::eval_result::Outcome::Failure(f)) => assert_eq!(f.kind, ev::FailureKind::Timeout as i32),
        other => panic!("the stuck call times out: {other:?}"),
    }

    // Claims: a STARTED for everything that wasn't cancelled (the poison
    // task too, so its lease runs out and the Orchestrator retries it), and
    // heartbeats for the stuck task only, stopping after max_hold.
    let mut claims: HashMap<(String, i32), usize> = HashMap::new();
    while let Ok(Ok(m)) = tokio::time::timeout(Duration::from_secs(2), leases.recv()).await {
        let c: ev::TaskClaim = prill_messaging::decode(&m, prill_messaging::TASK_CLAIM_TYPE).unwrap();
        assert_eq!(c.attempt, 1);
        *claims.entry((c.task_id, c.kind)).or_default() += 1;
    }
    let count =
        |t: &ev::EvalTask, kind: ev::ClaimKind| claims.get(&(t.task_id.clone(), kind as i32)).copied();
    assert_eq!(count(&normal, ev::ClaimKind::Started), Some(1));
    assert_eq!(count(&stuck, ev::ClaimKind::Started), Some(1));
    assert_eq!(count(&poison, ev::ClaimKind::Started), Some(1));
    assert_eq!(count(&cancelled, ev::ClaimKind::Started), None);
    let beats = count(&stuck, ev::ClaimKind::Heartbeat).unwrap_or(0);
    assert!((3..=5).contains(&beats), "a beat every 200 ms for 1 s, not for the whole 1.5 s call: {beats}");
    assert_eq!(count(&normal, ev::ClaimKind::Heartbeat), None, "too quick to need one");

    // Every message, skipped ones included, is done with.
    let brokers = kafka.brokers.clone();
    eventually(Duration::from_secs(20), "offsets to be committed", || {
        let brokers = brokers.clone();
        async move {
            let n = tokio::task::spawn_blocking(move || committed(&brokers, "workers", TASKS_TOPIC, 12))
                .await
                .unwrap();
            (n == all.len() as i64).then_some(())
        }
    })
    .await;

    shutdown.cancel();
    running.await.unwrap().unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn three_workers_share_one_rate_limit() {
    let (kafka, redis) = tokio::join!(TestRedpanda::start(), prill_testkit::TestRedis::start());
    // The mock, wrapped to record when each request arrives.
    let arrivals: std::sync::Arc<std::sync::Mutex<Vec<std::time::Instant>>> = std::sync::Arc::default();
    let router = mock_llm::router(Behaviour {
        min_latency: Duration::ZERO,
        max_latency: Duration::from_millis(10),
        ..Behaviour::default()
    })
    .layer(axum::middleware::from_fn({
        let arrivals = arrivals.clone();
        move |req: axum::extract::Request, next: axum::middleware::Next| {
            arrivals.lock().unwrap().push(std::time::Instant::now());
            next.run(req)
        }
    }));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    prill_messaging::ensure_topics(
        &kafka.brokers,
        &[TASKS_TOPIC, RESULTS_TOPIC, LEASES_TOPIC],
        12,
        Duration::from_secs(60),
    )
    .await
    .unwrap();

    // The Catalog's limit for the model: 10 requests per period (1 s here).
    let model_id = "02000000-0000-7000-8000-000000000000";
    let mut conn =
        redis::Client::open(redis.url.as_str()).unwrap().get_multiplexed_async_connection().await.unwrap();
    redis::cmd("SET")
        .arg(prill_common::flags::model_limits(model_id))
        .arg("10 0")
        .query_async::<()>(&mut conn)
        .await
        .unwrap();

    let shutdown = CancellationToken::new();
    let mut running = Vec::new();
    for _ in 0..3 {
        let mut settings = Settings::new(&kafka.brokers, &url);
        settings.concurrency = 16;
        settings.redis_url = Some(redis.url.clone());
        settings.rate_period = Duration::from_secs(1);
        running.push(tokio::spawn(worker::worker::run(settings, shutdown.clone())));
    }

    let tasks: Vec<ev::EvalTask> = (0..40)
        .map(|i| task(Provider::Mock, ScorerType::ExactMatch, "", &format!("What is {i} + 1?"), Some("1")))
        .collect();
    let producer = prill_messaging::producer(&kafka.brokers, "test").unwrap();
    for t in &tasks {
        let sent =
            prill_messaging::publish(&producer, TASKS_TOPIC, &t.task_id, prill_messaging::EVAL_TASK_TYPE, t)
                .unwrap();
        prill_messaging::delivered(sent).await.unwrap();
    }
    let consumer = prill_messaging::consumer(&kafka.brokers, "test-results", "test").unwrap();
    consumer.subscribe(&[RESULTS_TOPIC]).unwrap();
    let mut results: HashMap<String, String> = HashMap::new();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
    while results.len() < tasks.len() && tokio::time::Instant::now() < deadline {
        if let Ok(Ok(m)) = tokio::time::timeout(Duration::from_secs(2), consumer.recv()).await {
            let r: ev::EvalResult = prill_messaging::decode(&m, prill_messaging::EVAL_RESULT_TYPE).unwrap();
            results.insert(r.task_id.clone(), r.worker_id);
        }
    }
    assert_eq!(results.len(), tasks.len());
    let workers: std::collections::HashSet<_> = results.values().collect();
    assert!(workers.len() > 1, "the tasks were spread over the workers: {workers:?}");

    // 10 at once, then 10 a second, across all three workers together.
    let mut at = arrivals.lock().unwrap().clone();
    at.sort();
    assert_eq!(at.len(), 40, "one call per task");
    let t0 = at[0];
    for (i, t) in at.iter().enumerate() {
        let allowed = 10.0 + 10.0 * t.duration_since(t0).as_secs_f64() + 1.0;
        assert!((i + 1) as f64 <= allowed, "call {} came {:?} after the first", i + 1, t.duration_since(t0));
    }
    let span = at[39].duration_since(t0);
    assert!(span >= Duration::from_millis(2800), "30 calls past the burst need about 3 s: {span:?}");

    shutdown.cancel();
    for r in running {
        r.await.unwrap().unwrap();
    }
}
