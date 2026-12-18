//! The Worker end to end: tasks on a real Redpanda, the in-process mock
//! LLM, results read back from Kafka, and committed offsets checked.

use std::collections::HashMap;
use std::time::Duration;

use crucible_messaging::rdkafka::consumer::{BaseConsumer, Consumer};
use crucible_messaging::rdkafka::{Offset, TopicPartitionList};
use crucible_messaging::{RESULTS_TOPIC, TASKS_TOPIC};
use crucible_proto::catalog::v1::{Provider, ScorerType};
use crucible_proto::events::v1 as ev;
use crucible_testkit::{TestRedpanda, eventually};
use mock_llm::Behaviour;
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
        }),
        prompt: prompt.into(),
        expected: expected.map(Into::into),
        scorer: Some(ev::ScorerSpec { r#type: scorer as i32, config_json: config.into() }),
        max_output_tokens: 64,
        created_at_ms: 0,
    }
}

/// Sum of the group's committed offsets over all partitions of a topic,
/// i.e. how many messages it has fully handled.
fn committed(brokers: &str, group: &str, topic: &str, partitions: i32) -> i64 {
    let c: BaseConsumer = crucible_messaging::rdkafka::ClientConfig::new()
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
        min_latency: Duration::ZERO,
        max_latency: Duration::from_millis(30),
        error_rate: 0.0,
    })
    .await;
    crucible_messaging::ensure_topics(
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
    let real = task(Provider::Anthropic, ScorerType::ExactMatch, "", "Hello", Some("Hi"));
    tasks.extend([regex.clone(), schema.clone(), judge.clone(), real.clone()]);

    let producer = crucible_messaging::producer(&kafka.brokers, "test").unwrap();
    for t in &tasks {
        let sent = crucible_messaging::publish(
            &producer,
            TASKS_TOPIC,
            &t.task_id,
            crucible_messaging::EVAL_TASK_TYPE,
            t,
        )
        .unwrap();
        crucible_messaging::delivered(sent).await.unwrap();
    }
    // A message of the wrong type is skipped, not retried forever.
    let junk = ev::EvalResult::default();
    let sent = crucible_messaging::publish(
        &producer,
        TASKS_TOPIC,
        "junk",
        crucible_messaging::EVAL_RESULT_TYPE,
        &junk,
    )
    .unwrap();
    crucible_messaging::delivered(sent).await.unwrap();

    let consumer = crucible_messaging::consumer(&kafka.brokers, "test-results", "test").unwrap();
    consumer.subscribe(&[RESULTS_TOPIC]).unwrap();
    let mut results: HashMap<String, ev::EvalResult> = HashMap::new();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
    while results.len() < tasks.len() && tokio::time::Instant::now() < deadline {
        if let Ok(Ok(m)) = tokio::time::timeout(Duration::from_secs(2), consumer.recv()).await {
            let r: ev::EvalResult =
                crucible_messaging::decode(&m, crucible_messaging::EVAL_RESULT_TYPE).unwrap();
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
    assert_eq!(failure(&real).kind, ev::FailureKind::InvalidRequest as i32);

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
