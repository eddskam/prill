//! Failure handling: leases and retries, the dead-letter topic,
//! cancellation and re-runs. A real Postgres, Catalog and Redpanda (and
//! Redis for the cancel flag); the test plays the Workers.

use std::time::Duration;

use orchestrator::config::Settings;
use prill_messaging::rdkafka::Message as _;
use prill_messaging::rdkafka::consumer::{Consumer, StreamConsumer};
use prill_messaging::rdkafka::producer::FutureProducer;
use prill_proto::catalog::v1 as cat;
use prill_proto::events::v1 as ev;
use prill_proto::orchestrator::v1 as pb;
use prill_proto::orchestrator::v1::orchestrator_service_client::OrchestratorServiceClient;
use prill_testkit::{TestCatalog, TestPostgres, TestRedis, TestRedpanda, arithmetic_jsonl, eventually};
use sqlx::PgPool;
use tokio_util::sync::CancellationToken;
use tonic::Code;
use tonic::transport::Channel;

struct Stack {
    client: OrchestratorServiceClient<Channel>,
    pool: PgPool,
    catalog: TestCatalog,
    producer: FutureProducer,
    brokers: String,
    shutdown: CancellationToken,
    server: tokio::task::JoinHandle<anyhow::Result<()>>,
    _pg: TestPostgres,
    _kafka: TestRedpanda,
}

impl Stack {
    async fn start(tune: impl FnOnce(&mut Settings)) -> Self {
        let (pg, kafka) = tokio::join!(TestPostgres::start(), TestRedpanda::start());
        let catalog = TestCatalog::start(&pg.url("postgres")).await;
        let url = pg.create_database("orchestrator").await;
        let pool = orchestrator::server::connect(&url, 5).await.unwrap();
        orchestrator::server::MIGRATOR.run(&pool).await.unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let mut settings = Settings::new(&catalog.url, &kafka.brokers);
        settings.poll_interval = Duration::from_millis(200);
        tune(&mut settings);
        let shutdown = CancellationToken::new();
        let server =
            tokio::spawn(orchestrator::server::run(listener, pool.clone(), settings, shutdown.clone()));
        let client = eventually(Duration::from_secs(30), "the gRPC server", || async move {
            OrchestratorServiceClient::connect(format!("http://{addr}")).await.ok()
        })
        .await;
        let producer = prill_messaging::producer(&kafka.brokers, "test").unwrap();
        let brokers = kafka.brokers.clone();
        Stack { client, pool, catalog, producer, brokers, shutdown, server, _pg: pg, _kafka: kafka }
    }

    /// A member's run of `samples` arithmetic samples on `models` mock models.
    async fn run(&self, samples: usize, models: usize) -> (cat::Caller, pb::Run) {
        let owner = self.catalog.member(&format!("{}@example.com", uuid::Uuid::now_v7())).await;
        let (admin, _) = self.catalog.admin().await;
        let mut ids = Vec::new();
        for i in 0..models {
            ids.push(self.catalog.mock_model(&admin, &format!("mock-{i}-{}", uuid::Uuid::now_v7())).await.id);
        }
        let dataset = self.catalog.upload(&owner, "arithmetic", &arithmetic_jsonl(samples)).await;
        let eval =
            self.catalog.eval(&owner, &dataset.id, "Q: {{input}}", cat::ScorerType::ExactMatch, "").await;
        let run = self
            .client
            .clone()
            .create_run(pb::CreateRunRequest {
                caller: Some(owner.clone()),
                eval_id: eval.eval_id,
                eval_version: 0,
                provider_model_ids: ids,
                max_output_tokens: 0,
            })
            .await
            .unwrap()
            .into_inner();
        (owner, run)
    }

    fn consumer(&self, group: &str, topic: &str) -> StreamConsumer {
        let c = prill_messaging::consumer(&self.brokers, group, "test").unwrap();
        c.subscribe(&[topic]).unwrap();
        c
    }

    async fn send<M: prost::Message>(&self, topic: &str, key: &str, kind: &'static str, msg: &M) {
        let sent = prill_messaging::publish(&self.producer, topic, key, kind, msg).unwrap();
        prill_messaging::delivered(sent).await.unwrap();
    }

    async fn claim(&self, task: &ev::EvalTask, worker: &str, kind: ev::ClaimKind) {
        let claim = ev::TaskClaim {
            task_id: task.task_id.clone(),
            run_id: task.run_id.clone(),
            attempt: task.attempt,
            worker_id: worker.into(),
            kind: kind as i32,
            at_ms: 0,
        };
        self.send(prill_messaging::LEASES_TOPIC, &task.task_id, prill_messaging::TASK_CLAIM_TYPE, &claim)
            .await;
    }

    async fn result(&self, task: &ev::EvalTask, outcome: ev::eval_result::Outcome) {
        let r = ev::EvalResult {
            task_id: task.task_id.clone(),
            run_id: task.run_id.clone(),
            attempt: task.attempt,
            provider_model_id: task.model.as_ref().unwrap().provider_model_id.clone(),
            sample_id: task.sample_id.clone(),
            worker_id: "test".into(),
            started_at_ms: 0,
            finished_at_ms: 0,
            outcome: Some(outcome),
            prompt: task.prompt.clone(),
            expected: task.expected.clone(),
            sample_ordinal: task.sample_ordinal,
        };
        self.send(prill_messaging::RESULTS_TOPIC, &r.run_id, prill_messaging::EVAL_RESULT_TYPE, &r).await;
    }

    async fn get(&self, caller: &cat::Caller, run_id: &str) -> pb::RunDetail {
        let req = pb::GetRunRequest { caller: Some(caller.clone()), run_id: run_id.into() };
        self.client.clone().get_run(req).await.unwrap().into_inner()
    }

    async fn wait_for(&self, caller: &cat::Caller, run_id: &str, status: pb::RunStatus) -> pb::Run {
        eventually(Duration::from_secs(30), &format!("run status {status:?}"), || async {
            let r = self.get(caller, run_id).await.run.unwrap();
            (r.status == status as i32).then_some(r)
        })
        .await
    }

    async fn task_status(&self, task_id: &str) -> (String, Option<String>) {
        sqlx::query_as("SELECT status, error_kind FROM tasks WHERE id = $1::uuid")
            .bind(task_id)
            .fetch_one(&self.pool)
            .await
            .unwrap()
    }

    async fn stop(self) {
        self.shutdown.cancel();
        self.server.await.unwrap().unwrap();
    }
}

async fn next<M: prost::Message + Default>(
    c: &StreamConsumer,
    kind: &'static str,
    wait: Duration,
) -> Option<M> {
    let msg = tokio::time::timeout(wait, c.recv()).await.ok()?.unwrap();
    Some(prill_messaging::decode(&msg, kind).unwrap())
}

async fn next_task(c: &StreamConsumer, wait: Duration) -> Option<ev::EvalTask> {
    next(c, prill_messaging::EVAL_TASK_TYPE, wait).await
}

async fn tasks(c: &StreamConsumer, n: usize) -> Vec<ev::EvalTask> {
    let mut out = Vec::new();
    while out.len() < n {
        out.push(next_task(c, Duration::from_secs(30)).await.expect("a task"));
    }
    out.sort_by_key(|t| (t.sample_ordinal, t.model.as_ref().unwrap().provider_model_id.clone()));
    out
}

fn success() -> ev::eval_result::Outcome {
    ev::eval_result::Outcome::Success(ev::TaskSuccess::default())
}

fn timeout() -> ev::eval_result::Outcome {
    ev::eval_result::Outcome::Failure(ev::TaskFailure {
        kind: ev::FailureKind::Timeout as i32,
        message: "provider timed out".into(),
        provider_calls: 3,
    })
}

#[tokio::test(flavor = "multi_thread")]
async fn expired_leases_are_retried_and_finally_dead_lettered() {
    let stack = Stack::start(|s| {
        s.lease = Duration::from_millis(1500);
        s.sweep_interval = Duration::from_millis(200);
        s.max_attempts = 3;
    })
    .await;
    let workers = stack.consumer("test-workers", prill_messaging::TASKS_TOPIC);
    let dlq = stack.consumer("test-dlq", prill_messaging::DLQ_TOPIC);
    let (owner, run) = stack.run(2, 1).await;
    let [a, b]: [ev::EvalTask; 2] = tasks(&workers, 2).await.try_into().unwrap();
    assert_eq!((a.attempt, b.attempt), (1, 1));

    // A worker claims `a` and then goes quiet. `b` is never claimed: it
    // could be sitting in a backlog, so it must never be swept.
    stack.claim(&a, "w1", ev::ClaimKind::Started).await;
    let a2 = next_task(&workers, Duration::from_secs(15)).await.expect("a retried");
    assert_eq!((a2.task_id.as_str(), a2.attempt), (a.task_id.as_str(), 2), "the next attempt of a");
    assert_eq!(a2.prompt, a.prompt);

    // Attempt 2 is claimed by another worker and kept alive by heartbeats
    // for longer than a lease: no retry while it's renewed. A heartbeat from
    // the attempt-1 worker doesn't count.
    stack.claim(&a2, "w2", ev::ClaimKind::Started).await;
    for _ in 0..8 {
        stack.claim(&a2, "w2", ev::ClaimKind::Heartbeat).await;
        stack.claim(&a, "w1", ev::ClaimKind::Heartbeat).await;
        assert!(next_task(&workers, Duration::from_millis(400)).await.is_none(), "renewed leases hold");
    }
    // Then w2 goes quiet too: attempt 3, which is also abandoned.
    let a3 = next_task(&workers, Duration::from_secs(15)).await.expect("a retried again");
    assert_eq!(a3.attempt, 3);
    stack.claim(&a3, "w3", ev::ClaimKind::Started).await;

    // After the last attempt the task goes to the dead-letter topic, with
    // the reason in its headers, and not back to the workers.
    let letter =
        tokio::time::timeout(Duration::from_secs(15), dlq.recv()).await.expect("a dead letter").unwrap();
    let dead: ev::EvalTask = prill_messaging::decode(&letter, prill_messaging::EVAL_TASK_TYPE).unwrap();
    assert_eq!((dead.task_id.as_str(), dead.attempt), (a.task_id.as_str(), 3));
    let reason = prill_messaging::header(&letter, prill_messaging::DLQ_REASON_HEADER).unwrap();
    assert!(reason.contains("3 attempts") && reason.contains("w3"), "{reason}");
    assert_eq!(prill_messaging::header(&letter, prill_messaging::DLQ_ATTEMPTS_HEADER).as_deref(), Some("3"));
    assert!(
        next_task(&workers, Duration::from_secs(2)).await.is_none(),
        "no fourth attempt, and b untouched"
    );

    // The stand-in failure result counts like any result: a is failed.
    eventually(Duration::from_secs(15), "a to be dead", || async {
        let (status, kind) = stack.task_status(&a.task_id).await;
        (status == "dead").then_some(kind)
    })
    .await
    .filter(|k| k == "dead_lettered")
    .expect("error kind dead_lettered");
    stack.result(&b, success()).await;
    let r = stack.wait_for(&owner, &run.id, pb::RunStatus::Completed).await;
    assert_eq!((r.succeeded, r.failed, r.total_tasks), (1, 1, 2));

    // A late answer from an earlier attempt changes nothing: the first
    // result recorded for a task wins.
    stack.result(&a, success()).await;
    tokio::time::sleep(Duration::from_secs(1)).await;
    let r = stack.get(&owner, &run.id).await.run.unwrap();
    assert_eq!((r.succeeded, r.failed), (1, 1));

    stack.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn cancelled_runs_stop_at_their_marker_and_errors_can_be_rerun() {
    let redis = TestRedis::start().await;
    let url = redis.url.clone();
    let stack = Stack::start(move |s| s.redis_url = Some(url)).await;
    let workers = stack.consumer("test-workers", prill_messaging::TASKS_TOPIC);
    let results = stack.consumer("test-results", prill_messaging::RESULTS_TOPIC);
    let lifecycle = stack.consumer("test-runs", prill_messaging::RUNS_TOPIC);

    // ---- cancellation ----
    let (owner, run) = stack.run(3, 1).await;
    let t = tasks(&workers, 3).await;
    stack.result(&t[0], success()).await;
    eventually(Duration::from_secs(15), "the first result", || async {
        (stack.get(&owner, &run.id).await.run.unwrap().succeeded == 1).then_some(())
    })
    .await;

    let cancel = |caller: &cat::Caller, run_id: &str| {
        let req = pb::CancelRunRequest { caller: Some(caller.clone()), run_id: run_id.into() };
        let mut client = stack.client.clone();
        async move { client.cancel_run(req).await }
    };
    let stranger = stack.catalog.member("stranger@example.com").await;
    assert_eq!(cancel(&stranger, &run.id).await.unwrap_err().code(), Code::NotFound);
    let r = cancel(&owner, &run.id).await.unwrap().into_inner();
    assert!(
        [pb::RunStatus::Cancelling as i32, pb::RunStatus::Cancelled as i32].contains(&r.status),
        "cancelling at once: {:?}",
        r.status
    );
    cancel(&owner, &run.id).await.expect("cancelling twice is fine");
    let r = stack.wait_for(&owner, &run.id, pb::RunStatus::Cancelled).await;
    assert_eq!((r.succeeded, r.failed, r.cancelled, r.total_tasks), (1, 0, 2, 3));
    assert!(r.finished_at_ms > 0);
    assert_eq!(stack.task_status(&t[1].task_id).await.0, "cancelled");

    // Workers are told through Redis to skip the run's queued tasks.
    let mut conn =
        redis::Client::open(redis.url.as_str()).unwrap().get_multiplexed_async_connection().await.unwrap();
    let flag: Option<String> = redis::cmd("GET")
        .arg(prill_common::flags::run_cancelled(&run.id))
        .query_async(&mut conn)
        .await
        .unwrap();
    assert_eq!(flag.as_deref(), Some("1"));

    // The marker went out in-band, on the run's partition of eval.results,
    // after the result that counted.
    let mut seen = Vec::new();
    while !seen.iter().any(|k: &String| k == prill_messaging::RUN_CONTROL_TYPE) {
        let m =
            tokio::time::timeout(Duration::from_secs(15), results.recv()).await.expect("results").unwrap();
        assert_eq!(m.key(), Some(run.id.as_bytes()));
        seen.push(prill_messaging::event_type(&m).unwrap());
    }
    assert_eq!(seen, [prill_messaging::EVAL_RESULT_TYPE, prill_messaging::RUN_CONTROL_TYPE]);

    // A result that arrives after the marker doesn't count.
    stack.result(&t[1], success()).await;
    tokio::time::sleep(Duration::from_secs(1)).await;
    let r = stack.get(&owner, &run.id).await.run.unwrap();
    assert_eq!((r.succeeded, r.cancelled), (1, 2));
    assert_eq!(stack.task_status(&t[1].task_id).await.0, "cancelled");

    // eval.runs carries RunStarted, then RunFinished(cancelled).
    let finished = loop {
        let e: ev::RunEvent = next(&lifecycle, prill_messaging::RUN_EVENT_TYPE, Duration::from_secs(15))
            .await
            .expect("run event");
        if let Some(ev::run_event::Event::Finished(f)) = e.event {
            break f;
        }
    };
    assert_eq!(finished.outcome, ev::RunOutcome::Cancelled as i32);

    // ---- re-running errors ----
    let (owner, run) = stack.run(3, 2).await;
    let t = tasks(&workers, 6).await;
    let rerun = |run_id: &str| {
        let req = pb::RerunErrorsRequest { caller: Some(owner.clone()), run_id: run_id.into() };
        let mut client = stack.client.clone();
        async move { client.rerun_errors(req).await }
    };
    let err = rerun(&run.id).await.unwrap_err();
    assert_eq!(err.code(), Code::FailedPrecondition, "not finished yet: {err:?}");
    stack.result(&t[0], success()).await;
    stack.result(&t[1], timeout()).await;
    for task in &t[2..] {
        stack.result(task, success()).await;
    }
    let r = stack.wait_for(&owner, &run.id, pb::RunStatus::Completed).await;
    assert_eq!((r.succeeded, r.failed), (5, 1));
    let err = cancel(&owner, &run.id).await.unwrap_err();
    assert_eq!(err.code(), Code::FailedPrecondition, "a finished run can't be cancelled");

    let again = rerun(&run.id).await.unwrap().into_inner();
    assert_eq!(again.retry_of, run.id);
    assert_eq!((again.total_tasks, again.sample_count, again.model_count), (1, 1, 1));
    assert_eq!(again.status, pb::RunStatus::Running as i32);
    let detail = stack.get(&owner, &again.id).await;
    let failed_model = t[1].model.as_ref().unwrap();
    assert_eq!(detail.models.len(), 1);
    assert_eq!(
        (detail.models[0].provider_model_id.as_str(), detail.models[0].total),
        (failed_model.provider_model_id.as_str(), 1)
    );

    // The re-run's one task: the same sample, model and prompt, as a new task.
    let redo = next_task(&workers, Duration::from_secs(15)).await.expect("the re-run task");
    assert_eq!(redo.run_id, again.id);
    assert_ne!(redo.task_id, t[1].task_id);
    assert_eq!(
        (redo.sample_id.as_str(), redo.prompt.as_str()),
        (t[1].sample_id.as_str(), t[1].prompt.as_str())
    );
    assert_eq!(redo.model.as_ref().unwrap().provider_model_id, failed_model.provider_model_id);
    stack.result(&redo, success()).await;
    let r = stack.wait_for(&owner, &again.id, pb::RunStatus::Completed).await;
    assert_eq!((r.succeeded, r.failed, r.total_tasks), (1, 0, 1));
    assert_eq!(
        rerun(&again.id).await.unwrap_err().code(),
        Code::FailedPrecondition,
        "nothing left to re-run"
    );

    // The original run is untouched.
    let r = stack.get(&owner, &run.id).await.run.unwrap();
    assert_eq!((r.succeeded, r.failed), (5, 1));

    stack.stop().await;
}
