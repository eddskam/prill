//! Orchestrator integration tests: a real Postgres (Catalog and Orchestrator
//! databases), a real Catalog, and, where Kafka matters, a real Redpanda.
//! A test stands in for the Workers by reading tasks and writing results.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

use orchestrator::config::{Limits, Settings};
use orchestrator::expander::Expander;
use orchestrator::guests;
use orchestrator::repo;
use orchestrator::service::OrchestratorGrpc;
use prill_messaging::rdkafka::consumer::{Consumer, StreamConsumer};
use prill_proto::catalog::v1 as cat;
use prill_proto::events::v1 as ev;
use prill_proto::orchestrator::v1 as pb;
use prill_proto::orchestrator::v1::orchestrator_service_client::OrchestratorServiceClient;
use prill_proto::orchestrator::v1::orchestrator_service_server::OrchestratorService;
use prill_testkit::{TestCatalog, TestPostgres, TestRedpanda, arithmetic_jsonl, eventually};
use sqlx::PgPool;
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;
use tonic::{Code, Request};

async fn orchestrator_db(pg: &TestPostgres) -> PgPool {
    let url = pg.create_database("orchestrator").await;
    let pool = orchestrator::server::connect(&url, 5).await.unwrap();
    orchestrator::server::MIGRATOR.run(&pool).await.unwrap();
    pool
}

async fn count_tasks(pool: &PgPool, run_id: &str, status: Option<&str>) -> i64 {
    sqlx::query_scalar(
        "SELECT count(*) FROM tasks WHERE run_id = $1::uuid AND ($2::text IS NULL OR status = $2)",
    )
    .bind(run_id)
    .bind(status)
    .fetch_one(pool)
    .await
    .unwrap()
}

fn create_run(caller: &cat::Caller, eval_id: &str, models: &[&cat::ProviderModel]) -> pb::CreateRunRequest {
    pb::CreateRunRequest {
        caller: Some(caller.clone()),
        eval_id: eval_id.into(),
        eval_version: 0,
        provider_model_ids: models.iter().map(|m| m.id.clone()).collect(),
        max_output_tokens: 0,
    }
}

async fn next_task(consumer: &StreamConsumer) -> Option<ev::EvalTask> {
    let msg = tokio::time::timeout(Duration::from_secs(2), consumer.recv()).await.ok()?.unwrap();
    Some(prill_messaging::decode(&msg, prill_messaging::EVAL_TASK_TYPE).unwrap())
}

fn result(task: &ev::EvalTask, outcome: ev::eval_result::Outcome) -> ev::EvalResult {
    ev::EvalResult {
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
    }
}

fn success() -> ev::eval_result::Outcome {
    ev::eval_result::Outcome::Success(ev::TaskSuccess::default())
}

#[tokio::test(flavor = "multi_thread")]
async fn tasks_flow_through_kafka_and_each_result_counts_once() {
    let (pg, kafka) = tokio::join!(TestPostgres::start(), TestRedpanda::start());
    let catalog = TestCatalog::start(&pg.url("postgres")).await;
    let pool = orchestrator_db(&pg).await;

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let mut settings = Settings::new(&catalog.url, &kafka.brokers);
    settings.poll_interval = Duration::from_millis(200);
    settings.expand_page = 3; // 7 samples -> 3 pages
    let shutdown = CancellationToken::new();
    let server = tokio::spawn(orchestrator::server::run(listener, pool.clone(), settings, shutdown.clone()));
    let mut client = OrchestratorServiceClient::connect(format!("http://{addr}")).await.unwrap();

    let owner = catalog.member("owner@example.com").await;
    let (admin, _) = catalog.admin().await;
    let (m1, m2) = (catalog.mock_model(&admin, "mock-a").await, catalog.mock_model(&admin, "mock-b").await);
    let dataset = catalog.upload(&owner, "arithmetic", &arithmetic_jsonl(7)).await;
    let eval = catalog
        .eval(&owner, &dataset.id, "Q: {{input}} [{{metadata.i}}]", cat::ScorerType::ExactMatch, "")
        .await;

    let set_price = |model: &cat::ProviderModel, price_in: u64| {
        let req = cat::UpdateProviderModelRequest {
            caller: Some(admin.clone()),
            id: model.id.clone(),
            price_in_micros_per_mtok: Some(price_in),
            price_out_micros_per_mtok: Some(price_in * 5),
            ..Default::default()
        };
        let mut c = catalog.client();
        async move { c.update_provider_model(req).await.unwrap() }
    };
    set_price(&m2, 3_000_000).await;

    // Watch the run lifecycle topic from the start.
    let run_events = prill_messaging::consumer(&kafka.brokers, "test-run-events", "test").unwrap();
    run_events.subscribe(&[prill_messaging::RUNS_TOPIC]).unwrap();

    let run = client.create_run(create_run(&owner, &eval.eval_id, &[&m1, &m2])).await.unwrap().into_inner();
    // Repricing after creation doesn't change this run.
    set_price(&m2, 9_000_000).await;
    assert_eq!(run.status, pb::RunStatus::Pending as i32);
    assert_eq!((run.sample_count, run.model_count, run.total_tasks), (7, 2, 14));

    // Stand in for the Workers: read every task.
    let consumer = prill_messaging::consumer(&kafka.brokers, "test-workers", "test").unwrap();
    consumer.subscribe(&[prill_messaging::TASKS_TOPIC]).unwrap();
    let mut tasks: HashMap<String, ev::EvalTask> = HashMap::new();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
    while tasks.len() < 14 && tokio::time::Instant::now() < deadline {
        if let Some(t) = next_task(&consumer).await {
            assert!(tasks.insert(t.task_id.clone(), t).is_none(), "a task was published twice");
        }
    }
    assert_eq!(tasks.len(), 14, "one task per sample per model");
    assert!(next_task(&consumer).await.is_none(), "no extra tasks");

    // Tasks are self-contained: rendered prompt, expected answer, scorer.
    let pairs: HashSet<_> = tasks
        .values()
        .map(|t| (t.sample_id.clone(), t.model.as_ref().unwrap().provider_model_id.clone()))
        .collect();
    assert_eq!(pairs.len(), 14);
    let t3 = tasks.values().find(|t| t.sample_ordinal == 3).unwrap();
    assert_eq!(t3.prompt, "Q: What is 3 + 3? [3]");
    assert_eq!(t3.expected.as_deref(), Some("6"));
    assert_eq!(t3.max_output_tokens, 1024);
    let scorer = t3.scorer.as_ref().unwrap();
    assert_eq!(scorer.r#type, cat::ScorerType::ExactMatch as i32);
    assert!(scorer.config_json.contains("case_sensitive"));
    let model = t3.model.as_ref().unwrap();
    assert_eq!(model.provider, cat::Provider::Mock as i32);
    assert!(["mock-a", "mock-b"].contains(&model.model_name.as_str()));
    assert_eq!(count_tasks(&pool, &run.id, Some("queued")).await, 14, "acknowledged tasks are marked queued");

    // Results: one failure, then a success for the same task (a redelivery
    // with a different outcome must not count twice), and three plain
    // duplicates. Only the first result per task counts.
    let producer = prill_messaging::producer(&kafka.brokers, "test").unwrap();
    let mut ordered: Vec<&ev::EvalTask> = tasks.values().collect();
    ordered.sort_by_key(|t| t.task_id.clone());
    let failed = ev::eval_result::Outcome::Failure(ev::TaskFailure {
        kind: ev::FailureKind::Timeout as i32,
        message: "provider timed out".into(),
        provider_calls: 3,
    });
    let mut events = vec![result(ordered[0], failed)];
    events.extend(ordered.iter().map(|t| result(t, success())));
    events.extend(ordered[1..4].iter().map(|t| result(t, success())));
    for e in &events {
        let sent = prill_messaging::publish(
            &producer,
            prill_messaging::RESULTS_TOPIC,
            &e.run_id,
            prill_messaging::EVAL_RESULT_TYPE,
            e,
        )
        .unwrap();
        prill_messaging::delivered(sent).await.unwrap();
    }

    let detail = eventually(Duration::from_secs(30), "the run to complete", || {
        let mut client = client.clone();
        let req = pb::GetRunRequest { caller: Some(owner.clone()), run_id: run.id.clone() };
        async move {
            let d = client.get_run(req).await.unwrap().into_inner();
            (d.run.as_ref().unwrap().status == pb::RunStatus::Completed as i32).then_some(d)
        }
    })
    .await;
    let r = detail.run.unwrap();
    assert_eq!((r.succeeded, r.failed, r.total_tasks), (13, 1, 14));
    assert!(r.started_at_ms > 0 && r.finished_at_ms >= r.started_at_ms);
    assert_eq!(detail.models.len(), 2);
    assert_eq!(detail.models[0].display_name, "mock-a", "models keep the requested order");
    assert!(detail.models.iter().all(|m| m.total == 7));
    assert_eq!(detail.models.iter().map(|m| m.succeeded + m.failed).sum::<u32>(), 14);
    let kind: String = sqlx::query_scalar("SELECT error_kind FROM tasks WHERE id = $1::uuid")
        .bind(&ordered[0].task_id)
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(kind, "timeout");

    // The run's lifecycle went out on eval.runs: RunStarted (models in
    // order, prices as at creation), then RunFinished.
    let mut lifecycle = Vec::new();
    while lifecycle.len() < 2 {
        let msg = tokio::time::timeout(Duration::from_secs(20), run_events.recv())
            .await
            .expect("run events")
            .unwrap();
        let e: ev::RunEvent = prill_messaging::decode(&msg, prill_messaging::RUN_EVENT_TYPE).unwrap();
        assert_eq!(e.run_id, run.id);
        lifecycle.push(e.event.unwrap());
    }
    let ev::run_event::Event::Started(started) = &lifecycle[0] else {
        panic!("RunStarted first: {lifecycle:?}")
    };
    assert_eq!((started.total_tasks, started.owner_id.as_str()), (14, owner.user_id.as_str()));
    let names: Vec<&str> = started.models.iter().map(|m| m.model_name.as_str()).collect();
    assert_eq!(names, ["mock-a", "mock-b"]);
    assert_eq!(started.models[1].price_in_micros_per_mtok, 3_000_000, "the price when the run was created");
    assert_eq!(started.models[1].price_out_micros_per_mtok, 15_000_000);
    let ev::run_event::Event::Finished(finished) = &lifecycle[1] else {
        panic!("then RunFinished: {lifecycle:?}")
    };
    assert_eq!((finished.outcome, finished.total_tasks), (ev::RunOutcome::Completed as i32, 14));

    // Runs are private to their owner; admins see all.
    let other = catalog.member("other@example.com").await;
    let err = client
        .get_run(pb::GetRunRequest { caller: Some(other.clone()), run_id: run.id.clone() })
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::NotFound);
    let list = |caller: cat::Caller| {
        let mut client = client.clone();
        async move {
            client
                .list_runs(pb::ListRunsRequest { caller: Some(caller), page: None, eval_id: String::new() })
                .await
                .unwrap()
                .into_inner()
                .runs
                .len()
        }
    };
    assert_eq!((list(owner).await, list(other).await, list(admin).await), (1, 0, 1));

    shutdown.cancel();
    server.await.unwrap().unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn interrupted_expansion_resumes_without_duplicates() {
    let pg = TestPostgres::start().await;
    let catalog = TestCatalog::start(&pg.url("postgres")).await;
    let pool = orchestrator_db(&pg).await;
    let svc = OrchestratorGrpc::new(
        pool.clone(),
        catalog.client(),
        Arc::new(Notify::new()),
        Arc::new(Notify::new()),
    );

    let owner = catalog.member("owner@example.com").await;
    let (admin, _) = catalog.admin().await;
    let (m1, m2) = (catalog.mock_model(&admin, "mock-a").await, catalog.mock_model(&admin, "mock-b").await);
    let dataset = catalog.upload(&owner, "arithmetic", &arithmetic_jsonl(7)).await;
    let eval = catalog.eval(&owner, &dataset.id, "{{input}}", cat::ScorerType::ExactMatch, "").await;
    let run = svc
        .create_run(Request::new(create_run(&owner, &eval.eval_id, &[&m1, &m2])))
        .await
        .unwrap()
        .into_inner();
    let run_id = run.id.parse().unwrap();

    let expander = |max_pages| Expander {
        pool: pool.clone(),
        catalog: catalog.client(),
        page_size: 3,
        poll_interval: Duration::from_millis(100),
        wakeup: Arc::new(Notify::new()),
        relay_wakeup: Arc::new(Notify::new()),
        max_pages,
    };
    let token = CancellationToken::new();

    // Expand one page, then stop as if the process had crashed.
    let claimed = repo::claim_run_to_expand(&pool).await.unwrap().expect("run to expand");
    expander(Some(1)).expand(claimed, &token).await.unwrap();
    let half = repo::get_run(&pool, run_id, None).await.unwrap().unwrap();
    assert_eq!(half.status, "expanding");
    assert_eq!(half.expanded_samples, 3);
    assert!(half.expansion_cursor.is_some());
    assert_eq!(count_tasks(&pool, &run.id, None).await, 6);

    // After a restart the same run is claimed again and finished from the cursor.
    let claimed = repo::claim_run_to_expand(&pool).await.unwrap().expect("half-expanded run");
    assert_eq!(claimed.id, run_id);
    expander(None).expand(claimed, &token).await.unwrap();
    let done = repo::get_run(&pool, run_id, None).await.unwrap().unwrap();
    assert_eq!((done.status.as_str(), done.expanded_samples, done.total_tasks), ("running", 7, 14));
    assert!(done.started_at.is_some());
    assert_eq!(
        count_tasks(&pool, &run.id, Some("pending")).await,
        14,
        "every task, once, waiting for the relay"
    );
    assert!(repo::claim_run_to_expand(&pool).await.unwrap().is_none(), "nothing left to expand");
}

#[tokio::test(flavor = "multi_thread")]
async fn members_are_held_to_the_servers_run_limits() {
    let pg = TestPostgres::start().await;
    let catalog = TestCatalog::start(&pg.url("postgres")).await;
    let pool = orchestrator_db(&pg).await;
    let svc = OrchestratorGrpc::new(
        pool.clone(),
        catalog.client(),
        Arc::new(Notify::new()),
        Arc::new(Notify::new()),
    )
    .with_limits(Limits {
        max_tasks_per_run: Some(10),
        max_active_runs_per_user: Some(2),
        max_runs_per_user_per_day: Some(3),
    });

    let owner = catalog.member("owner@example.com").await;
    let (admin, _) = catalog.admin().await;
    let (m1, m2) = (catalog.mock_model(&admin, "mock-a").await, catalog.mock_model(&admin, "mock-b").await);
    let dataset = catalog.upload(&owner, "arithmetic", &arithmetic_jsonl(6)).await;
    let eval = catalog.eval(&owner, &dataset.id, "{{input}}", cat::ScorerType::ExactMatch, "").await;
    let start = |caller: &cat::Caller, models: &[&cat::ProviderModel]| {
        let (svc, req) = (svc.clone(), create_run(caller, &eval.eval_id, models));
        async move { svc.create_run(Request::new(req)).await }
    };

    // 6 samples × 2 models = 12 tasks, over the 10 allowed; one model fits.
    let err = start(&owner, &[&m1, &m2]).await.unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);
    assert!(err.message().contains("at most 10"), "{}", err.message());
    start(&owner, &[&m1]).await.unwrap();
    start(&owner, &[&m2]).await.unwrap();

    // Two runs in progress: a third waits until one finishes or is cancelled.
    let err = start(&owner, &[&m1]).await.unwrap_err();
    assert_eq!(err.code(), Code::FailedPrecondition);
    assert!(err.message().contains("2 runs in progress"), "{}", err.message());

    // One finishes: a third may start, the last for the day.
    sqlx::query("UPDATE runs SET status = 'completed'").execute(&pool).await.unwrap();
    start(&owner, &[&m1]).await.unwrap();
    let err = start(&owner, &[&m1]).await.unwrap_err();
    assert_eq!(err.code(), Code::FailedPrecondition);
    assert!(err.message().contains("in the last 24 hours"), "{}", err.message());
    sqlx::query("UPDATE runs SET created_at = now() - interval '25 hours'").execute(&pool).await.unwrap();
    start(&owner, &[&m1]).await.unwrap();

    // Admins aren't limited.
    start(&admin, &[&m1, &m2]).await.unwrap();
    start(&admin, &[&m1, &m2]).await.unwrap();
    start(&admin, &[&m1, &m2]).await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn runs_that_cannot_execute_are_refused_up_front() {
    let pg = TestPostgres::start().await;
    let catalog = TestCatalog::start(&pg.url("postgres")).await;
    let pool = orchestrator_db(&pg).await;
    let svc = OrchestratorGrpc::new(
        pool.clone(),
        catalog.client(),
        Arc::new(Notify::new()),
        Arc::new(Notify::new()),
    );

    let owner = catalog.member("owner@example.com").await;
    let (admin, _) = catalog.admin().await;
    let mock = catalog.mock_model(&admin, "mock-a").await;
    let dataset = catalog.upload(&owner, "arithmetic", &arithmetic_jsonl(3)).await;
    let eval = catalog.eval(&owner, &dataset.id, "{{input}}", cat::ScorerType::ExactMatch, "").await;
    let code = |req: pb::CreateRunRequest| {
        let svc = svc.clone();
        async move { svc.create_run(Request::new(req)).await.unwrap_err() }
    };

    // Same model twice.
    let err = code(create_run(&owner, &eval.eval_id, &[&mock, &mock])).await;
    assert_eq!(err.code(), Code::InvalidArgument);

    // Someone else's eval.
    let stranger = catalog.member("stranger@example.com").await;
    assert_eq!(code(create_run(&stranger, &eval.eval_id, &[&mock])).await.code(), Code::NotFound);

    // A judged eval whose judge has since been disabled.
    let judge = catalog.mock_model(&admin, "judge").await;
    let judge_eval = catalog
        .eval(
            &owner,
            &dataset.id,
            "{{input}}",
            cat::ScorerType::LlmJudge,
            &format!(r#"{{"judge_provider_model_id":"{}","rubric":"Is it right?"}}"#, judge.id),
        )
        .await;
    catalog
        .client()
        .update_provider_model(cat::UpdateProviderModelRequest {
            caller: Some(admin.clone()),
            id: judge.id.clone(),
            enabled: Some(false),
            ..Default::default()
        })
        .await
        .unwrap();
    let err = code(create_run(&owner, &judge_eval.eval_id, &[&mock])).await;
    assert_eq!(err.code(), Code::FailedPrecondition);
    assert!(err.message().starts_with("judge: ") && err.message().contains("disabled"), "{}", err.message());

    // A disabled model.
    catalog
        .client()
        .update_provider_model(cat::UpdateProviderModelRequest {
            caller: Some(admin.clone()),
            id: mock.id.clone(),
            enabled: Some(false),
            ..Default::default()
        })
        .await
        .unwrap();
    let err = code(create_run(&owner, &eval.eval_id, &[&mock])).await;
    assert_eq!(err.code(), Code::FailedPrecondition);
    assert!(err.message().contains("disabled"), "{}", err.message());

    let runs: i64 = sqlx::query_scalar("SELECT count(*) FROM runs").fetch_one(&pool).await.unwrap();
    assert_eq!(runs, 0, "refused runs leave nothing behind");
}

/// Locks and queues one relay batch, as the relay does after Kafka acks it.
async fn publish_batch(pool: &PgPool, batch: i64, window: i64) -> Vec<repo::OutboxRow> {
    let mut tx = pool.begin().await.unwrap();
    let rows = repo::claim_pending_tasks(&mut tx, batch, window).await.unwrap();
    let ids: Vec<_> = rows.iter().map(|r| r.id).collect();
    repo::mark_queued(&mut tx, &ids).await.unwrap();
    tx.commit().await.unwrap();
    rows
}

#[tokio::test(flavor = "multi_thread")]
async fn tasks_carry_limits_and_judge_and_runs_share_the_queue_fairly() {
    let pg = TestPostgres::start().await;
    let catalog = TestCatalog::start(&pg.url("postgres")).await;
    let pool = orchestrator_db(&pg).await;
    let svc = OrchestratorGrpc::new(
        pool.clone(),
        catalog.client(),
        Arc::new(Notify::new()),
        Arc::new(Notify::new()),
    );
    let owner = catalog.member("owner@example.com").await;
    let (admin, _) = catalog.admin().await;
    let mock = catalog.mock_model(&admin, "mock-a").await;
    let judge = catalog.mock_model(&admin, "judge").await;
    let claude = catalog
        .client()
        .create_provider_model(cat::CreateProviderModelRequest {
            caller: Some(admin.clone()),
            provider: cat::Provider::Anthropic as i32,
            model_name: "claude-opus-5-5".into(),
            display_name: "Claude Opus 5.5".into(),
            rpm_limit: 50,
            tpm_limit: 100_000,
            price_in_micros_per_mtok: 4_000_000,
            price_out_micros_per_mtok: 20_000_000,
        })
        .await
        .unwrap()
        .into_inner();

    // A big judged run on a real provider, then a small run started after it.
    let big_data = catalog.upload(&owner, "big", &arithmetic_jsonl(30)).await;
    let small_data = catalog.upload(&owner, "small", &arithmetic_jsonl(3)).await;
    let judged = catalog
        .eval(
            &owner,
            &big_data.id,
            "{{input}}",
            cat::ScorerType::LlmJudge,
            &format!(r#"{{"judge_provider_model_id":"{}","rubric":"Is it right?"}}"#, judge.id),
        )
        .await;
    let exact = catalog.eval(&owner, &small_data.id, "{{input}}", cat::ScorerType::ExactMatch, "").await;
    let create = |eval: &str, model: &cat::ProviderModel| {
        let (svc, req) = (svc.clone(), create_run(&owner, eval, &[model]));
        async move { svc.create_run(Request::new(req)).await.unwrap().into_inner() }
    };
    let big = create(&judged.eval_id, &claude).await;
    let small = create(&exact.eval_id, &mock).await;

    // The judge is fixed at creation, like the models: an admin repricing it
    // later doesn't change this run.
    catalog
        .client()
        .update_provider_model(cat::UpdateProviderModelRequest {
            caller: Some(admin.clone()),
            id: judge.id.clone(),
            price_in_micros_per_mtok: Some(9),
            ..Default::default()
        })
        .await
        .unwrap();
    let expander = Expander {
        pool: pool.clone(),
        catalog: catalog.client(),
        page_size: 100,
        poll_interval: Duration::from_millis(100),
        wakeup: Arc::new(Notify::new()),
        relay_wakeup: Arc::new(Notify::new()),
        max_pages: None,
    };
    let token = CancellationToken::new();
    while let Some(run) = repo::claim_run_to_expand(&pool).await.unwrap() {
        expander.expand(run, &token).await.unwrap();
    }

    // Window 5, batch 4: turns alternate between the runs.
    let first = publish_batch(&pool, 4, 5).await;
    let per_run = |rows: &[repo::OutboxRow], run: &pb::Run| {
        rows.iter().filter(|r| r.run_id.to_string() == run.id).count()
    };
    assert_eq!(
        (per_run(&first, &big), per_run(&first, &small)),
        (2, 2),
        "the small run isn't stuck behind the big one"
    );

    let task = orchestrator::relay::to_event(first.iter().find(|r| r.run_id.to_string() == big.id).unwrap());
    let model = task.model.unwrap();
    assert_eq!(
        (model.provider, model.rpm_limit, model.tpm_limit),
        (cat::Provider::Anthropic as i32, 50, 100_000)
    );
    let task_judge = task.scorer.unwrap().judge.expect("the task names its judge");
    assert_eq!(
        (task_judge.provider_model_id.as_str(), task_judge.model_name.as_str()),
        (judge.id.as_str(), "judge")
    );
    let row = repo::get_run(&pool, big.id.parse().unwrap(), None).await.unwrap().unwrap();
    assert_eq!(repo::JudgeModel::from_row(&row).unwrap().price_in_micros_per_mtok, 0, "priced at creation");
    let small_task =
        orchestrator::relay::to_event(first.iter().find(|r| r.run_id.to_string() == small.id).unwrap());
    assert!(small_task.scorer.unwrap().judge.is_none());

    // Then each run fills its window and stops: 5 of the big run's 30, all
    // 3 of the small run's.
    let mut queued = first.len();
    loop {
        let rows = publish_batch(&pool, 4, 5).await;
        if rows.is_empty() {
            break;
        }
        queued += rows.len();
    }
    assert_eq!(queued, 8);
    assert_eq!(count_tasks(&pool, &big.id, Some("queued")).await, 5);
    assert_eq!(count_tasks(&pool, &small.id, Some("queued")).await, 3);

    // A finished task opens one slot.
    let done = sqlx::query_scalar::<_, uuid::Uuid>(
        "SELECT id FROM tasks WHERE run_id = $1::uuid AND status = 'queued' LIMIT 1",
    )
    .bind(&big.id)
    .fetch_one(&pool)
    .await
    .unwrap();
    let outcome = repo::TaskOutcome { task_id: done, succeeded: true, error_kind: None, error_message: None };
    repo::record_outcome(&pool, &outcome).await.unwrap();
    let next = publish_batch(&pool, 4, 5).await;
    assert_eq!((next.len(), per_run(&next, &big)), (1, 1));

    // Outcomes are recorded in batches: the first outcome for a task wins,
    // within the batch and across batches, and the batch holding a run's
    // last result completes the run exactly once.
    let small_tasks: Vec<uuid::Uuid> =
        sqlx::query_scalar("SELECT id FROM tasks WHERE run_id = $1::uuid ORDER BY id")
            .bind(&small.id)
            .fetch_all(&pool)
            .await
            .unwrap();
    let ok = |task_id| repo::TaskOutcome { task_id, succeeded: true, error_kind: None, error_message: None };
    let bad = |task_id| repo::TaskOutcome {
        task_id,
        succeeded: false,
        error_kind: Some("timeout"),
        error_message: Some("took too long"),
    };
    let recorded = repo::record_outcomes(
        &pool,
        &[ok(small_tasks[0]), bad(small_tasks[0]), bad(small_tasks[1]), ok(done), ok(small_tasks[2])],
    )
    .await
    .unwrap();
    let applied = |run_completed| repo::Recorded::Applied { run_completed };
    assert_eq!(
        recorded,
        [applied(false), repo::Recorded::Duplicate, applied(false), repo::Recorded::Duplicate, applied(true)],
        "one completion, on the run's last task"
    );
    let run = repo::get_run(&pool, small.id.parse().unwrap(), None).await.unwrap().unwrap();
    assert_eq!((run.status.as_str(), run.succeeded, run.failed), ("completed", 2, 1));
    let finished: i64 =
        sqlx::query_scalar("SELECT count(*) FROM run_events WHERE run_id = $1::uuid AND kind = 'finished'")
            .bind(&small.id)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(finished, 1);
    let again = repo::record_outcomes(&pool, &[bad(small_tasks[2])]).await.unwrap();
    assert_eq!(again, [repo::Recorded::Duplicate], "a redelivered batch changes nothing");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_guests_runs_end_and_are_deleted_with_the_guest() {
    let (pg, kafka) = tokio::join!(TestPostgres::start(), TestRedpanda::start());
    let catalog = TestCatalog::start(&pg.url("postgres")).await;
    let pool = orchestrator_db(&pg).await;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let mut settings = Settings::new(&catalog.url, &kafka.brokers);
    settings.poll_interval = Duration::from_millis(200);
    let shutdown = CancellationToken::new();
    let server = tokio::spawn(orchestrator::server::run(listener, pool.clone(), settings, shutdown.clone()));
    let mut client = OrchestratorServiceClient::connect(format!("http://{addr}")).await.unwrap();
    let run_events = prill_messaging::consumer(&kafka.brokers, "test-run-events", "test").unwrap();
    run_events.subscribe(&[prill_messaging::RUNS_TOPIC]).unwrap();

    let (admin, _) = catalog.admin().await;
    let mock = catalog.mock_model(&admin, "mock-a").await;
    let g = catalog.client().create_guest(cat::CreateGuestRequest {}).await.unwrap().into_inner();
    let guest = cat::Caller { user_id: g.id, role: g.role, expires_at_ms: g.expires_at_ms };
    let member = catalog.member("m@example.com").await;
    let mut runs = Vec::new();
    for who in [&guest, &member] {
        let dataset = catalog.upload(who, "arithmetic", &arithmetic_jsonl(3)).await;
        let eval = catalog.eval(who, &dataset.id, "{{input}}", cat::ScorerType::ExactMatch, "").await;
        let run = client.create_run(create_run(who, &eval.eval_id, &[&mock])).await.unwrap().into_inner();

        // Guests can't spend money, even where a provider is set up.
        let real = cat::CreateProviderModelRequest {
            caller: Some(admin.clone()),
            provider: cat::Provider::Anthropic as i32,
            model_name: format!("real-{}", runs.len()),
            display_name: "Real".into(),
            rpm_limit: 1,
            tpm_limit: 1,
            ..Default::default()
        };
        let real = catalog.client().create_provider_model(real).await.unwrap().into_inner();
        if std::ptr::eq(who, &guest) {
            let err = client.create_run(create_run(who, &eval.eval_id, &[&real])).await.unwrap_err();
            assert_eq!(err.code(), Code::FailedPrecondition);
            assert!(err.message().contains("mock models"), "{}", err.message());
        }
        runs.push(run.id);
    }

    // The expiry travels to the Results service with the run.
    let mut expiry = HashMap::new();
    while expiry.len() < 2 {
        let msg = tokio::time::timeout(Duration::from_secs(30), run_events.recv()).await.unwrap().unwrap();
        let e: ev::RunEvent = prill_messaging::decode(&msg, prill_messaging::RUN_EVENT_TYPE).unwrap();
        if let Some(ev::run_event::Event::Started(s)) = e.event {
            expiry.insert(e.run_id, s.expires_at_ms);
        }
    }
    assert_eq!((expiry[&runs[0]], expiry[&runs[1]]), (guest.expires_at_ms, 0));

    // An admin's list isn't full of guests' runs.
    let list = |caller: &cat::Caller| {
        let (mut c, req) =
            (client.clone(), pb::ListRunsRequest { caller: Some(caller.clone()), ..Default::default() });
        async move {
            c.list_runs(req).await.unwrap().into_inner().runs.into_iter().map(|r| r.id).collect::<Vec<_>>()
        }
    };
    assert_eq!(list(&admin).await, [runs[1].clone()]);
    assert_eq!(list(&guest).await, [runs[0].clone()]);

    // Time's up while the run is still going (there are no Workers): it is
    // cancelled first, and deleted once that has gone through.
    sqlx::query("UPDATE runs SET expires_at = now() - interval '2 hours' WHERE expires_at IS NOT NULL")
        .execute(&pool)
        .await
        .unwrap();
    let delete = || {
        let (pool, token) = (pool.clone(), CancellationToken::new());
        async move { guests::delete_expired(&pool, guests::GRACE, guests::STUCK, &token).await.unwrap() }
    };
    assert_eq!(delete().await, 0, "still running");
    assert_eq!(guests::cancel_expired(&pool).await.unwrap(), 1);
    eventually(Duration::from_secs(30), "the cancelled run to be deleted", || {
        let d = delete();
        async move { (d.await == 1).then_some(()) }
    })
    .await;
    assert_eq!(count_tasks(&pool, &runs[0], None).await, 0);
    assert_eq!(count_tasks(&pool, &runs[1], None).await, 3);
    assert_eq!(list(&member).await, [runs[1].clone()]);
    shutdown.cancel();
    server.await.unwrap().unwrap();
}
