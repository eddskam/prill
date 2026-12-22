//! Results service integration tests: a real Postgres, Redpanda and Redis.
//! Each test plays the Orchestrator and the Workers by publishing run
//! events and results to Kafka directly.

use std::time::Duration;

use prill_proto::catalog::v1 as cat;
use prill_proto::events::v1 as ev;
use prill_proto::results::v1 as pb;
use prill_proto::results::v1::results_service_client::ResultsServiceClient;
use prill_testkit::{TestPostgres, TestRedis, TestRedpanda, eventually};
use prost::Message as _;
use tokio_util::sync::CancellationToken;
use tonic::Code;
use tonic::transport::Channel;
use uuid::Uuid;

struct Stack {
    pool: sqlx::PgPool,
    client: ResultsServiceClient<Channel>,
    producer: prill_messaging::rdkafka::producer::FutureProducer,
    redis: TestRedis,
    shutdown: CancellationToken,
    server: tokio::task::JoinHandle<anyhow::Result<()>>,
    _pg: TestPostgres,
    _kafka: TestRedpanda,
}

impl Stack {
    async fn start() -> Self {
        let (pg, kafka, redis) =
            tokio::join!(TestPostgres::start(), TestRedpanda::start(), TestRedis::start());
        let url = pg.create_database("results").await;
        let pool = results::server::connect(&url, 5).await.unwrap();
        results::server::MIGRATOR.run(&pool).await.unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let mut settings = results::config::Settings::new(&kafka.brokers, &redis.url);
        settings.publish_interval = Duration::from_millis(100);
        let shutdown = CancellationToken::new();
        let server = tokio::spawn(results::server::run(listener, pool.clone(), settings, shutdown.clone()));
        let client = eventually(Duration::from_secs(10), "the gRPC server", || async move {
            ResultsServiceClient::connect(format!("http://{addr}")).await.ok()
        })
        .await;
        let producer = prill_messaging::producer(&kafka.brokers, "test").unwrap();
        Stack { pool, client, producer, redis, shutdown, server, _pg: pg, _kafka: kafka }
    }

    async fn send<M: prost::Message>(&self, topic: &str, key: &str, kind: &'static str, msg: &M) {
        let sent = prill_messaging::publish(&self.producer, topic, key, kind, msg).unwrap();
        prill_messaging::delivered(sent).await.unwrap();
    }

    async fn result(&self, r: &ev::EvalResult) {
        self.send(prill_messaging::RESULTS_TOPIC, &r.run_id, prill_messaging::EVAL_RESULT_TYPE, r).await;
    }

    async fn run_event(&self, e: &ev::RunEvent) {
        self.send(prill_messaging::RUNS_TOPIC, &e.run_id, prill_messaging::RUN_EVENT_TYPE, e).await;
    }

    async fn progress(&self, caller: &cat::Caller, run: Uuid) -> Result<pb::RunProgress, tonic::Status> {
        let req = pb::GetRunProgressRequest { caller: Some(caller.clone()), run_id: run.to_string() };
        self.client.clone().get_run_progress(req).await.map(|r| r.into_inner())
    }

    async fn stop(self) {
        self.shutdown.cancel();
        self.server.await.unwrap().unwrap();
    }
}

fn member() -> cat::Caller {
    cat::Caller { user_id: Uuid::now_v7().to_string(), role: cat::Role::Member as i32, expires_at_ms: 0 }
}

fn admin() -> cat::Caller {
    cat::Caller { user_id: Uuid::now_v7().to_string(), role: cat::Role::Admin as i32, expires_at_ms: 0 }
}

fn started(run: Uuid, owner: &cat::Caller, total: u32, models: &[(Uuid, &str, u64, u64)]) -> ev::RunEvent {
    ev::RunEvent {
        run_id: run.to_string(),
        occurred_at_ms: 1,
        event: Some(ev::run_event::Event::Started(ev::RunStarted {
            owner_id: owner.user_id.clone(),
            eval_id: Uuid::now_v7().to_string(),
            eval_name: "arithmetic".into(),
            eval_version: 1,
            dataset_name: "arithmetic".into(),
            total_tasks: total,
            models: models
                .iter()
                .map(|(id, name, price_in, price_out)| ev::RunModelInfo {
                    provider_model_id: id.to_string(),
                    provider: cat::Provider::Mock as i32,
                    model_name: name.to_string(),
                    display_name: name.to_uppercase(),
                    price_in_micros_per_mtok: *price_in,
                    price_out_micros_per_mtok: *price_out,
                    // 0: split total_tasks evenly, as events from before
                    // per-model totals did.
                    total_tasks: 0,
                })
                .collect(),
            created_at_ms: 1,
            judge: None,
            expires_at_ms: 0,
        })),
    }
}

fn finished(run: Uuid, total: u32) -> ev::RunEvent {
    ev::RunEvent {
        run_id: run.to_string(),
        occurred_at_ms: 2,
        event: Some(ev::run_event::Event::Finished(ev::RunFinished {
            outcome: ev::RunOutcome::Completed as i32,
            failure_reason: String::new(),
            total_tasks: total,
        })),
    }
}

fn scored(run: Uuid, model: Uuid, ordinal: u32, passed: bool, latency_ms: u32) -> ev::EvalResult {
    ev::EvalResult {
        task_id: Uuid::now_v7().to_string(),
        run_id: run.to_string(),
        attempt: 1,
        provider_model_id: model.to_string(),
        sample_id: Uuid::now_v7().to_string(),
        worker_id: "w1".into(),
        started_at_ms: 1,
        finished_at_ms: 2,
        outcome: Some(ev::eval_result::Outcome::Success(ev::TaskSuccess {
            output: if passed { "4".into() } else { "5".into() },
            score: Some(ev::Score {
                value: if passed { 1.0 } else { 0.0 },
                passed,
                detail: if passed { String::new() } else { "expected \"4\", got \"5\"".into() },
            }),
            usage: Some(ev::Usage { input_tokens: 100, output_tokens: 10 }),
            latency_ms,
            provider_calls: 1,
            // Ignored unless the run has a judge.
            judge_usage: Some(ev::Usage { input_tokens: 200, output_tokens: 20 }),
        })),
        prompt: format!("What is 2 + 2? (#{ordinal})"),
        expected: Some("4".into()),
        sample_ordinal: ordinal,
    }
}

fn errored(run: Uuid, model: Uuid, ordinal: u32) -> ev::EvalResult {
    let mut r = scored(run, model, ordinal, false, 0);
    r.outcome = Some(ev::eval_result::Outcome::Failure(ev::TaskFailure {
        kind: ev::FailureKind::Timeout as i32,
        message: "provider timed out".into(),
        provider_calls: 3,
    }));
    r
}

#[tokio::test(flavor = "multi_thread")]
async fn results_are_recorded_once_and_aggregated_exactly() {
    let s = Stack::start().await;
    let (owner, stranger, admin) = (member(), member(), admin());
    let run = Uuid::now_v7();
    let (m1, m2) = (Uuid::now_v7(), Uuid::now_v7());

    // Model 1: latencies 10..=90 ms on 9 scored tasks (7 passed, 2 failed),
    // plus 1 timeout. Model 2: 10 passes at 5 ms.
    let mut m1_results: Vec<ev::EvalResult> =
        (0..9).map(|i| scored(run, m1, i, i < 7, (i + 1) * 10)).collect();
    m1_results.push(errored(run, m1, 9));
    let m2_results: Vec<ev::EvalResult> = (0..10).map(|i| scored(run, m2, i, true, 5)).collect();

    // Two results arrive before the run's RunStarted (topics aren't ordered).
    s.result(&m1_results[0]).await;
    s.result(&m1_results[1]).await;
    let early = eventually(Duration::from_secs(30), "early results", || async {
        s.progress(&admin, run).await.ok().filter(|p| p.counts.unwrap().done == 2)
    })
    .await;
    assert_eq!(early.counts.unwrap().total, 2, "total unknown yet: at least what's done");
    let err = s.progress(&owner, run).await.unwrap_err();
    assert_eq!(err.code(), Code::NotFound, "the owner isn't known until RunStarted");

    let mut start = started(run, &owner, 20, &[(m1, "mock-a", 3_000_000, 15_000_000), (m2, "mock-b", 0, 0)]);
    if let Some(ev::run_event::Event::Started(s)) = &mut start.event {
        s.judge = Some(ev::RunModelInfo {
            provider_model_id: Uuid::now_v7().to_string(),
            provider: cat::Provider::Mock as i32,
            model_name: "judge".into(),
            display_name: "Judge".into(),
            price_in_micros_per_mtok: 1_000_000,
            price_out_micros_per_mtok: 5_000_000,
            total_tasks: 0,
        });
    }
    s.run_event(&start).await;
    for r in m1_results.iter().skip(2).chain(&m2_results) {
        s.result(r).await;
    }
    // Redeliveries, one with a different outcome: neither counts.
    s.result(&m1_results[0]).await;
    let mut conflicting = m1_results[3].clone();
    conflicting.outcome = errored(run, m1, 3).outcome;
    s.result(&conflicting).await;
    s.run_event(&finished(run, 20)).await;

    let summary = eventually(Duration::from_secs(30), "the run to complete", || async {
        let req = pb::GetRunSummaryRequest { caller: Some(owner.clone()), run_id: run.to_string() };
        let sum = s.client.clone().get_run_summary(req).await.ok()?.into_inner();
        (sum.progress.as_ref()?.state == pb::RunState::Completed as i32
            && sum.progress.as_ref()?.counts?.done == 20)
            .then_some(sum)
    })
    .await;
    let progress = summary.progress.unwrap();
    let c = progress.counts.unwrap();
    assert_eq!((c.total, c.done, c.passed, c.failed, c.errored), (20, 20, 17, 2, 1));
    assert_eq!(progress.eta_ms, None, "a finished run has no ETA");

    let a = &summary.models[0];
    assert_eq!(
        (a.display_name.as_str(), a.provider),
        ("MOCK-A", cat::Provider::Mock as i32),
        "requested order"
    );
    let ac = a.counts.unwrap();
    assert_eq!((ac.total, ac.passed, ac.failed, ac.errored), (10, 7, 2, 1));
    assert!((a.pass_rate.unwrap() - 7.0 / 9.0).abs() < 1e-9, "errors don't count against the pass rate");
    assert!((a.mean_score.unwrap() - 7.0 / 9.0).abs() < 1e-9);
    assert_eq!((a.latency_p50_ms, a.latency_p95_ms), (Some(50), Some(90)), "exact, over scored tasks only");
    assert_eq!((a.input_tokens, a.output_tokens), (900, 90));
    // 900 × $3/MTok + 90 × $15/MTok = 2,700 + 1,350 micro-USD.
    assert_eq!(a.cost_micros, 4_050);
    assert_eq!(a.errors, vec![pb::ErrorCount { kind: "timeout".into(), count: 1 }]);
    let b = &summary.models[1];
    assert_eq!((b.counts.unwrap().passed, b.cost_micros, b.latency_p95_ms), (10, 0, Some(5)));
    // The judge read 200 and wrote 20 tokens per graded task, at $1/$5 per
    // MTok: m1's 9 graded tasks cost 1,800 + 900, m2's 10 cost 2,000 + 1,000.
    assert_eq!((a.judge_cost_micros, b.judge_cost_micros), (2_700, 3_000));
    assert_eq!((summary.judge_cost_micros, summary.judge_display_name.as_str()), (5_700, "Judge"));
    assert_eq!(summary.cost_micros, 4_050 + 5_700, "the run's total includes its judge");

    // Per-sample results: dataset order, paged, filterable.
    let list = |model: Option<Uuid>, outcome: pb::OutcomeFilter, cursor: String| {
        let req = pb::ListTaskResultsRequest {
            caller: Some(owner.clone()),
            run_id: run.to_string(),
            page: Some(cat::PageRequest { limit: 7, cursor }),
            provider_model_id: model.map(|m| m.to_string()).unwrap_or_default(),
            outcome: outcome as i32,
        };
        let mut client = s.client.clone();
        async move { client.list_task_results(req).await.unwrap().into_inner() }
    };
    let (mut all, mut cursor) = (Vec::new(), String::new());
    loop {
        let page = list(None, pb::OutcomeFilter::All, cursor).await;
        all.extend(page.results);
        if page.next_cursor.is_empty() {
            break;
        }
        cursor = page.next_cursor;
    }
    assert_eq!(all.len(), 20, "every task once, across pages of 7");
    assert!(all.windows(2).all(|w| w[0].sample_ordinal <= w[1].sample_ordinal), "dataset order");
    let first = &all[0];
    assert_eq!(first.prompt, "What is 2 + 2? (#0)");
    assert_eq!(first.expected.as_deref(), Some("4"));
    let errors = list(None, pb::OutcomeFilter::Errored, String::new()).await.results;
    assert_eq!(errors.len(), 1);
    assert_eq!((errors[0].error_kind.as_str(), errors[0].output.as_deref()), ("timeout", None));
    let failed = list(Some(m1), pb::OutcomeFilter::Failed, String::new()).await.results;
    assert_eq!(
        failed.iter().map(|r| r.score_detail.as_str()).collect::<Vec<_>>(),
        ["expected \"4\", got \"5\""; 2]
    );
    assert_eq!(
        list(Some(m2), pb::OutcomeFilter::All, String::new()).await.results.len(),
        7,
        "one page of m2's 10"
    );

    // Private to the owner; admins see everything.
    assert_eq!(s.progress(&stranger, run).await.unwrap_err().code(), Code::NotFound);
    assert!(s.progress(&admin, run).await.is_ok());

    s.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn progress_is_published_as_coalesced_snapshots() {
    let s = Stack::start().await;
    let owner = member();
    let run = Uuid::now_v7();
    let model = Uuid::now_v7();
    const N: u32 = 200;

    let client = redis::Client::open(s.redis.url.as_str()).unwrap();
    let (mut sink, mut stream) = client.get_async_pubsub().await.unwrap().split();
    sink.subscribe(prill_common::progress::channel(run)).await.unwrap();

    s.run_event(&started(run, &owner, N, &[(model, "mock-a", 0, 0)])).await;
    let results: Vec<_> = (0..N).map(|i| scored(run, model, i, i % 4 != 0, 20)).collect();
    futures::future::join_all(results.iter().map(|r| s.result(r))).await;
    s.run_event(&finished(run, N)).await;

    // Read snapshots until the final one.
    let mut snapshots = Vec::new();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    while tokio::time::Instant::now() < deadline {
        use tokio_stream::StreamExt;
        let Ok(Some(msg)) = tokio::time::timeout(Duration::from_secs(5), stream.next()).await else { break };
        let p = pb::RunProgress::decode(msg.get_payload_bytes()).unwrap();
        let done = p.state == pb::RunState::Completed as i32;
        snapshots.push(p);
        if done {
            break;
        }
    }
    let last = snapshots.last().expect("some snapshots");
    assert_eq!(last.state, pb::RunState::Completed as i32);
    let c = last.counts.unwrap();
    assert_eq!((c.total, c.done, c.passed, c.failed), (N, N, 150, 50), "the last snapshot is exact");
    assert!(
        snapshots.len() < (N / 4) as usize,
        "{} snapshots for {N} results: updates are coalesced",
        snapshots.len()
    );
    let done: Vec<u32> = snapshots.iter().map(|p| p.counts.unwrap().done).collect();
    assert!(done.windows(2).all(|w| w[0] <= w[1]), "counts only go up: {done:?}");

    s.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_cancellation_marker_closes_the_run_at_its_place_in_the_stream() {
    let stack = Stack::start().await;
    let owner = member();
    let (run, model) = (Uuid::now_v7(), Uuid::now_v7());
    let mut start = started(run, &owner, 10, &[(model, "mock-a", 0, 0)]);
    // A re-run's models carry their own totals.
    if let Some(ev::run_event::Event::Started(s)) = &mut start.event {
        s.models[0].total_tasks = 10;
    }
    stack.run_event(&start).await;
    for i in 0..3 {
        stack.result(&scored(run, model, i, true, 50)).await;
    }

    // The Orchestrator announces the cancellation on eval.runs too, and that
    // can arrive first. On its own it doesn't close the run: results ahead
    // of the marker on eval.results must still count.
    let announced = ev::RunEvent {
        run_id: run.to_string(),
        occurred_at_ms: 3,
        event: Some(ev::run_event::Event::Finished(ev::RunFinished {
            outcome: ev::RunOutcome::Cancelled as i32,
            failure_reason: String::new(),
            total_tasks: 10,
        })),
    };
    stack.run_event(&announced).await;
    stack.result(&errored(run, model, 3)).await;
    let p = eventually(Duration::from_secs(20), "four results", || async {
        let p = stack.progress(&owner, run).await.ok()?;
        (p.counts.unwrap().done == 4).then_some(p)
    })
    .await;
    assert_eq!(p.state, pb::RunState::Running as i32, "not closed until the marker is read");

    // The marker, then a result that lost the race: it doesn't count.
    let marker = ev::RunControl {
        run_id: run.to_string(),
        occurred_at_ms: 4,
        control: Some(ev::run_control::Control::Cancelled(ev::RunCancelled {})),
    };
    stack
        .send(prill_messaging::RESULTS_TOPIC, &run.to_string(), prill_messaging::RUN_CONTROL_TYPE, &marker)
        .await;
    stack.result(&scored(run, model, 4, true, 50)).await;
    // A replayed marker changes nothing.
    stack
        .send(prill_messaging::RESULTS_TOPIC, &run.to_string(), prill_messaging::RUN_CONTROL_TYPE, &marker)
        .await;
    // Something after it, so we know the late result was read.
    let other = Uuid::now_v7();
    stack.run_event(&started(other, &owner, 1, &[(model, "mock-a", 0, 0)])).await;
    stack.result(&scored(other, model, 0, true, 50)).await;
    eventually(Duration::from_secs(20), "the later run's result", || async {
        let p = stack.progress(&owner, other).await.ok()?;
        (p.counts.unwrap().done == 1).then_some(())
    })
    .await;

    let p = stack.progress(&owner, run).await.unwrap();
    assert_eq!(p.state, pb::RunState::Cancelled as i32);
    let c = p.counts.unwrap();
    assert_eq!(
        (c.total, c.done, c.passed, c.errored),
        (10, 4, 3, 1),
        "the result after the marker didn't count"
    );
    assert_eq!(p.models[0].counts.unwrap().total, 10);
    assert_eq!(p.eta_ms, None);

    stack.stop().await;
}

/// A result for a given sample, with a chosen score.
fn sample_result(
    run: Uuid,
    model: Uuid,
    sample: Uuid,
    ordinal: u32,
    passed: bool,
    score: f64,
) -> ev::EvalResult {
    let mut r = scored(run, model, ordinal, passed, 50);
    r.sample_id = sample.to_string();
    if let Some(ev::eval_result::Outcome::Success(s)) = &mut r.outcome {
        s.score.as_mut().unwrap().value = score;
    }
    r
}

#[tokio::test(flavor = "multi_thread")]
async fn two_runs_compare_sample_by_sample() {
    let s = Stack::start().await;
    let owner = member();
    let (base, candidate) = (Uuid::now_v7(), Uuid::now_v7());
    let (a, b, c) = (Uuid::now_v7(), Uuid::now_v7(), Uuid::now_v7());
    let samples: Vec<Uuid> = (0..7).map(|_| Uuid::now_v7()).collect();
    s.run_event(&started(base, &owner, 7, &[(a, "mock-a", 0, 0), (b, "mock-b", 0, 0)])).await;
    s.run_event(&started(candidate, &owner, 7, &[(a, "mock-a", 0, 0), (c, "mock-c", 0, 0)])).await;

    // Model A, sample by sample (base -> candidate):
    //   #0 passed -> passed     unchanged, delta 0
    //   #1 passed -> failed     regressed, delta -1
    //   #2 failed -> passed     improved,  delta +1
    //   #3 failed -> failed     unchanged, delta +0.4 (a better wrong answer)
    //   #4 errored -> passed    errored, no delta
    //   #5 passed -> (none)     only in base
    //   #6 (none) -> passed     only in candidate
    let base_a = [(0, true, 1.0), (1, true, 1.0), (2, false, 0.0), (3, false, 0.0), (5, true, 1.0)];
    for (i, passed, score) in base_a {
        s.result(&sample_result(base, a, samples[i], i as u32, passed, score)).await;
    }
    let mut e = errored(base, a, 4);
    e.sample_id = samples[4].to_string();
    s.result(&e).await;
    let candidate_a =
        [(0, true, 1.0), (1, false, 0.0), (2, true, 1.0), (3, false, 0.4), (4, true, 1.0), (6, true, 1.0)];
    for (i, passed, score) in candidate_a {
        s.result(&sample_result(candidate, a, samples[i], i as u32, passed, score)).await;
    }
    // Different models on each side, paired by hand: #0 passed -> failed.
    s.result(&sample_result(base, b, samples[0], 0, true, 1.0)).await;
    s.result(&sample_result(candidate, c, samples[0], 0, false, 0.0)).await;
    for (run, n) in [(base, 7), (candidate, 7)] {
        eventually(Duration::from_secs(20), "every result recorded", || async {
            let p = s.progress(&owner, run).await.ok()?;
            (p.counts.unwrap().done == n).then_some(())
        })
        .await;
    }

    let compare = |pairs: Vec<pb::ModelPair>, caller: cat::Caller, candidate_run: Uuid| {
        let req = pb::CompareRunsRequest {
            caller: Some(caller),
            base_run_id: base.to_string(),
            candidate_run_id: candidate_run.to_string(),
            pairs,
        };
        let mut client = s.client.clone();
        async move { client.compare_runs(req).await.map(|r| r.into_inner()) }
    };

    // By default, only the model both runs share.
    let cmp = compare(vec![], owner.clone(), candidate).await.unwrap();
    assert_eq!(cmp.base_models.len(), 2);
    assert_eq!(cmp.candidate_models.len(), 2);
    assert_eq!(cmp.pairs.len(), 1);
    let p = &cmp.pairs[0];
    assert_eq!(
        (p.base_model_id.as_str(), p.candidate_display_name.as_str()),
        (a.to_string().as_str(), "MOCK-A")
    );
    assert_eq!(
        (p.compared, p.regressed, p.improved, p.errored, p.unchanged, p.only_in_base, p.only_in_candidate),
        (5, 1, 1, 1, 2, 1, 1)
    );
    // Over the compared samples each run scored: base 2 of 4, candidate 3 of 5.
    assert_eq!((p.base_pass_rate, p.candidate_pass_rate), (Some(0.5), Some(0.6)));
    // (0 - 1 + 1 + 0.4) / 4
    assert!((p.mean_score_delta.unwrap() - 0.1).abs() < 1e-9);

    // Pairs chosen by hand.
    let pair = |base_model: Uuid, candidate_model: Uuid| pb::ModelPair {
        base_model_id: base_model.to_string(),
        candidate_model_id: candidate_model.to_string(),
    };
    let cmp = compare(vec![pair(b, c), pair(a, a)], owner.clone(), candidate).await.unwrap();
    assert_eq!(cmp.pairs.len(), 2);
    assert_eq!((cmp.pairs[0].compared, cmp.pairs[0].regressed), (1, 1));
    assert_eq!(cmp.pairs[1].compared, 5);
    let err = compare(vec![pair(c, a)], owner.clone(), candidate).await.unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument, "model C isn't in the base run");
    let err = compare(vec![], owner.clone(), base).await.unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument, "a run against itself");
    let err = compare(vec![], member(), candidate).await.unwrap_err();
    assert_eq!(err.code(), Code::NotFound, "someone else's runs");
    assert!(compare(vec![], admin(), candidate).await.is_ok(), "admins see every run");

    // The samples, biggest score change first, then in dataset order.
    let list = |change: pb::Change, limit: u32, cursor: String| {
        let req = pb::ListComparedSamplesRequest {
            caller: Some(owner.clone()),
            base_run_id: base.to_string(),
            candidate_run_id: candidate.to_string(),
            base_model_id: a.to_string(),
            candidate_model_id: a.to_string(),
            change: change as i32,
            page: Some(cat::PageRequest { limit, cursor }),
        };
        let mut client = s.client.clone();
        async move { client.list_compared_samples(req).await.unwrap().into_inner() }
    };
    let mut seen = Vec::new();
    let mut cursor = String::new();
    loop {
        let page = list(pb::Change::Unspecified, 2, cursor).await;
        seen.extend(page.samples.iter().map(|x| (x.sample_ordinal, x.change)));
        if page.next_cursor.is_empty() {
            break;
        }
        cursor = page.next_cursor;
    }
    use pb::Change::{Errored, Improved, Regressed, Unchanged};
    assert_eq!(
        seen,
        vec![
            (1, Regressed as i32),
            (2, Improved as i32),
            (3, Unchanged as i32),
            (0, Unchanged as i32),
            (4, Errored as i32),
        ],
        "#1 and #2 changed by 1, #3 by 0.4, #0 by 0, #4 has no delta"
    );

    let regressed = list(Regressed, 0, String::new()).await.samples;
    assert_eq!(regressed.len(), 1);
    let r = &regressed[0];
    assert_eq!(r.sample_id, samples[1].to_string());
    assert_eq!(r.score_delta, Some(-1.0));
    let (b_side, c_side) = (r.base.as_ref().unwrap(), r.candidate.as_ref().unwrap());
    assert_eq!((b_side.outcome, c_side.outcome), (pb::Outcome::Passed as i32, pb::Outcome::Failed as i32));
    assert_eq!((b_side.output.as_deref(), c_side.output.as_deref()), (Some("4"), Some("5")));
    let errored_samples = list(Errored, 0, String::new()).await.samples;
    assert_eq!(errored_samples[0].base.as_ref().unwrap().error_kind, "timeout");
    assert_eq!(errored_samples[0].score_delta, None);

    s.stop().await;
}

/// Results are recorded in batches. Within one batch, as across batches, a
/// task's first result wins; results of a closed run are ignored; counters
/// add up the whole batch.
#[tokio::test(flavor = "multi_thread")]
async fn a_batch_records_each_task_once_and_skips_closed_runs() {
    let pg = TestPostgres::start().await;
    let pool = results::server::connect(&pg.create_database("results").await, 5).await.unwrap();
    results::server::MIGRATOR.run(&pool).await.unwrap();
    let (open, closed, model) = (Uuid::now_v7(), Uuid::now_v7(), Uuid::now_v7());
    results::repo::apply_run_cancelled(&pool, closed, chrono::Utc::now()).await.unwrap();

    let result = |run: Uuid, task: Uuid, outcome: &'static str, score: f64| results::repo::NewResult {
        task_id: task,
        run_id: run,
        provider_model_id: model,
        sample_id: task,
        sample_ordinal: 0,
        attempt: 1,
        worker_id: "w",
        prompt: "p",
        expected: Some("e"),
        outcome,
        output: Some("o"),
        score: Some(score),
        score_detail: "",
        latency_ms: Some(10),
        input_tokens: 3,
        output_tokens: 2,
        provider_calls: 1,
        judge_input_tokens: 0,
        judge_output_tokens: 0,
        error_kind: None,
        error_message: None,
        finished_at: Some(chrono::Utc::now()),
    };
    let (a, b, c) = (Uuid::now_v7(), Uuid::now_v7(), Uuid::now_v7());
    let batch = [
        result(open, a, "passed", 1.0),
        result(open, a, "failed", 0.0),   // the same task again: ignored
        result(closed, c, "passed", 1.0), // its run is closed: ignored
        result(open, b, "failed", 0.0),
    ];
    let recorded = results::repo::record_results(&pool, &batch).await.unwrap();
    let kept: Vec<bool> = recorded.iter().map(Option::is_some).collect();
    assert_eq!(kept, [true, false, false, true]);
    let again = results::repo::record_results(&pool, &batch[..1]).await.unwrap();
    assert!(again[0].is_none(), "a redelivered result changes nothing");

    let models = results::repo::run_models(&pool, open).await.unwrap();
    assert_eq!(models.len(), 1);
    let m = &models[0];
    assert_eq!((m.passed, m.failed, m.errored, m.score_sum, m.input_tokens), (1, 1, 0, 1.0, 6));
    let stored: i64 = sqlx::query_scalar("SELECT count(*) FROM task_results").fetch_one(&pool).await.unwrap();
    assert_eq!(stored, 2);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_guests_results_are_deleted_once_their_time_is_up() {
    let s = Stack::start().await;
    let (guest, owner, model) = (member(), member(), Uuid::now_v7());
    let (theirs, kept) = (Uuid::now_v7(), Uuid::now_v7());
    let hours_ago = |h: u64| (chrono::Utc::now() - Duration::from_secs(h * 3600)).timestamp_millis();
    for (run, who, expires_at_ms) in [(theirs, &guest, hours_ago(3)), (kept, &owner, 0)] {
        let mut e = started(run, who, 2, &[(model, "mock", 0, 0)]);
        if let Some(ev::run_event::Event::Started(s)) = &mut e.event {
            s.expires_at_ms = expires_at_ms;
        }
        s.run_event(&e).await;
        for i in 0..2 {
            s.result(&scored(run, model, i, true, 10)).await;
        }
    }
    for (run, who) in [(theirs, &guest), (kept, &owner)] {
        eventually(Duration::from_secs(30), "both results", || {
            let p = s.progress(who, run);
            async move { p.await.ok().filter(|p| p.counts.as_ref().is_some_and(|c| c.done == 2)) }
        })
        .await;
    }

    let delete = |hours: u64| {
        let pool = s.pool.clone();
        async move {
            let grace = Duration::from_secs(hours * 3600);
            results::guests::delete_expired(&pool, grace, &CancellationToken::new()).await.unwrap()
        }
    };
    assert_eq!(delete(4).await, 0, "within its grace period");
    assert_eq!(delete(2).await, 1);
    assert_eq!(s.progress(&guest, theirs).await.unwrap_err().code(), Code::NotFound);
    assert_eq!(s.progress(&owner, kept).await.unwrap().counts.unwrap().done, 2);
    let rows: i64 = sqlx::query_scalar("SELECT count(*) FROM task_results").fetch_one(&s.pool).await.unwrap();
    assert_eq!(rows, 2);
    s.stop().await;
}
