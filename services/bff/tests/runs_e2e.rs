//! The whole system in one process: BFF, Catalog, Orchestrator, Results,
//! two Workers and the mock LLM, on a real Postgres, Redpanda and Redis. A
//! run is created over REST, watched live over SSE by many viewers at once,
//! and its results read back.

use std::time::Duration;

use mock_llm::Behaviour;
use prill_testkit::{TestCatalog, TestPostgres, TestRedis, TestRedpanda, arithmetic_jsonl, eventually};
use reqwest::multipart::{Form, Part};
use reqwest::{Client, StatusCode};
use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;

async fn listener() -> (tokio::net::TcpListener, String) {
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = l.local_addr().unwrap().to_string();
    (l, addr)
}

/// A minimal Server-Sent Events reader over a streaming response.
struct EventStream {
    resp: reqwest::Response,
    buf: String,
}

impl EventStream {
    async fn open(http: &Client, url: &str) -> Self {
        let resp = http.get(url).send().await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        assert_eq!(resp.headers()["content-type"], "text/event-stream");
        EventStream { resp, buf: String::new() }
    }

    /// The next `(event, data)`, skipping keep-alive comments; `None` once
    /// the server closes the stream.
    async fn next(&mut self) -> Option<(String, Value)> {
        loop {
            if let Some(end) = self.buf.find("\n\n") {
                let block: String = self.buf.drain(..end + 2).collect();
                let field = |name: &str| {
                    block.lines().find_map(|l| l.strip_prefix(name)).map(|v| v.trim_start().to_owned())
                };
                if let Some(data) = field("data:") {
                    return Some((field("event:").unwrap_or_default(), serde_json::from_str(&data).unwrap()));
                }
                continue;
            }
            match tokio::time::timeout(Duration::from_secs(30), self.resp.chunk()).await {
                Ok(Ok(Some(bytes))) => self.buf.push_str(std::str::from_utf8(&bytes).unwrap()),
                Ok(Ok(None)) => return None,
                Ok(Err(e)) => panic!("stream error: {e}"),
                Err(_) => panic!("no event for 30 s"),
            }
        }
    }

    /// Everything left, until the server closes the stream.
    async fn rest(mut self) -> Vec<(String, Value)> {
        let mut events = Vec::new();
        while let Some(e) = self.next().await {
            events.push(e);
        }
        events
    }
}

async fn redis_subscribers(redis: &redis::Client, channel: &str) -> i64 {
    let mut conn = redis.get_multiplexed_async_connection().await.unwrap();
    let (_, n): (String, i64) =
        redis::cmd("PUBSUB").arg("NUMSUB").arg(channel).query_async(&mut conn).await.unwrap();
    n
}

#[tokio::test(flavor = "multi_thread")]
async fn a_run_is_watched_live_and_its_results_read_back() {
    let (pg, kafka, redis) = tokio::join!(TestPostgres::start(), TestRedpanda::start(), TestRedis::start());
    let catalog = TestCatalog::start(&pg.url("postgres")).await;
    let shutdown = CancellationToken::new();

    // Mock LLM: always right, so every result is predictable.
    let (l, mock_addr) = listener().await;
    let behaviour = Behaviour {
        accuracy: 1.0,
        model_accuracy: Default::default(),
        min_latency: Duration::from_millis(20),
        max_latency: Duration::from_millis(60),
        error_rate: 0.0,
        // For the cancellation at the end: a run that can't finish.
        hang_marker: Some("[hang]".into()),
    };
    tokio::spawn(async move { axum::serve(l, mock_llm::router(behaviour)).await.unwrap() });

    // Orchestrator.
    let pool = orchestrator::server::connect(&pg.create_database("orchestrator").await, 5).await.unwrap();
    orchestrator::server::MIGRATOR.run(&pool).await.unwrap();
    let (l, orch_addr) = listener().await;
    let mut settings = orchestrator::config::Settings::new(&catalog.url, &kafka.brokers);
    settings.poll_interval = Duration::from_millis(200);
    settings.expand_page = 4;
    settings.redis_url = Some(redis.url.clone());
    let orch = tokio::spawn(orchestrator::server::run(l, pool, settings, shutdown.clone()));

    // Results.
    let pool = results::server::connect(&pg.create_database("results").await, 5).await.unwrap();
    results::server::MIGRATOR.run(&pool).await.unwrap();
    let (l, results_addr) = listener().await;
    let mut settings = results::config::Settings::new(&kafka.brokers, &redis.url);
    settings.publish_interval = Duration::from_millis(100);
    let results_server = tokio::spawn(results::server::run(l, pool, settings, shutdown.clone()));

    // BFF.
    let cfg = bff::config::Config {
        http_addr: "127.0.0.1:0".parse().unwrap(),
        metrics_addr: None,
        catalog_url: catalog.url.clone(),
        orchestrator_url: format!("http://{orch_addr}"),
        results_url: format!("http://{results_addr}"),
        redis_url: redis.url.clone(),
        jwt_secret: "test-secret-test-secret-test-secret".into(),
        jwt_ttl_secs: 3600,
        cookie_secure: false,
        max_upload_bytes: 1024 * 1024,
        request_timeout_secs: 30,
        cors_origins: vec!["tauri://localhost".into()],
        web_dir: None,
        signup: true,
        guest_access: true,
        trust_forwarded_for: false,
        sign_ins_per_minute: 0,
        guests_per_hour: 0,
        writes_per_minute: 0,
    };
    let app = bff::app::router(bff::app::state(&cfg).unwrap(), Duration::from_secs(30), None);
    let (l, bff_addr) = listener().await;
    tokio::spawn(async move { axum::serve(l, app).await.unwrap() });
    let api = |path: &str| format!("http://{bff_addr}/api/v1{path}");

    // Two mock models; the second one costs money.
    let (admin, _) = catalog.admin().await;
    let free = catalog.mock_model(&admin, "mock-free").await;
    let paid = catalog.mock_model(&admin, "mock-paid").await;
    catalog
        .client()
        .update_provider_model(prill_proto::catalog::v1::UpdateProviderModelRequest {
            caller: Some(admin.clone()),
            id: paid.id.clone(),
            price_in_micros_per_mtok: Some(3_000_000),
            price_out_micros_per_mtok: Some(15_000_000),
            ..Default::default()
        })
        .await
        .unwrap();

    // A member signs up and sets up an eval over REST.
    let session = || Client::builder().cookie_store(true).build().unwrap();
    let register = |http: Client, email: &'static str| {
        let url = api("/auth/register");
        async move {
            let res = http
                .post(url)
                .json(&json!({"email": email, "password": "password123"}))
                .send()
                .await
                .unwrap();
            assert_eq!(res.status(), StatusCode::CREATED);
        }
    };
    let http = session();
    register(http.clone(), "e2e@example.com").await;
    let form = Form::new()
        .text("name", "arithmetic")
        .part("file", Part::bytes(arithmetic_jsonl(10)).file_name("arithmetic.jsonl"));
    let dv: Value = http.post(api("/datasets")).multipart(form).send().await.unwrap().json().await.unwrap();
    let eval: Value = http
        .post(api("/evals"))
        .json(&json!({
            "name": "arithmetic",
            "dataset_version_id": dv["id"],
            "prompt_template": "Q: {{input}}",
            "scorer": {"type": "exact_match", "config": {}},
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();

    // Bad requests are rejected with the usual error shape.
    let res = http
        .post(api("/runs"))
        .json(&json!({"eval_id": eval["eval_id"], "model_ids": []}))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::BAD_REQUEST);
    assert_eq!(res.json::<Value>().await.unwrap()["error"]["code"], "invalid_argument");

    // Create the run. No Workers yet, so it waits.
    let res = http
        .post(api("/runs"))
        .json(&json!({"eval_id": eval["eval_id"], "model_ids": [free.id, paid.id], "max_output_tokens": 64}))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::CREATED);
    let run: Value = res.json().await.unwrap();
    assert_eq!((run["status"].as_str(), run["total_tasks"].as_u64()), (Some("pending"), Some(20)));
    let run_id = run["id"].as_str().unwrap().to_owned();
    let channel = prill_common::progress::channel(&run_id);

    // Before anything is recorded, summary and results are empty, not 404.
    let summary: Value =
        http.get(api(&format!("/runs/{run_id}/summary"))).send().await.unwrap().json().await.unwrap();
    assert_eq!(summary["progress"]["counts"]["done"], 0);
    let page: Value =
        http.get(api(&format!("/runs/{run_id}/results"))).send().await.unwrap().json().await.unwrap();
    assert_eq!(page["items"], json!([]));

    // Twenty viewers. Each gets the current snapshot straight away...
    let mut viewers = Vec::new();
    for _ in 0..20 {
        let mut stream = EventStream::open(&http, &api(&format!("/runs/{run_id}/events"))).await;
        let (event, first) = stream.next().await.unwrap();
        assert_eq!((event.as_str(), first["state"].as_str()), ("progress", Some("running")));
        assert_eq!(first["counts"]["done"], 0);
        viewers.push(stream);
    }
    // ...and they share a single Redis subscription.
    let redis_client = redis::Client::open(redis.url.as_str()).unwrap();
    eventually(Duration::from_secs(10), "the hub to subscribe", || {
        let (c, ch) = (redis_client.clone(), channel.clone());
        async move { (redis_subscribers(&c, &ch).await == 1).then_some(()) }
    })
    .await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(redis_subscribers(&redis_client, &channel).await, 1, "one subscription for 20 viewers");

    // Start the Workers; every viewer follows the run to the end.
    let workers: Vec<_> = (0..2)
        .map(|_| {
            let mut s = worker::config::Settings::new(&kafka.brokers, format!("http://{mock_addr}"));
            s.concurrency = 2;
            s.redis_url = Some(redis.url.clone());
            s.provider_timeout = Duration::from_secs(2);
            s.provider_max_attempts = 1;
            tokio::spawn(worker::worker::run(s, shutdown.clone()))
        })
        .collect();
    let streams = futures::future::join_all(viewers.into_iter().map(EventStream::rest)).await;
    for events in &streams {
        let (last_event, last) = events.last().expect("events");
        assert_eq!((last_event.as_str(), last), ("end", &json!({"state": "completed"})));
        let progress: Vec<&Value> = events.iter().filter(|(e, _)| e == "progress").map(|(_, d)| d).collect();
        // Each update is newer: more done, or the same count reaching its final state.
        let seen: Vec<(u64, &str)> = progress
            .iter()
            .map(|p| (p["counts"]["done"].as_u64().unwrap(), p["state"].as_str().unwrap()))
            .collect();
        assert!(
            seen.windows(2)
                .all(|w| w[0].0 < w[1].0 || (w[0].0 == w[1].0 && w[0].1 == "running" && w[1].1 != "running")),
            "{seen:?}"
        );
        let final_snapshot = progress.last().unwrap();
        assert_eq!(final_snapshot["state"], "completed");
        assert_eq!(
            final_snapshot["counts"],
            json!({"total": 20, "done": 20, "passed": 20, "failed": 0, "errored": 0})
        );
        assert!(final_snapshot.get("eta_seconds").is_none());
    }
    eventually(Duration::from_secs(10), "the hub to unsubscribe", || {
        let (c, ch) = (redis_client.clone(), channel.clone());
        async move { (redis_subscribers(&c, &ch).await == 0).then_some(()) }
    })
    .await;

    // A viewer arriving after the end gets the final snapshot and `end`.
    let late = EventStream::open(&http, &api(&format!("/runs/{run_id}/events"))).await.rest().await;
    let names: Vec<&str> = late.iter().map(|(e, _)| e.as_str()).collect();
    assert_eq!(names, ["progress", "end"]);

    // Strangers can't watch, read the summary or the results.
    let stranger = session();
    register(stranger.clone(), "stranger@example.com").await;
    for path in ["events", "summary", "results"] {
        let res = stranger.get(api(&format!("/runs/{run_id}/{path}"))).send().await.unwrap();
        assert_eq!(res.status(), StatusCode::NOT_FOUND, "{path}");
    }
    let res = http.get(api("/runs/not-a-uuid/events")).send().await.unwrap();
    assert_eq!(res.status(), StatusCode::BAD_REQUEST);

    // Per-model summary.
    let summary: Value =
        http.get(api(&format!("/runs/{run_id}/summary"))).send().await.unwrap().json().await.unwrap();
    let models = summary["models"].as_array().unwrap();
    assert_eq!(models.len(), 2);
    for (m, name) in models.iter().zip(["mock-free", "mock-paid"]) {
        assert_eq!((m["model_name"].as_str(), m["provider"].as_str()), (Some(name), Some("mock")));
        assert_eq!(m["counts"]["passed"], 10);
        assert_eq!((m["pass_rate"].as_f64(), m["mean_score"].as_f64()), (Some(1.0), Some(1.0)));
        let (p50, p95) = (m["latency_p50_ms"].as_u64().unwrap(), m["latency_p95_ms"].as_u64().unwrap());
        assert!((15..1000).contains(&p50) && p50 <= p95, "p50 {p50} p95 {p95}");
        assert!(m["input_tokens"].as_u64().unwrap() > 0);
    }
    assert_eq!(models[0]["cost_micros"], 0);
    let paid_cost = |m: &Value| {
        (m["input_tokens"].as_u64().unwrap() * 3_000_000 + m["output_tokens"].as_u64().unwrap() * 15_000_000)
            / 1_000_000
    };
    assert_eq!(models[1]["cost_micros"].as_u64(), Some(paid_cost(&models[1])));
    assert_eq!(summary["cost_micros"], models[1]["cost_micros"]);

    // Per-sample results, paged in dataset order.
    let mut rows = Vec::new();
    let mut url = api(&format!("/runs/{run_id}/results?limit=7"));
    loop {
        let page: Value = http.get(&url).send().await.unwrap().json().await.unwrap();
        rows.extend(page["items"].as_array().unwrap().clone());
        match page["next_cursor"].as_str() {
            Some(c) => url = api(&format!("/runs/{run_id}/results?limit=7&cursor={c}")),
            None => break,
        }
    }
    assert_eq!(rows.len(), 20);
    assert_eq!(rows[0]["prompt"], "Q: What is 0 + 0?", "the rendered prompt");
    assert_eq!((rows[3]["expected"].as_str(), rows[3]["output"].as_str()), (Some("2"), Some("2")));
    assert!(rows.iter().all(|r| r["outcome"] == "passed" && r.get("error").is_none()));
    let only_paid: Value = http
        .get(api(&format!("/runs/{run_id}/results?model_id={}&limit=100", paid.id)))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(only_paid["items"].as_array().unwrap().len(), 10);
    let res = http.get(api(&format!("/runs/{run_id}/results?outcome=bogus"))).send().await.unwrap();
    assert_eq!(res.status(), StatusCode::BAD_REQUEST);

    // The Orchestrator agrees, and readiness covers every backend.
    let detail: Value = http.get(api(&format!("/runs/{run_id}"))).send().await.unwrap().json().await.unwrap();
    assert_eq!((detail["status"].as_str(), detail["succeeded"].as_u64()), (Some("completed"), Some(20)));
    let ready: Value =
        http.get(format!("http://{bff_addr}/readyz")).send().await.unwrap().json().await.unwrap();
    assert_eq!(ready, json!({"status": "ok", "catalog": true, "orchestrator": true, "results": true}));

    // A finished run can't be cancelled, and with no errors there's
    // nothing to re-run.
    for action in ["cancel", "rerun-errors"] {
        let res = http.post(api(&format!("/runs/{run_id}/{action}"))).send().await.unwrap();
        assert_eq!(res.status(), StatusCode::CONFLICT, "{action}");
        let res = stranger.post(api(&format!("/runs/{run_id}/{action}"))).send().await.unwrap();
        assert_eq!(res.status(), StatusCode::NOT_FOUND, "{action} by a stranger");
    }

    // Cancelling: a run whose every model call hangs.
    let stuck_eval: Value = http
        .post(api("/evals"))
        .json(&json!({
            "name": "stuck",
            "dataset_version_id": dv["id"],
            "prompt_template": "Q: {{input}} [hang]",
            "scorer": {"type": "exact_match", "config": {}},
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let stuck: Value = http
        .post(api("/runs"))
        .json(&json!({"eval_id": stuck_eval["eval_id"], "model_ids": [free.id]}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let stuck_id = stuck["id"].as_str().unwrap().to_owned();
    let watcher = EventStream::open(&http, &api(&format!("/runs/{stuck_id}/events"))).await;
    eventually(Duration::from_secs(20), "the stuck run to be running", || {
        let (http, url) = (http.clone(), api(&format!("/runs/{stuck_id}")));
        async move {
            let d: Value = http.get(url).send().await.ok()?.json().await.ok()?;
            (d["status"] == "running").then_some(())
        }
    })
    .await;
    let res = http.post(api(&format!("/runs/{stuck_id}/cancel"))).send().await.unwrap();
    assert_eq!(res.status(), StatusCode::OK);
    let cancelling: Value = res.json().await.unwrap();
    assert!(["cancelling", "cancelled"].contains(&cancelling["status"].as_str().unwrap()), "{cancelling}");
    let events = watcher.rest().await;
    assert_eq!(events.last().unwrap(), &("end".to_owned(), json!({"state": "cancelled"})));
    // Results (which ends the stream) and the Orchestrator (which owns the
    // run's status) read the cancellation from Kafka separately, so the run
    // may still say "cancelling" for a moment after the stream ends.
    let detail = eventually(Duration::from_secs(10), "the run to be cancelled", || {
        let (http, url) = (http.clone(), api(&format!("/runs/{stuck_id}")));
        async move {
            let d: Value = http.get(url).send().await.ok()?.json().await.ok()?;
            (d["status"] == "cancelled").then_some(d)
        }
    })
    .await;
    assert_eq!((detail["succeeded"].as_u64(), detail["cancelled"].as_u64()), (Some(0), Some(10)));
    // Cancelled tasks aren't errors: nothing to re-run.
    let res = http.post(api(&format!("/runs/{stuck_id}/rerun-errors"))).send().await.unwrap();
    assert_eq!(res.status(), StatusCode::CONFLICT);

    // Comparing: the same eval again, on the free model only.
    let get_json = |url: String| {
        let http = http.clone();
        async move { http.get(url).send().await.unwrap().json::<Value>().await.unwrap() }
    };
    let again: Value = http
        .post(api("/runs"))
        .json(&json!({"eval_id": eval["eval_id"], "model_ids": [free.id]}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let again_id = again["id"].as_str().unwrap().to_owned();
    eventually(Duration::from_secs(30), "the second run to complete", || {
        let url = api(&format!("/runs/{again_id}/summary"));
        let get_json = &get_json;
        async move { (get_json(url).await["progress"]["state"] == "completed").then_some(()) }
    })
    .await;
    let compare = api(&format!("/runs/{run_id}/compare/{again_id}"));
    let cmp = get_json(compare.clone()).await;
    assert_eq!(
        (cmp["base"]["id"].as_str(), cmp["candidate"]["id"].as_str()),
        (Some(&*run_id), Some(&*again_id))
    );
    assert_eq!(cmp["base_models"].as_array().unwrap().len(), 2);
    // Only the model both runs used is paired by default. The mock is always right.
    let pairs = cmp["pairs"].as_array().unwrap();
    assert_eq!(pairs.len(), 1);
    assert_eq!(pairs[0]["base_model_id"], free.id.as_str());
    assert_eq!(
        (
            &pairs[0]["compared"],
            &pairs[0]["unchanged"],
            &pairs[0]["regressed"],
            &pairs[0]["mean_score_delta"]
        ),
        (&json!(10), &json!(10), &json!(0), &json!(0.0))
    );
    // Any pair can be chosen.
    let cmp = get_json(format!("{compare}?pairs={}:{}", paid.id, free.id)).await;
    assert_eq!(
        (&cmp["pairs"][0]["base_display_name"], &cmp["pairs"][0]["compared"]),
        (&json!("mock-paid"), &json!(10))
    );
    let samples = |query: String| {
        get_json(format!("{compare}/samples?base_model_id={}&candidate_model_id={}{query}", free.id, free.id))
    };
    let page = samples("&change=unchanged&limit=4".into()).await;
    assert_eq!(page["items"].as_array().unwrap().len(), 4);
    let item = &page["items"][0];
    assert_eq!((&item["change"], &item["score_delta"]), (&json!("unchanged"), &json!(0.0)));
    assert_eq!(item["base"]["prompt"], item["candidate"]["prompt"]);
    assert!(page["next_cursor"].is_string());
    assert_eq!(samples("&change=regressed".into()).await["items"], json!([]));
    let res = http
        .get(format!(
            "{compare}/samples?base_model_id={}&candidate_model_id={}&change=worse",
            free.id, free.id
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::BAD_REQUEST);

    // Only two different runs of one dataset version, that the caller may see.
    let res = http.get(api(&format!("/runs/{run_id}/compare/{run_id}"))).send().await.unwrap();
    assert_eq!(res.status(), StatusCode::BAD_REQUEST);
    let res = stranger.get(compare.clone()).send().await.unwrap();
    assert_eq!(res.status(), StatusCode::NOT_FOUND);
    let form = Form::new()
        .text("name", "other")
        .part("file", Part::bytes(arithmetic_jsonl(2)).file_name("other.jsonl"));
    let other_dv: Value =
        http.post(api("/datasets")).multipart(form).send().await.unwrap().json().await.unwrap();
    let other_eval: Value = http
        .post(api("/evals"))
        .json(&json!({
            "name": "other",
            "dataset_version_id": other_dv["id"],
            "prompt_template": "Q: {{input}}",
            "scorer": {"type": "exact_match", "config": {}},
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let other: Value = http
        .post(api("/runs"))
        .json(&json!({"eval_id": other_eval["eval_id"], "model_ids": [free.id]}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let res = http
        .get(api(&format!("/runs/{run_id}/compare/{}", other["id"].as_str().unwrap())))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::CONFLICT);
    assert!(
        res.json::<Value>().await.unwrap()["error"]["message"].as_str().unwrap().contains("dataset version")
    );

    // A guest lands on a run of their own that is already making progress.
    let visitor = session();
    let res = visitor.post(api("/auth/guest")).json(&json!({})).send().await.unwrap();
    assert_eq!(res.status(), StatusCode::CREATED);
    let guest: Value = res.json().await.unwrap();
    let guest_run = guest["run_id"].as_str().expect("a sample run").to_owned();
    let runs: Value = visitor.get(api("/runs")).send().await.unwrap().json().await.unwrap();
    let runs = runs["items"].as_array().unwrap();
    let versions: Vec<_> = runs.iter().map(|r| r["eval_version"].as_u64().unwrap()).collect();
    assert_eq!((runs[0]["id"].as_str(), versions), (Some(guest_run.as_str()), vec![2, 1]));
    assert!(runs.iter().all(|r| r["total_tasks"] == 1000));
    eventually(Duration::from_secs(30), "the sample run to make progress", || {
        let req = visitor.get(api(&format!("/runs/{guest_run}/summary")));
        async move {
            let s: Value = req.send().await.unwrap().json().await.unwrap();
            (s["progress"]["counts"]["passed"].as_u64()? > 0).then_some(())
        }
    })
    .await;
    let res = http.get(api(&format!("/runs/{guest_run}"))).send().await.unwrap();
    assert_eq!(res.status(), StatusCode::NOT_FOUND, "nobody else's");

    shutdown.cancel();
    orch.await.unwrap().unwrap();
    results_server.await.unwrap().unwrap();
    for w in workers {
        w.await.unwrap().unwrap();
    }
}
