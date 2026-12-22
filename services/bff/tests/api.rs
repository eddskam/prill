//! End-to-end tests through the real HTTP API: BFF → gRPC → Catalog →
//! Postgres (container). Only the object store is in-memory.

use std::time::Duration;

use catalog::domain::model::Role;
use catalog::service::CatalogGrpc;
use catalog::storage::DatasetStore;
use prill_testkit::TestRedis;
use reqwest::multipart::{Form, Part};
use reqwest::{Client, StatusCode};
use serde_json::{Value, json};
use testcontainers_modules::postgres::Postgres;
use testcontainers_modules::testcontainers::runners::AsyncRunner;
use testcontainers_modules::testcontainers::{ContainerAsync, ImageExt};

const MAX_UPLOAD: usize = 32 * 1024;
const PASSWORD: &str = "password123";

struct Stack {
    base: String,
    pool: sqlx::PgPool,
    _pg: ContainerAsync<Postgres>,
}

impl Stack {
    async fn start() -> Self {
        Self::start_with(|_| ()).await
    }

    /// With changes to the BFF's settings.
    async fn start_with(configure: impl FnOnce(&mut bff::config::Config)) -> Self {
        let pg = Postgres::default().with_tag("16.6-alpine").start().await.unwrap();
        let port = pg.get_host_port_ipv4(5432).await.unwrap();
        let pool =
            catalog::server::connect(&format!("postgres://postgres:postgres@127.0.0.1:{port}/postgres"), 5)
                .await
                .unwrap();
        catalog::server::MIGRATOR.run(&pool).await.unwrap();

        let grpc = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let grpc_addr = grpc.local_addr().unwrap();
        let svc = CatalogGrpc::new(pool.clone(), DatasetStore::in_memory(), MAX_UPLOAD);
        tokio::spawn(catalog::server::serve(grpc, svc, std::future::pending()));

        let mut cfg = bff::config::Config {
            http_addr: "127.0.0.1:0".parse().unwrap(),
            metrics_addr: None,
            catalog_url: format!("http://{grpc_addr}"),
            // No Orchestrator in this stack: readiness reports it as down.
            orchestrator_url: "http://127.0.0.1:9".into(),
            results_url: "http://127.0.0.1:9".into(),
            redis_url: "redis://127.0.0.1:9".into(),
            jwt_secret: "test-secret-test-secret-test-secret".into(),
            jwt_ttl_secs: 3600,
            cookie_secure: false,
            max_upload_bytes: MAX_UPLOAD,
            request_timeout_secs: 30,
            cors_origins: vec!["tauri://localhost".into()],
            web_dir: None,
            signup: true,
            guest_access: false,
            trust_forwarded_for: false,
            sign_ins_per_minute: 0,
            guests_per_hour: 0,
            writes_per_minute: 0,
        };
        configure(&mut cfg);
        let state = bff::app::state(&cfg).unwrap();
        let app = bff::app::router(state, Duration::from_secs(30), cfg.web_dir.as_deref())
            .into_make_service_with_connect_info::<std::net::SocketAddr>();
        let http = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", http.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(http, app).await.unwrap() });
        Self { base, pool, _pg: pg }
    }

    fn url(&self, path: &str) -> String {
        format!("{}{path}", self.base)
    }

    /// A browser-like client that keeps cookies.
    fn browser() -> Client {
        Client::builder().cookie_store(true).build().unwrap()
    }

    async fn register(&self, client: &Client, email: &str) -> Value {
        let res = client
            .post(self.url("/api/v1/auth/register"))
            .json(&json!({ "email": email, "password": PASSWORD }))
            .send()
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::CREATED);
        res.json().await.unwrap()
    }

    async fn admin_client(&self) -> Client {
        let email = format!("admin-{}@example.com", uuid::Uuid::now_v7());
        let hash = catalog::domain::password::hash(PASSWORD.into()).await.unwrap();
        catalog::repo::users::insert(&self.pool, uuid::Uuid::now_v7(), &email, &hash, Role::Admin.as_str())
            .await
            .unwrap();
        let c = Self::browser();
        let res = c
            .post(self.url("/api/v1/auth/login"))
            .json(&json!({ "email": email, "password": PASSWORD }))
            .send()
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        c
    }

    async fn upload_new(&self, client: &Client, name: &str, body: Vec<u8>) -> reqwest::Response {
        let form = Form::new()
            .text("name", name.to_owned())
            .text("description", "from tests")
            .part("file", Part::bytes(body).file_name("data.jsonl"));
        client.post(self.url("/api/v1/datasets")).multipart(form).send().await.unwrap()
    }
}

fn jsonl(n: usize) -> Vec<u8> {
    (0..n).map(|i| format!("{{\"input\":\"q{i}\",\"expected\":\"a{i}\"}}\n")).collect::<String>().into_bytes()
}

async fn error_code(res: reqwest::Response) -> (StatusCode, String) {
    let status = res.status();
    let body: Value = res.json().await.unwrap();
    (status, body["error"]["code"].as_str().unwrap_or_default().to_owned())
}

#[tokio::test]
async fn session_cookie_and_bearer_token_both_authenticate() {
    let s = Stack::start().await;
    let browser = Stack::browser();

    let res = browser.get(s.url("/api/v1/auth/me")).send().await.unwrap();
    assert_eq!(error_code(res).await, (StatusCode::UNAUTHORIZED, "unauthenticated".into()));

    let session = s.register(&browser, "ada@example.com").await;
    assert_eq!(session["user"]["role"], "member");
    assert_eq!(session["token_type"], "Bearer");

    // The cookie alone is enough for a browser.
    let me: Value = browser.get(s.url("/api/v1/auth/me")).send().await.unwrap().json().await.unwrap();
    assert_eq!(me["email"], "ada@example.com");

    // A cookieless API client uses the bearer token.
    let token = session["access_token"].as_str().unwrap();
    let api = Client::new();
    let res = api.get(s.url("/api/v1/auth/me")).bearer_auth(token).send().await.unwrap();
    assert_eq!(res.status(), StatusCode::OK);
    let res = api.get(s.url("/api/v1/auth/me")).bearer_auth(format!("{token}x")).send().await.unwrap();
    assert_eq!(res.status(), StatusCode::UNAUTHORIZED);

    // Logout clears the cookie.
    let res = browser.post(s.url("/api/v1/auth/logout")).send().await.unwrap();
    assert_eq!(res.status(), StatusCode::NO_CONTENT);
    let res = browser.get(s.url("/api/v1/auth/me")).send().await.unwrap();
    assert_eq!(res.status(), StatusCode::UNAUTHORIZED);

    // Login works, wrong password doesn't, duplicates are rejected.
    let res = browser
        .post(s.url("/api/v1/auth/login"))
        .json(&json!({ "email": "ada@example.com", "password": "wrong-password" }))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::UNAUTHORIZED);
    let res = Stack::browser()
        .post(s.url("/api/v1/auth/register"))
        .json(&json!({ "email": "ADA@example.com", "password": PASSWORD }))
        .send()
        .await
        .unwrap();
    assert_eq!(error_code(res).await, (StatusCode::CONFLICT, "already_exists".into()));
}

#[tokio::test]
async fn the_desktop_app_calls_the_api_cross_origin_with_a_token() {
    let s = Stack::start().await;
    let api = Client::new();

    // The app checks which API a server speaks before connecting.
    let v: Value = api.get(s.url("/api/v1/version")).send().await.unwrap().json().await.unwrap();
    assert_eq!((v["name"].as_str(), v["api"].as_u64()), (Some("prill"), Some(1)));

    let preflight = |origin: &'static str| {
        api.request(reqwest::Method::OPTIONS, s.url("/api/v1/auth/me"))
            .header("origin", origin)
            .header("access-control-request-method", "GET")
            .header("access-control-request-headers", "authorization")
            .send()
    };
    // The desktop app's origin may send a bearer token, never cookies...
    let res = preflight("tauri://localhost").await.unwrap();
    assert!(res.status().is_success(), "{}", res.status());
    let h = res.headers();
    assert_eq!(h["access-control-allow-origin"], "tauri://localhost");
    assert!(h["access-control-allow-headers"].to_str().unwrap().contains("authorization"));
    assert!(h.get("access-control-allow-credentials").is_none());
    // ...and any other origin gets nothing to work with.
    let res = preflight("https://evil.example").await.unwrap();
    assert!(res.headers().get("access-control-allow-origin").is_none());

    let session = s.register(&Stack::browser(), "desk@example.com").await;
    let res = api
        .get(s.url("/api/v1/auth/me"))
        .header("origin", "tauri://localhost")
        .bearer_auth(session["access_token"].as_str().unwrap())
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK);
    assert_eq!(res.headers()["access-control-allow-origin"], "tauri://localhost");
}

#[tokio::test]
async fn responses_carry_request_ids_and_typed_errors() {
    let s = Stack::start().await;
    let res = Client::new().get(s.url("/healthz")).send().await.unwrap();
    assert!(res.headers().contains_key("x-request-id"));

    let res = Client::new().get(s.url("/readyz")).send().await.unwrap();
    assert_eq!(res.status(), StatusCode::SERVICE_UNAVAILABLE);
    let body: Value = res.json().await.unwrap();
    assert_eq!(
        body,
        json!({ "status": "degraded", "catalog": true, "orchestrator": false, "results": false })
    );

    // Unknown JSON fields are rejected rather than silently ignored.
    let res = Client::new()
        .post(s.url("/api/v1/auth/register"))
        .json(&json!({ "email": "a@example.com", "password": PASSWORD, "role": "admin" }))
        .send()
        .await
        .unwrap();
    assert_eq!(error_code(res).await, (StatusCode::UNPROCESSABLE_ENTITY, "invalid_argument".into()));

    let res = Client::new().get(s.url("/api/v1/datasets?limit=lots")).send().await.unwrap();
    assert_eq!(res.status(), StatusCode::UNAUTHORIZED, "auth is checked before query parsing");
}

#[tokio::test]
async fn provider_models_require_admin_to_change() {
    let s = Stack::start().await;
    let member = Stack::browser();
    s.register(&member, "m@example.com").await;
    let admin = s.admin_client().await;

    let body = json!({
        "provider": "anthropic", "model_name": "claude-haiku-5-5",
        "rpm_limit": 500, "tpm_limit": 200000,
        "price_in_micros_per_mtok": 1000000, "price_out_micros_per_mtok": 5000000
    });
    let res = member.post(s.url("/api/v1/provider-models")).json(&body).send().await.unwrap();
    assert_eq!(error_code(res).await, (StatusCode::FORBIDDEN, "permission_denied".into()));

    let res = admin.post(s.url("/api/v1/provider-models")).json(&body).send().await.unwrap();
    assert_eq!(res.status(), StatusCode::CREATED);
    let model: Value = res.json().await.unwrap();
    assert_eq!(model["provider"], "anthropic");

    let id = model["id"].as_str().unwrap();
    let res = admin
        .patch(s.url(&format!("/api/v1/provider-models/{id}")))
        .json(&json!({ "enabled": false }))
        .send()
        .await
        .unwrap();
    assert_eq!(res.json::<Value>().await.unwrap()["enabled"], false);

    let list: Vec<Value> =
        member.get(s.url("/api/v1/provider-models")).send().await.unwrap().json().await.unwrap();
    assert!(list.iter().all(|m| m["id"] != id), "disabled models are hidden by default");
}

#[tokio::test]
async fn datasets_upload_version_and_page_samples() {
    let s = Stack::start().await;
    let c = Stack::browser();
    s.register(&c, "ada@example.com").await;

    let res = s.upload_new(&c, "arith", jsonl(15)).await;
    assert_eq!(res.status(), StatusCode::CREATED);
    let v1: Value = res.json().await.unwrap();
    assert_eq!((v1["version"].as_u64(), v1["sample_count"].as_u64()), (Some(1), Some(15)));
    let dataset_id = v1["dataset_id"].as_str().unwrap();

    let form = Form::new().part("file", Part::bytes(jsonl(3)).file_name("v2.jsonl"));
    let res = c
        .post(s.url(&format!("/api/v1/datasets/{dataset_id}/versions")))
        .multipart(form)
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::CREATED);

    let detail: Value =
        c.get(s.url(&format!("/api/v1/datasets/{dataset_id}"))).send().await.unwrap().json().await.unwrap();
    assert_eq!(detail["dataset"]["latest_version"], 2);
    assert_eq!(detail["versions"].as_array().unwrap().len(), 2);

    let page1: Value = c
        .get(s.url(&format!("/api/v1/dataset-versions/{}/samples?limit=10", v1["id"].as_str().unwrap())))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(page1["items"].as_array().unwrap().len(), 10);
    assert_eq!(page1["items"][0]["metadata"], json!({}));
    let cursor = page1["next_cursor"].as_str().unwrap();
    let page2: Value = c
        .get(s.url(&format!(
            "/api/v1/dataset-versions/{}/samples?limit=10&cursor={cursor}",
            v1["id"].as_str().unwrap()
        )))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(page2["items"].as_array().unwrap().len(), 5);
    assert!(page2.get("next_cursor").is_none());

    let list: Value = c.get(s.url("/api/v1/datasets")).send().await.unwrap().json().await.unwrap();
    assert_eq!(list["items"][0]["name"], "arith");
}

#[tokio::test]
async fn bad_uploads_map_to_http_errors() {
    let s = Stack::start().await;
    let c = Stack::browser();
    s.register(&c, "ada@example.com").await;

    let res = s.upload_new(&c, "bad", b"{\"input\":\"ok\"}\nnot json\n".to_vec()).await;
    let status = res.status();
    let body: Value = res.json().await.unwrap();
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(body["error"]["message"].as_str().unwrap().contains("line 2"));

    let res = s.upload_new(&c, "huge", jsonl(MAX_UPLOAD / 20)).await;
    assert_eq!(res.status(), StatusCode::PAYLOAD_TOO_LARGE);

    // File before name: the header can't be built.
    let form = Form::new().part("file", Part::bytes(jsonl(1)).file_name("a.jsonl")).text("name", "late");
    let res = c.post(s.url("/api/v1/datasets")).multipart(form).send().await.unwrap();
    assert_eq!(res.status(), StatusCode::BAD_REQUEST);

    s.upload_new(&c, "dup", jsonl(1)).await;
    let res = s.upload_new(&c, "dup", jsonl(1)).await;
    assert_eq!(res.status(), StatusCode::CONFLICT);

    let res = c.get(s.url("/api/v1/datasets/not-a-uuid")).send().await.unwrap();
    assert_eq!(res.status(), StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn evals_create_version_and_snapshot() {
    let s = Stack::start().await;
    let c = Stack::browser();
    s.register(&c, "ada@example.com").await;
    let v1: Value = s.upload_new(&c, "qa", jsonl(4)).await.json().await.unwrap();
    let dv = v1["id"].as_str().unwrap();

    let res = c
        .post(s.url("/api/v1/evals"))
        .json(&json!({
            "name": "qa-exact",
            "dataset_version_id": dv,
            "prompt_template": "Answer: {{input}}",
            "scorer": { "type": "exact_match", "config": { "case_sensitive": false } }
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::CREATED);
    let ev: Value = res.json().await.unwrap();
    assert_eq!(ev["scorer"]["type"], "exact_match");
    assert_eq!(ev["scorer"]["config"], json!({ "case_sensitive": false, "trim_whitespace": true }));
    let eval_id = ev["eval_id"].as_str().unwrap();

    let res = c
        .post(s.url(&format!("/api/v1/evals/{eval_id}/versions")))
        .json(&json!({
            "dataset_version_id": dv,
            "prompt_template": "Q: {{input}}",
            "scorer": { "type": "regex", "config": { "pattern": "^a\\d+$" } }
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::CREATED);

    let snap: Value = c
        .get(s.url(&format!("/api/v1/evals/{eval_id}/snapshot")))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(snap["eval_version"]["version"], 2);
    assert_eq!(snap["dataset_name"], "qa");
    let pinned: Value = c
        .get(s.url(&format!("/api/v1/evals/{eval_id}/snapshot?version=1")))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(pinned["eval_version"]["scorer"]["type"], "exact_match");

    // Another user sees nothing.
    let bob = Stack::browser();
    s.register(&bob, "bob@example.com").await;
    let res = bob.get(s.url(&format!("/api/v1/evals/{eval_id}"))).send().await.unwrap();
    assert_eq!(res.status(), StatusCode::NOT_FOUND);

    // Validation errors surface as 400 with the Catalog's message.
    let res = c
        .post(s.url("/api/v1/evals"))
        .json(&json!({
            "name": "bad", "dataset_version_id": dv, "prompt_template": "no placeholder",
            "scorer": { "type": "exact_match" }
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn prompt_preview_renders_like_the_orchestrator() {
    let s = Stack::start().await;
    let c = Stack::browser();
    s.register(&c, "ada@example.com").await;
    let body = (0..5)
        .map(|i| {
            format!(
                "{{\"input\":\"q{i}\",\"expected\":\"a{i}\",\"metadata\":{{\"topic\":\"t{i}\",\"n\":{i}}}}}\n"
            )
        })
        .collect::<String>();
    let v: Value = s.upload_new(&c, "qa", body.into_bytes()).await.json().await.unwrap();
    let dv = v["id"].as_str().unwrap();
    let preview = |template: &str, limit: Option<u32>| {
        let req = c
            .post(s.url("/api/v1/evals/preview"))
            .json(&json!({ "dataset_version_id": dv, "prompt_template": template, "limit": limit }));
        async move { req.send().await.unwrap() }
    };

    let res = preview("[{{metadata.topic}} #{{ metadata.n }}] {{input}} ({{metadata.missing}})", None).await;
    assert_eq!(res.status(), StatusCode::OK);
    let p: Value = res.json().await.unwrap();
    let items = p["items"].as_array().unwrap();
    assert_eq!(items.len(), 3, "three samples by default");
    assert_eq!(items[1], json!({ "sample_ordinal": 1, "prompt": "[t1 #1] q1 ()", "expected": "a1" }));
    let p: Value = preview("{{input}}", Some(50)).await.json().await.unwrap();
    assert_eq!(p["items"].as_array().unwrap().len(), 5, "at most 10, and only what exists");

    // The same validation as creating an eval.
    let (status, code) = error_code(preview("{{inptu}}", None).await).await;
    assert_eq!((status, code.as_str()), (StatusCode::BAD_REQUEST, "invalid_argument"));
    // Someone else's dataset doesn't exist for you.
    let bob = Stack::browser();
    s.register(&bob, "bob@example.com").await;
    let res = bob
        .post(s.url("/api/v1/evals/preview"))
        .json(&json!({ "dataset_version_id": dv, "prompt_template": "{{input}}" }))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn serves_the_web_app_with_client_routes_and_cache_headers() {
    let dir = std::env::temp_dir().join(format!("prill-web-{}", uuid::Uuid::now_v7()));
    std::fs::create_dir_all(dir.join("assets")).unwrap();
    std::fs::write(dir.join("index.html"), "<!doctype html><div id=root></div>").unwrap();
    std::fs::write(dir.join("assets/app-3f9a.js"), "console.log(1)").unwrap();
    let s = Stack::start_with(|c| c.web_dir = Some(dir.clone())).await;
    let http = Client::new();
    let get = |path: &str| http.get(s.url(path)).send();

    for path in ["/", "/runs/0195b3c2-1234", "/datasets?cursor=x"] {
        let res = get(path).await.unwrap();
        assert_eq!(res.status(), StatusCode::OK, "{path}");
        assert_eq!(res.headers()["cache-control"], "no-cache", "{path}");
        assert!(res.text().await.unwrap().contains("id=root"), "{path} is the app");
    }
    let res = get("/assets/app-3f9a.js").await.unwrap();
    assert_eq!(res.status(), StatusCode::OK);
    assert_eq!(res.headers()["cache-control"], "public, max-age=31536000, immutable");
    assert_eq!(get("/assets/gone-1234.js").await.unwrap().status(), StatusCode::NOT_FOUND);

    // The API and health checks are untouched; unknown API paths stay JSON.
    assert_eq!(get("/healthz").await.unwrap().status(), StatusCode::OK);
    let (status, code) = error_code(get("/api/v1/no-such-thing").await.unwrap()).await;
    assert_eq!((status, code.as_str()), (StatusCode::NOT_FOUND, "not_found"));
    let (status, code) = error_code(get("/api/v1/runs").await.unwrap()).await;
    assert_eq!((status, code.as_str()), (StatusCode::UNAUTHORIZED, "unauthenticated"));
    std::fs::remove_dir_all(&dir).unwrap();
}

/// Signs in as nobody, from the address a proxy would report.
async fn guess(s: &Stack, forwarded: &str) -> reqwest::Response {
    Client::new()
        .post(s.url("/api/v1/auth/login"))
        .header("x-forwarded-for", forwarded)
        .json(&json!({ "email": "nobody@example.com", "password": "wrong-password" }))
        .send()
        .await
        .unwrap()
}

#[tokio::test]
async fn rate_limits_count_each_client_on_its_own() {
    let redis = TestRedis::start().await;
    let s = Stack::start_with(|c| {
        c.redis_url = redis.url.clone();
        c.trust_forwarded_for = true;
        c.sign_ins_per_minute = 3;
        c.writes_per_minute = 2;
    })
    .await;

    // Claiming other addresses doesn't help: the proxy's entry comes last.
    for i in 0..3 {
        let res = guess(&s, &format!("10.9.9.{i}, 203.0.113.7")).await;
        assert_eq!(res.status(), StatusCode::UNAUTHORIZED);
    }
    let res = guess(&s, "10.9.9.9, 203.0.113.7").await;
    let wait: u64 = res.headers()["retry-after"].to_str().unwrap().parse().unwrap();
    assert!((1..=60).contains(&wait), "{wait}");
    assert_eq!(error_code(res).await, (StatusCode::TOO_MANY_REQUESTS, "rate_limited".into()));
    assert_eq!(guess(&s, "203.0.113.8").await.status(), StatusCode::UNAUTHORIZED);

    // Signing up shares that count; other changes have their own, and
    // reading and signing out have none.
    let c = Stack::browser();
    s.register(&c, "ada@example.com").await;
    let uploads =
        [("a", StatusCode::CREATED), ("b", StatusCode::CREATED), ("c", StatusCode::TOO_MANY_REQUESTS)];
    for (name, expected) in uploads {
        assert_eq!(s.upload_new(&c, name, jsonl(1)).await.status(), expected);
    }
    for _ in 0..5 {
        let res = c.get(s.url("/api/v1/datasets")).send().await.unwrap();
        assert_eq!(res.status(), StatusCode::OK);
    }
    let res = c.post(s.url("/api/v1/auth/logout")).send().await.unwrap();
    assert!(res.status().is_success(), "{}", res.status());
}

#[tokio::test]
async fn an_unreachable_redis_does_not_lock_anyone_out() {
    let s = Stack::start_with(|c| c.sign_ins_per_minute = 1).await;
    for _ in 0..2 {
        assert_eq!(guess(&s, "203.0.113.7").await.status(), StatusCode::UNAUTHORIZED);
    }
}

#[tokio::test]
async fn a_server_can_take_guests_but_no_new_accounts() {
    let s = Stack::start_with(|c| {
        c.signup = false;
        c.guest_access = true;
    })
    .await;
    let options: Value =
        Client::new().get(s.url("/api/v1/auth/options")).send().await.unwrap().json().await.unwrap();
    assert_eq!(options, json!({ "signup": false, "guest": true }));
    let credentials = json!({ "email": "new@example.com", "password": PASSWORD });
    let res = Client::new().post(s.url("/api/v1/auth/register")).json(&credentials).send().await.unwrap();
    assert_eq!(res.status(), StatusCode::FORBIDDEN);
    s.admin_client().await;

    // Another site's form can't open a guest account in a visitor's browser.
    let res = Client::new().post(s.url("/api/v1/auth/guest")).body("{}").send().await.unwrap();
    assert!(res.status().is_client_error(), "{}", res.status());

    // There is no Orchestrator here, so no sample runs: still a usable space.
    let c = Stack::browser();
    let res = c.post(s.url("/api/v1/auth/guest")).json(&json!({})).send().await.unwrap();
    assert_eq!(res.status(), StatusCode::CREATED);
    let cookie = res.headers()["set-cookie"].to_str().unwrap().to_owned();
    let session: Value = res.json().await.unwrap();
    // The session outlasts the usual hour: a guest can't sign in again.
    let lifetime = session["expires_in"].as_u64().unwrap();
    assert!((86_000..=86_400).contains(&lifetime), "{lifetime}");
    assert!(cookie.contains(&format!("Max-Age={lifetime}")), "no matching Max-Age");
    assert_eq!((&session["run_id"], &session["user"]["role"]), (&Value::Null, &json!("member")));
    let me: Value = c.get(s.url("/api/v1/auth/me")).send().await.unwrap().json().await.unwrap();
    assert_eq!(me, session["user"]);
    assert!(me["expires_at"].is_string());
    let datasets: Value = c.get(s.url("/api/v1/datasets")).send().await.unwrap().json().await.unwrap();
    assert_eq!(datasets["items"][0]["name"], "Arithmetic (sample)");

    // By default it's the other way round.
    let s = Stack::start().await;
    let res = c.post(s.url("/api/v1/auth/guest")).json(&json!({})).send().await.unwrap();
    assert_eq!(res.status(), StatusCode::FORBIDDEN);
}
