//! Shared test fixtures. Each integration test gets its own throwaway
//! containers (Postgres, Redpanda, Redis), so tests are hermetic and can
//! run in parallel.

use std::time::Duration;

use prill_common::telemetry::TracedChannel;
use prill_proto::catalog::v1 as pb;
use prill_proto::catalog::v1::catalog_service_client::CatalogServiceClient;
use testcontainers_modules::postgres::Postgres;
use testcontainers_modules::redis::Redis;
use testcontainers_modules::testcontainers::core::{IntoContainerPort, WaitFor};
use testcontainers_modules::testcontainers::runners::AsyncRunner;
use testcontainers_modules::testcontainers::{ContainerAsync, GenericImage, ImageExt};
use tonic::transport::Channel;

/// The same image `deploy/docker-compose.yml` runs.
const REDPANDA_IMAGE: (&str, &str) = ("docker.redpanda.com/redpandadata/redpanda", "v24.2.7");

pub struct TestPostgres {
    port: u16,
    _container: ContainerAsync<Postgres>,
}

impl TestPostgres {
    pub async fn start() -> Self {
        let container = Postgres::default().with_tag("16.6-alpine").start().await.expect("start postgres");
        let port = container.get_host_port_ipv4(5432).await.expect("postgres port");
        TestPostgres { port, _container: container }
    }

    pub fn url(&self, database: &str) -> String {
        format!("postgres://postgres:postgres@127.0.0.1:{}/{database}", self.port)
    }

    /// One server, one database per service, as in the real deployment.
    pub async fn create_database(&self, name: &str) -> String {
        use sqlx::Connection;
        let mut conn = sqlx::PgConnection::connect(&self.url("postgres")).await.expect("connect");
        // Identifiers can't be bind parameters; the name comes from test code.
        assert!(name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_'), "bad database name {name:?}");
        sqlx::query(sqlx::AssertSqlSafe(format!("CREATE DATABASE {name}")))
            .execute(&mut conn)
            .await
            .expect("create database");
        self.url(name)
    }
}

pub struct TestRedpanda {
    pub brokers: String,
    _container: ContainerAsync<GenericImage>,
}

impl TestRedpanda {
    pub async fn start() -> Self {
        // Kafka clients connect to the address the broker advertises, so the
        // host port has to be known before the broker starts.
        let port = free_port();
        let container = GenericImage::new(REDPANDA_IMAGE.0, REDPANDA_IMAGE.1)
            .with_wait_for(WaitFor::message_on_stderr("Successfully started Redpanda!"))
            .with_exposed_port(9092.tcp())
            .with_mapped_port(port, 9092.tcp())
            .with_cmd([
                "redpanda".to_owned(),
                "start".to_owned(),
                "--mode=dev-container".to_owned(),
                "--smp=1".to_owned(),
                "--memory=512M".to_owned(),
                "--kafka-addr=PLAINTEXT://0.0.0.0:9092".to_owned(),
                format!("--advertise-kafka-addr=PLAINTEXT://127.0.0.1:{port}"),
            ])
            .with_startup_timeout(Duration::from_secs(90))
            .start()
            .await
            .expect("start redpanda");
        TestRedpanda { brokers: format!("127.0.0.1:{port}"), _container: container }
    }
}

pub struct TestRedis {
    pub url: String,
    _container: ContainerAsync<Redis>,
}

impl TestRedis {
    pub async fn start() -> Self {
        let container = Redis::default().with_tag("7.4-alpine").start().await.expect("start redis");
        let port = container.get_host_port_ipv4(6379).await.expect("redis port");
        TestRedis { url: format!("redis://127.0.0.1:{port}"), _container: container }
    }
}

/// A port that was free a moment ago.
pub fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0").and_then(|l| l.local_addr()).expect("free port").port()
}

/// A real Catalog on an ephemeral port, backed by `database_url` and an
/// in-memory object store.
pub struct TestCatalog {
    pub url: String,
    pub client: CatalogServiceClient<TracedChannel>,
    pub pool: sqlx::PgPool,
}

impl TestCatalog {
    pub async fn start(database_url: &str) -> Self {
        let pool = catalog::server::connect(database_url, 5).await.expect("connect catalog db");
        catalog::server::MIGRATOR.run(&pool).await.expect("migrate catalog");
        let service = catalog::service::CatalogGrpc::new(
            pool.clone(),
            catalog::storage::DatasetStore::in_memory(),
            10 * 1024 * 1024,
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let url = format!("http://{}", listener.local_addr().expect("addr"));
        tokio::spawn(catalog::server::serve(listener, service, std::future::pending()));
        let channel =
            Channel::from_shared(url.clone()).expect("url").connect().await.expect("connect catalog");
        let client = CatalogServiceClient::new(prill_common::telemetry::traced(channel));
        TestCatalog { url, client, pool }
    }

    pub fn client(&self) -> CatalogServiceClient<TracedChannel> {
        self.client.clone()
    }

    pub async fn member(&self, email: &str) -> pb::Caller {
        let user = self
            .client()
            .create_user(pb::CreateUserRequest {
                email: email.into(),
                password: "password123".into(),
                role: 0,
            })
            .await
            .expect("create member")
            .into_inner();
        pb::Caller { user_id: user.id, role: pb::Role::Member as i32, expires_at_ms: 0 }
    }

    /// Admins can't be created over the API, so tests insert one directly.
    /// Returns the caller and the login email (password `password123`).
    pub async fn admin(&self) -> (pb::Caller, String) {
        let id = prill_common::id::new_id();
        let email = format!("admin-{id}@example.com");
        let hash = catalog::domain::password::hash("password123".into()).await.expect("hash");
        catalog::repo::users::insert(&self.pool, id, &email, &hash, "admin").await.expect("insert admin");
        (pb::Caller { user_id: id.to_string(), role: pb::Role::Admin as i32, expires_at_ms: 0 }, email)
    }

    pub async fn mock_model(&self, admin: &pb::Caller, name: &str) -> pb::ProviderModel {
        self.client()
            .create_provider_model(pb::CreateProviderModelRequest {
                caller: Some(admin.clone()),
                provider: pb::Provider::Mock as i32,
                model_name: name.into(),
                display_name: name.into(),
                rpm_limit: 600_000,
                tpm_limit: 100_000_000,
                price_in_micros_per_mtok: 0,
                price_out_micros_per_mtok: 0,
            })
            .await
            .expect("create mock model")
            .into_inner()
    }

    pub async fn upload(&self, caller: &pb::Caller, name: &str, jsonl: &[u8]) -> pb::DatasetVersion {
        use pb::upload_dataset_request::Payload;
        let mut msgs = vec![pb::UploadDatasetRequest {
            payload: Some(Payload::Header(pb::UploadHeader {
                caller: Some(caller.clone()),
                target: Some(pb::upload_header::Target::NewDatasetName(name.into())),
                description: String::new(),
            })),
        }];
        msgs.extend(
            jsonl
                .chunks(64 * 1024)
                .map(|c| pb::UploadDatasetRequest { payload: Some(Payload::Chunk(c.to_vec())) }),
        );
        msgs.push(pb::UploadDatasetRequest {
            payload: Some(Payload::Finish(pb::UploadFinish { total_bytes: jsonl.len() as u64 })),
        });
        self.client().upload_dataset(tokio_stream::iter(msgs)).await.expect("upload dataset").into_inner()
    }

    pub async fn eval(
        &self,
        caller: &pb::Caller,
        dataset_version_id: &str,
        template: &str,
        scorer: pb::ScorerType,
        config_json: &str,
    ) -> pb::EvalVersion {
        self.client()
            .create_eval(pb::CreateEvalRequest {
                caller: Some(caller.clone()),
                name: format!("eval-{}", prill_common::id::new_id()),
                description: String::new(),
                spec: Some(pb::EvalSpec {
                    dataset_version_id: dataset_version_id.into(),
                    prompt_template: template.into(),
                    scorer_type: scorer as i32,
                    scorer_config_json: config_json.into(),
                }),
            })
            .await
            .expect("create eval")
            .into_inner()
    }
}

/// `n` arithmetic samples: "What is i + i?" with the expected sum.
pub fn arithmetic_jsonl(n: usize) -> Vec<u8> {
    (0..n)
        .map(|i| {
            format!(
                "{{\"input\":\"What is {i} + {i}?\",\"expected\":\"{}\",\"metadata\":{{\"i\":{i}}}}}\n",
                2 * i
            )
        })
        .collect::<String>()
        .into_bytes()
}

/// Polls `check` every 100 ms until it returns `Some`, or panics after `timeout`.
pub async fn eventually<T, F, Fut>(timeout: Duration, what: &str, mut check: F) -> T
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Option<T>>,
{
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        if let Some(v) = check().await {
            return v;
        }
        assert!(tokio::time::Instant::now() < deadline, "timed out waiting for {what}");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}
