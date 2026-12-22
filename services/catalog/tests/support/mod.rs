//! Test harness: a real Postgres in a throwaway container, the real gRPC
//! server on an ephemeral port, and an in-memory object store.

#![allow(dead_code)]

use catalog::domain::model::Role;
use catalog::server;
use catalog::service::CatalogGrpc;
use catalog::storage::DatasetStore;
use prill_proto::catalog::v1 as pb;
use prill_proto::catalog::v1::catalog_service_client::CatalogServiceClient;
use sqlx::PgPool;
use testcontainers_modules::postgres::Postgres;
use testcontainers_modules::testcontainers::runners::AsyncRunner;
use testcontainers_modules::testcontainers::{ContainerAsync, ImageExt};
use tokio::sync::oneshot;
use tonic::transport::Channel;

pub const MAX_UPLOAD: usize = 64 * 1024;

pub struct TestCatalog {
    pub client: CatalogServiceClient<Channel>,
    pub pool: PgPool,
    pub store: DatasetStore,
    _pg: ContainerAsync<Postgres>,
    _stop: oneshot::Sender<()>,
}

impl TestCatalog {
    pub async fn start() -> Self {
        Self::start_with(std::sync::Arc::default()).await
    }

    /// With rate limits mirrored by `limits`.
    pub async fn start_with(mirror: std::sync::Arc<catalog::limits::LimitMirror>) -> Self {
        Self::start_all(mirror, catalog::config::Limits::default()).await
    }

    /// With caps on members and guests.
    pub async fn start_limited(limits: catalog::config::Limits) -> Self {
        Self::start_all(std::sync::Arc::default(), limits).await
    }

    async fn start_all(
        mirror: std::sync::Arc<catalog::limits::LimitMirror>,
        limits: catalog::config::Limits,
    ) -> Self {
        let pg = Postgres::default().with_tag("16.6-alpine").start().await.expect("start postgres container");
        let port = pg.get_host_port_ipv4(5432).await.expect("postgres port");
        let url = format!("postgres://postgres:postgres@127.0.0.1:{port}/postgres");
        let pool = server::connect(&url, 5).await.expect("connect");
        server::MIGRATOR.run(&pool).await.expect("migrate");

        let store = DatasetStore::in_memory();
        let service = CatalogGrpc::new(pool.clone(), store.clone(), MAX_UPLOAD)
            .with_limit_mirror(mirror)
            .with_limits(limits);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (stop, stopped) = oneshot::channel::<()>();
        tokio::spawn(server::serve(listener, service, async {
            let _ = stopped.await;
        }));
        let client = CatalogServiceClient::connect(format!("http://{addr}")).await.expect("connect client");
        Self { client, pool, store, _pg: pg, _stop: stop }
    }

    pub fn client(&self) -> CatalogServiceClient<Channel> {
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
    pub async fn admin(&self) -> pb::Caller {
        let id = prill_common::id::new_id();
        let hash = catalog::domain::password::hash("password123".into()).await.unwrap();
        catalog::repo::users::insert(
            &self.pool,
            id,
            &format!("admin-{id}@example.com"),
            &hash,
            Role::Admin.as_str(),
        )
        .await
        .unwrap();
        pb::Caller { user_id: id.to_string(), role: pb::Role::Admin as i32, expires_at_ms: 0 }
    }
}

pub fn header_new(caller: &pb::Caller, name: &str) -> pb::UploadDatasetRequest {
    use pb::upload_dataset_request::Payload;
    pb::UploadDatasetRequest {
        payload: Some(Payload::Header(pb::UploadHeader {
            caller: Some(caller.clone()),
            target: Some(pb::upload_header::Target::NewDatasetName(name.into())),
            description: "test dataset".into(),
        })),
    }
}

pub fn header_existing(caller: &pb::Caller, dataset_id: &str) -> pb::UploadDatasetRequest {
    use pb::upload_dataset_request::Payload;
    pb::UploadDatasetRequest {
        payload: Some(Payload::Header(pb::UploadHeader {
            caller: Some(caller.clone()),
            target: Some(pb::upload_header::Target::DatasetId(dataset_id.into())),
            description: String::new(),
        })),
    }
}

pub fn chunk(bytes: &[u8]) -> pb::UploadDatasetRequest {
    pb::UploadDatasetRequest { payload: Some(pb::upload_dataset_request::Payload::Chunk(bytes.to_vec())) }
}

pub fn finish(total: usize) -> pb::UploadDatasetRequest {
    pb::UploadDatasetRequest {
        payload: Some(pb::upload_dataset_request::Payload::Finish(pb::UploadFinish {
            total_bytes: total as u64,
        })),
    }
}

/// A well-formed upload: header, the body in small chunks, finish.
pub fn upload_messages(header: pb::UploadDatasetRequest, body: &[u8]) -> Vec<pb::UploadDatasetRequest> {
    let mut msgs = vec![header];
    msgs.extend(body.chunks(7).map(chunk));
    msgs.push(finish(body.len()));
    msgs
}

pub async fn upload(
    client: &mut CatalogServiceClient<Channel>,
    msgs: Vec<pb::UploadDatasetRequest>,
) -> Result<pb::DatasetVersion, tonic::Status> {
    client.upload_dataset(tokio_stream::iter(msgs)).await.map(|r| r.into_inner())
}

pub fn jsonl(n: usize, with_expected: bool) -> Vec<u8> {
    (0..n)
        .map(|i| {
            if with_expected {
                format!("{{\"input\":\"q{i}\",\"expected\":\"a{i}\"}}\n")
            } else {
                format!("{{\"input\":\"q{i}\"}}\n")
            }
        })
        .collect::<String>()
        .into_bytes()
}
