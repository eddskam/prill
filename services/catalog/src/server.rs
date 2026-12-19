//! Server assembly, shared by `main` and the integration tests.

use std::future::Future;

use prill_proto::catalog::v1::catalog_service_server::CatalogServiceServer;
use sqlx::PgPool;
use sqlx::postgres::PgPoolOptions;
use tokio::net::TcpListener;
use tokio_stream::wrappers::TcpListenerStream;

use crate::service::CatalogGrpc;

pub static MIGRATOR: sqlx::migrate::Migrator = sqlx::migrate!("./migrations");

pub async fn connect(database_url: &str, max_connections: u32) -> sqlx::Result<PgPool> {
    PgPoolOptions::new()
        .max_connections(max_connections)
        .acquire_timeout(std::time::Duration::from_secs(5))
        .connect(database_url)
        .await
}

/// Serves the Catalog and the standard gRPC health service on `listener`
/// until `shutdown` resolves, then drains in-flight calls.
pub async fn serve(
    listener: TcpListener,
    service: CatalogGrpc,
    shutdown: impl Future<Output = ()> + Send + 'static,
) -> Result<(), tonic::transport::Error> {
    let (health_reporter, health_service) = tonic_health::server::health_reporter();
    health_reporter.set_serving::<CatalogServiceServer<CatalogGrpc>>().await;

    tonic::transport::Server::builder()
        .trace_fn(prill_common::telemetry::grpc_server_span)
        .layer(prill_common::telemetry::GrpcMetricsLayer)
        .add_service(health_service)
        .add_service(CatalogServiceServer::new(service))
        .serve_with_incoming_shutdown(TcpListenerStream::new(listener), shutdown)
        .await
}
