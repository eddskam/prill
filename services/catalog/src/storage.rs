//! Blob storage for original dataset files, behind the `object_store`
//! abstraction: S3-compatible stores in dev and prod, in-memory in tests.

use std::sync::Arc;

use bytes::Bytes;
use object_store::aws::AmazonS3Builder;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt, PutPayload};
use uuid::Uuid;

use crate::config::S3Config;

#[derive(Clone)]
pub struct DatasetStore {
    inner: Arc<dyn ObjectStore>,
}

impl DatasetStore {
    pub fn new(inner: Arc<dyn ObjectStore>) -> Self {
        Self { inner }
    }

    pub fn s3(cfg: &S3Config) -> object_store::Result<Self> {
        let store = AmazonS3Builder::new()
            .with_endpoint(&cfg.endpoint)
            .with_bucket_name(&cfg.bucket)
            .with_region(&cfg.region)
            .with_access_key_id(&cfg.access_key)
            .with_secret_access_key(&cfg.secret_key)
            .with_allow_http(cfg.endpoint.starts_with("http://"))
            .with_virtual_hosted_style_request(false)
            .build()?;
        Ok(Self::new(Arc::new(store)))
    }

    pub fn in_memory() -> Self {
        Self::new(Arc::new(object_store::memory::InMemory::new()))
    }

    /// `datasets/<dataset_id>/<version_id>.jsonl`: version IDs are generated
    /// before the upload is committed, so the key never depends on a version
    /// number that another upload could race for.
    pub fn key_for(dataset_id: Uuid, version_id: Uuid) -> String {
        format!("datasets/{dataset_id}/{version_id}.jsonl")
    }

    pub async fn put(&self, key: &str, body: Bytes) -> object_store::Result<()> {
        self.inner.put(&Path::from(key), PutPayload::from_bytes(body)).await.map(|_| ())
    }

    pub async fn get(&self, key: &str) -> object_store::Result<Bytes> {
        self.inner.get(&Path::from(key)).await?.bytes().await
    }

    /// Deletes a file; one that is already gone counts as deleted.
    pub async fn delete(&self, key: &str) -> object_store::Result<()> {
        match self.inner.delete(&Path::from(key)).await {
            Ok(()) | Err(object_store::Error::NotFound { .. }) => Ok(()),
            Err(e) => Err(e),
        }
    }

    /// Best-effort cleanup when the database write after an upload fails.
    pub async fn delete_quietly(&self, key: &str) {
        if let Err(e) = self.delete(key).await {
            tracing::warn!(key, error = %e, "failed to delete orphaned dataset blob");
        }
    }
}
