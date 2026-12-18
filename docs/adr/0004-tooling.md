# 4. Build and infrastructure tooling

**Status:** Accepted (Day 1)

- **sqlx compile-time checked queries.** `query!` macros validate SQL against
  the real schema during compilation. The metadata is committed in
  `services/catalog/.sqlx/`, so builds and CI need no database. After changing
  SQL, run `make sqlx-prepare`.
- **protox instead of protoc.** `.proto` files are compiled by a pure-Rust
  compiler in `build.rs`, so a fresh clone builds on macOS, Windows and CI
  with no system packages.
- **Redpanda, no ZooKeeper.** Kafka-API compatible, single binary, low memory.
- **SeaweedFS instead of MinIO.** MinIO's container images are no longer
  published (pulls from Docker Hub and Quay fail). SeaweedFS speaks the same
  S3 API; the code uses the `object_store` crate, so the store is swappable by
  configuration. Tests use an in-memory store.
- **testcontainers** for integration tests: each test gets a throwaway
  Postgres 16, so tests are hermetic and parallel.
