//! Prill Orchestrator: turns a run request into one task per sample per
//! model, publishes the tasks to Kafka through a transactional outbox, and
//! tracks results until the run completes. It also holds the failure
//! handling: worker leases, retries, the dead-letter topic and cancellation.

pub mod config;
pub mod error;
pub mod expander;
pub mod flags;
pub mod guests;
pub mod leases;
pub mod model;
pub mod relay;
pub mod repo;
pub mod results;
pub mod server;
pub mod service;
