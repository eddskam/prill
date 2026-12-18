//! Crucible Orchestrator: turns a run request into one task per sample per
//! model, publishes the tasks to Kafka through a transactional outbox, and
//! tracks results until the run completes.

pub mod config;
pub mod error;
pub mod expander;
pub mod model;
pub mod relay;
pub mod repo;
pub mod results;
pub mod server;
pub mod service;
