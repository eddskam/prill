//! Prill Results service: records every task result (from its own Kafka
//! consumer group), keeps per-model aggregates, and publishes live progress
//! snapshots to Redis for the BFF to stream to browsers.

pub mod config;
pub mod consumer;
pub mod error;
pub mod guests;
pub mod model;
pub mod progress;
pub mod repo;
pub mod server;
pub mod service;
