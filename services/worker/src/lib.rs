//! Prill Worker: consumes eval tasks from Kafka, calls the model, scores
//! the answer and publishes the result.

pub mod config;
pub mod gate;
pub mod offsets;
pub mod pipeline;
pub mod provider;
pub mod worker;
