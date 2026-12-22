//! Prill Catalog service: users, provider models, datasets and evals,
//! served over gRPC.

pub mod config;
pub mod convert;
pub mod domain;
pub mod error;
pub mod guests;
pub mod limits;
pub mod repo;
pub mod seed;
pub mod server;
pub mod service;
pub mod storage;
