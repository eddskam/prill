//! Data access. Every query is checked against the real schema at compile
//! time by `sqlx::query!`; the checked metadata lives in `.sqlx/` so builds
//! work without a database (see `make sqlx-prepare`).
//!
//! Functions take any executor, so callers decide whether a call runs on the
//! pool or inside a transaction.

pub mod datasets;
pub mod evals;
pub mod provider_models;
pub mod users;
