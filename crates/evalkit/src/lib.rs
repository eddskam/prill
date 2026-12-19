//! Evaluation logic shared by the services: prompt templates (validated by
//! the Catalog, rendered by the Orchestrator) and scorers (validated by the
//! Catalog, run by Workers), including the LLM judge's prompt and verdict.
//! Keeping both sides on one definition means a config the Catalog accepts
//! is exactly a config a Worker can run.

pub mod judge;
pub mod scorer;
pub mod template;
