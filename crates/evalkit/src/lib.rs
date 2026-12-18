//! Evaluation logic shared by the services: prompt templates (validated by
//! the Catalog, rendered by the Orchestrator) and scorers (validated by the
//! Catalog, run by Workers). Keeping both sides on one definition means a
//! config the Catalog accepts is exactly a config a Worker can run.

pub mod scorer;
pub mod template;
