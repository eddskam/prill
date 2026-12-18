//! Validation of an eval's prompt template and scorer configuration.
//!
//! The rules live in `crucible-evalkit`, shared with the Orchestrator (which
//! renders templates) and Workers (which run scorers), so anything accepted
//! here is guaranteed to run there. Scorer configs are re-serialised, so what
//! we store is normalised with defaults filled in.

use crucible_evalkit::{scorer, template};
use serde_json::Value;
use uuid::Uuid;

use super::model::ScorerType;
use crate::error::{CatalogError, Result};

pub fn validate_template(text: &str) -> Result<()> {
    template::validate(text).map_err(CatalogError::invalid)
}

/// A scorer config that passed validation, plus facts the caller still has
/// to check against the database.
#[derive(Debug)]
pub struct ValidatedScorer {
    pub config: Value,
    /// Exact match compares against `expected`, so every sample needs one.
    pub requires_expected: bool,
    /// LLM-as-judge names a provider model that must exist and be enabled.
    pub judge_model_id: Option<Uuid>,
}

pub fn validate_scorer(scorer_type: ScorerType, config_json: &str) -> Result<ValidatedScorer> {
    let kind = match scorer_type {
        ScorerType::ExactMatch => scorer::Kind::ExactMatch,
        ScorerType::Regex => scorer::Kind::Regex,
        ScorerType::JsonSchema => scorer::Kind::JsonSchema,
        ScorerType::LlmJudge => scorer::Kind::LlmJudge,
    };
    let config = scorer::Config::parse(kind, config_json).map_err(CatalogError::invalid)?;
    let judge_model_id = match &config {
        scorer::Config::LlmJudge(c) => Some(c.judge_provider_model_id),
        _ => None,
    };
    Ok(ValidatedScorer {
        config: config.to_json(),
        requires_expected: config.requires_expected(),
        judge_model_id,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn template_requires_input_and_known_fields() {
        assert!(validate_template("Q: {{input}}").is_ok());
        assert!(validate_template("{{ input }} vs {{expected}} [{{metadata.topic}}]").is_ok());
        assert!(validate_template("no placeholders").is_err());
        assert!(validate_template("{{expected}} only").is_err());
        assert!(validate_template("{{input}} {{secret}}").is_err());
        assert!(validate_template("{{input}} {{metadata.a.b}}").is_err());
        assert!(validate_template("{{input}} {{oops").is_err());
    }

    #[test]
    fn exact_match_fills_defaults_and_needs_expected() {
        let v = validate_scorer(ScorerType::ExactMatch, "").unwrap();
        assert_eq!(v.config["case_sensitive"], true);
        assert_eq!(v.config["trim_whitespace"], true);
        assert!(v.requires_expected);
    }

    #[test]
    fn rejects_unknown_keys_and_bad_regex() {
        assert!(validate_scorer(ScorerType::ExactMatch, r#"{"casesensitive":false}"#).is_err());
        assert!(validate_scorer(ScorerType::Regex, r#"{"pattern":"("}"#).is_err());
        assert!(validate_scorer(ScorerType::Regex, r#"{"pattern":"^\\d+$"}"#).is_ok());
    }

    #[test]
    fn json_schema_and_llm_judge_rules() {
        assert!(validate_scorer(ScorerType::JsonSchema, r#"{"schema":{}}"#).is_err());
        assert!(validate_scorer(ScorerType::JsonSchema, r#"{"schema":{"type":"object"}}"#).is_ok());

        let id = Uuid::now_v7();
        let ok = validate_scorer(
            ScorerType::LlmJudge,
            &format!(r#"{{"judge_provider_model_id":"{id}","rubric":"Is it correct?"}}"#),
        )
        .unwrap();
        assert_eq!(ok.judge_model_id, Some(id));
        assert!(
            validate_scorer(
                ScorerType::LlmJudge,
                &format!(r#"{{"judge_provider_model_id":"{id}","rubric":" "}}"#)
            )
            .is_err()
        );
    }
}
