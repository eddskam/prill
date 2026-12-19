//! Scorer configs and the deterministic scorers. LLM-as-judge needs a model
//! call, so only its config lives here; its prompt and verdict parsing are
//! in [`crate::judge`], and the Worker makes the call.

use serde::{Deserialize, Serialize};
use serde_json::Value;
use uuid::Uuid;

/// Which scorer an eval uses. Mirrors the proto enum without depending on it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    ExactMatch,
    Regex,
    JsonSchema,
    LlmJudge,
}

impl Kind {
    pub fn as_str(self) -> &'static str {
        match self {
            Kind::ExactMatch => "exact_match",
            Kind::Regex => "regex",
            Kind::JsonSchema => "json_schema",
            Kind::LlmJudge => "llm_judge",
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExactMatchConfig {
    #[serde(default = "yes")]
    pub case_sensitive: bool,
    #[serde(default = "yes")]
    pub trim_whitespace: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RegexConfig {
    pub pattern: String,
    #[serde(default = "yes")]
    pub case_sensitive: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct JsonSchemaConfig {
    pub schema: serde_json::Map<String, Value>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LlmJudgeConfig {
    pub judge_provider_model_id: Uuid,
    pub rubric: String,
}

fn yes() -> bool {
    true
}

/// A parsed, validated scorer config.
#[derive(Debug, Clone)]
pub enum Config {
    ExactMatch(ExactMatchConfig),
    Regex(RegexConfig),
    JsonSchema(JsonSchemaConfig),
    LlmJudge(LlmJudgeConfig),
}

/// Regex size cap, so a hostile pattern can't exhaust worker memory.
const REGEX_SIZE_LIMIT: usize = 1 << 20;

impl Config {
    /// Parses and validates a config. Empty input means "all defaults".
    /// The error is a message fit for an API response.
    pub fn parse(kind: Kind, json: &str) -> Result<Config, String> {
        let raw = if json.trim().is_empty() { "{}" } else { json };
        let bad = |e: serde_json::Error| format!("invalid {} scorer config: {e}", kind.as_str());
        let config = match kind {
            Kind::ExactMatch => Config::ExactMatch(serde_json::from_str(raw).map_err(bad)?),
            Kind::Regex => {
                let c: RegexConfig = serde_json::from_str(raw).map_err(bad)?;
                build_regex(&c).map_err(|e| format!("regex pattern does not compile: {e}"))?;
                Config::Regex(c)
            }
            Kind::JsonSchema => {
                let c: JsonSchemaConfig = serde_json::from_str(raw).map_err(bad)?;
                if c.schema.is_empty() {
                    return Err("json_schema scorer needs a non-empty schema".into());
                }
                jsonschema::validator_for(&Value::Object(c.schema.clone()))
                    .map_err(|e| format!("json_schema scorer schema is invalid: {e}"))?;
                Config::JsonSchema(c)
            }
            Kind::LlmJudge => {
                let c: LlmJudgeConfig = serde_json::from_str(raw).map_err(bad)?;
                if c.rubric.trim().is_empty() {
                    return Err("llm_judge scorer needs a rubric".into());
                }
                Config::LlmJudge(c)
            }
        };
        Ok(config)
    }

    /// The normalised JSON form (defaults filled in), as the Catalog stores it.
    pub fn to_json(&self) -> Value {
        let v = match self {
            Config::ExactMatch(c) => serde_json::to_value(c),
            Config::Regex(c) => serde_json::to_value(c),
            Config::JsonSchema(c) => serde_json::to_value(c),
            Config::LlmJudge(c) => serde_json::to_value(c),
        };
        v.expect("config structs always serialise")
    }

    /// Exact match compares against `expected`, so every sample needs one.
    pub fn requires_expected(&self) -> bool {
        matches!(self, Config::ExactMatch(_))
    }
}

fn build_regex(c: &RegexConfig) -> Result<regex::Regex, regex::Error> {
    regex::RegexBuilder::new(&c.pattern)
        .case_insensitive(!c.case_sensitive)
        .size_limit(REGEX_SIZE_LIMIT)
        .build()
}

#[derive(Debug, Clone, PartialEq)]
pub struct Score {
    /// 0.0..=1.0; the deterministic scorers give 0 or 1.
    pub value: f64,
    pub passed: bool,
    pub detail: String,
}

impl Score {
    fn pass(detail: impl Into<String>) -> Score {
        Score { value: 1.0, passed: true, detail: detail.into() }
    }
    fn fail(detail: impl Into<String>) -> Score {
        Score { value: 0.0, passed: false, detail: detail.into() }
    }
}

/// Scores a model output. `Err` means the scorer couldn't run at all (not
/// that the output was wrong): a missing `expected`, or LLM-as-judge, which
/// needs a model call (see [`crate::judge`]).
pub fn score(config: &Config, output: &str, expected: Option<&str>) -> Result<Score, String> {
    match config {
        Config::ExactMatch(c) => {
            let expected = expected.ok_or("exact_match needs an expected answer")?;
            let norm = |s: &str| {
                let s = if c.trim_whitespace { s.trim() } else { s };
                if c.case_sensitive { s.to_owned() } else { s.to_lowercase() }
            };
            Ok(if norm(output) == norm(expected) {
                Score::pass("exact match")
            } else {
                Score::fail(format!("expected {:?}, got {:?}", clip(expected), clip(output)))
            })
        }
        Config::Regex(c) => {
            let re = build_regex(c).map_err(|e| format!("regex pattern does not compile: {e}"))?;
            Ok(if re.is_match(output) {
                Score::pass("pattern matched")
            } else {
                Score::fail(format!("output did not match {:?}", clip(&c.pattern)))
            })
        }
        Config::JsonSchema(c) => {
            let schema = Value::Object(c.schema.clone());
            let validator =
                jsonschema::validator_for(&schema).map_err(|e| format!("json_schema is invalid: {e}"))?;
            let value: Value = match serde_json::from_str(output.trim()) {
                Ok(v) => v,
                Err(e) => return Ok(Score::fail(format!("output is not JSON: {e}"))),
            };
            Ok(match validator.validate(&value) {
                Ok(()) => Score::pass("valid against schema"),
                Err(e) => Score::fail(format!("schema violation at {}: {e}", e.instance_path())),
            })
        }
        Config::LlmJudge(_) => Err("llm_judge is scored by a judge model, not here".into()),
    }
}

/// Keeps score details short: they are stored per task.
fn clip(s: &str) -> String {
    const MAX: usize = 80;
    if s.chars().count() <= MAX {
        s.to_owned()
    } else {
        format!("{}…", s.chars().take(MAX).collect::<String>())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(kind: Kind, json: &str) -> Config {
        Config::parse(kind, json).unwrap()
    }

    #[test]
    fn schemas_cannot_reference_urls_or_files() {
        for target in
            ["https://example.com/schema.json", "http://169.254.169.254/latest", "file:///etc/passwd"]
        {
            let json = format!(r#"{{"schema": {{"$ref": "{target}"}}}}"#);
            assert!(Config::parse(Kind::JsonSchema, &json).is_err(), "{target} must be refused");
        }
        // Local references inside the schema still work.
        let local = r##"{"schema": {"$defs": {"n": {"type": "integer"}}, "$ref": "#/$defs/n"}}"##;
        let c = parse(Kind::JsonSchema, local);
        assert!(score(&c, "42", None).unwrap().passed);
        assert!(!score(&c, "\"x\"", None).unwrap().passed);
    }

    #[test]
    fn exact_match_defaults_and_normalisation() {
        let c = parse(Kind::ExactMatch, "");
        assert_eq!(c.to_json(), serde_json::json!({"case_sensitive": true, "trim_whitespace": true}));
        assert!(c.requires_expected());
        assert!(score(&c, " 56\n", Some("56")).unwrap().passed);
        assert!(!score(&c, "Fifty-six", Some("fifty-six")).unwrap().passed, "case-sensitive by default");
        let s = score(&c, "54", Some("56")).unwrap();
        assert!(!s.passed);
        assert_eq!(s.detail, r#"expected "56", got "54""#);
        assert!(score(&c, "56", None).is_err());

        let ci = parse(Kind::ExactMatch, r#"{"case_sensitive": false, "trim_whitespace": false}"#);
        assert!(score(&ci, "PARIS", Some("paris")).unwrap().passed);
        assert!(!score(&ci, " paris", Some("paris")).unwrap().passed);
    }

    #[test]
    fn regex_scorer() {
        let c = parse(Kind::Regex, r#"{"pattern": "^[0-9]+$"}"#);
        assert!(score(&c, "56", None).unwrap().passed);
        assert!(!score(&c, "56 apples", None).unwrap().passed);
        let ci = parse(Kind::Regex, r#"{"pattern": "^yes$", "case_sensitive": false}"#);
        assert!(score(&ci, "YES", None).unwrap().passed);
        assert!(Config::parse(Kind::Regex, r#"{"pattern": "("}"#).is_err());
    }

    #[test]
    fn json_schema_scorer() {
        let c = parse(
            Kind::JsonSchema,
            r#"{"schema": {"type": "object", "required": ["answer"], "properties": {"answer": {"type": "integer"}}}}"#,
        );
        assert!(score(&c, r#"{"answer": 56}"#, None).unwrap().passed);
        let wrong_type = score(&c, r#"{"answer": "56"}"#, None).unwrap();
        assert!(!wrong_type.passed && wrong_type.detail.contains("/answer"), "{}", wrong_type.detail);
        assert!(score(&c, "not json", None).unwrap().detail.starts_with("output is not JSON"));
        assert!(Config::parse(Kind::JsonSchema, r#"{"schema": {}}"#).is_err());
        assert!(Config::parse(Kind::JsonSchema, r#"{"schema": {"type": 12}}"#).is_err());
    }

    #[test]
    fn unknown_keys_are_rejected_and_judges_need_a_model_call() {
        assert!(Config::parse(Kind::ExactMatch, r#"{"casesensitive": false}"#).is_err());
        let id = Uuid::now_v7();
        let judge = parse(Kind::LlmJudge, &format!(r#"{{"judge_provider_model_id":"{id}","rubric":"ok?"}}"#));
        assert!(score(&judge, "x", None).is_err());
        assert!(
            Config::parse(Kind::LlmJudge, &format!(r#"{{"judge_provider_model_id":"{id}","rubric":" "}}"#))
                .is_err()
        );
    }

    #[test]
    fn long_details_are_clipped() {
        let c = parse(Kind::ExactMatch, "");
        let s = score(&c, &"x".repeat(500), Some("y")).unwrap();
        assert!(s.detail.chars().count() < 120);
    }
}
