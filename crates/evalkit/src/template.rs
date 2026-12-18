//! Prompt templates: `{{input}}`, `{{expected}}` and `{{metadata.<key>}}`.

use std::sync::LazyLock;

use regex::{Captures, Regex};
use serde_json::{Map, Value};

pub const MAX_TEMPLATE_CHARS: usize = 20_000;

static PLACEHOLDER: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"\{\{\s*([A-Za-z0-9_.]+)\s*\}\}").expect("valid regex"));

/// Checks a template; the error is a message fit for an API response.
pub fn validate(template: &str) -> Result<(), String> {
    if template.trim().is_empty() {
        return Err("prompt_template is required".into());
    }
    if template.chars().count() > MAX_TEMPLATE_CHARS {
        return Err(format!("prompt_template must be at most {MAX_TEMPLATE_CHARS} characters"));
    }
    let mut has_input = false;
    let mut matched = 0;
    for cap in PLACEHOLDER.captures_iter(template) {
        matched += 1;
        match &cap[1] {
            "input" => has_input = true,
            "expected" => {}
            f if f.strip_prefix("metadata.").is_some_and(|k| !k.is_empty() && !k.contains('.')) => {}
            other => {
                return Err(format!(
                    "unknown template placeholder {{{{{other}}}}}; use input, expected or metadata.<key>"
                ));
            }
        }
    }
    if template.matches("{{").count() != matched {
        return Err("prompt_template has an unclosed or malformed {{ placeholder".into());
    }
    if !has_input {
        return Err("prompt_template must reference {{input}}".into());
    }
    Ok(())
}

/// The sample fields a template can reference.
pub struct SampleFields<'a> {
    pub input: &'a str,
    pub expected: Option<&'a str>,
    pub metadata: &'a Map<String, Value>,
}

/// Fills a (validated) template. A missing `expected` or metadata key renders
/// as an empty string; non-string metadata values render as JSON.
pub fn render(template: &str, sample: &SampleFields<'_>) -> String {
    PLACEHOLDER
        .replace_all(template, |cap: &Captures<'_>| match &cap[1] {
            "input" => sample.input.to_owned(),
            "expected" => sample.expected.unwrap_or_default().to_owned(),
            f => match f.strip_prefix("metadata.").and_then(|k| sample.metadata.get(k)) {
                Some(Value::String(s)) => s.clone(),
                Some(Value::Null) | None => String::new(),
                Some(other) => other.to_string(),
            },
        })
        .into_owned()
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn validation_requires_input_and_known_fields() {
        assert!(validate("Q: {{input}}").is_ok());
        assert!(validate("{{ input }} vs {{expected}} [{{metadata.topic}}]").is_ok());
        assert!(validate("no placeholders").is_err());
        assert!(validate("{{expected}} only").is_err());
        assert!(validate("{{input}} {{secret}}").is_err());
        assert!(validate("{{input}} {{metadata.a.b}}").is_err());
        assert!(validate("{{input}} {{oops").is_err());
    }

    #[test]
    fn renders_every_placeholder_kind() {
        let meta = json!({"topic": "math", "level": 3, "none": null});
        let fields = SampleFields { input: "2+2?", expected: Some("4"), metadata: meta.as_object().unwrap() };
        let out = render(
            "[{{metadata.topic}}/{{metadata.level}}{{metadata.none}}{{metadata.missing}}] {{ input }} => {{expected}}",
            &fields,
        );
        assert_eq!(out, "[math/3] 2+2? => 4");
    }

    #[test]
    fn missing_expected_renders_empty_and_text_is_not_reinterpreted() {
        let meta = Map::new();
        // An input that itself looks like a placeholder must come out verbatim.
        let fields = SampleFields { input: "{{expected}}", expected: None, metadata: &meta };
        assert_eq!(render("<{{input}}|{{expected}}>", &fields), "<{{expected}}|>");
    }
}
