//! Parsing and validation of uploaded JSONL datasets.
//!
//! One JSON object per line: `{"input": "...", "expected": "...", "metadata": {...}}`.
//! `input` is required; `expected` and `metadata` are optional; any other key
//! is rejected so typos (`"expeted"`) surface at upload instead of as
//! silently-wrong eval scores. Blank lines are ignored.

use serde::Deserialize;
use serde_json::{Map, Value};
use sha2::{Digest, Sha256};

use crate::error::{CatalogError, Result};

pub const MAX_SAMPLES: usize = 100_000;
/// How many line errors to report before giving up.
const MAX_REPORTED_ERRORS: usize = 5;

#[derive(Debug, Clone, PartialEq)]
pub struct NewSample {
    pub ordinal: i32,
    pub input: String,
    pub expected: Option<String>,
    pub metadata: Value,
}

#[derive(Debug)]
pub struct ParsedDataset {
    pub samples: Vec<NewSample>,
    pub sha256: String,
    pub size_bytes: i64,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Line {
    input: String,
    #[serde(default)]
    expected: Option<String>,
    #[serde(default)]
    metadata: Option<Map<String, Value>>,
}

pub fn parse(bytes: &[u8]) -> Result<ParsedDataset> {
    if bytes.is_empty() {
        return Err(CatalogError::invalid("dataset file is empty"));
    }
    let text = std::str::from_utf8(bytes)
        .map_err(|e| CatalogError::invalid(format!("dataset is not valid UTF-8: {e}")))?;
    let text = text.strip_prefix('\u{feff}').unwrap_or(text);

    let mut samples = Vec::new();
    let mut errors = Vec::new();

    for (idx, raw) in text.lines().enumerate() {
        let line_no = idx + 1;
        if raw.trim().is_empty() {
            continue;
        }
        match parse_line(raw) {
            Ok((input, expected, metadata)) => {
                if samples.len() == MAX_SAMPLES {
                    return Err(CatalogError::invalid(format!(
                        "dataset has more than {MAX_SAMPLES} samples"
                    )));
                }
                samples.push(NewSample {
                    ordinal: i32::try_from(samples.len()).expect("bounded by MAX_SAMPLES"),
                    input,
                    expected,
                    metadata,
                });
            }
            Err(msg) => {
                errors.push(format!("line {line_no}: {msg}"));
                if errors.len() == MAX_REPORTED_ERRORS {
                    break;
                }
            }
        }
    }

    if !errors.is_empty() {
        return Err(CatalogError::invalid(format!("invalid dataset: {}", errors.join("; "))));
    }
    if samples.is_empty() {
        return Err(CatalogError::invalid("dataset contains no samples"));
    }

    Ok(ParsedDataset {
        samples,
        sha256: hex::encode(Sha256::digest(bytes)),
        size_bytes: i64::try_from(bytes.len()).expect("upload size fits in i64"),
    })
}

fn parse_line(raw: &str) -> std::result::Result<(String, Option<String>, Value), String> {
    let line: Line = serde_json::from_str(raw).map_err(|e| {
        // serde's column info is useful; its line info is always 1 here.
        let msg = e.to_string();
        msg.split(" at line ").next().unwrap_or(&msg).to_owned()
    })?;
    if line.input.trim().is_empty() {
        return Err("\"input\" must not be empty".into());
    }
    Ok((line.input, line.expected, Value::Object(line.metadata.unwrap_or_default())))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_valid_jsonl_and_skips_blank_lines() {
        let file = b"{\"input\":\"2+2\",\"expected\":\"4\"}\n\n{\"input\":\"hi\",\"metadata\":{\"tag\":\"greet\"}}\n";
        let parsed = parse(file).unwrap();
        assert_eq!(parsed.samples.len(), 2);
        assert_eq!(parsed.samples[0].ordinal, 0);
        assert_eq!(parsed.samples[0].expected.as_deref(), Some("4"));
        assert_eq!(parsed.samples[1].ordinal, 1);
        assert_eq!(parsed.samples[1].metadata["tag"], "greet");
        assert_eq!(parsed.size_bytes, file.len() as i64);
        assert_eq!(parsed.sha256.len(), 64);
    }

    #[test]
    fn strips_utf8_bom() {
        let parsed = parse("\u{feff}{\"input\":\"a\"}".as_bytes()).unwrap();
        assert_eq!(parsed.samples[0].input, "a");
    }

    #[test]
    fn reports_line_numbers_for_bad_lines() {
        let file =
            b"{\"input\":\"ok\"}\nnot json\n{\"input\":\"x\",\"expeted\":\"typo\"}\n{\"input\":\"  \"}";
        let err = parse(file).unwrap_err().to_string();
        assert!(err.contains("line 2:"), "{err}");
        assert!(err.contains("line 3:") && err.contains("expeted"), "{err}");
        assert!(err.contains("line 4:") && err.contains("must not be empty"), "{err}");
    }

    #[test]
    fn rejects_empty_and_non_utf8() {
        assert!(parse(b"").is_err());
        assert!(parse(b"\n\n").is_err());
        assert!(parse(&[0xff, 0xfe, 0x00]).is_err());
    }

    #[test]
    fn caps_reported_errors() {
        let file = "x\n".repeat(50);
        let err = parse(file.as_bytes()).unwrap_err().to_string();
        assert_eq!(err.matches("line ").count(), MAX_REPORTED_ERRORS);
    }
}
