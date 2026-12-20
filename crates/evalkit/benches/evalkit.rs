//! Micro-benchmarks for the per-task work a Worker does besides the model
//! call: rendering the prompt and scoring the answer. `make bench-micro`.

use std::hint::black_box;

use criterion::{Criterion, criterion_group, criterion_main};
use prill_evalkit::scorer::{self, Config, Kind};
use prill_evalkit::template::{self, SampleFields};
use serde_json::{Map, Value, json};

fn render(c: &mut Criterion) {
    let metadata: Map<String, Value> =
        json!({ "topic": "arithmetic", "difficulty": 3 }).as_object().cloned().unwrap_or_default();
    let sample = SampleFields { input: "What is 17 + 25?", expected: Some("42"), metadata: &metadata };
    let template = "You are a careful assistant. Topic: {{metadata.topic}} \
                    (difficulty {{metadata.difficulty}}).\n\nQuestion: {{input}}\nAnswer with a number only.";
    c.bench_function("template/render (3 placeholders)", |b| {
        b.iter(|| template::render(black_box(template), black_box(&sample)))
    });
}

fn scorers(c: &mut Criterion) {
    let exact = Config::parse(Kind::ExactMatch, r#"{"trim_whitespace": true, "case_sensitive": false}"#)
        .expect("valid config");
    let regex =
        Config::parse(Kind::Regex, r#"{"pattern": "^\\s*-?\\d+(\\.\\d+)?\\s*$"}"#).expect("valid config");
    let schema = Config::parse(
        Kind::JsonSchema,
        r#"{"schema": {"type": "object", "required": ["answer", "confidence"],
            "properties": {"answer": {"type": "integer"},
                           "confidence": {"type": "number", "minimum": 0, "maximum": 1}}}}"#,
    )
    .expect("valid config");
    let json_answer = r#"{"answer": 42, "confidence": 0.93}"#;

    let mut g = c.benchmark_group("score");
    g.bench_function("exact_match", |b| {
        b.iter(|| scorer::score(black_box(&exact), black_box(" 42 "), Some("42")))
    });
    g.bench_function("regex", |b| b.iter(|| scorer::score(black_box(&regex), black_box("42"), None)));
    g.bench_function("json_schema", |b| {
        b.iter(|| scorer::score(black_box(&schema), black_box(json_answer), None))
    });
    g.finish();
}

criterion_group!(benches, render, scorers);
criterion_main!(benches);
