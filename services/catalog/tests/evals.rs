mod support;

use crucible_proto::catalog::v1 as pb;
use support::*;
use tonic::Code;

fn spec(dataset_version_id: &str, scorer: pb::ScorerType, config: &str) -> pb::EvalSpec {
    pb::EvalSpec {
        dataset_version_id: dataset_version_id.into(),
        prompt_template: "Answer briefly: {{input}}".into(),
        scorer_type: scorer as i32,
        scorer_config_json: config.into(),
    }
}

#[tokio::test]
async fn evals_version_and_snapshot() {
    let t = TestCatalog::start().await;
    let mut c = t.client();
    let alice = t.member("alice@example.com").await;
    let ds = upload(&mut c, upload_messages(header_new(&alice, "qa"), &jsonl(4, true))).await.unwrap();

    let v1 = c
        .create_eval(pb::CreateEvalRequest {
            caller: Some(alice.clone()),
            name: "qa-exact".into(),
            description: "exact answers".into(),
            spec: Some(spec(&ds.id, pb::ScorerType::ExactMatch, "")),
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(v1.version, 1);
    // Stored config is normalised: defaults filled in.
    let cfg: serde_json::Value = serde_json::from_str(&v1.scorer_config_json).unwrap();
    assert_eq!(cfg["case_sensitive"], true);

    let v2 = c
        .create_eval_version(pb::CreateEvalVersionRequest {
            caller: Some(alice.clone()),
            eval_id: v1.eval_id.clone(),
            spec: Some(spec(&ds.id, pb::ScorerType::Regex, r#"{"pattern":"^a\\d+$"}"#)),
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(v2.version, 2);

    let snap = |version| pb::GetEvalSnapshotRequest {
        caller: Some(alice.clone()),
        eval_id: v1.eval_id.clone(),
        version,
    };
    let latest = c.get_eval_snapshot(snap(0)).await.unwrap().into_inner();
    assert_eq!(latest.eval_version.as_ref().unwrap().version, 2);
    assert_eq!(latest.dataset_version.as_ref().unwrap().sample_count, 4);
    assert_eq!(latest.dataset_name, "qa");
    let pinned = c.get_eval_snapshot(snap(1)).await.unwrap().into_inner();
    assert_eq!(pinned.eval_version.unwrap().scorer_type, pb::ScorerType::ExactMatch as i32);
    assert_eq!(c.get_eval_snapshot(snap(9)).await.unwrap_err().code(), Code::NotFound);

    let detail = c
        .get_eval(pb::GetEvalRequest { caller: Some(alice.clone()), id: v1.eval_id.clone() })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(detail.versions.iter().map(|v| v.version).collect::<Vec<_>>(), vec![2, 1]);
}

#[tokio::test]
async fn eval_specs_are_validated_against_data() {
    let t = TestCatalog::start().await;
    let mut c = t.client();
    let alice = t.member("alice@example.com").await;
    let bob = t.member("bob@example.com").await;
    let no_expected =
        upload(&mut c, upload_messages(header_new(&alice, "open"), &jsonl(3, false))).await.unwrap();

    let create = |caller: &pb::Caller, name: &str, spec: pb::EvalSpec| pb::CreateEvalRequest {
        caller: Some(caller.clone()),
        name: name.into(),
        description: String::new(),
        spec: Some(spec),
    };

    // Exact match needs `expected` on every sample.
    let err = c
        .create_eval(create(&alice, "e1", spec(&no_expected.id, pb::ScorerType::ExactMatch, "")))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);
    assert!(err.message().contains("3 samples"), "{}", err.message());

    // Someone else's dataset is invisible.
    let err = c
        .create_eval(create(
            &bob,
            "e1",
            spec(&no_expected.id, pb::ScorerType::JsonSchema, r#"{"schema":{"type":"object"}}"#),
        ))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::NotFound);

    // Template must use {{input}}.
    let mut bad = spec(&no_expected.id, pb::ScorerType::JsonSchema, r#"{"schema":{"type":"object"}}"#);
    bad.prompt_template = "no placeholder".into();
    assert_eq!(c.create_eval(create(&alice, "e1", bad)).await.unwrap_err().code(), Code::InvalidArgument);

    // LLM judge must reference an existing, enabled model.
    let judge =
        format!(r#"{{"judge_provider_model_id":"{}","rubric":"Is it right?"}}"#, uuid::Uuid::now_v7());
    let err = c
        .create_eval(create(&alice, "e1", spec(&no_expected.id, pb::ScorerType::LlmJudge, &judge)))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::NotFound);

    // A valid one succeeds; the same name again does not.
    let ok = spec(&no_expected.id, pb::ScorerType::JsonSchema, r#"{"schema":{"type":"object"}}"#);
    c.create_eval(create(&alice, "e1", ok.clone())).await.unwrap();
    assert_eq!(c.create_eval(create(&alice, "e1", ok)).await.unwrap_err().code(), Code::AlreadyExists);
}
