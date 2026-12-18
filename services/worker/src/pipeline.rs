//! One task, start to finish: call the model, score the answer, and build
//! the result event. Never fails: every problem becomes a failure outcome.

use crucible_evalkit::scorer;
use crucible_proto::catalog::v1::{Provider, ScorerType};
use crucible_proto::events::v1 as ev;

use crate::provider::Providers;

#[derive(Debug, Clone)]
pub struct Pipeline {
    pub providers: Providers,
    pub worker_id: String,
}

impl Pipeline {
    pub async fn process(&self, task: &ev::EvalTask) -> ev::EvalResult {
        let started_at_ms = now_ms();
        let model = task.model.clone().unwrap_or_default();
        let outcome = self.outcome(task, &model).await;
        ev::EvalResult {
            task_id: task.task_id.clone(),
            run_id: task.run_id.clone(),
            attempt: task.attempt,
            provider_model_id: model.provider_model_id,
            sample_id: task.sample_id.clone(),
            worker_id: self.worker_id.clone(),
            started_at_ms,
            finished_at_ms: now_ms(),
            outcome: Some(outcome),
            // So the Results service can show what the model was sent.
            prompt: task.prompt.clone(),
            expected: task.expected.clone(),
            sample_ordinal: task.sample_ordinal,
        }
    }

    async fn outcome(&self, task: &ev::EvalTask, model: &ev::TargetModel) -> ev::eval_result::Outcome {
        use ev::eval_result::Outcome;
        let fail = |kind: ev::FailureKind, message: String, calls: u32| {
            Outcome::Failure(ev::TaskFailure { kind: kind as i32, message, provider_calls: calls })
        };

        // Check the scorer before spending a model call on a task we can't score.
        let spec = task.scorer.clone().unwrap_or_default();
        let config = match scorer_kind(spec.r#type) {
            Some(kind) => scorer::Config::parse(kind, &spec.config_json),
            None => Err(format!("unknown scorer type {}", spec.r#type)),
        };
        let config = match config {
            Ok(scorer::Config::LlmJudge(_)) => {
                return fail(
                    ev::FailureKind::ScorerError,
                    "llm_judge scoring is not available yet".into(),
                    0,
                );
            }
            Ok(c) => c,
            Err(e) => return fail(ev::FailureKind::ScorerError, e, 0),
        };

        let provider = Provider::try_from(model.provider).unwrap_or(Provider::Unspecified);
        let completion = match self
            .providers
            .complete(
                provider,
                &model.model_name,
                &task.prompt,
                task.max_output_tokens.max(1),
                task.expected.as_deref(),
            )
            .await
        {
            Ok(c) => c,
            Err(f) => return fail(f.kind, f.message, f.calls),
        };

        match scorer::score(&config, &completion.text, task.expected.as_deref()) {
            Ok(s) => Outcome::Success(ev::TaskSuccess {
                output: completion.text,
                score: Some(ev::Score { value: s.value, passed: s.passed, detail: s.detail }),
                usage: Some(ev::Usage {
                    input_tokens: completion.input_tokens,
                    output_tokens: completion.output_tokens,
                }),
                latency_ms: u32::try_from(completion.latency.as_millis()).unwrap_or(u32::MAX),
                provider_calls: completion.calls,
            }),
            Err(e) => fail(ev::FailureKind::ScorerError, e, completion.calls),
        }
    }
}

fn scorer_kind(raw: i32) -> Option<scorer::Kind> {
    match ScorerType::try_from(raw).ok()? {
        ScorerType::ExactMatch => Some(scorer::Kind::ExactMatch),
        ScorerType::Regex => Some(scorer::Kind::Regex),
        ScorerType::JsonSchema => Some(scorer::Kind::JsonSchema),
        ScorerType::LlmJudge => Some(scorer::Kind::LlmJudge),
        ScorerType::Unspecified => None,
    }
}

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}
