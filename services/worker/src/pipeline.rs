//! One task, start to finish: call the model, score the answer (with a
//! second model call for an LLM judge), and build the result event. Never
//! fails: every problem becomes a failure outcome.

use prill_evalkit::{judge, scorer};
use prill_proto::catalog::v1::{Provider, ScorerType};
use prill_proto::events::v1 as ev;

use crate::limiter::Hold;
use crate::provider::{Call, Completion, ProviderFailure, Providers};

/// Room for a judge to think before it gives its verdict.
pub const JUDGE_MAX_TOKENS: u32 = 2048;

#[derive(Debug, Clone)]
pub struct Pipeline {
    pub providers: Providers,
    pub worker_id: String,
}

impl Pipeline {
    pub async fn process(&self, task: &ev::EvalTask, hold: &Hold) -> ev::EvalResult {
        let started_at_ms = now_ms();
        let model = task.model.clone().unwrap_or_default();
        let outcome = self.outcome(task, &model, hold).await;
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

    async fn outcome(
        &self,
        task: &ev::EvalTask,
        model: &ev::TargetModel,
        hold: &Hold,
    ) -> ev::eval_result::Outcome {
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
            Ok(scorer::Config::LlmJudge(_)) if spec.judge.is_none() => {
                return fail(ev::FailureKind::ScorerError, "the task names no judge model".into(), 0);
            }
            Ok(c) => c,
            Err(e) => return fail(ev::FailureKind::ScorerError, e, 0),
        };

        let call = Call {
            model,
            prompt: &task.prompt,
            max_tokens: task.max_output_tokens.max(1),
            mock_expected: task.expected.as_deref(),
            mock_verdict: None,
        };
        let completion = match self.providers.complete(call, hold).await {
            Ok(c) => c,
            Err(f) => return fail(f.kind, f.message, f.calls),
        };

        let (score, judge_usage) = match &config {
            scorer::Config::LlmJudge(c) => {
                let judge_model = spec.judge.as_ref().expect("checked above");
                match self.judge(task, judge_model, &c.rubric, &completion, hold).await {
                    Ok((score, usage)) => (Ok(score), Some(usage)),
                    Err(f) => {
                        return fail(f.kind, format!("judge: {}", f.message), completion.calls + f.calls);
                    }
                }
            }
            c => (scorer::score(c, &completion.text, task.expected.as_deref()), None),
        };
        match score {
            Ok(s) => Outcome::Success(ev::TaskSuccess {
                output: completion.text,
                score: Some(ev::Score { value: s.value, passed: s.passed, detail: s.detail }),
                usage: Some(ev::Usage {
                    input_tokens: completion.input_tokens,
                    output_tokens: completion.output_tokens,
                }),
                latency_ms: u32::try_from(completion.latency.as_millis()).unwrap_or(u32::MAX),
                provider_calls: completion.calls,
                judge_usage,
            }),
            Err(e) => fail(ev::FailureKind::ScorerError, e, completion.calls),
        }
    }

    /// Asks the judge model for a verdict on the answer. A judge that fails
    /// or gives no verdict makes the task an error: it was never graded.
    async fn judge(
        &self,
        task: &ev::EvalTask,
        judge_model: &ev::TargetModel,
        rubric: &str,
        answer: &Completion,
        hold: &Hold,
    ) -> Result<(scorer::Score, ev::Usage), ProviderFailure> {
        let expected = task.expected.as_deref();
        let prompt = judge::prompt(rubric, &task.prompt, expected, &answer.text);
        // The mock judge grades the way a careful one would: by the reference.
        let verdict = (Provider::try_from(judge_model.provider) == Ok(Provider::Mock))
            .then(|| mock_verdict(&answer.text, expected));
        let call = Call {
            model: judge_model,
            prompt: &prompt,
            max_tokens: JUDGE_MAX_TOKENS,
            mock_expected: None,
            mock_verdict: verdict.as_deref(),
        };
        let reply = self.providers.complete(call, hold).await?;
        let usage = ev::Usage { input_tokens: reply.input_tokens, output_tokens: reply.output_tokens };
        let score = judge::parse_verdict(&reply.text).map_err(|message| ProviderFailure {
            kind: ev::FailureKind::ScorerError,
            message,
            calls: reply.calls,
        })?;
        Ok((score, usage))
    }
}

/// What the mock judge answers: pass when the answer matches the reference
/// (ignoring case and surrounding space).
fn mock_verdict(answer: &str, expected: Option<&str>) -> String {
    let pass = expected.is_some_and(|e| e.trim().eq_ignore_ascii_case(answer.trim()));
    let reason = match (pass, expected) {
        (true, _) => "Matches the reference answer.",
        (false, Some(_)) => "Doesn't match the reference answer.",
        (false, None) => "There is no reference answer to compare with.",
    };
    serde_json::json!({"pass": pass, "score": if pass { 1.0 } else { 0.0 }, "reason": reason}).to_string()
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
