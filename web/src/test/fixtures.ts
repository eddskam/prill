import type { Counts, RunDetail, RunProgress, RunSummary, TaskResult } from "@/api/types";

export const RUN_ID = "0195b3c2-aaaa-7000-8000-000000000042";

export const runDetail = (status: RunDetail["status"] = "running"): RunDetail => ({
  id: RUN_ID,
  owner_id: "u-1",
  eval_id: "e-1",
  eval_name: "arithmetic",
  eval_version: 2,
  dataset_version_id: "dv-1",
  dataset_name: "arithmetic",
  status,
  sample_count: 10,
  model_count: 2,
  total_tasks: 20,
  succeeded: 0,
  failed: 0,
  cancelled: 0,
  created_at: "2026-12-18T10:00:00Z",
  started_at: "2026-12-18T10:00:01Z",
  finished_at: status === "completed" ? "2026-12-18T10:00:09Z" : null,
  models: [
    {
      provider_model_id: "m-a",
      provider: "mock",
      model_name: "mock-a",
      display_name: "Mock A",
      total: 10,
      succeeded: 0,
      failed: 0,
    },
    {
      provider_model_id: "m-b",
      provider: "mock",
      model_name: "mock-b",
      display_name: "Mock B",
      total: 10,
      succeeded: 0,
      failed: 0,
    },
  ],
});

const counts = (total: number, passed: number, failed: number, errored: number): Counts => ({
  total,
  done: passed + failed + errored,
  passed,
  failed,
  errored,
});

export function progress(
  state: RunProgress["state"],
  a: [number, number, number],
  b: [number, number, number],
): RunProgress {
  const ca = counts(10, ...a);
  const cb = counts(10, ...b);
  return {
    run_id: RUN_ID,
    state,
    counts: counts(20, ca.passed + cb.passed, ca.failed + cb.failed, ca.errored + cb.errored),
    models: [
      { provider_model_id: "m-a", display_name: "Mock A", counts: ca },
      { provider_model_id: "m-b", display_name: "Mock B", counts: cb },
    ],
    throughput_per_sec: 4,
    ...(state === "running" ? { eta_seconds: 3 } : {}),
    updated_at: "2026-12-18T10:00:05Z",
  };
}

/** With `judged`, an LLM judge graded the answers: its cost is added. */
export const summary = (p: RunProgress, judged = false): RunSummary => ({
  progress: p,
  models:
    p.state === "running"
      ? []
      : [
          {
            provider_model_id: "m-a",
            provider: "mock",
            model_name: "mock-a",
            display_name: "Mock A",
            counts: p.models[0]!.counts,
            pass_rate: 7 / 9,
            mean_score: 7 / 9,
            latency_p50_ms: 50,
            latency_p95_ms: 90,
            input_tokens: 900,
            output_tokens: 90,
            cost_micros: 4_050,
            cost_usd: 0.00405,
            judge_cost_micros: judged ? 2_700 : 0,
            judge_cost_usd: judged ? 0.0027 : 0,
            errors: [{ kind: "timeout", count: 1 }],
          },
          {
            provider_model_id: "m-b",
            provider: "mock",
            model_name: "mock-b",
            display_name: "Mock B",
            counts: p.models[1]!.counts,
            pass_rate: 1,
            mean_score: 1,
            latency_p50_ms: 5,
            latency_p95_ms: 5,
            input_tokens: 1000,
            output_tokens: 100,
            cost_micros: 0,
            cost_usd: 0,
            judge_cost_micros: judged ? 3_000 : 0,
            judge_cost_usd: judged ? 0.003 : 0,
            errors: [],
          },
        ],
  cost_micros: p.state === "running" ? 0 : 4_050 + (judged ? 5_700 : 0),
  cost_usd: 0,
  judge: judged ? { display_name: "Mock judge", cost_micros: 5_700, cost_usd: 0.0057 } : null,
});

export const result = (ordinal: number, outcome: TaskResult["outcome"], model = "m-a"): TaskResult => ({
  task_id: `t-${model}-${ordinal}`,
  provider_model_id: model,
  sample_id: `s-${ordinal}`,
  sample_ordinal: ordinal,
  prompt: `Q: What is ${ordinal} + 2?\nA:`,
  expected: String(ordinal + 2),
  outcome,
  output: outcome === "errored" ? null : outcome === "passed" ? String(ordinal + 2) : "5",
  score: outcome === "errored" ? null : outcome === "passed" ? 1 : 0,
  ...(outcome === "failed" ? { score_detail: `expected "${ordinal + 2}", got "5"` } : {}),
  latency_ms: outcome === "errored" ? null : 40,
  input_tokens: 100,
  output_tokens: 10,
  ...(outcome === "errored" ? { error: { kind: "timeout", message: "provider timed out after 30s" } } : {}),
  attempt: 1,
  worker_id: "w-1",
  finished_at: "2026-12-18T10:00:04Z",
});
