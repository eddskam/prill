# REST API (v1)

All endpoints are under `/api/v1`. Errors always look like
`{"error": {"code": "not_found", "message": "dataset not found"}}`.
Lists use cursor pagination: `?limit=25&cursor=<next_cursor>`.
A server open to the public may limit requests per client address: over a
limit is `429` (`rate_limited`), with the seconds to wait in `Retry-After`.

| Method | Path | Notes |
|---|---|---|
| POST | `/auth/register`, `/auth/login` | Sets an httpOnly session cookie and returns a bearer token. `403` for sign-up on a server that takes no new accounts |
| POST | `/auth/guest` | Body `{}`. "Try the demo": an account of your own without signing up, with a sample dataset, eval and runs, all deleted after a day. Returns a session plus `run_id`, a run in progress (or `null`). `403` where guests aren't allowed, `409` when the demo is full |
| GET | `/auth/options` | `{"signup", "guest"}`: which of those this server allows |
| POST | `/auth/logout` | Clears the cookie |
| GET | `/auth/me` | |
| GET | `/provider-models[/{id}]` | `?include_disabled=true` |
| POST, PATCH | `/provider-models[/{id}]` | Admin only |
| POST | `/datasets` | Multipart: `name`, `description`, then `file` (JSONL) |
| POST | `/datasets/{id}/versions` | Multipart: `file` |
| GET | `/datasets`, `/datasets/{id}` | |
| GET | `/dataset-versions/{id}/samples` | Paged |
| POST | `/evals`, `/evals/{id}/versions` | Template plus scorer (`exact_match`, `regex`, `json_schema`, `llm_judge`) |
| GET | `/evals`, `/evals/{id}`, `/evals/{id}/snapshot?version=N` | |
| POST | `/evals/preview` | `{"dataset_version_id", "prompt_template", "limit"?}`: the template rendered against the first samples (default 3, at most 10) |
| POST | `/runs` | `{"eval_id", "eval_version"?, "model_ids": [...], "max_output_tokens"?}`; returns `201` with status `pending` |
| GET | `/runs`, `/runs/{id}` | `?eval_id=` filter; the detail has per-model `succeeded`/`failed` counts |
| POST | `/runs/{id}/cancel` | Returns the run as `cancelling`; it becomes `cancelled` once in-flight results are settled. `409` if already finished |
| POST | `/runs/{id}/rerun-errors` | A finished run's errored tasks as a new run (`retry_of` links back); `201`, or `409` if there are no errors |
| GET | `/runs/{id}/events` | **Server-Sent Events**: a `progress` snapshot at once, another on each change, then `end`; the stream then closes |
| GET | `/runs/{id}/summary` | Per model: pass rate, mean score, p50/p95 latency, tokens, cost, errors by kind |
| GET | `/runs/{id}/results` | Per-sample prompt, expected, output, score; `?model_id=`, `?outcome=passed\|failed\|errored`, paged |
| GET | `/runs/{base}/compare/{candidate}` | Two runs of one dataset version: per model pair, how many samples regressed, improved, errored or stayed the same. `?pairs=base_model:candidate_model,...` (default: the models both used); `409` for different dataset versions |
| GET | `/runs/{base}/compare/{candidate}/samples` | Both sides of each sample, biggest score change first; `?base_model_id=&candidate_model_id=` (required), `?change=regressed\|improved\|errored\|unchanged`, paged |
| GET | `/version` | `{"name": "prill", "version", "api": 1}`; the desktop app checks `api` before connecting |
| GET | `/healthz`, `/readyz` | Liveness; readiness checks the Catalog, Orchestrator and Results services |

Watch a run from a terminal (the browser's `EventSource` uses the session
cookie the same way):

```bash
curl -N -b cookies.txt http://127.0.0.1:8000/api/v1/runs/<run-id>/events
```

Counts in progress and summaries: `passed + failed` were scored;
`errored` never got an answer to score (provider errors, timeouts,
refusals, or a judge that gave no verdict). The pass rate is
`passed / (passed + failed)`. A summary's `cost_usd` is everything the run
spent; for an `llm_judge` run, `judge.cost_usd` is the judge's share, and
each model's `judge_cost_usd` is what grading its answers cost (not in its
own `cost_usd`).

Run statuses: `pending` → `expanding` → `running` → `completed` (or
`failed`), or `cancelling` → `cancelled`. An error's kind is one of
`timeout`, `rate_limited`, `provider_error`, `invalid_request`,
`scorer_error`, `refused` (the model declined), `no_answer` (it ran out of
`max_output_tokens` before writing any text), or `dead_lettered` when every
attempt was lost.

Dataset format, one JSON object per line:

```json
{"input": "What is 7 * 8?", "expected": "56", "metadata": {"topic": "multiplication"}}
```
