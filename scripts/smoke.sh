#!/usr/bin/env bash
# End-to-end smoke test of the REST API against locally running services
# (`make up`, then `make dev` in another terminal). Needs curl and jq.
set -euo pipefail

BASE="${BASE:-http://127.0.0.1:8000/api/v1}"
ADMIN_EMAIL="${ADMIN_EMAIL:-admin@prill.local}"
ADMIN_PASSWORD="${ADMIN_PASSWORD:-change-me-admin}"
DATASET="$(dirname "$0")/../examples/datasets/arithmetic.jsonl"
EMAIL="smoke-$(date +%s)@example.com"
JAR="$(mktemp)"
trap 'rm -f "$JAR"' EXIT

step() { printf '\n\033[1;36m== %s\033[0m\n' "$*"; }
# curl wrapper: fails on HTTP errors and prints the JSON error body.
call() {
  local out status
  out=$(curl -sS -w '\n%{http_code}' -b "$JAR" -c "$JAR" "$@")
  status=${out##*$'\n'}
  out=${out%$'\n'*}
  if [[ $status -ge 400 ]]; then
    echo "HTTP $status: $out" >&2
    exit 1
  fi
  echo "$out"
}

step "readiness"
curl -sS "${BASE%/api/v1}/readyz" | jq -c .

step "admin login, list provider models (mock model is seeded)"
ADMIN_TOKEN=$(curl -sS -X POST "$BASE/auth/login" -H 'content-type: application/json' \
  -d "{\"email\":\"$ADMIN_EMAIL\",\"password\":\"$ADMIN_PASSWORD\"}" | jq -r .access_token)
curl -sS "$BASE/provider-models" -H "authorization: Bearer $ADMIN_TOKEN" \
  | jq -r '.[] | "  \(.provider)/\(.model_name)  rpm=\(.rpm_limit)"'

step "register $EMAIL (session cookie)"
call -X POST "$BASE/auth/register" -H 'content-type: application/json' \
  -d "{\"email\":\"$EMAIL\",\"password\":\"password123\"}" | jq -c '.user'

step "upload dataset (streamed through the BFF to the Catalog)"
V1=$(call -X POST "$BASE/datasets" -F name=arithmetic -F 'description=Basic arithmetic' -F "file=@$DATASET")
echo "$V1" | jq -c '{version, sample_count, sha256: .sha256[0:12]}'
DATASET_ID=$(echo "$V1" | jq -r .dataset_id)
DV1=$(echo "$V1" | jq -r .id)

step "upload a second version"
call -X POST "$BASE/datasets/$DATASET_ID/versions" -F "file=@$DATASET" | jq -c '{version, sample_count}'

step "first page of samples"
call "$BASE/dataset-versions/$DV1/samples?limit=3" | jq -c '{inputs: [.items[].input[0:30]], next_cursor}'

step "create eval (exact match) and a v2 (regex)"
EV=$(call -X POST "$BASE/evals" -H 'content-type: application/json' -d "{
  \"name\": \"arithmetic-exact\",
  \"dataset_version_id\": \"$DV1\",
  \"prompt_template\": \"{{input}}\",
  \"scorer\": {\"type\": \"exact_match\", \"config\": {\"trim_whitespace\": true}}
}")
EVAL_ID=$(echo "$EV" | jq -r .eval_id)
echo "$EV" | jq -c '{version, scorer}'
call -X POST "$BASE/evals/$EVAL_ID/versions" -H 'content-type: application/json' -d "{
  \"dataset_version_id\": \"$DV1\",
  \"prompt_template\": \"Answer with digits only. {{input}}\",
  \"scorer\": {\"type\": \"regex\", \"config\": {\"pattern\": \"^[0-9]+$\"}}
}" | jq -c '{version, scorer}'

step "eval snapshot (what the Orchestrator will pin a run to)"
call "$BASE/evals/$EVAL_ID/snapshot" | jq -c '{eval: .eval.name, version: .eval_version.version, dataset: .dataset_name, samples: .dataset_version.sample_count}'

step "admin adds a second mock model, with a price (so the run compares two models and costs something)"
curl -sS -o /dev/null -X POST "$BASE/provider-models" -H "authorization: Bearer $ADMIN_TOKEN" \
  -H 'content-type: application/json' -d '{
  "provider": "mock", "model_name": "mock-sloppy", "display_name": "Mock Sloppy",
  "rpm_limit": 600000, "tpm_limit": 100000000, "price_in_micros_per_mtok": 0, "price_out_micros_per_mtok": 0
}'   # 409 on later runs: it already exists, which is fine
SLOPPY_ID=$(call "$BASE/provider-models" | jq -r '.[] | select(.model_name == "mock-sloppy") | .id')
call -X PATCH "$BASE/provider-models/$SLOPPY_ID" -H "authorization: Bearer $ADMIN_TOKEN" \
  -H 'content-type: application/json' \
  -d '{"price_in_micros_per_mtok": 3000000, "price_out_micros_per_mtok": 15000000}' >/dev/null
MODEL_IDS=$(call "$BASE/provider-models" | jq -c '[.[] | select(.provider == "mock" and .enabled) | .id]')
call "$BASE/provider-models" | jq -r '.[] | select(.provider == "mock") | "  \(.display_name): $\(.price_in_micros_per_mtok / 1e6) in / $\(.price_out_micros_per_mtok / 1e6) out per MTok"'

step "run eval v1 (exact match) against both mock models"
RUN=$(call -X POST "$BASE/runs" -H 'content-type: application/json' \
  -d "{\"eval_id\": \"$EVAL_ID\", \"eval_version\": 1, \"model_ids\": $MODEL_IDS}")
RUN_ID=$(echo "$RUN" | jq -r .id)
echo "$RUN" | jq -c '{id, status, total_tasks}'

step "follow it live over SSE: Workers -> eval.results -> Results -> Redis -> BFF -> this terminal"
# The stream closes by itself after the run's final `end` event.
EVENTS=$(curl -sSN --max-time 90 -b "$JAR" "$BASE/runs/$RUN_ID/events")
echo "$EVENTS" | sed -n 's/^data: //p' | jq -rc 'select(.counts) | "  \(.state)  \(.counts.done)/\(.counts.total) done  \(.throughput_per_sec)/s" + (if .eta_seconds then "  ~\(.eta_seconds)s left" else "" end)'
echo "$EVENTS" | grep -q '^event: end' || { echo "the stream ended without an end event" >&2; exit 1; }
STATUS=$(call "$BASE/runs/$RUN_ID" | jq -r .status)
[[ $STATUS == completed ]] || { echo "run did not complete (status: $STATUS)" >&2; exit 1; }

step "summary per model (from the Results service)"
call "$BASE/runs/$RUN_ID/summary" | jq -r '
  .models[] | "  \(.display_name): \(.counts.passed) passed, \(.counts.failed) failed, \(.counts.errored) errored" +
  "  pass rate \(.pass_rate * 100 | floor)%  p50 \(.latency_p50_ms)ms  p95 \(.latency_p95_ms)ms" +
  "  tokens \(.input_tokens)/\(.output_tokens)  cost $\(.cost_usd)"'

step "per-sample results: the failures"
call "$BASE/runs/$RUN_ID/results?outcome=failed&limit=3" | jq -r '.items[] | "  #\(.sample_ordinal) \(.prompt[0:40])...  expected \(.expected)  got \(.output)"'
call "$BASE/runs?eval_id=$EVAL_ID" | jq -c '{runs: [.items[] | {status, total_tasks}]}'

step "LLM judge: the priced mock grades the free mock's answers"
ECHO_ID=$(call "$BASE/provider-models" | jq -r '.[] | select(.model_name == "mock-echo") | .id')
JUDGED=$(call -X POST "$BASE/evals" -H 'content-type: application/json' -d "{
  \"name\": \"arithmetic-judged\",
  \"dataset_version_id\": \"$DV1\",
  \"prompt_template\": \"{{input}}\",
  \"scorer\": {\"type\": \"llm_judge\", \"config\": {
    \"judge_provider_model_id\": \"$SLOPPY_ID\", \"rubric\": \"Pass if the answer is the right number.\"}}
}" | jq -r .eval_id)
JRUN_ID=$(call -X POST "$BASE/runs" -H 'content-type: application/json' \
  -d "{\"eval_id\": \"$JUDGED\", \"model_ids\": [\"$ECHO_ID\"]}" | jq -r .id)
for _ in $(seq 1 60); do
  [[ $(call "$BASE/runs/$JRUN_ID" | jq -r .status) == completed ]] && break
  sleep 1
done
JSUM=$(call "$BASE/runs/$JRUN_ID/summary")
echo "$JSUM" | jq -r '.models[] | "  \(.display_name): \(.counts.passed) passed, \(.counts.failed) failed, \(.counts.errored) errored; judging cost $\(.judge_cost_usd)"'
echo "$JSUM" | jq -r '"  judge \(.judge.display_name): $\(.judge.cost_usd) of $\(.cost_usd) total"'
echo "$JSUM" | jq -e '.progress.state == "completed" and .judge.cost_micros > 0 and .cost_micros == .judge.cost_micros' >/dev/null \
  || { echo "the judged run didn't complete with its judge's cost" >&2; exit 1; }
call "$BASE/runs/$JRUN_ID/results?limit=2" | jq -r '.items[] | "  #\(.sample_ordinal) got \(.output)  judge: \(.score_detail)"'

step "compare: eval v2 (regex) against v1 (exact match), sample by sample"
RUN2_ID=$(call -X POST "$BASE/runs" -H 'content-type: application/json' \
  -d "{\"eval_id\": \"$EVAL_ID\", \"eval_version\": 2, \"model_ids\": $MODEL_IDS}" | jq -r .id)
for _ in $(seq 1 60); do
  [[ $(call "$BASE/runs/$RUN2_ID/summary" | jq -r .progress.state) == completed ]] && break
  sleep 1
done
CMP=$(call "$BASE/runs/$RUN_ID/compare/$RUN2_ID")
echo "$CMP" | jq -r '.pairs[] | "  \(.base_display_name): \(.regressed) regressed, \(.improved) improved, \(.errored) errored, \(.unchanged) unchanged; pass rate \(.base_pass_rate) -> \(.candidate_pass_rate)"'
echo "$CMP" | jq -e '(.pairs | length) == 2 and all(.pairs[]; .compared == 8 and .regressed + .improved + .errored + .unchanged == 8)' >/dev/null \
  || { echo "the comparison didn't pair both models over all 8 samples" >&2; exit 1; }
FIRST=$(echo "$CMP" | jq -r '.pairs[0].base_model_id')
N=$(call "$BASE/runs/$RUN_ID/compare/$RUN2_ID/samples?base_model_id=$FIRST&candidate_model_id=$FIRST&limit=100" | jq '.items | length')
[[ $N == 8 ]] || { echo "expected 8 compared samples, got $N" >&2; exit 1; }
CODE=$(curl -sS -o /dev/null -w '%{http_code}' -b "$JAR" "$BASE/runs/$RUN_ID/compare/$RUN_ID")
[[ $CODE == 400 ]] || { echo "comparing a run with itself should be a 400, got $CODE" >&2; exit 1; }

step "one trace follows the run: BFF -> Orchestrator -> Catalog -> Worker -> Results (Jaeger)"
JAEGER="${JAEGER_URL:-http://localhost:16686}"
if ! services=$(curl -fsS "$JAEGER/api/v3/services" 2>/dev/null) \
  || ! jq -e '.services | index("orchestrator")' <<<"$services" >/dev/null; then
  echo "  skipped: Jaeger isn't at $JAEGER, or the services don't export traces (OTEL_EXPORTER_OTLP_ENDPOINT)"
else
  want='["bff","catalog","orchestrator","results","worker"]'
  attrs=$(jq -rn --arg id "$RUN_ID" '{"prill.run_id": $id} | tojson | @uri')
  trace="" got="[]"
  # Spans are exported in batches every few seconds.
  for _ in $(seq 1 30); do
    window=$(jq -rn '"query.start_time_min=\(now - 1800 | strftime("%Y-%m-%dT%H:%M:%SZ"))&query.start_time_max=\(now + 60 | strftime("%Y-%m-%dT%H:%M:%SZ"))"')
    trace=$(curl -fsS "$JAEGER/api/v3/traces?query.service_name=orchestrator&query.operation_name=expand%20run&query.attributes=$attrs&query.search_depth=5&$window" 2>/dev/null \
      | jq -r '[.result.resourceSpans[]?.scopeSpans[].spans[].traceId][0] // empty') || trace=""
    if [[ -n $trace ]]; then
      spans=$(curl -fsS "$JAEGER/api/v3/traces/$trace")
      got=$(jq -c '[.result.resourceSpans[].resource.attributes[] | select(.key == "service.name") | .value.stringValue] | unique' <<<"$spans")
      jq -e --argjson want "$want" '. as $got | $want - $got == []' <<<"$got" >/dev/null && break
    fi
    sleep 1
  done
  [[ -n $trace ]] || { echo "no trace in Jaeger for run $RUN_ID" >&2; exit 1; }
  jq -e --argjson want "$want" '. as $got | $want - $got == []' <<<"$got" >/dev/null \
    || { echo "trace $trace reaches only $got; expected $want" >&2; exit 1; }
  n=$(jq '[.result.resourceSpans[].scopeSpans[].spans[]] | length' <<<"$spans")
  echo "  trace $trace: $n spans across $(jq -r 'join(", ")' <<<"$got")"
  echo "  open it: $JAEGER/trace/$trace"
fi

step "every service serves metrics for Prometheus"
if ! curl -fsS "http://127.0.0.1:9101/metrics" >/dev/null 2>&1; then
  echo "  skipped: nothing on :9101 (set the *_METRICS_ADDR settings from .env.example)"
else
  for check in bff:9101:http_server_requests_total catalog:9102:rpc_server_requests_total \
    orchestrator:9103:prill_tasks_published_total results:9104:prill_results_recorded_total \
    worker:9105:prill_worker_tasks_total; do
    IFS=: read -r name port metric <<<"$check"
    curl -fsS "http://127.0.0.1:$port/metrics" | grep -q "^$metric" \
      || { echo "$name (:$port) doesn't report $metric" >&2; exit 1; }
    printf '  %-13s :%s  %s\n' "$name" "$port" "$metric"
  done
fi

step "errors use one JSON shape"
curl -sS -b "$JAR" "$BASE/datasets/00000000-0000-7000-8000-000000000000" | jq -c .

printf '\n\033[1;32mSmoke test passed.\033[0m\n'
