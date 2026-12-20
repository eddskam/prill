#!/usr/bin/env bash
# Benchmarks: how fast the pipeline itself is, with the model taken out of
# the picture (the mock provider answers instantly).
#
#  1. Throughput: BENCH_RUNS runs of BENCH_TASKS tasks with 1, 2, then 4
#     Workers (BENCH_WORKERS), timed from POST /runs until the run completes.
#     Each Worker count gets a small warm-up run first, which isn't counted.
#  2. Live progress lag: during each run an event-stream client records when
#     each progress event arrives; the lag is the time from the task that
#     brought the count to N finishing on a Worker to the client seeing N.
#  3. Read API latency: oha against GET /runs/{id} and a page of results,
#     with the database holding every result from step 1.
#
# Release builds; starts its own copy of every service, so stop `make dev`
# first. Needs the infrastructure (`make up`), curl, jq, python3 and oha
# (`cargo install oha`). Writes a Markdown table to target/bench/.
set -euo pipefail
cd "$(dirname "$0")/.."
if [[ -f .env ]]; then
  set -a
  # shellcheck disable=SC1091
  source .env
  set +a
fi

TASKS=${BENCH_TASKS:-50000}
RUNS=${BENCH_RUNS:-3}
WORKER_COUNTS=${BENCH_WORKERS:-"1 2 4"}
CONCURRENCY=${BENCH_CONCURRENCY:-64}
WARMUP=${BENCH_WARMUP_TASKS:-2000}
OHA_SECS=${BENCH_OHA_SECS:-15}
OHA_CONNS=${BENCH_OHA_CONNECTIONS:-32}
BASE="http://${BFF_HTTP_ADDR:-127.0.0.1:8000}"
API="$BASE/api/v1"
TMP=${TMPDIR:-/tmp}
LOGS=$(mktemp -d "${TMP%/}/prill-bench.XXXXXX")
JAR="$LOGS/cookies"
OUT_DIR=target/bench
OUT="$OUT_DIR/$(date +%Y-%m-%d-%H%M).md"

step() { printf '\n\033[1;36m== %s\033[0m\n' "$*"; }
die() { printf '\033[1;31mFAIL: %s\033[0m\n' "$*" >&2; echo "logs: $LOGS" >&2; exit 1; }
now_ms() { python3 -c 'import time; print(int(time.time() * 1000))'; }
call() {
  local out status
  out=$(curl -sS -w '\n%{http_code}' -b "$JAR" -c "$JAR" "$@")
  status=${out##*$'\n'}
  out=${out%$'\n'*}
  [[ $status -lt 400 ]] || die "HTTP $status from $*: $out"
  echo "$out"
}
psql_in() { docker exec prill-postgres-1 psql -U postgres -d "$1" -tAc "$2"; }
median() { sort -n | awk '{ a[NR] = $1 } END { print (NR % 2) ? a[(NR + 1) / 2] : (a[NR / 2] + a[NR / 2 + 1]) / 2 }'; }

command -v oha >/dev/null || die "oha is missing; install it with \`cargo install oha\`"
for port in 8000 8090 51051 51052 51053; do
  if (exec 3<>"/dev/tcp/127.0.0.1/$port") 2>/dev/null; then
    die "port $port is in use. Stop \`make dev\` (the benchmark runs its own services) and try again."
  fi
done
grep -qx postgres < <(docker compose -f deploy/docker-compose.yml ps --status running --services 2>/dev/null) \
  || die "the infrastructure isn't running; start it with \`make up\`"

step "building (release)"
cargo build -q --release -p mock-llm -p catalog -p orchestrator -p worker -p results -p bff

pids=()
workers=()
cleanup() {
  trap - EXIT
  kill ${pids[@]+"${pids[@]}"} ${workers[@]+"${workers[@]}"} 2>/dev/null || true
  wait 2>/dev/null || true
}
trap cleanup EXIT
trap 'exit 130' INT TERM
start() {
  local name=$1
  shift
  env RUST_LOG="${BENCH_LOG:-warn}" LOG_FORMAT=json "$@" >"$LOGS/$name.log" 2>&1 &
  pids+=($!)
}
start_workers() {
  workers=()
  for i in $(seq 1 "$1"); do
    env RUST_LOG="${BENCH_LOG:-warn}" LOG_FORMAT=json WORKER_ID="bench-worker-$i" \
      WORKER_CONCURRENCY="$CONCURRENCY" WORKER_METRICS_ADDR="127.0.0.1:$((9105 + 10 * (i - 1)))" \
      ./target/release/worker >"$LOGS/worker-$1-$i.log" 2>&1 &
    workers+=($!)
  done
}
stop_workers() {
  kill ${workers[@]+"${workers[@]}"} 2>/dev/null || true
  for pid in ${workers[@]+"${workers[@]}"}; do { wait "$pid"; } 2>/dev/null || true; done
  workers=()
}

step "starting services (logs: $LOGS)"
start mock-llm env MOCK_MIN_LATENCY_MS=0 MOCK_MAX_LATENCY_MS=0 ./target/release/mock-llm
start catalog ./target/release/catalog
start orchestrator ./target/release/orchestrator
start results ./target/release/results
start bff ./target/release/bff
for _ in $(seq 1 120); do
  curl -sf "$BASE/readyz" >/dev/null 2>&1 && break
  sleep 0.5
done
curl -sf "$BASE/readyz" >/dev/null || die "the services didn't become ready"

step "setting up evals of $TASKS and $WARMUP samples"
EMAIL="bench-$(date +%s)@example.com"
TOKEN=$(call -X POST "$API/auth/register" -H 'content-type: application/json' \
  -d "{\"email\":\"$EMAIL\",\"password\":\"password123\"}" | jq -r .access_token)
MODEL=$(call "$API/provider-models" | jq -r '[.[] | select(.provider == "mock" and .enabled)][0].id')
[[ $MODEL != null ]] || die "no enabled mock model (the Catalog seeds one at startup)"
make_eval() {
  awk -v n="$2" 'BEGIN { for (i = 0; i < n; i++) printf "{\"input\":\"What is %d + %d?\",\"expected\":\"%d\"}\n", i, i, 2 * i }' \
    >"$LOGS/$1.jsonl"
  local dv
  dv=$(call -X POST "$API/datasets" -F "name=$1" -F "file=@$LOGS/$1.jsonl" | jq -r .id)
  call -X POST "$API/evals" -H 'content-type: application/json' -d "{
    \"name\": \"$1\", \"dataset_version_id\": \"$dv\", \"prompt_template\": \"{{input}}\",
    \"scorer\": {\"type\": \"exact_match\", \"config\": {}}}" | jq -r .eval_id
}
EVAL=$(make_eval bench "$TASKS")
WARM_EVAL=$(make_eval warmup "$WARMUP")

# Runs an eval to completion; prints "<seconds> <lag p50> <lag p95> <lag max>".
run_once() {
  local eval=$1 n=$2 tag=$3 t0 t1 run state watcher
  t0=$(now_ms)
  run=$(call -X POST "$API/runs" -H 'content-type: application/json' \
    -d "{\"eval_id\": \"$eval\", \"model_ids\": [\"$MODEL\"], \"max_output_tokens\": 16}" | jq -r .id)
  python3 scripts/sse_lag.py watch "$API/runs/$run/events" "$TOKEN" "$LOGS/$tag.events" &
  watcher=$!
  local deadline=$((SECONDS + ${BENCH_TIMEOUT:-600}))
  while :; do
    state=$(call "$API/runs/$run" | jq -r .status)
    [[ $state == pending || $state == expanding || $state == running ]] || break
    [[ $SECONDS -lt $deadline ]] || die "run $run didn't finish in time"
    sleep 0.2
  done
  t1=$(now_ms)
  [[ $state == completed ]] || die "run $run ended as $state"
  wait "$watcher" || die "the event-stream client for run $run failed"
  psql_in results "SELECT (extract(epoch FROM finished_at) * 1000)::bigint FROM task_results
    WHERE run_id = '$run' ORDER BY finished_at" >"$LOGS/$tag.finished"
  [[ $(wc -l <"$LOGS/$tag.finished") -eq $n ]] || die "run $run has $(wc -l <"$LOGS/$tag.finished") results, expected $n"
  echo "$run" >"$LOGS/last-run"
  echo "$(awk -v ms=$((t1 - t0)) 'BEGIN { printf "%.2f", ms / 1000 }') $(python3 scripts/sse_lag.py lag "$LOGS/$tag.events" "$LOGS/$tag.finished")"
}

rows=()
for w in $WORKER_COUNTS; do
  step "$w worker(s) x $CONCURRENCY concurrent tasks"
  start_workers "$w"
  run_once "$WARM_EVAL" "$WARMUP" "warmup-$w" >/dev/null
  : >"$LOGS/secs-$w"
  : >"$LOGS/lag-$w"
  for r in $(seq 1 "$RUNS"); do
    read -r secs p50 p95 max < <(run_once "$EVAL" "$TASKS" "run-$w-$r")
    printf '  run %d: %6.2f s  %5.0f tasks/s   progress lag p50 %s ms, p95 %s ms, max %s ms\n' \
      "$r" "$secs" "$(awk -v n="$TASKS" -v s="$secs" 'BEGIN { print n / s }')" "$p50" "$p95" "$max"
    echo "$secs" >>"$LOGS/secs-$w"
    echo "$p50 $p95 $max" >>"$LOGS/lag-$w"
  done
  stop_workers
  secs=$(median <"$LOGS/secs-$w")
  rate=$(awk -v n="$TASKS" -v s="$secs" 'BEGIN { printf "%.0f", n / s }')
  lag50=$(cut -d' ' -f1 "$LOGS/lag-$w" | median)
  lag95=$(cut -d' ' -f2 "$LOGS/lag-$w" | median)
  lagmax=$(cut -d' ' -f3 "$LOGS/lag-$w" | sort -n | tail -1)
  rows+=("| $w | $((w * CONCURRENCY)) | $secs s | **$rate** | $lag50 ms | $lag95 ms | $lagmax ms |")
done

step "read API latency (oha, ${OHA_SECS}s, $OHA_CONNS connections)"
RUN=$(cat "$LOGS/last-run")
api_rows=()
for path in "runs/$RUN" "runs/$RUN/results?limit=50" "runs/$RUN/summary"; do
  oha --no-tui --output-format json -z "${OHA_SECS}s" -c "$OHA_CONNS" \
    -H "Authorization: Bearer $TOKEN" "$API/$path" >"$LOGS/oha.json"
  read -r rps p50 p99 ok < <(jq -r '[.summary.requestsPerSec, .latencyPercentiles.p50, .latencyPercentiles.p99,
      (.statusCodeDistribution["200"] // 0)] | @tsv' "$LOGS/oha.json")
  total=$(jq -r '[.statusCodeDistribution[]] | add' "$LOGS/oha.json")
  [[ $ok == "$total" ]] || die "GET /$path: only $ok of $total requests returned 200"
  label="GET /runs/{id}${path#runs/"$RUN"}"
  ms() { awk -v s="$1" 'BEGIN { printf "%.1f ms", s * 1000 }'; }
  printf '  %-36s %7.0f req/s   p50 %s   p99 %s\n' "$label" "$rps" "$(ms "$p50")" "$(ms "$p99")"
  api_rows+=("| \`$label\` | $(printf '%.0f' "$rps") | $(ms "$p50") | $(ms "$p99") |")
done
stored=$(psql_in results "SELECT count(*) FROM task_results")

mkdir -p "$OUT_DIR"
{
  echo "# Prill benchmark, $(date +%Y-%m-%d)"
  echo
  echo "Machine: $(sysctl -n machdep.cpu.brand_string 2>/dev/null || uname -m), $(sysctl -n hw.ncpu 2>/dev/null) cores," \
    "$(($(sysctl -n hw.memsize 2>/dev/null || echo 0) / 1073741824)) GB; $(uname -s) $(uname -r)." \
    "Services: release builds, run natively. Postgres, Redpanda and Redis: Docker."
  echo "Mock provider with zero latency; one model; exact-match scoring;" \
    "$TASKS tasks per run, median of $RUNS runs; $CONCURRENCY concurrent tasks per Worker."
  echo
  echo "| Workers | Tasks in flight | Run time | Tasks/s | Progress lag p50 | p95 | max |"
  echo "|---|---|---|---|---|---|---|"
  printf '%s\n' "${rows[@]}"
  echo
  echo "Read API: $OHA_CONNS connections for ${OHA_SECS} s each, with $stored results stored."
  echo
  echo "| Request | Requests/s | p50 | p99 |"
  echo "|---|---|---|---|"
  printf '%s\n' "${api_rows[@]}"
} >"$OUT"
step "done: $OUT"
cat "$OUT"
