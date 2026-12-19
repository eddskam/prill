#!/usr/bin/env bash
# Chaos test: a 5,000-task run on the mock provider with three workers, two
# of which are killed with SIGKILL halfway through. It passes only if every
# task ends up with exactly one counted result, nothing is lost, and the
# Orchestrator and the Results service agree to the task.
#
# Starts its own copy of every service (logs in a temp folder), so stop
# `make dev` first. Needs the infrastructure (`make up`), curl and jq.
# Knobs: CHAOS_TASKS, CHAOS_WORKERS, CHAOS_KILL, CHAOS_CONCURRENCY,
# CHAOS_ERROR_RATE (fraction of mock calls that fail and get retried).
set -euo pipefail
cd "$(dirname "$0")/.."
if [[ -f .env ]]; then
  set -a; source .env; set +a
fi

TASKS=${CHAOS_TASKS:-5000}
WORKERS=${CHAOS_WORKERS:-3}
KILL=${CHAOS_KILL:-2}
CONCURRENCY=${CHAOS_CONCURRENCY:-8}
ERROR_RATE=${CHAOS_ERROR_RATE:-0.02}
BASE="http://${BFF_HTTP_ADDR:-127.0.0.1:8000}"
API="$BASE/api/v1"
TMP=${TMPDIR:-/tmp}
LOGS=$(mktemp -d "${TMP%/}/prill-chaos.XXXXXX")
JAR="$LOGS/cookies"

bold() { printf '\033[1m%s\033[0m\n' "$*"; }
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

[[ $KILL -lt $WORKERS ]] || die "CHAOS_KILL ($KILL) must leave at least one of CHAOS_WORKERS ($WORKERS) alive"
for port in 8000 8090 51051 51052 51053; do
  if (exec 3<>"/dev/tcp/127.0.0.1/$port") 2>/dev/null; then
    die "port $port is in use. Stop \`make dev\` (the chaos test runs its own services) and try again."
  fi
done
docker compose -f deploy/docker-compose.yml ps --status running --services 2>/dev/null | grep -qx postgres \
  || die "the infrastructure isn't running; start it with \`make up\`"

step "building"
cargo build -q -p mock-llm -p catalog -p orchestrator -p worker -p results -p bff

pids=()
workers=()
cleanup() {
  trap - EXIT
  kill ${pids[@]+"${pids[@]}"} 2>/dev/null || true
  wait 2>/dev/null || true
}
trap cleanup EXIT
trap 'exit 130' INT TERM
start() {
  local name=$1
  shift
  env RUST_LOG="${CHAOS_LOG:-warn,worker=info,orchestrator=info}" LOG_FORMAT=json "$@" \
    >"$LOGS/$name.log" 2>&1 &
  pids+=($!)
}

step "starting services (logs: $LOGS)"
# 100-300 ms per call: slow enough to kill the workers halfway through.
start mock-llm env MOCK_MIN_LATENCY_MS=100 MOCK_MAX_LATENCY_MS=300 MOCK_ERROR_RATE="$ERROR_RATE" ./target/debug/mock-llm
start catalog ./target/debug/catalog
start orchestrator ./target/debug/orchestrator
start results ./target/debug/results
start bff ./target/debug/bff
for i in $(seq 1 "$WORKERS"); do
  # Each Worker serves its metrics on its own port: 9105, 9115, 9125, ...
  start "worker-$i" env WORKER_ID="chaos-worker-$i" WORKER_CONCURRENCY="$CONCURRENCY" \
    WORKER_METRICS_ADDR="127.0.0.1:$((9105 + 10 * (i - 1)))" ./target/debug/worker
  workers+=($!)
done
for _ in $(seq 1 120); do
  curl -sf "$BASE/readyz" >/dev/null 2>&1 && break
  sleep 0.5
done
curl -sf "$BASE/readyz" >/dev/null || die "the services didn't become ready"
echo "$WORKERS workers x $CONCURRENCY concurrent tasks"

step "setting up a $TASKS-sample eval"
EMAIL="chaos-$(date +%s)@example.com"
call -X POST "$API/auth/register" -H 'content-type: application/json' \
  -d "{\"email\":\"$EMAIL\",\"password\":\"password123\"}" >/dev/null
MODEL=$(call "$API/provider-models" | jq -r '[.[] | select(.provider == "mock" and .enabled)][0].id')
[[ $MODEL != null ]] || die "no enabled mock model (the Catalog seeds one at startup)"
awk -v n="$TASKS" 'BEGIN { for (i = 0; i < n; i++) printf "{\"input\":\"What is %d + %d?\",\"expected\":\"%d\"}\n", i, i, 2 * i }' \
  >"$LOGS/chaos.jsonl"
DV=$(call -X POST "$API/datasets" -F name=chaos -F "file=@$LOGS/chaos.jsonl" | jq -r .id)
EVAL=$(call -X POST "$API/evals" -H 'content-type: application/json' -d "{
  \"name\": \"chaos\", \"dataset_version_id\": \"$DV\", \"prompt_template\": \"{{input}}\",
  \"scorer\": {\"type\": \"exact_match\", \"config\": {}}}" | jq -r .eval_id)

step "running, and killing $KILL of $WORKERS workers halfway"
T0=$(now_ms)
RUN=$(call -X POST "$API/runs" -H 'content-type: application/json' \
  -d "{\"eval_id\": \"$EVAL\", \"model_ids\": [\"$MODEL\"], \"max_output_tokens\": 64}" | jq -r .id)
echo "run $RUN"
killed_at=0 done_at_kill=0 state=running done=0
deadline=$((SECONDS + ${CHAOS_TIMEOUT:-900}))
while :; do
  progress=$(call "$API/runs/$RUN/summary" | jq -c .progress)
  done=$(jq -r .counts.done <<<"$progress")
  state=$(jq -r .state <<<"$progress")
  printf '\r  %5d / %d done  %6.1f/s  %s   ' "$done" "$TASKS" "$(jq -r .throughput_per_sec <<<"$progress")" "$state"
  if [[ $killed_at == 0 && $done -ge $((TASKS / 2)) ]]; then
    killed_at=$(now_ms)
    done_at_kill=$done
    for pid in "${workers[@]:0:$KILL}"; do
      kill -9 "$pid"
      { wait "$pid"; } 2>/dev/null || true   # reap it quietly (no "Killed: 9")
    done
    printf '\n  SIGKILLed %d workers at %d/%d done\n' "$KILL" "$done" "$TASKS"
  fi
  [[ $state == running ]] || break
  [[ $SECONDS -lt $deadline ]] || die "the run didn't finish in time ($done/$TASKS)"
  sleep 1
done
T1=$(now_ms)
echo
[[ $state == completed ]] || die "the run ended as $state"
[[ $killed_at != 0 ]] || die "the run finished before any worker was killed; raise CHAOS_TASKS"

step "checking"
ok=1
check() {
  if [[ $2 == "$3" ]]; then
    printf '  \033[32mok\033[0m   %-52s %s\n' "$1" "$2"
  else
    printf '  \033[31mFAIL\033[0m %-52s %s (expected %s)\n' "$1" "$2" "$3"
    ok=0
  fi
}
orch=$(call "$API/runs/$RUN")
check "orchestrator: run status" "$(jq -r .status <<<"$orch")" completed
check "orchestrator: succeeded + failed" "$(jq -r '.succeeded + .failed' <<<"$orch")" "$TASKS"
counts=$(call "$API/runs/$RUN/summary" | jq -c .progress.counts)
check "results service: tasks with a result" "$(jq -r .done <<<"$counts")" "$TASKS"
check "results service: passed + failed + errored" "$(jq -r '.passed + .failed + .errored' <<<"$counts")" "$TASKS"
check "services agree on errors (orchestrator failed = errored)" \
  "$(jq -r .failed <<<"$orch")" "$(jq -r .errored <<<"$counts")"
check "orchestrator db: tasks, each with one outcome" \
  "$(psql_in orchestrator "SELECT count(*) FROM tasks WHERE run_id = '$RUN' AND status IN ('succeeded', 'failed')")" "$TASKS"
check "results db: result rows / distinct tasks" \
  "$(psql_in results "SELECT count(*) || ' / ' || count(DISTINCT task_id) FROM task_results WHERE run_id = '$RUN'")" \
  "$TASKS / $TASKS"
published=$(docker exec prill-redpanda-1 rpk topic consume eval.results -o "@$T0:end" -f '%k\n' 2>/dev/null \
  | grep -c "$RUN" || true)
retried=$(psql_in orchestrator "SELECT count(*) FROM tasks WHERE run_id = '$RUN' AND attempt > 1")
workers_used=$(psql_in results "SELECT string_agg(worker_id || '=' || n, ', ' ORDER BY worker_id) FROM
  (SELECT worker_id, count(*) n FROM task_results WHERE run_id = '$RUN' GROUP BY worker_id) w")

step "timings"
secs() { awk -v ms="$1" 'BEGIN { printf "%.1f s", ms / 1000 }'; }
rate() { awk -v n="$1" -v ms="$2" 'BEGIN { printf "%.0f tasks/s", (ms > 0) ? n * 1000 / ms : 0 }'; }
printf '  %-40s %s\n' "total" "$(secs $((T1 - T0)))"
printf '  %-40s %s (%s)\n' "until the kill ($done_at_kill done)" "$(secs $((killed_at - T0)))" \
  "$(rate "$done_at_kill" $((killed_at - T0)))"
printf '  %-40s %s (%s)\n' "after the kill, $((WORKERS - KILL)) worker(s) left" "$(secs $((T1 - killed_at)))" \
  "$(rate $((TASKS - done_at_kill)) $((T1 - killed_at)))"
printf '  %-40s %s\n' "results published to eval.results" "$published"
printf '  %-40s %s\n' "duplicates absorbed (first result wins)" "$((published > TASKS ? published - TASKS : 0))"
printf '  %-40s %s\n' "tasks retried after their lease expired" "$retried"
printf '  %-40s %s\n' "results recorded, by worker" "$workers_used"

echo
if [[ $ok == 1 ]]; then
  bold "PASS: $TASKS tasks, $KILL of $WORKERS workers killed mid-run, no task lost, none counted twice"
else
  die "see the checks above"
fi
