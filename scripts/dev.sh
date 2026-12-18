#!/usr/bin/env bash
# Runs every Crucible service in one terminal, with each log line prefixed
# by its service. Ctrl-C stops them all. Starts the infrastructure
# (`make up`) if it isn't running; settings come from .env (`make setup`).
set -euo pipefail
cd "$(dirname "$0")/.."

if [[ -f .env ]]; then
  set -a; source .env; set +a
fi

SERVICES=(mock-llm catalog orchestrator worker results bff)

# The services need Postgres, Kafka, Redis and the object store. If Crucible's
# own containers aren't running (Docker restarted, the Mac slept, or `make up`
# was never run), start them first instead of letting every service time out.
# (Checking the containers, not just the ports: another project's Postgres on
# 5432 (the default) would accept connections and fail in confusing ways.)
COMPOSE=(docker compose -f deploy/docker-compose.yml)
INFRA=(postgres redpanda redis seaweedfs)
infra_up() {
  local running svc
  running=$("${COMPOSE[@]}" ps --status running --services 2>/dev/null) || return 1
  for svc in "${INFRA[@]}"; do
    grep -qx "$svc" <<<"$running" || return 1
  done
}
# Ports Crucible publishes, and who else might hold them.
port_conflicts() {
  local port holder found=0
  for port in 15432 29092 16379 8333 18080; do
    (exec 3<>"/dev/tcp/127.0.0.1/$port") 2>/dev/null || continue
    holder=$(docker ps --filter "publish=$port" --format '{{.Names}}' | head -1)
    [[ $holder == crucible-* ]] && continue
    echo "  port $port is in use by ${holder:-a process outside Docker (see: lsof -nP -iTCP:$port -sTCP:LISTEN)}" >&2
    found=1
  done
  return $((1 - found))
}
if ! infra_up; then
  if ! docker info >/dev/null 2>&1; then
    echo "Docker isn't running. Start Docker Desktop, then run make dev again." >&2
    exit 1
  fi
  if port_conflicts; then
    echo "Crucible's infrastructure can't start: the ports above belong to something else" >&2
    echo "(another project's containers?). Stop it (e.g. docker stop <name>), then run make dev again." >&2
    exit 1
  fi
  echo "infrastructure isn't running; starting it (make up)..."
  make up
fi

# Build once up front: concurrent `cargo run`s would block on the build lock.
cargo build $(printf -- '-p %s ' "${SERVICES[@]}")

# The web app's dependencies, the first time (or after package-lock changes).
if [[ ! -d web/node_modules || web/package-lock.json -nt web/node_modules ]]; then
  echo "installing the web app's dependencies (npm ci)..."
  (cd web && npm ci --no-audit --no-fund)
fi

pids=()
cleanup() {
  trap - EXIT
  echo
  echo "stopping services..."
  kill ${pids[@]+"${pids[@]}"} 2>/dev/null || true
  wait 2>/dev/null || true
}
trap cleanup EXIT
trap 'exit 0' INT TERM   # a deliberate stop is a success; the EXIT trap stops every service

# Each service runs in the background; its output is prefixed and colored.
run() {
  local name=$1 color=$2
  shift 2
  local prefix
  prefix=$(printf '\033[%sm[%-12s]\033[0m ' "$color" "$name")
  # Process substitution keeps $! pointing at the service itself, not a pipe.
  "$@" > >(sed -u "s/^/$prefix/") 2>&1 &
  pids+=($!)
}

# Services connect to each other lazily and retry, so start order doesn't matter.
colors=(33 35 32 34 31 36)
for i in "${!SERVICES[@]}"; do
  run "${SERVICES[$i]}" "${colors[$i]}" "./target/debug/${SERVICES[$i]}"
done
# The Vite dev server: hot reload, and /api forwarded to the BFF. `exec`
# makes the subshell become Vite, so stopping it stops Vite.
run web 37 bash -c 'cd web && exec ./node_modules/.bin/vite --clearScreen false'

echo
echo "web app:      http://localhost:5173   <- open this"
echo "bff:          http://${BFF_HTTP_ADDR:-127.0.0.1:8000}"
echo "catalog:      gRPC on ${CATALOG_GRPC_ADDR:-127.0.0.1:51051}"
echo "orchestrator: gRPC on ${ORCH_GRPC_ADDR:-127.0.0.1:51052}"
echo "results:      gRPC on ${RESULTS_GRPC_ADDR:-127.0.0.1:51053}"
echo "mock-llm:     http://${MOCK_LLM_ADDR:-127.0.0.1:8090}"
echo "kafka ui:     http://localhost:18080  (Ctrl-C stops everything)"

# Exit as soon as any service dies, taking the others down with it.
# (A polling loop rather than `wait -n`, which macOS's bash 3.2 lacks.)
all_alive() {
  local pid
  for pid in "${pids[@]}"; do
    kill -0 "$pid" 2>/dev/null || return 1
  done
}
while all_alive; do
  sleep 1
done
echo "a service exited; see its log above"
