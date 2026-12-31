#!/usr/bin/env bash
# Deploys a Prill version to a server over SSH, from a laptop or from CI:
# copies the production files, sets PRILL_VERSION, pulls the images,
# restarts whatever changed, then waits until https://<domain>/readyz
# answers. Rolling back is deploying the previous version.
#
#   scripts/deploy.sh <user@host> <version>      # e.g. 0.1.0, edge
#
# The server needs Docker, and a deploy/prod/.env made once by
# `~/prill/scripts/prod-init.sh <domain>` (see docs/self-hosting.md).
set -euo pipefail
[[ $# -eq 2 ]] || { echo "usage: $0 <user@host> <version>" >&2; exit 2; }
target=$1 version=${2#v}   # a tag (v1.2.3) names the image 1.2.3
cd "$(dirname "$0")/.."

echo "== copying the production files to $target:~/prill"
tar -czf - deploy/prod/compose.yml deploy/prod/Caddyfile deploy/prod/postgres-init.sh \
  deploy/prod/prometheus.yml deploy/prod/jaeger.yml deploy/prod/grafana-datasources.yml \
  deploy/prod/.env.example \
  deploy/grafana scripts/prod-init.sh \
  | ssh "$target" 'mkdir -p ~/prill && tar -xzf - -C ~/prill'

echo "== starting $version"
ssh "$target" bash -s -- "$version" <<'REMOTE'
set -euo pipefail
cd ~/prill/deploy/prod
if [[ ! -f .env ]]; then
  echo "no deploy/prod/.env on the server: run ~/prill/scripts/prod-init.sh <domain> there once" >&2
  exit 1
fi
sed -i "s|^PRILL_VERSION=.*|PRILL_VERSION=$1|" .env
docker compose pull --quiet
docker compose up -d --wait --wait-timeout 300 --remove-orphans
docker image prune -f > /dev/null
docker compose ps --format 'table {{.Service}}\t{{.Image}}\t{{.Status}}'
REMOTE

domain=$(ssh "$target" "grep '^PRILL_DOMAIN=' ~/prill/deploy/prod/.env | cut -d= -f2")
echo "== waiting for https://$domain/readyz"
for _ in $(seq 1 30); do
  if curl -fsS --max-time 5 "https://$domain/readyz"; then
    echo; echo "Prill $version is live at https://$domain"
    exit 0
  fi
  sleep 5
done
echo "https://$domain/readyz didn't answer within 150 s" >&2
exit 1
