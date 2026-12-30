# 13. Images and deployment

**Status:** Accepted (Day 13)

## Context
Until now Prill ran from `cargo run` beside a Compose file of
infrastructure. A public demo needs the services packaged, published and
run somewhere, cheaply, by one person, and anyone should be able to run the
same thing themselves.

## Decisions

### One Dockerfile, six images
A multi-stage [Dockerfile](../../Dockerfile) has a final target per service
(catalog, orchestrator, results, worker, bff, mock-llm), and
[docker-bake.hcl](../../docker-bake.hcl) builds them together. They share
one build stage, so the workspace compiles once per architecture, not six
times.

- **cargo-chef** cooks the dependencies into their own layer: a change to
  Prill's code doesn't recompile ~400 crates.
- **Runtime: `distroless/cc-debian12:nonroot`** (glibc, CA certificates, no
  shell, no package manager, uid 65532). Static musl binaries on `scratch`
  would be smaller, but rdkafka builds librdkafka from C with cmake and
  rustls uses aws-lc; both are far less trouble against glibc.
- **The BFF image includes the web app** (a Node stage builds `web/dist`),
  so the browser talks to one origin: the session cookie and SSE need no
  CORS.
- Queries compile against the committed `.sqlx` caches (`SQLX_OFFLINE`), so
  building needs no database.

Building the images found a latent bug: the Worker's HTTP client had no TLS
feature of its own and could reach HTTPS providers only because Cargo
unified features with the Catalog's when both were built together. It now
asks for rustls itself.

### amd64 and arm64, on native runners
The cheap servers worth using are often arm64 (Hetzner CAX, Oracle Ampere,
AWS Graviton), and so are Apple Silicon laptops. Each architecture builds
on its own GitHub runner (`ubuntu-24.04`, `ubuntu-24.04-arm`) and pushes by
digest; a last job joins them into one multi-arch tag
([images.yml](../../.github/workflows/images.yml)). Emulating arm64 with
QEMU makes Rust compile 5–10× slower, and cross-compiling is fragile with C
dependencies.

| Event | Tags |
|---|---|
| merge to master | `edge`, `sha-<7>` |
| tag `v1.2.3` | `1.2.3`, `1.2`, `latest` |
| tag `v1.2.3-rc.1` | `1.2.3-rc.1` |
| pull request | built for amd64, not pushed |

### One machine, Compose, Caddy
[deploy/prod/compose.yml](../../deploy/prod/compose.yml) runs everything on
one server: the five services (two Orchestrators and two Workers), the
mock provider, Postgres, Redpanda, Redis, SeaweedFS, Jaeger, Prometheus,
Grafana, and Caddy. It fits in about 6.5 GB, so a 4 vCPU / 8 GB VPS is
enough.

- **Only Caddy is reachable**, on 80 and 443, with a certificate it gets
  and renews by itself. Jaeger and Prometheus listen on the server's
  loopback, for an SSH tunnel; Grafana's dashboards are public and
  read-only at `/grafana` (totals and rates only, nobody's prompts).
  Anyone who can see a dashboard can query Grafana's data sources, so in
  production Jaeger isn't one of them.
- **Secrets are generated on the server** by `scripts/prod-init.sh` into
  `deploy/prod/.env`, never committed or sent anywhere.
- **Each service migrates its own database at startup.** sqlx takes a
  Postgres advisory lock, so two Orchestrators starting together is safe.
- **Every container has a memory limit**, so one runaway can't take the
  others down.
- No domain yet? `<ip>.sslip.io` resolves to the IP, and Caddy can get a
  real certificate for it.

Kubernetes would add a control plane, an ingress, a certificate manager
and a registry secret to run on one machine what Compose already runs.
Moving later is mostly mechanical: the images, settings and health
endpoints don't change.

### Deploying is one script
[scripts/deploy.sh](../../scripts/deploy.sh) copies the production files
over SSH, sets `PRILL_VERSION`, runs `docker compose pull` and `up --wait`,
and then waits for `https://<domain>/readyz`, which checks the BFF reaches
the Catalog, Orchestrator and Results. The
[deploy workflow](../../.github/workflows/deploy.yml) runs the same script
with a deploy-only SSH key kept in a GitHub `production` environment;
without those secrets it does nothing. A rollback is a deploy of the
previous version.

### Limits for a public demo
A public demo shouldn't let one visitor queue hours of work or spend real
money:

- No provider keys on the server: only the mock models run.
- `ORCH_MAX_TASKS_PER_RUN` (5,000 in production) and
  `ORCH_MAX_ACTIVE_RUNS_PER_USER` (3) cap what members start; admins are
  exempt. Both default to no limit, so development is unchanged. The
  active-runs check is a count, not a lock: two runs started in the same
  instant can both get in, which is fine for a courtesy limit.

[ADR 16](0016-guests-and-public-demo.md) adds guests, and limits on
sign-ins, storage and runs per day.

## Consequences
- One machine is one failure domain: if it goes down, so does the demo.
  Data survives in volumes; there are no off-machine backups yet.
- Redpanda runs in dev-container mode (no fsync). A machine crash can lose
  the last moments of messages, which leases and idempotent result
  recording already recover from.
- Images are public on GHCR, like the code.
