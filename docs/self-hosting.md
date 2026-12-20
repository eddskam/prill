# Self-hosting

Every service is published as a multi-arch image (amd64 and arm64) on
GHCR: `ghcr.io/eddskam/prill-{bff,catalog,orchestrator,results,worker,mock-llm}`,
tagged by release (`0.1.0`, `latest`) and `edge` for master
([ADR 13](adr/0013-images-and-deployment.md)).
[`deploy/prod`](../deploy/prod) runs all of Prill on one machine behind Caddy,
which gets an HTTPS certificate by itself. A 4 vCPU / 8 GB server is
plenty; idle, the whole stack uses under 1 GB.

On a server with Docker and ports 80 and 443 open, from a clone of this
repository, or from the `prill-deploy-<version>.tar.gz` bundle attached to
each [release](https://github.com/eddskam/prill/releases) (which runs that
release's images):

```bash
scripts/prod-init.sh prill.example.com    # once: deploy/prod/.env with fresh secrets
cd deploy/prod && docker compose up -d --wait
```

No domain? Use the server's IP with [sslip.io](https://sslip.io), such as
`203-0-113-7.sslip.io`. The admin login is `ADMIN_EMAIL` /
`ADMIN_PASSWORD` in `deploy/prod/.env`.

- **Only Caddy is public.** The app is at `/` and read-only dashboards are
  at `/grafana`. Jaeger and Prometheus listen on the server's loopback:
  `ssh -L 16686:localhost:16686 -L 19090:localhost:19090 <server>`.
- **Limits for a public demo:** members may start runs of up to 5,000
  tasks, and 3 at a time (`ORCH_MAX_TASKS_PER_RUN`,
  `ORCH_MAX_ACTIVE_RUNS_PER_USER`); admins aren't limited. With no provider
  keys in `.env`, only the mock models run.
- **Updating** is `scripts/deploy.sh <user@server> <version>` from your
  machine: it copies the production files, pulls the images, restarts what
  changed and waits for `/readyz`. The `deploy` workflow does the same from
  GitHub Actions once a `production` environment has the SSH secrets (see
  [deploy.yml](../.github/workflows/deploy.yml)). A rollback is a deploy of the
  previous version.

To try it on your own machine, use `localhost` as the domain and
`HTTP_PORT=18080`, `HTTPS_PORT=18443` in `deploy/prod/.env` (stop `make up`
first: Jaeger and Prometheus use the same ports). `make images` builds the
images on your machine, tagged `dev`: set `PRILL_VERSION=dev` to run them.

## Releases

Pushing a tag `v1.2.3` runs the [release workflow](../.github/workflows/release.yml):
multi-arch images tagged `1.2.3`, `1.2` and `latest`; the desktop
installers; a GitHub Release with them, a self-hosting bundle and
`SHA256SUMS`; then a deploy to production, if one is configured. A tag
like `v1.2.3-rc.1` makes a pre-release, which isn't deployed.
