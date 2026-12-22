# Prill developer commands. Run `make help` for the list.

COMPOSE := docker compose -f deploy/docker-compose.yml
INFRA   := postgres redpanda redpanda-console redis seaweedfs jaeger prometheus grafana
CATALOG_DB ?= postgres://catalog:catalog_dev@localhost:15432/catalog
ORCH_DB    ?= postgres://orchestrator:orchestrator_dev@localhost:15432/orchestrator
RESULTS_DB ?= postgres://results:results_dev@localhost:15432/results

-include .env
export

.DEFAULT_GOAL := help
.PHONY: help setup up down nuke ps logs migrate sqlx-prepare sqlx-check build clean test coverage deny lint fmt fmt-check dev run-catalog run-orchestrator run-worker run-results run-mock-llm run-bff smoke chaos bench bench-micro demo-gif web-install web-dev web-test web-lint web-build web-types e2e images

help: ## List commands
	@grep -hE '^[a-zA-Z_-]+:.*?## ' Makefile | awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-18s\033[0m %s\n", $$1, $$2}'

setup: ## First-time setup: .env file, dev tools, web dependencies
	@test -f .env || cp .env.example .env
	cargo install sqlx-cli --no-default-features --features rustls,postgres --locked
	cargo install cargo-nextest cargo-llvm-cov cargo-deny --locked
	rustup component add llvm-tools-preview
	cd web && npm ci

up: ## Start local infrastructure and wait until healthy
	$(COMPOSE) up -d --wait --wait-timeout 120 $(INFRA)
	$(COMPOSE) run --rm seaweedfs-init

down: ## Stop infrastructure (keeps data)
	$(COMPOSE) down

nuke: ## Stop infrastructure and delete all data volumes
	$(COMPOSE) down -v

ps: ## Show infrastructure status
	$(COMPOSE) ps

logs: ## Tail infrastructure logs
	$(COMPOSE) logs -f --tail=100

migrate: ## Apply every service's migrations to the local databases
	cd services/catalog && DATABASE_URL=$(CATALOG_DB) sqlx migrate run
	cd services/orchestrator && DATABASE_URL=$(ORCH_DB) sqlx migrate run
	cd services/results && DATABASE_URL=$(RESULTS_DB) sqlx migrate run

# Each crate is prepared on its own (--lib) so one database URL never
# reaches another crate's queries.
sqlx-prepare: migrate ## Refresh the offline query caches after changing SQL
	cd services/catalog && DATABASE_URL=$(CATALOG_DB) cargo sqlx prepare -- --lib
	cd services/orchestrator && DATABASE_URL=$(ORCH_DB) cargo sqlx prepare -- --lib
	cd services/results && DATABASE_URL=$(RESULTS_DB) cargo sqlx prepare -- --lib

sqlx-check: migrate ## Fail if the offline query caches don't match the migrations (CI)
	cd services/catalog && DATABASE_URL=$(CATALOG_DB) cargo sqlx prepare --check -- --lib
	cd services/orchestrator && DATABASE_URL=$(ORCH_DB) cargo sqlx prepare --check -- --lib
	cd services/results && DATABASE_URL=$(RESULTS_DB) cargo sqlx prepare --check -- --lib

build: ## Build every crate
	cargo build --workspace

clean: ## Delete all build output (the next build starts from scratch); keeps `make bench` results
	rm -rf target/debug target/release target/llvm-cov-target target/sqlx-* target/tmp desktop/src-tauri/target web/dist

test: web/node_modules ## Run all tests: Rust (needs Docker) and the web app's
	cargo nextest run --workspace
	cd web && npm test

# Generated protobuf code and test helpers are left out of the Rust numbers.
COV_IGNORE := (crates/(proto|testkit)/|/out/)

coverage: web/node_modules ## Test coverage: Rust (needs Docker) and the web app; HTML reports in target/llvm-cov/html and web/coverage
	cargo llvm-cov nextest --workspace --ignore-filename-regex '$(COV_IGNORE)' --html
	cargo llvm-cov report --ignore-filename-regex '$(COV_IGNORE)' --summary-only | tail -1
	cd web && npm run coverage

deny: ## Check dependencies for security advisories, licences and sources
	cargo deny check

lint: web/node_modules ## Clippy with warnings as errors, and the web app's type check, lint and format check
	cargo clippy --workspace --all-targets -- -D warnings
	cd web && npm run lint

fmt: ## Format the code
	cargo fmt --all

fmt-check: ## Check formatting (CI)
	cargo fmt --all -- --check

dev: ## Run every service and the web app (http://localhost:5173) in this terminal
	./scripts/dev.sh

run-catalog: ## Run the Catalog service (gRPC on :51051)
	cargo run -p catalog

run-orchestrator: ## Run the Orchestrator (gRPC on :51052)
	cargo run -p orchestrator

run-worker: ## Run one Worker (start more in other terminals to scale out)
	cargo run -p worker

run-results: ## Run the Results service (gRPC on :51053)
	cargo run -p results

run-mock-llm: ## Run the mock LLM provider (HTTP on :8090)
	cargo run -p mock-llm

run-bff: ## Run the BFF (REST on :8000)
	cargo run -p bff

smoke: ## Exercise the REST API end to end (run `make dev` in another terminal first)
	./scripts/smoke.sh

chaos: ## Kill 2 of 3 workers halfway through a 5,000-task run; check nothing is lost or doubled (stop `make dev` first)
	./scripts/chaos.sh

bench: ## Throughput, live-progress lag and read API latency on release builds (stop `make dev` first; needs oha)
	./scripts/bench.sh

bench-micro: ## Criterion micro-benchmarks: prompt rendering and scorers
	cargo bench -p prill-evalkit --bench evalkit

demo-gif: ## Record docs/media/demo.gif with Playwright and ffmpeg (needs `make dev` running)
	./scripts/demo-gif.sh

web/node_modules: web/package-lock.json
	cd web && npm ci --no-audit --no-fund
	@touch web/node_modules

web-install: web/node_modules ## Install the web app's dependencies

web-dev: web/node_modules ## Run only the web app's dev server (expects the BFF on :8000)
	cd web && npm run dev

web-test: web/node_modules ## Run the web app's component tests
	cd web && npm test

web-lint: web/node_modules ## Type-check, lint and format-check the web app
	cd web && npm run lint

images: ## Build every service image for this machine, tagged ghcr.io/eddskam/prill-*:dev
	REGISTRY=ghcr.io/eddskam/prill TAGS=dev docker buildx bake --load

web-build: web/node_modules ## Build the web app into web/dist (BFF_WEB_DIR=web/dist serves it from the BFF)
	cd web && npm run build

web-types: ## Regenerate the web app's API types from the BFF's Rust types
	UPDATE_TS_TYPES=1 cargo test -p bff --test typescript_types

e2e: web/node_modules ## Browser test of the whole flow (run `make dev` in another terminal first)
	cd web && npx playwright install chromium && npx playwright test
