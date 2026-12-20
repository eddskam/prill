# syntax=docker/dockerfile:1.7
#
# Every Prill image from one file: `docker buildx bake` (see
# docker-bake.hcl) builds the six targets at the end. They share one build
# stage, so the workspace compiles once per architecture.
#
#   docker buildx bake                 # all six, for this machine
#   docker buildx bake worker          # one
#
# Dependencies are cooked by cargo-chef into their own layer, so a change
# to Prill's code doesn't recompile them. Runtime images are distroless:
# glibc and CA certificates, no shell, running as a non-root user.

ARG RUST_VERSION=1.99.0
ARG NODE_VERSION=24

FROM rust:${RUST_VERSION}-slim-bookworm AS chef
# cmake and a C++ compiler build librdkafka (rdkafka's cmake-build) and
# aws-lc (rustls' crypto). Nothing else is native: protos compile in Rust.
RUN apt-get update \
 && apt-get install -y --no-install-recommends cmake g++ make perl \
 && rm -rf /var/lib/apt/lists/*
RUN cargo install cargo-chef --locked --version 0.1.78
WORKDIR /src

FROM chef AS planner
COPY . .
RUN cargo chef prepare --recipe-path recipe.json

FROM chef AS build
COPY --from=planner /src/recipe.json recipe.json
RUN --mount=type=cache,target=/usr/local/cargo/registry,sharing=locked \
    cargo chef cook --release --locked --recipe-path recipe.json \
      -p catalog -p orchestrator -p worker -p results -p bff -p mock-llm
COPY . .
# Queries are checked against the committed .sqlx caches, not a database.
ENV SQLX_OFFLINE=true
RUN --mount=type=cache,target=/usr/local/cargo/registry,sharing=locked \
    cargo build --release --locked \
      -p catalog -p orchestrator -p worker -p results -p bff -p mock-llm \
 && mkdir /out \
 && cp target/release/catalog target/release/orchestrator target/release/worker \
       target/release/results target/release/bff target/release/mock-llm /out/

FROM node:${NODE_VERSION}-bookworm-slim AS web
WORKDIR /web
COPY web/package.json web/package-lock.json ./
RUN npm ci --no-audit --no-fund
COPY web/ ./
RUN npm run build

FROM gcr.io/distroless/cc-debian12:nonroot AS runtime
ARG VERSION=dev
ARG REVISION=unknown
LABEL org.opencontainers.image.source="https://github.com/eddskam/prill" \
      org.opencontainers.image.licenses="MIT" \
      org.opencontainers.image.version="${VERSION}" \
      org.opencontainers.image.revision="${REVISION}"
ENV LOG_FORMAT=json RUST_LOG=info
WORKDIR /app

FROM runtime AS catalog
LABEL org.opencontainers.image.title="prill-catalog"
COPY --from=build /out/catalog /app/catalog
ENV CATALOG_GRPC_ADDR=0.0.0.0:51051 CATALOG_METRICS_ADDR=0.0.0.0:9102
EXPOSE 51051 9102
ENTRYPOINT ["/app/catalog"]

FROM runtime AS orchestrator
LABEL org.opencontainers.image.title="prill-orchestrator"
COPY --from=build /out/orchestrator /app/orchestrator
ENV ORCH_GRPC_ADDR=0.0.0.0:51052 ORCH_METRICS_ADDR=0.0.0.0:9103
EXPOSE 51052 9103
ENTRYPOINT ["/app/orchestrator"]

FROM runtime AS results
LABEL org.opencontainers.image.title="prill-results"
COPY --from=build /out/results /app/results
ENV RESULTS_GRPC_ADDR=0.0.0.0:51053 RESULTS_METRICS_ADDR=0.0.0.0:9104
EXPOSE 51053 9104
ENTRYPOINT ["/app/results"]

FROM runtime AS worker
LABEL org.opencontainers.image.title="prill-worker"
COPY --from=build /out/worker /app/worker
ENV WORKER_METRICS_ADDR=0.0.0.0:9105
EXPOSE 9105
ENTRYPOINT ["/app/worker"]

FROM runtime AS mock-llm
LABEL org.opencontainers.image.title="prill-mock-llm"
COPY --from=build /out/mock-llm /app/mock-llm
ENV MOCK_LLM_ADDR=0.0.0.0:8090
EXPOSE 8090
ENTRYPOINT ["/app/mock-llm"]

# The BFF serves the web app too: one origin, so the session cookie and SSE
# need no CORS.
FROM runtime AS bff
LABEL org.opencontainers.image.title="prill-bff"
COPY --from=build /out/bff /app/bff
COPY --from=web /web/dist /app/web
ENV BFF_HTTP_ADDR=0.0.0.0:8000 BFF_METRICS_ADDR=0.0.0.0:9101 BFF_WEB_DIR=/app/web \
    COOKIE_SECURE=true
EXPOSE 8000 9101
ENTRYPOINT ["/app/bff"]
