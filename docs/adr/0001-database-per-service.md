# 1. One Postgres server, one database per service

**Status:** Accepted (Day 1)

## Context
Each service must own its data so it can change its schema and scale
independently. Running one Postgres server per service locally is heavy.

## Decision
One Postgres server, with a separate database **and login role** per service
(`catalog`, `orchestrator`, `results`). `PUBLIC` connect rights are revoked,
so a service's credentials cannot open another service's database. Each
service ships its own migrations and runs them on startup.

## Consequences
- Isolation is enforced by Postgres, not by convention: the catalog role gets
  `User does not have CONNECT privilege` on the `results` database.
- Cross-service data is fetched over gRPC or events, never by SQL joins.
- Moving a service to its own server later is a connection-string change.
