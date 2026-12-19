## What and why

<!-- What this changes and the reason. Link the ADR if a design decision changed. -->

## How it was tested

<!-- Tests added or changed; manual checks (make smoke, make e2e, make chaos). -->

## Checklist

- [ ] `make fmt-check lint test` pass locally
- [ ] SQL changed → `make sqlx-prepare` and the `.sqlx` caches are committed
- [ ] API or DTO changed → `make web-types` and the generated types are committed
- [ ] Delivery, leases or the relay changed → the Chaos workflow was run on this branch
- [ ] Docs (README, ADRs, `.env.example`) match the change
