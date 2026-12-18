# web

The Crucible web app: React 19 + TypeScript, Vite, Tailwind with shadcn/ui,
TanStack Query, React Router, Recharts. See the main README's _Web app_
section and [ADR 7](../docs/adr/0007-web-app.md).

```bash
npm ci            # or `make web-install` from the repo root
npm run dev       # http://localhost:5173, forwarding /api to the BFF on :8000
npm test          # component tests (Vitest + Testing Library + MSW)
npm run lint      # tsc, ESLint, Prettier
npm run build     # into dist/; the BFF serves it with BFF_WEB_DIR=web/dist
npm run e2e       # Playwright, against a running stack (make dev)
```

- `src/api/generated/`: API types generated from the BFF's Rust types. Don't
  edit; run `make web-types` from the repo root after changing `services/bff/src/dto.rs`.
- `src/api/queries.ts`: every endpoint as a TanStack Query hook.
- `src/hooks/useRunProgress.ts`: the live progress stream.
- `src/components/ui/`: shadcn/ui components (copied in, owned here).
