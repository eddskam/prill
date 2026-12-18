# 7. The web app

**Status:** Accepted (Days 6–7)

## Context
Week 1 ends with a product someone can use in a browser: sign up, upload a
dataset, build an eval, run it against several models, watch it live and
read the results. The backend already speaks REST + SSE through the BFF
with an httpOnly session cookie (ADRs 2 and 6).

## Decisions

**React + TypeScript, built with Vite.** Tailwind with shadcn/ui components
(Radix underneath, so dialogs, menus and selects are keyboard- and
screen-reader-correct), React Router, TanStack Query for server state,
Recharts for the two charts. No other global state store: everything the
app shows is server state, cached and invalidated by query key.

**One origin for the app and the API.** In development the Vite dev server
forwards `/api` (SSE included) to the BFF; in production the BFF serves the
built files (`BFF_WEB_DIR`): `index.html` for client-side routes, a real 404
for missing assets, JSON 404s for unknown API paths, and
`Cache-Control: immutable` for content-hashed assets (`no-cache` for
`index.html`). The SameSite=Strict session cookie works unchanged, there is
no CORS policy to get wrong, and cross-site form posts can't carry the
cookie (CSRF). The Tauri desktop app (Day 13) can load the same server.
*Rejected:* hosting the static app elsewhere with CORS and credentials,
which needs `SameSite=None` and more configuration for no gain here.

**API types are generated from the BFF's Rust types** with ts-rs. A test
renders them and fails when `web/src/api/generated` is stale, so the Rust
and TypeScript sides cannot drift silently. `u64` fields become `number`
(token counts and micro-dollars stay far below 2^53). *Rejected:* an
OpenAPI spec via utoipa (annotations on every handler; worth adding for
public API docs later) and hand-written types (drift).

**Live progress only where it's watched.** The run page opens one
`EventSource` and writes each snapshot into the query cache, so the header,
bars and charts read one value; a late or replayed snapshot never moves the
numbers backwards. On `end` the page closes the stream (otherwise
`EventSource` reconnects forever) and refetches the run, summary and
results once. Lists poll every 3 s while any run on them is active and stop
otherwise: browsers allow 6 HTTP/1.1 connections per site, so a stream per
row would block every other request. *Rejected for now:* one multiplexed
stream for many runs, worth it only if lists must be real time.

**The eval builder's preview is rendered by the server.** `POST
/evals/preview` validates the template and renders it against the dataset's
first samples with `crucible_evalkit::template`, the code the Orchestrator
uses, so what you see is exactly what models are sent, and template errors
read the same as when saving. *Rejected:* a TypeScript copy of the template
syntax, which would have to be kept identical forever.

**Money stays exact until display.** Prices are typed in dollars per
million tokens and sent as integer micro-dollars; costs arrive as
micro-dollars and are formatted only for display.

**Charts.** Pass rate is one hue, bars ranked; p50/p95 latency is two
series on one axis (same unit) with a legend and printed values; outcome
colors (passed, failed, error) are status colors with text labels, never
color alone. The per-model table next to the charts is the table view.
The run page, which carries the charting library, loads on demand.

## Testing
Component tests run in jsdom with Testing Library against a mocked BFF
(MSW) and a scripted `EventSource`, so the live path (snapshots, stale
updates, reconnects, `end`) is tested deterministically. One Playwright
test drives the real stack through a browser.
