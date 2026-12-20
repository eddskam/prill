# 10. CI, coverage and dependency checks

**Status:** Accepted (Day 11)

## Context
Until Day 10 every check ran on one laptop, by hand. From Day 11, changes
reach `master` only through pull requests, so each PR has to prove itself:
formatting, lint, the query caches, the whole test suite (which needs Docker),
the web app, and the stack working end to end in a browser.

Three constraints shaped the pipeline:

- **Minutes are limited.** A private repo on the free plan gets 2,000 Actions
  minutes a month, shared with the owner's other repos. macOS minutes count
  ten times, so CI runs on Linux only.
- **The tests start real containers.** Postgres, Redpanda and Redis come up
  through testcontainers. Too many Redpanda brokers at once exhaust the
  host's async-IO limit (`fs.aio-max-nr`) and fail to start.
- **Branch protection isn't available** on a private repo on the free plan.

The minutes ran out before the first CI run, so the repo was made public on
Day 11 instead of Day 14. That lifted both limits: public repos get Actions
minutes free and can protect branches. (Before it went public, the history
was rewritten so commits carry the GitHub noreply address.)

## Decisions

### One workflow, four parallel jobs
`.github/workflows/ci.yml` runs on every PR and every push to `master`.
Pushes to `master` that only touch docs skip it; PRs always run it, because
the checks are required (below). A new push to a branch cancels that
branch's older run. The token is read-only.

| Job | Checks |
|---|---|
| `lint` | `cargo fmt --check`; clippy with warnings as errors; the query caches match the migrations; `cargo deny check` |
| `test` | every Rust test, with coverage, in one instrumented run |
| `web` | `tsc`, ESLint and Prettier; Vitest with coverage; the production build |
| `e2e` | the full stack started as in development, then `make smoke` and the Playwright golden path |

Each job calls the same `make` target a developer runs locally (`make
fmt-check`, `make sqlx-check`, `make smoke`), so "passes on my machine" and
"passes in CI" mean the same thing.

### The query caches are checked against a real database
Builds use the committed `.sqlx` caches (`SQLX_OFFLINE=true`), which catches
a missing cache entry but not a stale one: a query whose columns changed
would still compile against the old cache. `make sqlx-check` starts from a
migrated Postgres and runs `cargo sqlx prepare --check` for each service, so
a PR that changes SQL without refreshing `.sqlx` fails with a clear message.

### Redpanda tests run two at a time; nothing else is limited
`.config/nextest.toml` puts the five test binaries that start Redpanda in a
test group capped at two concurrent tests. Every other test runs fully
parallel. This replaced the old `-j 2` workaround, which slowed the whole
suite to protect five binaries, and plain `cargo nextest run` is now stable
locally too. CI also raises `fs.aio-max-nr` as a second safety margin.

### A failed test is retried once and reported as flaky
In CI (`NEXTEST_PROFILE=ci`) a failing test gets one retry. A test that passes
on retry still passes the job, but nextest marks it FLAKY in the log and the
JUnit report, so it's visible rather than hidden. A test that fails twice
fails the job. Without the retry, one slow container start on a shared runner
would fail an unrelated PR.

### Coverage: measured in the same run, with a floor and no external service
- **Rust:** `cargo llvm-cov nextest` (source-based, from LLVM). One run gives
  both the result and the coverage, so tests run once, not twice. Generated
  protobuf code and the test helpers are excluded.
- **Web:** Vitest's built-in V8 coverage. shadcn primitives (`components/ui`),
  generated API types and test files are excluded.
- **Reporting:** totals and a per-crate table go in the run's job summary,
  and the lcov files are attached to the run.
- **The floor:** Rust line coverage was 87.3% on Day 11. CI fails below 85%
  (`COV_FLOOR_LINES`), so coverage can't slide quietly, but nobody writes a
  test just to hit a number. Raise the floor deliberately when coverage
  rises. The web numbers (about 67% of lines) are reported, not gated: most
  of the uncovered code is presentation that the Playwright test exercises.
- **Why no Codecov:** it would add PR comments and coverage of changed lines,
  but it needs a token and sends data to a third party. The job summary is
  enough for a single-maintainer repo; Codecov can be added later without
  changing how coverage is measured.

### The browser test runs on every PR; the chaos test runs on demand
The e2e job starts the infrastructure and every service exactly as `make dev`
does, then runs the smoke script (the REST API, including a judged run) and
the Playwright golden path. On failure it attaches the services' log and
Playwright's report and traces.

`make chaos` (5,000 tasks, two of three Workers killed) takes several minutes
and only matters when delivery, leases or the relay change. It's a separate
workflow, `.github/workflows/chaos.yml`, started by hand from the Actions tab
on a branch before merging such a change. The PR template asks for it.

### Supply chain
- **`cargo deny`** (`deny.toml`, `make deny`) fails on RustSec advisories
  (vulnerable, unmaintained or yanked crates), licences outside a permissive
  allow-list, wildcard versions, and crates from anywhere but crates.io.
  One deliberate exception: chrono is flagged as unmaintained (not
  vulnerable). object_store and sqlx depend on it regardless, so dropping
  Prill's own use wouldn't remove it. The exception carries its reason and
  should go when those crates move to `jiff` or `time`.
- **Dependabot** opens weekly PRs for Cargo, npm and GitHub Actions. Minor and
  patch bumps are grouped into one PR per ecosystem; major bumps get their own.
  Every update goes through the same CI as any other change.
- **Actions are pinned to commit SHAs**, with the version in a comment. A tag
  can be moved to point at different code; a SHA can't. Dependabot keeps the
  pins current.

## Consequences
- A cold CI run takes about 15–20 minutes of wall time (the jobs run in
  parallel). Most of it is compiling Rust, which `rust-cache` cuts on later
  runs. Billed minutes are the sum of the four jobs, roughly 25–35 a run.
- macOS and Windows builds aren't checked by CI. The services only ship as
  Linux containers; the desktop builds (Day 13) will need their own workflow.
- **`master` is protected.** Changes land only through a PR whose four CI
  jobs pass on a branch that is up to date with `master`. Unresolved review
  conversations block the merge; force-pushes and deleting `master` are
  refused. The rules apply to admins too. No approving review is required,
  because a single maintainer can't approve their own PR on GitHub.

## Update (Day 14): a coverage badge

On every push to `master`, the `test` job writes master's line coverage
as a shields.io endpoint file, and a small `badge` job force-pushes it as
the only commit on an orphan `badges` branch. The README's badge reads it
from there. No third-party coverage service sees the code, and the branch
stays one commit deep. Pull requests don't publish anything.

