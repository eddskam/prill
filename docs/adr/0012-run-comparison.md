# 12. Comparing two runs

**Status:** Accepted (Day 12)

## Context
The point of an eval is the next one: a new prompt, a new model or a new
scorer, run against the same samples, and the question "what got better,
and what broke?". Two summaries side by side answer half of it. A pass rate
that moves from 87% to 88% can hide ten regressions and eleven fixes, and
those ten samples are what someone needs to read.

## Decisions

### Only runs of the same dataset version, matched by sample
Samples are matched by `sample_id`, which belongs to a dataset version. Two
versions of a dataset may share inputs, but their samples are different
rows, and matching them by input text or by position would be a guess.
The BFF asks the Orchestrator for both runs (which also checks the caller
may see them) and refuses different versions with a `409` that says why.
Different evals, eval versions and models on the same dataset version are
all fine: that's the comparison people want.

Samples with a result in only one run (a re-run of errors covers only
those; a run still going hasn't reached the rest) aren't compared; each
pair reports how many there are, so nothing silently disappears.

### Like for like, plus any pair by hand
By default each model both runs used is compared with itself. Any model of
the base run can also be paired with any model of the candidate (say, the
old model against its replacement); the pairs travel in the URL, so a
comparison can be shared as a link. At most 16 pairs per request.

### How a sample changed
| Baseline → candidate | Change |
|---|---|
| passed → failed | **regressed** |
| failed → passed | **improved** |
| errored on either side | **errored** (no pair of scores to compare) |
| passed → passed, failed → failed | **unchanged** |

Errors get their own bucket rather than counting as failures: a timeout in
one run says nothing about the prompt, and folding it into "regressed"
would send people chasing infrastructure noise. Each sample also carries
the score change (candidate − base, when both were scored), because scores
can move within an outcome: a judge's 0.4 is a better wrong answer than 0.
Each pair reports pass rates over the compared samples and the mean score
change.

Samples are listed biggest score change first, then in dataset order, and
paged by a `(|Δ|, ordinal)` cursor. The page opens on the regressions, or on
every sample when nothing regressed.

### Where it's computed
In the Results service, which already holds every result: two RPCs,
`CompareRuns` (counts per pair, one `FULL JOIN` on `sample_id` per pair)
and `ListComparedSamples` (the page, then both sides' results for it). A
new index on `task_results (run_id, provider_model_id, sample_id)` makes
each side an index range. Nothing is precomputed or stored: a comparison is
a read of two runs' results and stays current while either is running.

The older run is the baseline by default (ticking two runs on the runs
list, or "Compare with…" on a run's page); Swap flips them.

## Consequences
- Comparing runs of 10,000 samples is two index scans and a hash join per
  pair, in the order of tens of milliseconds; it's done per request, not
  cached.
- A dataset edited into a new version can't be compared with runs of the
  old one, even if most samples are identical. Supporting that would need a
  stable sample identity across versions (for instance, a content hash),
  which is a change to the Catalog.
