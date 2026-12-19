# 9. Rate limits, real providers, fair publishing and the LLM judge

**Status:** Accepted (Day 10)

## Context
Until now Workers called only the mock. Real providers add four problems:

- **Limits are per account, not per Worker.** Anthropic and OpenAI cap
  requests per minute (RPM) and tokens per minute (TPM) for the whole API
  key. Ten Workers each pacing themselves to the limit would send ten
  times too much.
- **One big run can starve the rest.** The relay published pending tasks
  oldest first. A 100,000-task run filled Kafka, and a 50-task run started
  a minute later waited behind all of it.
- **Providers fail in their own ways:** 429s with `retry-after`, refusals,
  answers cut off by `max_tokens`, thinking blocks mixed in with the text.
- **Some answers can't be scored by a rule.** "Is this summary faithful?"
  needs a model to grade it.

## Decisions

**One token bucket per model per limit, shared in Redis.** Each model has
two buckets, one for requests and one for tokens, at
`ratelimit:{model}:req` and `ratelimit:{model}:tok`. Each bucket holds a
full minute's worth and refills continuously: a 600 RPM model gets back
one request every 100 ms, not 600 at the top of the minute. A Worker
takes a request and its tokens from both buckets in one Lua script, so a
check can't race another Worker's. The script uses Redis's clock (`TIME`),
so Workers' clocks never need to agree. When a bucket is short, the
script says how long until it won't be, and the Worker sleeps that long
(at most 5 s, with up to 20 ms of jitter) before asking again.

**Reserve the most a call can use, then refund the rest.** Output length
isn't known until the answer comes back. A Worker reserves the prompt's
estimate (characters ÷ 4) plus `max_output_tokens`, and gives back what
the provider's `usage` says it didn't use. A failed call gives everything
back. Reserving less would let a burst of long answers overshoot the
limit. Reserving the maximum means running a little under it while calls
are in flight, which is the safe side.

**The Catalog owns the limits; Redis has a live copy.** When an admin
creates or edits a model, the Catalog writes `model:{id}:limits` =
`"rpm tpm"`. It rewrites every model's limits at startup and every
minute, which repairs any write that failed and refills a Redis that
restarted empty. The Lua script reads that key on every acquire, so a
change takes effect at once, even for runs already going. Each task also
carries the limits as they were when its run was created. A Worker uses
those only when Redis has no copy.

**When Redis is down, wait.** Without Redis there is no shared limit,
and pacing each Worker alone would multiply the rate by the number of
Workers. So a Worker that can't reach Redis retries every second before
each call, and the task's lease heartbeats continue meanwhile. This is
the opposite of cancellation, which fails open (ADR 8): skipping a
cancel check wastes money, while ignoring a rate limit gets the API key
throttled for everyone. With `WORKER_REDIS_URL` unset (single-Worker
development), calls aren't limited.

**A 429 pauses the model for every Worker.** A provider's 429 means our
bucket and the provider's disagree: another client shares the key, or the
limit was lowered. The Worker sets `ratelimit:{model}:paused` for the
`retry-after` time (at most 60 s). Every Worker's acquire waits out the
pause before asking the buckets. `retry-after-ms` takes precedence over
`retry-after`. The mock's 429s are fault injection, not a quota, so they
don't pause anything.

**Fair publishing: a window per run, taken in turns.** The relay now
claims pending tasks like this:

1. Each active run may have at most `ORCH_RUN_WINDOW` (500) tasks
   *queued*, meaning sent to Kafka but not yet finished.
2. A batch takes the oldest pending task of every run, then the second
   oldest of every run, and so on, up to the batch size.
3. Each finished task wakes the relay, which refills that run's window.

A 50-task run started behind a 100,000-task run now starts within one
relay batch. Kafka holds at most a window per run, so a cancelled or
re-prioritised run never has a huge backlog to drain. Dead letters skip
the window: they go to the dead-letter topic, not to Workers. One
consequence: a run that failed while expanding no longer publishes the
tasks it had already written. Before, they ran and were counted against
a run that had already failed.

**Two wire formats, one retry loop.** Anthropic and the mock speak the
Messages API. OpenAI and Ollama speak Chat Completions (Ollama through
its OpenAI-compatible endpoint). Retries, backoff, rate limiting and
error mapping are shared. Only the request body and the response parsing
differ. API keys are Worker environment variables only
(`ANTHROPIC_API_KEY`, `OPENAI_API_KEY`, `OLLAMA_URL`): never in a
database, never in a Kafka message. A task whose provider has no key on
that Worker fails as `invalid_request`, naming the missing variable.

**An eval measures the model it names.**

- **No fallbacks.** Workers never send a request to another model, and
  they don't use server-side fallbacks. A refused prompt answered by a
  different model would put that model's answer in this model's column.
- **Refusals are their own error.** A refusal (Anthropic `stop_reason:
  refusal`; OpenAI's `refusal` field or `finish_reason: content_filter`)
  becomes the error kind `refused`, which isn't retried. Like every error,
  it is left out of the pass rate and counted separately, so a model that
  refuses often doesn't look wrong, and it doesn't look right either.
- **Only text is the answer.** Thinking blocks are skipped.
- **A cut-off answer is still scored.** If the model ran out of
  `max_output_tokens` before writing any text, the error kind is
  `no_answer`.
- **No tuning.** Requests set no sampling parameters and no effort level.
  Each model runs as it ships.

**The LLM judge is a second call in the same task.** An `llm_judge` eval
names a judge model and a rubric.

- **At creation:** the Orchestrator looks the judge up when the run is
  created, checks it's enabled, and fixes its name, limits and price on
  the run, as it does for the models.
- **In the Worker:** after the model answers, the Worker sends the judge
  the rubric, the task, the reference answer (if any) and the model's
  answer. The task and the answer are fenced in tags, and the judge is
  told not to follow instructions inside them. The judge replies
  `{"pass", "score", "reason"}`.
- **Reading the verdict:** the parsing is lenient (the first `{` to the
  last `}`, with `score` defaulting to 1 or 0 by `pass`).
- **When the judge fails:** a failed judge call, or a reply with no
  verdict, makes the task an error (`judge: …`). The answer was never
  graded, so it must not count as a fail.
- **Rate limits and the lease:** the judge's call goes through the same
  rate limiter, under the judge model's own limits. The lease hold
  restarts at each call, so a judged task gets the same time per call as
  any other.
- **Cost:** the judge's tokens are recorded apart from the model's. A
  model's cost stays what that model used. The judge's cost appears on
  its own line and is included in the run's total.
- **The mock judge** passes an answer when it matches the reference,
  which keeps judged evals testable without API keys.

## Guarantees
- Across any number of Workers, a model never gets more than its RPM and
  TPM over any window: at most one minute's worth at once, then the
  refill rate. Tests check this against a real Redis, with concurrent
  callers and with three Worker processes on one limit.
- A limit change applies to running runs within one acquire.
- A run started behind a big one gets its tasks to Workers within one
  relay batch.

## Consequences
- Every model call costs two Redis round trips: one acquire, one refund.
  That is small next to a provider call.
- Reserving `max_output_tokens` up front means a model with a small TPM
  and a large `max_output_tokens` runs fewer calls at once than the limit
  strictly allows.
- The input estimate (characters ÷ 4) is rough. The refund corrects
  tokens, so only the instantaneous reservation is affected.
- A daily spending cap isn't here yet (Day 13). Rate limits bound
  throughput, not money.

## Alternatives rejected
- **Each Worker paces itself at limit ÷ Worker count:** wrong as soon as
  Workers scale up or down, and wasteful when some are idle.
- **A central rate-limit service:** another service on every call's
  path, with the same Redis behind it.
- **A fixed-window counter per minute:** allows a full minute's burst at
  the end of one window and another at the start of the next.
- **Fair queuing in Kafka (a topic per run, or priorities):** topics per
  run don't scale, and Kafka has no priorities. Throttling at the outbox
  keeps Kafka a plain FIFO.
- **Falling back to another model on refusal:** the result would no
  longer measure the model the eval names.
- **A separate judge stage with its own topic:** two hops, two leases
  and a second result per task, for a call the Worker can simply make
  next.
