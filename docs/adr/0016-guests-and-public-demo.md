# 16. Guests, and a server open to the public

**Status:** Accepted (2026-12-21)

## Context

Prill is to be tried on a public website, not only downloaded. Someone who
follows the link should see an evaluation running within seconds, without
handing over an email address. The server is one small machine that
strangers can reach, so nobody may be able to fill its disk, occupy its
Workers for hours, guess passwords at speed, or spend money. And what
strangers leave behind must not pile up.

## Decision

### A guest is a member whose account ends
"Try the demo" (`POST /auth/guest`) creates an ordinary `member` with no
password and an `expires_at` a day away. Every ownership rule that applies to
members applies to guests unchanged, so there is no second set of permissions
to get wrong. Their address is made up, under the reserved name
`guest.invalid`, and can't be signed in to.

A guest can't sign in again, so their one token lasts as long as the
account does, instead of the usual hour.

The BFF then fills the space through the same calls a user's own requests
make: a dataset of 500 sums, an eval with two versions of its prompt, and a run
of each version on both mock models. The visitor lands on a run in progress,
and the two runs can be compared. If any of that fails they get an empty
space, not an error.

*Instead of:* one shared demo account (visitors would see and break each
other's work), or a read-only showcase (nothing to try).

### Each service deletes its own
The expiry is in the guest's token, so it reaches the Orchestrator with each
request; the Orchestrator stores it on the run and puts it in the
`RunStarted` event, from which Results stores it too. No service has to ask
another whose time is up, or tell another to delete anything:

| Service | Deletes | When |
|---|---|---|
| Orchestrator | Cancels unfinished runs, then deletes runs and tasks | At expiry; an hour later |
| Catalog | The account, its datasets (files too) and evals | An hour after expiry |
| Results | Runs and results | Two hours after expiry |

The order matters in one place. Results waits longest because a late event
about a run it had already deleted would bring back an empty copy of it.
Each service checks every few minutes, and deleting twice is harmless, so
one that was down catches up when it returns.

Three things outlive this. Kafka keeps messages, which hold prompts and
answers, for two days in production, plus up to a day until the segment
they are in is closed. Logs and traces hold IDs, not contents. And there
are no backups to purge (ADR 13).

*Instead of:* a `UserDeleted` event that every service consumes. That is the
better design when accounts are deleted at any moment; here the time is
known in advance, and a timestamp can't be lost or arrive out of order.

Nothing lasting may depend on a guest's data: an admin, who can open a
guest's dataset by its ID, can't build an eval on it. Admins' lists leave
guests' items out, or they would show little else.

### Limits
All are off by default, so development and private servers are unchanged;
`deploy/prod/.env.example` sets them. Admins are exempt from the per-user ones.

| Limit | Production | Where |
|---|---|---|
| Sign-ins and sign-ups per address | 10 a minute | BFF |
| New guests per address | 20 an hour | BFF |
| Other changes per address | 120 a minute | BFF |
| Guests at one time | 300 | Catalog |
| Storage per user | 10 MB | Catalog |
| Runs per user | 5,000 tasks, 3 at a time, 30 a day | Orchestrator |

**Guests run only mock models**, even on a server that has provider keys.
The Orchestrator checks this, so no route around the web app avoids it.

**Per address, in Redis.** A Lua script increments a counter and gives it an
expiry in one step, so all BFF replicas share the count. It is a fixed
window: a client can fit up to twice the limit around the boundary, which is
fine for deterring abuse (the Workers' provider limits, which must be exact,
use token buckets: ADR 9). Over the limit is a `429` with `Retry-After`.
If Redis is down, requests are let through: an outage shouldn't also lock
everyone out. An IPv6 client is counted by its /64, as one customer has all
of it.

**Which address.** Behind Caddy, the BFF takes the *last* entry of
`X-Forwarded-For`, the one Caddy added. Earlier entries are whatever the
client claimed. Trusting the header at all is a setting, since without a
proxy it is only a claim.

**Storage** is checked before an upload is read, and again while holding a
lock on the user's row when it is committed, so uploads racing each other
can't pass the limit together. The runs-per-day limit is a count without a
lock, like the others in ADR 13.

**Sign-up can be turned off** (`SIGNUP=false`). The public server takes guests
and the admin only; a private one keeps sign-up.

## Consequences
- Whoever has the browser has the guest space: leaving the demo or clearing
  cookies loses it for good. The app says so.
- Everyone behind one office or university address shares its limits. 20
  guests an hour is meant to be enough for that.
- 300 determined visitors, or one with many addresses, can fill the demo for
  a day. Raising `MAX_GUESTS` or restarting with fresh volumes is the answer,
  not a CAPTCHA, until it happens.
- Addresses are kept in Redis for at most an hour, as part of the counter's
  key.
- The proxy must be the only way to reach the BFF, and must see clients'
  real addresses. A CDN in front of Caddy would make all its visitors
  look like a few; see [self-hosting](../self-hosting.md#a-public-demo).
