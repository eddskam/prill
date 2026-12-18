# 2. Catalog owns users; the BFF issues stateless JWT sessions

**Status:** Accepted (Day 1)

## Context
Options were a dedicated Identity service, a database owned by the BFF, or
users living in the Catalog.

## Decision
- The **Catalog** owns the `users` table (Argon2id hashes). It exposes
  `CreateUser`, `VerifyCredentials` and `GetUser`. `datasets.owner_id` is a
  real foreign key.
- The **BFF stays stateless**: after the Catalog verifies credentials, the BFF
  signs an HS256 JWT (1 h) and validates it locally on each request.
- Browsers receive the token in an `HttpOnly; SameSite=Strict` cookie, which
  scripts can't read and other sites can't trigger. The browser's
  `EventSource` (SSE, Day 5) sends cookies but can't set headers. API clients
  send the same token as `Authorization: Bearer`.
- Admins are provisioned from configuration (`ADMIN_EMAIL`/`ADMIN_PASSWORD`),
  never over the API.
- Login timing does not reveal whether an email exists (a dummy hash is
  verified for unknown users).

## Consequences
- Logout clears the cookie but cannot revoke an already-copied bearer token
  before it expires. A revocation list or short-lived tokens with refresh are
  the follow-up if that matters.
- Internal services trust the `Caller` the BFF forwards, so they must only be
  reachable on the internal network (mTLS is a later hardening step).
