# 14. The desktop app

**Status:** Accepted (Day 13)

## Context
Prill's web app works in any browser. A desktop app is still worth
having: its own window and Dock or taskbar icon, sign-ins kept in the
operating system's credential store, and an installer to download from
a release. It mustn't become a second front end to maintain.

## Decisions

### Tauri 2, wrapping the same web build
[`desktop/`](../../desktop) is a Tauri 2 app whose window loads
`web/dist`, the same build the BFF serves. Tauri uses the system's web
view (WebKit on macOS, WebView2 on Windows), so the installers are a few
megabytes, not the ~100 MB of an Electron app that ships Chromium, and the
native side is Rust, like the rest of Prill.

Two alternatives were considered:
- **A window that opens the server's own web app.** Almost no code, and
  the UI always matches the server. But it's a browser with one bookmark:
  nothing works offline, and nothing about it is a desktop app.
- **A standalone app with the backend inside.** No server needed, but it
  means an in-process bus and SQLite instead of Kafka and Postgres: a
  different system.

### Any server, with a bearer token
The app starts by asking for a server (a hosted one, or
`http://localhost:8000` for one on the same machine) and checks
`GET /api/v1/version` first. A server whose `api` isn't the one the app
was built for is refused with a message, rather than failing later in
odd ways.

The web app runs from Tauri's own origin (`tauri://localhost` on macOS,
`http://tauri.localhost` on Windows), so the BFF's same-site httpOnly
cookie can't follow it. The app uses the bearer token every login already
returns:

- **The BFF allows exactly those origins** (`BFF_CORS_ORIGINS`), for the
  `Authorization` header only. Credentials are not allowed cross-origin, so
  a listed origin can do nothing a token wouldn't already allow, and a
  web page elsewhere can't spoof a `tauri://` origin.
- **The token lives in the OS credential store** (macOS Keychain, Windows
  Credential Manager), one entry per server, through three small Rust
  commands (`token_get`, `token_set`, `token_delete`) using the `keyring`
  crate. The web view's localStorage holds only the server's address.
- **Live progress uses `fetch`**, not `EventSource`, which can't send an
  `Authorization` header. A small reader parses the event stream and, like
  `EventSource`, reconnects after a dropped connection and stops when the
  server refuses.

In a browser none of this runs: `isDesktop` is false, requests stay
same-origin with the cookie, and progress still uses `EventSource`.

### Builds and signing
The [desktop workflow](../../.github/workflows/desktop.yml) builds a
universal `.dmg` (Apple Silicon and Intel) on macOS and an `.msi` on
Windows, on pull requests that touch the app or the web app, and from the
release workflow, which attaches them to the GitHub Release.

Neither is signed with a paid certificate (Apple's costs $99 a year;
Windows' costs more). The macOS app gets an ad-hoc signature, without
which Apple Silicon refuses to run it. People installing it see one
warning on first launch, and the release notes say how to get past it:
on macOS 15 and later, System Settings → Privacy & Security → Open
Anyway (right-click → Open no longer works for unsigned apps); on Windows,
SmartScreen's More info → Run anyway.

Linux isn't built: the web app serves Linux users as well as a WebKitGTK
build would, without a third packaging format.

## Consequences
- A desktop build can be older than its server. The `api` check catches
  incompatible servers; within one API version, the BFF only adds.
- Tokens expire (`JWT_TTL_SECS`, an hour by default) and there are no
  refresh tokens: the app sends people back to sign in, like the browser.
- Updates are manual: download the new release. Tauri's updater needs
  signed updates, which would come with signing the apps.
