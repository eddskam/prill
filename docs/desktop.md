# Desktop app

[`desktop/`](../desktop) wraps the web app in a native window with Tauri 2:
a universal `.dmg` for macOS 11+ and an `.msi` for Windows, attached to
each [release](https://github.com/eddskam/prill/releases)
([ADR 14](adr/0014-desktop-app.md)). On first launch it asks for a
server: a hosted Prill, or `http://localhost:8000` for `make dev` on the
same machine. It signs in with a bearer token kept in the macOS Keychain
or Windows Credential Manager.

The installers aren't signed with a paid certificate, so the first launch
needs one extra step. On macOS, open the app, then **System Settings →
Privacy & Security → Open Anyway**. On Windows, SmartScreen's **More info
→ Run anyway**.

To build it yourself (Rust, Node 24, and on Windows the WebView2 runtime,
which Windows 11 includes):

```bash
cd desktop && npm ci && npm run dev     # with `make dev` running: connect to http://localhost:5173
cd desktop && npm run build             # the installer for this machine, in src-tauri/target/release/bundle
```
