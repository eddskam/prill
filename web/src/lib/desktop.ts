// The desktop app (Tauri) runs this same web app from its own origin, so it
// can't use the BFF's same-site session cookie. Instead it:
//
// - talks to a server the user picks (kept in localStorage; not a secret),
// - signs in with the bearer token every login also returns, kept in the
//   OS keychain (macOS Keychain, Windows Credential Manager) through the
//   app's Rust side, never in localStorage,
// - checks the server's API version before connecting.
//
// In a browser `isDesktop` is false and none of this runs.

import { invoke } from "@tauri-apps/api/core";

export const isDesktop = typeof window !== "undefined" && "__TAURI_INTERNALS__" in window;

/** The API version this build speaks (the BFF's `/api/v1/version`). */
export const API_VERSION = 1;

const SERVER_KEY = "prill.server";

let server: string | null = isDesktop ? localStorage.getItem(SERVER_KEY) : null;
let token: string | null = null;

/** `https://prill.example.com/` -> `https://prill.example.com`; null if it isn't an http(s) URL. */
export function normalizeServer(input: string): string | null {
  const raw = input.trim();
  const withScheme = /^[a-z][a-z0-9+.-]*:\/\//i.test(raw) ? raw : `https://${raw}`;
  try {
    const url = new URL(withScheme);
    if (url.protocol !== "http:" && url.protocol !== "https:") return null;
    return url.origin;
  } catch {
    return null;
  }
}

/** Why a server can't be used, in words for the person picking it. */
export class ConnectError extends Error {}

/** Checks `url` is a Prill server speaking our API version. */
export async function probeServer(url: string): Promise<{ version: string }> {
  let res: Response;
  try {
    res = await fetch(`${url}/api/v1/version`, { headers: { Accept: "application/json" } });
  } catch {
    throw new ConnectError(`Can't reach ${url}. Check the address and that the server is running.`);
  }
  const body = (await res.json().catch(() => null)) as {
    name?: string;
    version?: string;
    api?: number;
  } | null;
  if (!res.ok || body?.name !== "prill") {
    throw new ConnectError(`${url} doesn't look like a Prill server.`);
  }
  if (body.api !== API_VERSION) {
    throw new ConnectError(
      `${url} runs Prill ${body.version ?? "?"}, whose API this app doesn't speak. Update the app or the server.`,
    );
  }
  return { version: body.version ?? "?" };
}

export const desktop = {
  server: () => server,
  token: () => token,

  /** Loads the saved token for the saved server, before the app renders. */
  async init() {
    if (server) token = await invoke<string | null>("token_get", { server }).catch(() => null);
  },

  async connect(url: string) {
    await probeServer(url);
    server = url;
    localStorage.setItem(SERVER_KEY, url);
    token = await invoke<string | null>("token_get", { server: url }).catch(() => null);
  },

  async disconnect() {
    server = null;
    token = null;
    localStorage.removeItem(SERVER_KEY);
  },

  async saveToken(t: string) {
    token = t;
    if (server) await invoke("token_set", { server, token: t });
  },

  async clearToken() {
    token = null;
    if (server) await invoke("token_delete", { server }).catch(() => undefined);
  },
};
