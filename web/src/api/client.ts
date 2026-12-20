// A thin fetch wrapper for the BFF. In a browser everything goes to the
// same origin (`/api/v1`), so the httpOnly session cookie is sent
// automatically. The desktop app calls the server the user picked, with a
// bearer token instead (see lib/desktop.ts).

import { desktop, isDesktop } from "@/lib/desktop";

export const API_BASE = "/api/v1";

/** The full URL of an API path, on whichever server this app talks to. */
export function apiUrl(path: string) {
  return isDesktop ? `${desktop.server() ?? ""}${API_BASE}${path}` : `${API_BASE}${path}`;
}

/** Headers that authenticate a request: none in a browser (the cookie does). */
export function authHeaders(): Record<string, string> {
  const token = isDesktop ? desktop.token() : null;
  return token ? { Authorization: `Bearer ${token}` } : {};
}

/** The BFF's error body: `{"error": {"code": "...", "message": "..."}}`. */
export class ApiError extends Error {
  constructor(
    readonly status: number,
    readonly code: string,
    message: string,
  ) {
    super(message);
    this.name = "ApiError";
  }

  get isUnauthenticated() {
    return this.status === 401;
  }

  get isNotFound() {
    return this.status === 404;
  }
}

/** Listeners told when any request comes back 401 (the session expired). */
const unauthenticatedListeners = new Set<() => void>();
export function onUnauthenticated(listener: () => void) {
  unauthenticatedListeners.add(listener);
  return () => void unauthenticatedListeners.delete(listener);
}

async function request<T>(method: string, path: string, body?: unknown): Promise<T> {
  const init: RequestInit = {
    method,
    credentials: isDesktop ? "omit" : "same-origin",
    headers: { Accept: "application/json", ...authHeaders() },
  };
  if (body instanceof FormData) {
    init.body = body;
  } else if (body !== undefined) {
    init.body = JSON.stringify(body);
    init.headers = { ...init.headers, "Content-Type": "application/json" };
  }
  let res: Response;
  try {
    res = await fetch(apiUrl(path), init);
  } catch {
    throw new ApiError(0, "network", "Can't reach the server. Check your connection and try again.");
  }
  if (res.ok) {
    return (res.status === 204 ? undefined : await res.json()) as T;
  }
  const err = await res
    .json()
    .then((b: { error?: { code?: string; message?: string } }) => b.error)
    .catch(() => undefined);
  const error = new ApiError(
    res.status,
    err?.code ?? "unknown",
    err?.message ?? `Request failed (${res.status})`,
  );
  // A 401 from login itself is just wrong credentials, not an expired session.
  if (error.isUnauthenticated && !path.startsWith("/auth/")) {
    if (isDesktop) void desktop.clearToken();
    unauthenticatedListeners.forEach((l) => l());
  }
  throw error;
}

/** Builds a query string, leaving out empty values. */
export function query(params: Record<string, string | number | undefined | null>) {
  const q = new URLSearchParams();
  for (const [k, v] of Object.entries(params)) {
    if (v !== undefined && v !== null && v !== "") q.set(k, String(v));
  }
  const s = q.toString();
  return s ? `?${s}` : "";
}

export const http = {
  get: <T>(path: string) => request<T>("GET", path),
  post: <T>(path: string, body?: unknown) => request<T>("POST", path, body),
  patch: <T>(path: string, body: unknown) => request<T>("PATCH", path, body),
};
