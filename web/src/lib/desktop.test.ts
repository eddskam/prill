import { afterEach, describe, expect, it, vi } from "vitest";

import { ConnectError, isDesktop, normalizeServer, probeServer } from "./desktop";

afterEach(() => vi.unstubAllGlobals());

describe("normalizeServer", () => {
  it.each([
    ["prill.example.com", "https://prill.example.com"],
    [" https://prill.example.com/runs ", "https://prill.example.com"],
    ["http://localhost:8000/", "http://localhost:8000"],
    ["ftp://prill.example.com", null],
    ["not a url", null],
  ])("%s -> %s", (input, expected) => {
    expect(normalizeServer(input)).toBe(expected);
  });
});

describe("probeServer", () => {
  const answer = (body: unknown, status = 200) =>
    vi.stubGlobal("fetch", vi.fn().mockResolvedValue(new Response(JSON.stringify(body), { status })));

  it("accepts a Prill server speaking this API", async () => {
    answer({ name: "prill", version: "0.1.0", api: 1 });
    await expect(probeServer("https://p.example")).resolves.toEqual({ version: "0.1.0" });
  });

  it("explains why a server can't be used", async () => {
    answer({ name: "prill", version: "9.0.0", api: 9 });
    await expect(probeServer("https://p.example")).rejects.toThrow(/API this app doesn't speak/);
    answer({ hello: "world" });
    await expect(probeServer("https://p.example")).rejects.toThrow(/doesn't look like a Prill server/);
    vi.stubGlobal("fetch", vi.fn().mockRejectedValue(new TypeError("Failed to fetch")));
    await expect(probeServer("https://p.example")).rejects.toBeInstanceOf(ConnectError);
  });

  it("is off in a browser", () => {
    expect(isDesktop).toBe(false);
  });
});
