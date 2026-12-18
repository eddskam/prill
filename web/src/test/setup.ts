import "@testing-library/jest-dom/vitest";

import { cleanup, configure } from "@testing-library/react";
import { afterAll, afterEach, beforeAll, vi } from "vitest";

import { FakeEventSource } from "./FakeEventSource";
import { server } from "./server";

// The default 1 s is too tight when the machine is busy (e.g. the Rust suite running alongside).
configure({ asyncUtilTimeout: 5000 });

beforeAll(() => {
  server.listen({ onUnhandledFrame: "error" });
  // The app fetches same-origin paths ("/api/v1/..."); Node's fetch needs
  // absolute URLs, so resolve them against the page, as a browser would.
  const mocked = globalThis.fetch;
  vi.stubGlobal("fetch", (input: RequestInfo | URL, init?: RequestInit) =>
    mocked(typeof input === "string" && input.startsWith("/") ? new URL(input, location.href) : input, init),
  );
});
afterEach(() => {
  cleanup();
  server.resetHandlers();
  FakeEventSource.instances = [];
});
afterAll(() => server.close());

vi.stubGlobal("EventSource", FakeEventSource);

// Browser APIs jsdom lacks, which Radix and Recharts use.
vi.stubGlobal(
  "matchMedia",
  (query: string) =>
    ({
      matches: false,
      media: query,
      addEventListener: () => {},
      removeEventListener: () => {},
      addListener: () => {},
      removeListener: () => {},
      onchange: null,
      dispatchEvent: () => false,
    }) as MediaQueryList,
);
vi.stubGlobal(
  "ResizeObserver",
  class {
    observe() {}
    unobserve() {}
    disconnect() {}
  },
);
Element.prototype.scrollIntoView = () => {};
Element.prototype.hasPointerCapture = () => false;
Element.prototype.releasePointerCapture = () => {};
