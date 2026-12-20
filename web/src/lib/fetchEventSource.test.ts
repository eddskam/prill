import { afterEach, describe, expect, it, vi } from "vitest";

import { FetchEventSource } from "./fetchEventSource";

/** A response whose body arrives in the given chunks. */
function streamed(chunks: string[]) {
  const enc = new TextEncoder();
  return new Response(
    new ReadableStream({
      start(c) {
        chunks.forEach((s) => c.enqueue(enc.encode(s)));
        c.close();
      },
    }),
    { headers: { "content-type": "text/event-stream" } },
  );
}

afterEach(() => vi.unstubAllGlobals());

describe("FetchEventSource", () => {
  it("sends its headers and dispatches events split across chunks", async () => {
    const fetchMock = vi
      .fn()
      .mockResolvedValue(
        streamed([
          ': keep-alive\n\nevent: progress\ndata: {"done":',
          '1}\n\nevent: progress\r\ndata: {"done":2}\r\n\r\n',
          "event: end\ndata: {}\n\n",
        ]),
      );
    vi.stubGlobal("fetch", fetchMock);
    const seen: string[] = [];
    const es = new FetchEventSource("https://p.example/api/v1/runs/r/events", { Authorization: "Bearer t" });
    es.addEventListener("progress", (e) => seen.push(e.data));
    await new Promise<void>((resolve) =>
      es.addEventListener("end", () => {
        es.close();
        resolve();
      }),
    );
    expect(seen).toEqual(['{"done":1}', '{"done":2}']);
    expect(fetchMock.mock.calls[0]?.[1].headers).toMatchObject({ Authorization: "Bearer t" });
    expect(es.readyState).toBe(2);
  });

  it("gives up when the server refuses the stream", async () => {
    vi.stubGlobal("fetch", vi.fn().mockResolvedValue(new Response("{}", { status: 404 })));
    const es = new FetchEventSource("https://p.example/api/v1/runs/r/events");
    await new Promise<void>((resolve) => (es.onerror = resolve));
    expect(es.readyState).toBe(2);
  });
});
