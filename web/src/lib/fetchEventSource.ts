// The slice of `EventSource` the app uses, over `fetch`, so the desktop app
// can send its bearer token (`EventSource` can't set headers). Like the
// browser's, it reconnects after a dropped connection, and gives up (state
// CLOSED) when the server refuses the stream.

type Listener = (e: MessageEvent<string>) => void;

const CONNECTING = 0;
const OPEN = 1;
const CLOSED = 2;
const RETRY_MS = 2_000;

export class FetchEventSource {
  readyState = CONNECTING;
  onerror: (() => void) | null = null;
  private listeners = new Map<string, Set<Listener>>();
  private abort = new AbortController();

  constructor(
    private readonly url: string,
    private readonly headers: Record<string, string> = {},
  ) {
    void this.connect();
  }

  addEventListener(type: string, listener: Listener) {
    let set = this.listeners.get(type);
    if (!set) this.listeners.set(type, (set = new Set()));
    set.add(listener);
  }

  close() {
    this.readyState = CLOSED;
    this.abort.abort();
  }

  private async connect(): Promise<void> {
    while (this.readyState !== CLOSED) {
      try {
        const res = await fetch(this.url, {
          headers: { Accept: "text/event-stream", ...this.headers },
          signal: this.abort.signal,
        });
        if (!res.ok || !res.body) {
          // A refusal (404, 401, ...) won't change by retrying.
          this.readyState = CLOSED;
          this.onerror?.();
          return;
        }
        this.readyState = OPEN;
        await this.read(res.body);
      } catch {
        if (this.readyState === CLOSED) return;
      }
      if (this.readyState === CLOSED) return;
      this.readyState = CONNECTING;
      this.onerror?.();
      await new Promise((r) => setTimeout(r, RETRY_MS));
    }
  }

  /** Splits the stream into events: `event:`/`data:` lines, ended by a blank line. */
  private async read(body: ReadableStream<Uint8Array>) {
    const reader = body.getReader();
    const decoder = new TextDecoder();
    let buffer = "";
    for (;;) {
      const { value, done } = await reader.read();
      if (done) return;
      buffer += decoder.decode(value, { stream: true }).replace(/\r\n?/g, "\n");
      let end: number;
      while ((end = buffer.indexOf("\n\n")) >= 0) {
        this.dispatch(buffer.slice(0, end));
        buffer = buffer.slice(end + 2);
        if (this.readyState === CLOSED) return;
      }
    }
  }

  private dispatch(block: string) {
    let type = "message";
    const data: string[] = [];
    for (const line of block.split("\n")) {
      if (line.startsWith(":")) continue;
      const colon = line.indexOf(":");
      const field = colon < 0 ? line : line.slice(0, colon);
      const value = colon < 0 ? "" : line.slice(colon + 1).replace(/^ /, "");
      if (field === "event") type = value;
      else if (field === "data") data.push(value);
    }
    if (data.length === 0) return;
    const event = new MessageEvent<string>(type, { data: data.join("\n") });
    this.listeners.get(type)?.forEach((l) => l(event));
  }
}
