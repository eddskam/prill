#!/usr/bin/env python3
"""Helpers for scripts/bench.sh (standard library only).

  sse_lag.py watch URL TOKEN OUT    Follow a run's event stream; write one
                                    "<received at, ms> <done count>" line per
                                    progress event to OUT, until `end`.
  sse_lag.py lag EVENTS FINISHED    How stale was each count the client saw?
                                    FINISHED lists, one per line and sorted,
                                    when each task finished (epoch ms). For an
                                    event showing N done, the lag is the time
                                    from the N-th task finishing to the event
                                    arriving. Prints "p50 p95 max" in ms.
"""

import sys
import time
import urllib.request


def watch(url: str, token: str, out: str) -> None:
    req = urllib.request.Request(url, headers={"Authorization": f"Bearer {token}", "Accept": "text/event-stream"})
    event = ""
    with urllib.request.urlopen(req, timeout=900) as stream, open(out, "w") as f:
        for raw in stream:
            line = raw.decode().rstrip("\r\n")
            if line.startswith("event:"):
                event = line[6:].strip()
            elif line.startswith("data:") and event == "progress":
                done = line.split('"done":', 1)[1].split(",", 1)[0].split("}", 1)[0]
                f.write(f"{int(time.time() * 1000)} {int(done)}\n")
                f.flush()
            elif event == "end" and line == "":
                return


def lag(events: str, finished: str) -> None:
    with open(finished) as f:
        done_at = [int(float(x)) for x in f if x.strip()]
    lags = []
    with open(events) as f:
        for line in f:
            recv, n = (int(x) for x in line.split())
            if 0 < n <= len(done_at):
                lags.append(max(0, recv - done_at[n - 1]))
    if not lags:
        print("- - -")
        return
    lags.sort()

    def pct(p: float) -> int:
        return lags[min(len(lags) - 1, int(p * len(lags)))]

    print(pct(0.50), pct(0.95), lags[-1])


if __name__ == "__main__":
    cmd, *args = sys.argv[1:]
    {"watch": watch, "lag": lag}[cmd](*args)
