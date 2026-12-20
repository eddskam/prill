import { skipToken, useQuery, useQueryClient } from "@tanstack/react-query";
import { useEffect, useState } from "react";

import { apiUrl, authHeaders } from "@/api/client";
import { keys } from "@/api/queries";
import type { RunProgress } from "@/api/types";
import { isDesktop } from "@/lib/desktop";
import { FetchEventSource } from "@/lib/fetchEventSource";

export type Connection = "connecting" | "live" | "reconnecting" | "ended" | "failed";

/** Whether `next` should replace `seen`: counts never go down, and a final state is final. */
export function supersedes(next: RunProgress, seen: RunProgress | undefined) {
  if (!seen) return true;
  if (seen.state !== "running") return false;
  return (
    next.state !== "running" || next.counts.done > seen.counts.done || next.counts.total > seen.counts.total
  );
}

/**
 * Follows a run's progress over Server-Sent Events. Each snapshot goes into
 * the query cache, so every component showing this run's progress reads the
 * same value. On `end` the stream is closed (otherwise `EventSource` would
 * reconnect forever) and the run's other data is refetched once, final.
 */
export function useRunProgress(runId: string) {
  const qc = useQueryClient();
  const [connection, setConnection] = useState<Connection>("connecting");

  useEffect(() => {
    const url = apiUrl(`/runs/${runId}/events`);
    // The desktop app must send its token, which `EventSource` can't.
    const es = isDesktop ? new FetchEventSource(url, authHeaders()) : new EventSource(url);
    es.addEventListener("progress", (e) => {
      const next = JSON.parse((e as MessageEvent<string>).data) as RunProgress;
      qc.setQueryData<RunProgress>(keys.progress(runId), (seen) => (supersedes(next, seen) ? next : seen));
      setConnection("live");
    });
    es.addEventListener("end", () => {
      es.close();
      setConnection("ended");
      // A request that started before the run ended may come back with a
      // partial answer (the results list mid-run). A refetch joins a query's
      // in-flight first request rather than restarting it, so cancel those
      // first: everything below is then fetched after the end.
      void qc
        .cancelQueries({ queryKey: keys.run(runId) })
        .then(() =>
          Promise.all([
            qc.invalidateQueries({ queryKey: keys.run(runId) }),
            qc.invalidateQueries({ queryKey: keys.runs, exact: false }),
          ]),
        );
    });
    es.onerror = () => {
      // CLOSED: the server refused the stream (e.g. 404); otherwise the
      // browser is already retrying.
      setConnection(es.readyState === EventSource.CLOSED ? "failed" : "reconnecting");
    };
    return () => es.close();
  }, [runId, qc]);

  const { data } = useQuery<RunProgress>({ queryKey: keys.progress(runId), queryFn: skipToken });
  return { progress: data, connection };
}
