import type { RunProgress } from "@/api/types";
import { Card, CardContent, CardHeader, CardTitle } from "@/components/ui/card";
import type { Connection } from "@/hooks/useRunProgress";
import { formatDuration, formatInt, formatPercent } from "@/lib/format";
import { cn } from "@/lib/utils";

import { OutcomeLegend, SegmentedBar } from "./SegmentedBar";

const CONNECTION: Record<Connection, { label: string; dot: string } | null> = {
  connecting: { label: "Connecting…", dot: "bg-muted-foreground" },
  live: { label: "Live", dot: "bg-success animate-pulse" },
  reconnecting: { label: "Reconnecting…", dot: "bg-warning" },
  ended: null,
  failed: null,
};

function Stat({ label, value, sub }: { label: string; value: string; sub?: string }) {
  return (
    <div>
      <div className="text-muted-foreground text-xs">{label}</div>
      <div className="text-2xl font-semibold tabular-nums">{value}</div>
      {sub && <div className="text-muted-foreground text-xs tabular-nums">{sub}</div>}
    </div>
  );
}

export function LiveProgress({ progress, connection }: { progress: RunProgress; connection: Connection }) {
  const c = progress.counts;
  const scored = c.passed + c.failed;
  const running = progress.state === "running";
  const notRun = progress.state === "cancelled" ? c.total - c.done : 0;
  const conn = running ? CONNECTION[connection] : null;
  return (
    <Card>
      <CardHeader className="flex flex-row items-center justify-between">
        <CardTitle className="text-base">Progress</CardTitle>
        {conn && (
          <span className="text-muted-foreground flex items-center gap-1.5 text-xs" data-testid="connection">
            <span className={cn("size-2 rounded-full", conn.dot)} /> {conn.label}
          </span>
        )}
      </CardHeader>
      <CardContent className="grid gap-5">
        <div className="grid grid-cols-2 gap-4 sm:grid-cols-4">
          <Stat
            label="Done"
            value={`${formatInt(c.done)} / ${formatInt(c.total)}`}
            sub={
              notRun > 0 ? `${formatInt(notRun)} cancelled` : formatPercent(c.total ? c.done / c.total : 0, 0)
            }
          />
          <Stat
            label="Pass rate"
            value={formatPercent(scored ? c.passed / scored : null)}
            sub={`${formatInt(c.passed)} of ${formatInt(scored)} scored`}
          />
          <Stat label="Errors" value={formatInt(c.errored)} sub="no answer to score" />
          <Stat
            label={running ? "Time left" : "Throughput"}
            value={
              running
                ? progress.eta_seconds !== undefined
                  ? `~${formatDuration(progress.eta_seconds)}`
                  : "—"
                : `${progress.throughput_per_sec.toFixed(1)}/s`
            }
            sub={running ? `${progress.throughput_per_sec.toFixed(1)} tasks/s` : "average over the run"}
          />
        </div>
        <div className="grid gap-2" data-testid="overall-progress">
          <SegmentedBar counts={c} className="h-3" />
          <OutcomeLegend />
        </div>
        {progress.models.length > 1 && (
          <div className="grid gap-3">
            {progress.models.map((m) => (
              <div
                key={m.provider_model_id}
                className="grid grid-cols-[10rem_1fr_6rem] items-center gap-3 text-sm"
              >
                <span className="truncate font-medium" title={m.display_name}>
                  {m.display_name}
                </span>
                <SegmentedBar counts={m.counts} />
                <span className="text-muted-foreground text-right text-xs tabular-nums">
                  {formatInt(m.counts.done)} / {formatInt(m.counts.total)}
                </span>
              </div>
            ))}
          </div>
        )}
      </CardContent>
    </Card>
  );
}
