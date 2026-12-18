import { Link } from "react-router";

import type { Run } from "@/api/types";
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from "@/components/ui/table";
import { elapsed, formatDuration, formatInt, formatRelative } from "@/lib/format";

import { StatusBadge } from "./badges";

export function RunsTable({ runs, showEval = true }: { runs: Run[]; showEval?: boolean }) {
  return (
    <Table>
      <TableHeader>
        <TableRow>
          <TableHead>Run</TableHead>
          {showEval && <TableHead>Eval</TableHead>}
          <TableHead>Status</TableHead>
          <TableHead className="w-48">Progress</TableHead>
          <TableHead className="text-right">Duration</TableHead>
          <TableHead className="text-right">Created</TableHead>
        </TableRow>
      </TableHeader>
      <TableBody>
        {runs.map((r) => {
          const done = r.succeeded + r.failed;
          const pct = r.total_tasks ? (done / r.total_tasks) * 100 : 0;
          const secs = elapsed(r.started_at ?? r.created_at, r.finished_at);
          return (
            <TableRow key={r.id}>
              <TableCell>
                <Link to={`/runs/${r.id}`} className="font-mono text-xs hover:underline">
                  {r.id.slice(-8)}
                </Link>
              </TableCell>
              {showEval && (
                <TableCell>
                  <div className="font-medium">
                    {r.eval_name} <span className="text-muted-foreground font-normal">v{r.eval_version}</span>
                  </div>
                  <div className="text-muted-foreground text-xs">
                    {r.dataset_name} · {r.model_count} model{r.model_count === 1 ? "" : "s"}
                  </div>
                </TableCell>
              )}
              <TableCell>
                <StatusBadge status={r.status} />
              </TableCell>
              <TableCell>
                <div className="flex items-center gap-2">
                  <div className="bg-muted h-1.5 flex-1 overflow-hidden rounded-full">
                    <div
                      className="bg-primary h-full rounded-full transition-[width]"
                      style={{ width: `${pct}%` }}
                    />
                  </div>
                  <span className="text-muted-foreground w-20 text-right text-xs tabular-nums">
                    {formatInt(done)}/{formatInt(r.total_tasks)}
                  </span>
                </div>
              </TableCell>
              <TableCell className="text-muted-foreground text-right tabular-nums">
                {secs === null ? "—" : formatDuration(secs)}
              </TableCell>
              <TableCell className="text-muted-foreground text-right">
                {formatRelative(r.created_at)}
              </TableCell>
            </TableRow>
          );
        })}
      </TableBody>
    </Table>
  );
}
