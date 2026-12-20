import { Link } from "react-router";

import type { Run } from "@/api/types";
import { Checkbox } from "@/components/ui/checkbox";
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from "@/components/ui/table";
import { elapsed, formatDuration, formatInt, formatRelative } from "@/lib/format";

import { StatusBadge } from "./badges";

/** Ticking runs to compare: up to two, of one dataset version. */
export type RunSelection = {
  selected: Run[];
  onToggle: (run: Run) => void;
};

export function RunsTable({
  runs,
  showEval = true,
  selection,
}: {
  runs: Run[];
  showEval?: boolean;
  selection?: RunSelection;
}) {
  return (
    <Table>
      <TableHeader>
        <TableRow>
          {selection && (
            <TableHead className="w-8">
              <span className="sr-only">Compare</span>
            </TableHead>
          )}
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
              {selection && (
                <TableCell>
                  <SelectBox run={r} selection={selection} />
                </TableCell>
              )}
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

function SelectBox({ run, selection }: { run: Run; selection: RunSelection }) {
  const { selected, onToggle } = selection;
  const checked = selected.some((s) => s.id === run.id);
  const first = selected[0];
  // Samples are matched by id, so only runs of one dataset version compare.
  const otherDataset = !checked && first !== undefined && first.dataset_version_id !== run.dataset_version_id;
  const full = !checked && selected.length >= 2;
  const why = otherDataset
    ? "Another dataset version: only runs of the same version can be compared"
    : full
      ? "Two runs are already ticked"
      : `Compare run ${run.id.slice(-8)}`;
  return (
    <Checkbox
      checked={checked}
      disabled={otherDataset || full}
      onCheckedChange={() => onToggle(run)}
      aria-label={`Compare run ${run.id.slice(-8)}`}
      title={why}
    />
  );
}
