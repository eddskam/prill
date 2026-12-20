import { GitCompare } from "lucide-react";
import { useState } from "react";
import { Link } from "react-router";

import { comparePath, items, useRuns } from "@/api/queries";
import type { Run } from "@/api/types";
import { ErrorState, LoadMore, PageLoading } from "@/components/app/States";
import { Button } from "@/components/ui/button";
import { Dialog, DialogContent, DialogDescription, DialogHeader, DialogTitle } from "@/components/ui/dialog";
import { formatRelative } from "@/lib/format";

import { StatusBadge } from "./badges";

/** Picks another run of the same dataset version to compare this one with. */
export function CompareWithButton({ run }: { run: Run }) {
  const [open, setOpen] = useState(false);
  return (
    <>
      <Button variant="outline" onClick={() => setOpen(true)}>
        <GitCompare /> Compare with…
      </Button>
      <Dialog open={open} onOpenChange={setOpen}>
        <DialogContent className="sm:max-w-lg">
          <DialogHeader>
            <DialogTitle>Compare with another run</DialogTitle>
            <DialogDescription>
              Runs of {run.dataset_name} at this version, matched sample by sample. The older run is the
              baseline.
            </DialogDescription>
          </DialogHeader>
          {open && <Candidates run={run} />}
        </DialogContent>
      </Dialog>
    </>
  );
}

function Candidates({ run }: { run: Run }) {
  const q = useRuns();
  if (q.isPending) return <PageLoading />;
  if (q.isError) return <ErrorState error={q.error} retry={() => q.refetch()} />;
  const others = items(q.data).filter(
    (r) => r.id !== run.id && r.dataset_version_id === run.dataset_version_id,
  );
  return (
    <div className="grid max-h-96 gap-1 overflow-y-auto">
      {others.length === 0 && !q.hasNextPage && (
        <p className="text-muted-foreground py-6 text-center text-sm">
          No other run uses this dataset version yet. Start one, from this eval or another built on the same
          dataset version, to compare it with this one.
        </p>
      )}
      {others.map((r) => (
        <Link
          key={r.id}
          to={comparePath(run, r)}
          className="hover:bg-muted flex items-center justify-between gap-3 rounded-md px-3 py-2"
        >
          <span className="min-w-0">
            <span className="block truncate font-medium">
              {r.eval_name} <span className="text-muted-foreground font-normal">v{r.eval_version}</span>
            </span>
            <span className="text-muted-foreground block text-xs">
              {r.model_count} model{r.model_count === 1 ? "" : "s"} · {formatRelative(r.created_at)} ·{" "}
              <span className="font-mono">{r.id.slice(-8)}</span>
            </span>
          </span>
          <StatusBadge status={r.status} />
        </Link>
      ))}
      <LoadMore {...q} />
    </div>
  );
}
