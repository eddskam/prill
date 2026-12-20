import { GitCompare, Play } from "lucide-react";
import { useState } from "react";
import { Link } from "react-router";

import { comparePath, items, useRuns } from "@/api/queries";
import type { Run } from "@/api/types";
import { EmptyState, ErrorState, LoadMore, PageHeader, PageLoading } from "@/components/app/States";
import { RunsTable } from "@/components/runs/RunsTable";
import { Button } from "@/components/ui/button";

export function RunsPage() {
  const q = useRuns();
  const runs = items(q.data);
  const [selected, setSelected] = useState<Run[]>([]);
  const toggle = (run: Run) =>
    setSelected((s) =>
      s.some((r) => r.id === run.id) ? s.filter((r) => r.id !== run.id) : [...s, run].slice(-2),
    );
  const [a, b] = selected;
  const newRun = (
    <Button asChild>
      <Link to="/runs/new">
        <Play /> New run
      </Link>
    </Button>
  );
  const compare =
    a && b ? (
      <Button variant="outline" asChild>
        <Link to={comparePath(a, b)}>
          <GitCompare /> Compare
        </Link>
      </Button>
    ) : (
      <Button
        variant="outline"
        disabled
        title="Tick two runs of the same dataset version to see which samples got better or worse"
      >
        <GitCompare /> Compare {selected.length}/2
      </Button>
    );
  return (
    <>
      <PageHeader
        title="Runs"
        description="Each run sends every sample of an eval to every chosen model."
        actions={
          runs.length > 1 ? (
            <>
              {compare}
              {newRun}
            </>
          ) : (
            newRun
          )
        }
      />
      {q.isPending ? (
        <PageLoading />
      ) : q.isError ? (
        <ErrorState error={q.error} retry={() => q.refetch()} />
      ) : runs.length === 0 ? (
        <EmptyState title="No runs yet" action={newRun}>
          Start one from an eval, against one or more models, and watch the results come in live.
        </EmptyState>
      ) : (
        <>
          <RunsTable runs={runs} selection={runs.length > 1 ? { selected, onToggle: toggle } : undefined} />
          <LoadMore {...q} />
        </>
      )}
    </>
  );
}
