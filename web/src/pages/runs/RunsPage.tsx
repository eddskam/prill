import { Play } from "lucide-react";
import { Link } from "react-router";

import { items, useRuns } from "@/api/queries";
import { EmptyState, ErrorState, LoadMore, PageHeader, PageLoading } from "@/components/app/States";
import { RunsTable } from "@/components/runs/RunsTable";
import { Button } from "@/components/ui/button";

export function RunsPage() {
  const q = useRuns();
  const runs = items(q.data);
  const newRun = (
    <Button asChild>
      <Link to="/runs/new">
        <Play /> New run
      </Link>
    </Button>
  );
  return (
    <>
      <PageHeader
        title="Runs"
        description="Each run sends every sample of an eval to every chosen model."
        actions={newRun}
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
          <RunsTable runs={runs} />
          <LoadMore {...q} />
        </>
      )}
    </>
  );
}
