import { AlertCircle } from "lucide-react";
import { Link, useParams } from "react-router";

import { isActive, useRun, useRunSummary } from "@/api/queries";
import { ErrorState, PageHeader, PageLoading } from "@/components/app/States";
import { StatusBadge } from "@/components/runs/badges";
import { LiveProgress } from "@/components/runs/LiveProgress";
import { ResultsSection } from "@/components/runs/ResultsSection";
import { SummarySection } from "@/components/runs/SummarySection";
import { Alert, AlertDescription, AlertTitle } from "@/components/ui/alert";
import { useRunProgress } from "@/hooks/useRunProgress";
import { elapsed, formatDate, formatDuration, formatInt } from "@/lib/format";

export function RunPage() {
  const { runId = "" } = useParams();
  const run = useRun(runId);
  const { progress: live, connection } = useRunProgress(runId);
  const running = live ? live.state === "running" : run.data ? isActive(run.data.status) : false;
  const summary = useRunSummary(runId, running);
  // The stream's snapshot is the freshest; the summary's covers the moment before it connects.
  const progress = live ?? summary.data?.progress;

  if (run.isPending) return <PageLoading />;
  if (run.isError) return <ErrorState error={run.error} retry={() => run.refetch()} />;
  const r = run.data;
  const secs = elapsed(r.started_at ?? r.created_at, r.finished_at);
  const status = running
    ? r.status === "pending" || r.status === "expanding"
      ? r.status
      : "running"
    : (progress?.state ?? r.status);

  return (
    <>
      <PageHeader
        title={
          <span className="flex flex-wrap items-center gap-3">
            <Link to={`/evals/${r.eval_id}`} className="hover:underline">
              {r.eval_name} <span className="text-muted-foreground font-normal">v{r.eval_version}</span>
            </Link>
            <StatusBadge status={status} />
          </span>
        }
        description={
          <span className="flex flex-wrap gap-x-4 gap-y-1">
            <span>
              {r.dataset_name} · {formatInt(r.sample_count)} samples × {r.model_count} model
              {r.model_count === 1 ? "" : "s"}
            </span>
            <span>started {formatDate(r.created_at)}</span>
            {secs !== null && (
              <span>
                {running ? "running for" : "took"} {formatDuration(secs)}
              </span>
            )}
            <span className="font-mono text-xs">{r.id}</span>
          </span>
        }
      />
      <div className="grid gap-6">
        {(r.failure_reason ?? progress?.failure_reason) && (
          <Alert variant="destructive">
            <AlertCircle />
            <AlertTitle>This run failed</AlertTitle>
            <AlertDescription>{r.failure_reason ?? progress?.failure_reason}</AlertDescription>
          </Alert>
        )}
        {progress ? (
          <LiveProgress progress={progress} connection={connection} />
        ) : (
          <PageLoading label="Connecting…" />
        )}
        {summary.data && <SummarySection summary={summary.data} />}
        <ResultsSection runId={runId} models={r.models} live={running} />
      </div>
    </>
  );
}
