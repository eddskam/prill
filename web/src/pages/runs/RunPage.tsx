import { AlertCircle, Ban, Loader2, RotateCcw, Square } from "lucide-react";
import { useState } from "react";
import { Link, useNavigate, useParams } from "react-router";
import { toast } from "sonner";

import { isActive, useCancelRun, useRerunErrors, useRun, useRunSummary } from "@/api/queries";
import type { RunDetail } from "@/api/types";
import { ErrorState, errorMessage, PageHeader, PageLoading } from "@/components/app/States";
import { StatusBadge } from "@/components/runs/badges";
import { CompareWithButton } from "@/components/runs/CompareWithButton";
import { LiveProgress } from "@/components/runs/LiveProgress";
import { ResultsSection } from "@/components/runs/ResultsSection";
import { SummarySection } from "@/components/runs/SummarySection";
import { Alert, AlertDescription, AlertTitle } from "@/components/ui/alert";
import { Button } from "@/components/ui/button";
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from "@/components/ui/dialog";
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
    ? r.status === "pending" || r.status === "expanding" || r.status === "cancelling"
      ? r.status
      : "running"
    : (progress?.state ?? r.status);
  const errored = !running && progress ? progress.counts.errored : 0;
  const notRun = status === "cancelled" && progress ? progress.counts.total - progress.counts.done : 0;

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
            {r.retry_of && (
              <span>
                re-run of the errors in{" "}
                <Link to={`/runs/${r.retry_of}`} className="text-foreground hover:underline">
                  an earlier run
                </Link>
              </span>
            )}
            <span>started {formatDate(r.created_at)}</span>
            {secs !== null && (
              <span>
                {running ? "running for" : "took"} {formatDuration(secs)}
              </span>
            )}
            <span className="font-mono text-xs">{r.id}</span>
          </span>
        }
        actions={
          <>
            <CompareWithButton run={r} />
            {running ? (
              <CancelButton run={r} />
            ) : errored > 0 ? (
              <RerunErrorsButton runId={r.id} errored={errored} />
            ) : null}
          </>
        }
      />
      <div className="grid grid-cols-1 gap-6">
        {(r.failure_reason ?? progress?.failure_reason) && (
          <Alert variant="destructive">
            <AlertCircle />
            <AlertTitle>This run failed</AlertTitle>
            <AlertDescription>{r.failure_reason ?? progress?.failure_reason}</AlertDescription>
          </Alert>
        )}
        {status === "cancelled" && (
          <Alert>
            <Ban />
            <AlertTitle>This run was cancelled</AlertTitle>
            <AlertDescription>
              {notRun > 0
                ? `${formatInt(notRun)} of ${formatInt(progress?.counts.total ?? 0)} tasks were cancelled before they finished. Results recorded before the cancellation are kept.`
                : "Results recorded before the cancellation are kept."}
            </AlertDescription>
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

function CancelButton({ run }: { run: RunDetail }) {
  const [open, setOpen] = useState(false);
  const cancel = useCancelRun(run.id);
  const cancelling = run.status === "cancelling" || cancel.isPending;
  return (
    <>
      <Button variant="outline" onClick={() => setOpen(true)} disabled={cancelling}>
        {cancelling ? <Loader2 className="animate-spin" /> : <Square />}
        {cancelling ? "Cancelling…" : "Cancel run"}
      </Button>
      <Dialog open={open} onOpenChange={setOpen}>
        <DialogContent>
          <DialogHeader>
            <DialogTitle>Cancel this run?</DialogTitle>
            <DialogDescription>
              Tasks that haven&apos;t started are skipped, so they cost nothing. Results already recorded are
              kept. A cancelled run can&apos;t be resumed.
            </DialogDescription>
          </DialogHeader>
          <DialogFooter>
            <Button variant="outline" onClick={() => setOpen(false)}>
              Keep running
            </Button>
            <Button
              variant="destructive"
              onClick={() =>
                cancel.mutate(undefined, {
                  onSuccess: () => setOpen(false),
                  onError: (e) => toast.error(errorMessage(e)),
                })
              }
              disabled={cancel.isPending}
            >
              Cancel run
            </Button>
          </DialogFooter>
        </DialogContent>
      </Dialog>
    </>
  );
}

function RerunErrorsButton({ runId, errored }: { runId: string; errored: number }) {
  const rerun = useRerunErrors(runId);
  const navigate = useNavigate();
  return (
    <Button
      variant="outline"
      disabled={rerun.isPending}
      title="Start a new run of only the tasks that got no answer, with the same prompts, scorer and prices"
      onClick={() =>
        rerun.mutate(undefined, {
          onSuccess: (next) => {
            const n = next.total_tasks;
            toast.success(`Re-running ${formatInt(n)} errored task${n === 1 ? "" : "s"}`);
            void navigate(`/runs/${next.id}`);
          },
          onError: (e) => toast.error(errorMessage(e)),
        })
      }
    >
      {rerun.isPending ? <Loader2 className="animate-spin" /> : <RotateCcw />}
      Re-run {formatInt(errored)} error{errored === 1 ? "" : "s"}
    </Button>
  );
}
