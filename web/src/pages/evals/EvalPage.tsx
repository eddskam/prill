import { Pencil, Play } from "lucide-react";
import { Link, useParams } from "react-router";

import { items, useEval, useEvalSnapshot, useModels, useRuns } from "@/api/queries";
import { ErrorState, LoadMore, PageHeader, PageLoading } from "@/components/app/States";
import { SCORERS } from "@/components/evals/ScorerEditor";
import { RunsTable } from "@/components/runs/RunsTable";
import { Badge } from "@/components/ui/badge";
import { Button } from "@/components/ui/button";
import { Card, CardContent, CardHeader, CardTitle } from "@/components/ui/card";
import { formatInt, formatRelative } from "@/lib/format";

export function EvalPage() {
  const { evalId = "" } = useParams();
  const detail = useEval(evalId);
  const snap = useEvalSnapshot(evalId);
  const runs = useRuns(evalId);
  const models = useModels(true);

  if (detail.isPending) return <PageLoading />;
  if (detail.isError) return <ErrorState error={detail.error} retry={() => detail.refetch()} />;
  const { eval: ev, versions } = detail.data;
  const latest = versions.reduce((a, v) => (v.version > a.version ? v : a));
  const scorer = SCORERS.find((s) => s.type === latest.scorer.type)?.label ?? latest.scorer.type;
  const evalRuns = items(runs.data);

  return (
    <>
      <PageHeader
        title={
          <>
            {ev.name} <span className="text-muted-foreground font-normal">v{latest.version}</span>
          </>
        }
        description={ev.description || undefined}
        actions={
          <>
            <Button variant="outline" asChild>
              <Link to={`/evals/new?eval=${ev.id}`}>
                <Pencil /> New version
              </Link>
            </Button>
            <Button asChild>
              <Link to={`/runs/new?eval=${ev.id}`}>
                <Play /> Run this eval
              </Link>
            </Button>
          </>
        }
      />
      <div className="grid grid-cols-1 gap-4 md:grid-cols-[2fr_1fr]">
        <Card>
          <CardHeader>
            <CardTitle className="text-base">Prompt template</CardTitle>
          </CardHeader>
          <CardContent>
            <pre className="bg-muted overflow-x-auto rounded-md p-3 font-mono text-sm whitespace-pre-wrap">
              {latest.prompt_template}
            </pre>
          </CardContent>
        </Card>
        <Card>
          <CardHeader>
            <CardTitle className="text-base">Setup</CardTitle>
          </CardHeader>
          <CardContent className="grid grid-cols-1 gap-3 text-sm">
            <div>
              <div className="text-muted-foreground text-xs">Dataset</div>
              {snap.data ? (
                <Link
                  to={`/datasets/${snap.data.dataset_version.dataset_id}?v=${snap.data.dataset_version.version}`}
                  className="hover:underline"
                >
                  {snap.data.dataset_name} v{snap.data.dataset_version.version} ·{" "}
                  {formatInt(snap.data.dataset_version.sample_count)} samples
                </Link>
              ) : (
                "…"
              )}
            </div>
            <div>
              <div className="text-muted-foreground text-xs">Scorer</div>
              <div className="flex flex-wrap items-center gap-1.5">
                {scorer}
                {Object.entries(latest.scorer.config).map(([k, v]) => {
                  if (k === "schema" || k === "rubric") return null;
                  if (k === "judge_provider_model_id") {
                    const judge = models.data?.find((m) => m.id === v);
                    return (
                      <Badge key={k} variant="secondary">
                        judge: {judge?.display_name ?? String(v)}
                      </Badge>
                    );
                  }
                  return (
                    <Badge key={k} variant="secondary" className="font-mono text-[11px]">
                      {k}: {JSON.stringify(v)}
                    </Badge>
                  );
                })}
              </div>
              {typeof latest.scorer.config.rubric === "string" && (
                <p className="text-muted-foreground mt-1 text-xs whitespace-pre-wrap">
                  {latest.scorer.config.rubric}
                </p>
              )}
            </div>
            <div>
              <div className="text-muted-foreground text-xs">Versions</div>
              {versions.length} · latest {formatRelative(latest.created_at)}
            </div>
          </CardContent>
        </Card>
      </div>
      <h2 className="mt-8 mb-3 text-lg font-semibold">Runs</h2>
      {runs.isPending ? (
        <PageLoading />
      ) : evalRuns.length === 0 ? (
        <p className="text-muted-foreground text-sm">No runs of this eval yet.</p>
      ) : (
        <>
          <RunsTable runs={evalRuns} showEval={false} />
          <LoadMore {...runs} />
        </>
      )}
    </>
  );
}
