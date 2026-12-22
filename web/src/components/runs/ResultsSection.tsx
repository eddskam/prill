import { ChevronRight } from "lucide-react";
import { Fragment, useState } from "react";
import { useSearchParams } from "react-router";

import { items, useRunResults } from "@/api/queries";
import type { Outcome, RunModel, TaskResult } from "@/api/types";
import { ErrorState, LoadMore, PageLoading } from "@/components/app/States";
import { Select, SelectContent, SelectItem, SelectTrigger, SelectValue } from "@/components/ui/select";
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from "@/components/ui/table";
import { Tabs, TabsList, TabsTrigger } from "@/components/ui/tabs";
import { errorKindLabel, formatInt, formatMs } from "@/lib/format";
import { cn } from "@/lib/utils";

import { OutcomeBadge } from "./badges";

const OUTCOMES = ["passed", "failed", "errored"] as const;

/** Per-sample results, filterable by model and outcome. Filters live in the URL. */
export function ResultsSection({
  runId,
  models,
  live,
}: {
  runId: string;
  models: RunModel[];
  live: boolean;
}) {
  const [params, setParams] = useSearchParams();
  const modelId = params.get("model") ?? undefined;
  const raw = params.get("outcome");
  const outcome = OUTCOMES.find((o) => o === raw) as Outcome | undefined;
  const q = useRunResults(runId, { modelId, outcome }, live);
  const [open, setOpen] = useState<string | null>(null);
  const names = new Map(models.map((m) => [m.provider_model_id, m.display_name]));
  const rows = items(q.data);

  const setFilter = (key: string, value: string | undefined) =>
    setParams(
      (p) => {
        if (value) p.set(key, value);
        else p.delete(key);
        return p;
      },
      { replace: true },
    );

  return (
    <div className="grid grid-cols-1 gap-3">
      <div className="flex flex-wrap items-center justify-between gap-3">
        <h2 className="text-lg font-semibold">Results</h2>
        <div className="flex flex-wrap items-center gap-2">
          <Tabs
            value={outcome ?? "all"}
            onValueChange={(v) => setFilter("outcome", v === "all" ? undefined : v)}
          >
            <TabsList className="max-w-full justify-start overflow-x-auto">
              <TabsTrigger value="all">All</TabsTrigger>
              <TabsTrigger value="passed">Passed</TabsTrigger>
              <TabsTrigger value="failed">Failed</TabsTrigger>
              <TabsTrigger value="errored">Errors</TabsTrigger>
            </TabsList>
          </Tabs>
          {models.length > 1 && (
            <Select
              value={modelId ?? "all"}
              onValueChange={(v) => setFilter("model", v === "all" ? undefined : v)}
            >
              <SelectTrigger className="w-48" aria-label="Model">
                <SelectValue />
              </SelectTrigger>
              <SelectContent>
                <SelectItem value="all">All models</SelectItem>
                {models.map((m) => (
                  <SelectItem key={m.provider_model_id} value={m.provider_model_id}>
                    {m.display_name}
                  </SelectItem>
                ))}
              </SelectContent>
            </Select>
          )}
        </div>
      </div>
      {q.isPending ? (
        <PageLoading />
      ) : q.isError ? (
        <ErrorState error={q.error} retry={() => q.refetch()} />
      ) : rows.length === 0 ? (
        <p className="text-muted-foreground py-8 text-center text-sm">
          {live ? "Results appear here as they come in." : "No results match."}
        </p>
      ) : (
        <>
          <Table className={cn(q.isPlaceholderData && "opacity-60")}>
            <TableHeader>
              <TableRow>
                <TableHead className="w-8" />
                <TableHead className="w-12">#</TableHead>
                {models.length > 1 && <TableHead>Model</TableHead>}
                <TableHead>Outcome</TableHead>
                <TableHead>Output</TableHead>
                <TableHead>Expected</TableHead>
                <TableHead className="text-right">Latency</TableHead>
              </TableRow>
            </TableHeader>
            <TableBody>
              {rows.map((r) => {
                const expanded = open === r.task_id;
                return (
                  <Fragment key={r.task_id}>
                    <TableRow
                      className="cursor-pointer"
                      onClick={() => setOpen(expanded ? null : r.task_id)}
                      aria-expanded={expanded}
                      data-testid="result-row"
                    >
                      <TableCell>
                        <ChevronRight
                          className={cn(
                            "text-muted-foreground size-4 transition-transform",
                            expanded && "rotate-90",
                          )}
                        />
                      </TableCell>
                      <TableCell className="text-muted-foreground tabular-nums">{r.sample_ordinal}</TableCell>
                      {models.length > 1 && (
                        <TableCell className="max-w-40 truncate">
                          {names.get(r.provider_model_id) ?? "—"}
                        </TableCell>
                      )}
                      <TableCell>
                        <OutcomeBadge outcome={r.outcome} />
                      </TableCell>
                      <TableCell className="max-w-xs truncate font-mono text-xs">
                        {r.output ?? (
                          <span className="text-muted-foreground">
                            {r.error && errorKindLabel(r.error.kind)}
                          </span>
                        )}
                      </TableCell>
                      <TableCell className="max-w-40 truncate font-mono text-xs">
                        {r.expected ?? "—"}
                      </TableCell>
                      <TableCell className="text-muted-foreground text-right tabular-nums">
                        {formatMs(r.latency_ms)}
                      </TableCell>
                    </TableRow>
                    {expanded && (
                      <TableRow className="hover:bg-transparent">
                        <TableCell colSpan={7} className="bg-muted/30 p-4 whitespace-normal">
                          <ResultDetail result={r} />
                        </TableCell>
                      </TableRow>
                    )}
                  </Fragment>
                );
              })}
            </TableBody>
          </Table>
          <LoadMore {...q} />
        </>
      )}
    </div>
  );
}

function Block({
  label,
  children,
  mono = true,
}: {
  label: string;
  children: React.ReactNode;
  mono?: boolean;
}) {
  return (
    <div className="grid grid-cols-1 gap-1">
      <div className="text-muted-foreground text-xs font-medium">{label}</div>
      <div
        className={cn("bg-background rounded-md border p-2 text-xs whitespace-pre-wrap", mono && "font-mono")}
      >
        {children}
      </div>
    </div>
  );
}

export function ResultDetail({ result: r }: { result: TaskResult }) {
  return (
    <div className="grid grid-cols-1 gap-3 md:grid-cols-2">
      <Block label="Prompt (as sent)">{r.prompt || "(not recorded)"}</Block>
      <div className="grid grid-cols-1 content-start gap-3">
        <Block label="Output">{r.output ?? "—"}</Block>
        <Block label="Expected">{r.expected ?? "—"}</Block>
        {r.score_detail && <Block label="Why">{r.score_detail}</Block>}
        {r.error && <Block label={`Error: ${errorKindLabel(r.error.kind)}`}>{r.error.message}</Block>}
        <div className="text-muted-foreground flex flex-wrap gap-x-4 gap-y-1 text-xs">
          <span>score {r.score ?? "—"}</span>
          <span>
            tokens {formatInt(r.input_tokens)} in / {formatInt(r.output_tokens)} out
          </span>
          <span>attempt {r.attempt}</span>
          <span>worker {r.worker_id || "—"}</span>
        </div>
      </div>
    </div>
  );
}
