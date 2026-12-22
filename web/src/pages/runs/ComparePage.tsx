import { ArrowLeftRight, ArrowRight, ChevronRight, Loader2, Plus, X } from "lucide-react";
import { Fragment, useState } from "react";
import { Link, useNavigate, useParams, useSearchParams } from "react-router";

import { isActive, items, type PairKey, useComparedSamples, useComparison } from "@/api/queries";
import type { Change, ComparedSample, ModelProgress, PairComparison, Run, TaskResult } from "@/api/types";
import { ErrorState, LoadMore, PageHeader, PageLoading } from "@/components/app/States";
import { ChangeBadge, OutcomeBadge, StatusBadge } from "@/components/runs/badges";
import { Alert, AlertDescription, AlertTitle } from "@/components/ui/alert";
import { Button } from "@/components/ui/button";
import { Card, CardContent, CardHeader, CardTitle } from "@/components/ui/card";
import { Select, SelectContent, SelectItem, SelectTrigger, SelectValue } from "@/components/ui/select";
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from "@/components/ui/table";
import { Tabs, TabsList, TabsTrigger } from "@/components/ui/tabs";
import { errorKindLabel, formatDate, formatInt, formatPercent } from "@/lib/format";
import { cn } from "@/lib/utils";

const CHANGES = ["regressed", "improved", "errored", "unchanged"] as const;

const pairKey = (p: Pick<PairComparison, "base_model_id" | "candidate_model_id">): PairKey =>
  `${p.base_model_id}:${p.candidate_model_id}`;

function parsePairs(raw: string | null): PairKey[] {
  return (raw ?? "").split(",").filter((p): p is PairKey => /^[^:]+:[^:]+$/.test(p));
}

/** `+0.40`, `−1.00`; `—` without a value. */
export function formatDelta(d: number | null | undefined, digits = 2) {
  if (d === null || d === undefined) return "—";
  const s = Math.abs(d).toFixed(digits);
  if (Number(s) === 0) return (0).toFixed(digits);
  return d > 0 ? `+${s}` : `−${s}`;
}

/** Two runs of one dataset version, matched sample by sample. URL: pairs, pair, change. */
export function ComparePage() {
  const { baseId = "", candidateId = "" } = useParams();
  const [params, setParams] = useSearchParams();
  const navigate = useNavigate();
  const asked = parsePairs(params.get("pairs"));
  const q = useComparison(baseId, candidateId, asked);

  if (q.isPending) return <PageLoading />;
  if (q.isError) return <ErrorState error={q.error} retry={() => q.refetch()} />;
  const c = q.data;
  const going = isActive(c.base.status) || isActive(c.candidate.status);

  const set = (changes: Record<string, string | undefined>) =>
    setParams(
      (p) => {
        for (const [k, v] of Object.entries(changes)) {
          if (v) p.set(k, v);
          else p.delete(k);
        }
        return p;
      },
      { replace: true },
    );
  const current = c.pairs.map(pairKey);
  const selected = c.pairs.find((p) => pairKey(p) === params.get("pair")) ?? c.pairs[0];
  const addPair = (key: PairKey) =>
    set({ pairs: [...current.filter((k) => k !== key), key].join(","), pair: key });
  const removePair = (key: PairKey) => {
    const rest = current.filter((k) => k !== key);
    set({
      pairs: rest.join(","),
      pair: params.get("pair") === key ? undefined : (params.get("pair") ?? undefined),
    });
  };
  const swap = () => {
    const swapped = current.map((k) => k.split(":").reverse().join(":")).join(",");
    void navigate(`/runs/${candidateId}/compare/${baseId}${asked.length ? `?pairs=${swapped}` : ""}`);
  };

  return (
    <>
      <PageHeader
        title="Comparing two runs"
        description={
          <span className="grid grid-cols-1 gap-1">
            <RunLine label="Baseline" run={c.base} testId="baseline-run" />
            <RunLine label="Candidate" run={c.candidate} testId="candidate-run" />
          </span>
        }
        actions={
          <Button variant="outline" onClick={swap} title="Make the candidate the baseline">
            <ArrowLeftRight /> Swap
          </Button>
        }
      />
      <div className="grid grid-cols-1 gap-6">
        {going && (
          <Alert>
            <Loader2 className="animate-spin" />
            <AlertTitle>A run is still going</AlertTitle>
            <AlertDescription>
              Samples are compared once both runs have a result for them; the numbers update as results come
              in.
            </AlertDescription>
          </Alert>
        )}
        {c.pairs.length === 0 ? (
          <Alert>
            <AlertTitle>{c.base_models.length ? "No models in common" : "Nothing to compare yet"}</AlertTitle>
            <AlertDescription>
              {c.base_models.length
                ? "These runs used different models. Pair one model from each run below."
                : "Neither run has recorded a result yet."}
            </AlertDescription>
          </Alert>
        ) : (
          <div className="grid grid-cols-1 gap-4 md:grid-cols-2 xl:grid-cols-3">
            {c.pairs.map((p) => (
              <PairCard
                key={pairKey(p)}
                pair={p}
                selected={selected !== undefined && pairKey(p) === pairKey(selected)}
                onSelect={() => set({ pair: pairKey(p), change: undefined })}
                onRemove={c.pairs.length > 1 ? () => removePair(pairKey(p)) : undefined}
              />
            ))}
          </div>
        )}
        {c.base_models.length > 0 && c.candidate_models.length > 0 && (
          <PairPicker
            base={c.base_models}
            candidate={c.candidate_models}
            existing={current}
            onAdd={addPair}
          />
        )}
        {selected && (
          <Samples
            baseId={baseId}
            candidateId={candidateId}
            pair={selected}
            change={
              CHANGES.find((x) => x === params.get("change")) ??
              (params.get("change") === "all" ? undefined : null)
            }
            onChange={(v) => set({ change: v })}
            live={going}
          />
        )}
      </div>
    </>
  );
}

function RunLine({ label, run, testId }: { label: string; run: Run; testId: string }) {
  return (
    <span className="flex flex-wrap items-center gap-x-2" data-testid={testId}>
      <span className="text-foreground w-20 font-medium">{label}</span>
      <Link to={`/runs/${run.id}`} className="text-foreground hover:underline">
        {run.eval_name} v{run.eval_version}
      </Link>
      <span>
        · {run.dataset_name} · {formatDate(run.created_at)} ·{" "}
        <span className="font-mono text-xs">{run.id.slice(-8)}</span>
      </span>
      <StatusBadge status={run.status} />
    </span>
  );
}

function PairCard({
  pair: p,
  selected,
  onSelect,
  onRemove,
}: {
  pair: PairComparison;
  selected: boolean;
  onSelect: () => void;
  onRemove?: () => void;
}) {
  const rateDelta =
    p.base_pass_rate !== null && p.candidate_pass_rate !== null
      ? p.candidate_pass_rate - p.base_pass_rate
      : null;
  const same = p.base_model_id === p.candidate_model_id;
  return (
    <Card
      className={cn(
        "cursor-pointer gap-3 transition-colors",
        selected ? "border-primary ring-primary/30 ring-2" : "hover:border-foreground/30",
      )}
      onClick={onSelect}
      role="button"
      aria-pressed={selected}
      aria-label={`${p.base_display_name} against ${p.candidate_display_name}`}
      data-testid="pair-card"
    >
      <CardHeader className="flex flex-row items-start justify-between gap-2">
        <CardTitle className="flex min-w-0 items-center gap-1.5 text-base">
          {same ? (
            <span className="truncate">{p.base_display_name}</span>
          ) : (
            <>
              <span className="truncate">{p.base_display_name}</span>
              <ArrowRight className="text-muted-foreground size-4 shrink-0" aria-label="against" />
              <span className="truncate">{p.candidate_display_name}</span>
            </>
          )}
        </CardTitle>
        {onRemove && (
          <Button
            variant="ghost"
            size="icon"
            className="-mt-1 -mr-2 size-7"
            aria-label="Remove this pair"
            onClick={(e) => {
              e.stopPropagation();
              onRemove();
            }}
          >
            <X />
          </Button>
        )}
      </CardHeader>
      <CardContent className="grid grid-cols-1 gap-3">
        <div className="flex items-baseline gap-2">
          <span className="text-muted-foreground tabular-nums">{formatPercent(p.base_pass_rate)}</span>
          <ArrowRight className="text-muted-foreground size-3.5 self-center" aria-hidden />
          <span className="text-2xl font-semibold tabular-nums">{formatPercent(p.candidate_pass_rate)}</span>
          {rateDelta !== null && (
            <span
              className={cn(
                "text-sm font-medium tabular-nums",
                rateDelta > 0 ? "text-success" : rateDelta < 0 ? "text-destructive" : "text-muted-foreground",
              )}
            >
              {formatDelta(rateDelta * 100, 1)} pts
            </span>
          )}
          <span className="text-muted-foreground ml-auto text-xs">pass rate</span>
        </div>
        <dl className="grid grid-cols-4 gap-2 text-center">
          <Count
            label="Regressed"
            value={p.regressed}
            className={p.regressed ? "text-destructive" : undefined}
          />
          <Count label="Improved" value={p.improved} className={p.improved ? "text-success" : undefined} />
          <Count label="Errored" value={p.errored} />
          <Count label="Unchanged" value={p.unchanged} />
        </dl>
        <div className="text-muted-foreground flex flex-wrap justify-between gap-x-3 text-xs">
          <span>
            {formatInt(p.compared)} sample{p.compared === 1 ? "" : "s"} compared · mean score{" "}
            {formatDelta(p.mean_score_delta)}
          </span>
          {(p.only_in_base > 0 || p.only_in_candidate > 0) && (
            <span title="Samples with a result in one run only, so not compared">
              {p.only_in_base > 0 && `${formatInt(p.only_in_base)} only in baseline`}
              {p.only_in_base > 0 && p.only_in_candidate > 0 && " · "}
              {p.only_in_candidate > 0 && `${formatInt(p.only_in_candidate)} only in candidate`}
            </span>
          )}
        </div>
      </CardContent>
    </Card>
  );
}

function Count({ label, value, className }: { label: string; value: number; className?: string }) {
  return (
    <div className="bg-muted/40 rounded-md px-1 py-1.5">
      <dd className={cn("text-lg font-semibold tabular-nums", className)}>{formatInt(value)}</dd>
      <dt className="text-muted-foreground text-xs">{label}</dt>
    </div>
  );
}

function PairPicker({
  base,
  candidate,
  existing,
  onAdd,
}: {
  base: ModelProgress[];
  candidate: ModelProgress[];
  existing: PairKey[];
  onAdd: (key: PairKey) => void;
}) {
  const [b, setB] = useState<string>();
  const [c, setC] = useState<string>();
  const key: PairKey | undefined = b && c ? `${b}:${c}` : undefined;
  return (
    <div className="flex flex-wrap items-center gap-2 text-sm">
      <span className="text-muted-foreground">Pair models:</span>
      <ModelSelect label="Baseline model" models={base} value={b} onChange={setB} />
      <ArrowRight className="text-muted-foreground size-4" aria-label="against" />
      <ModelSelect label="Candidate model" models={candidate} value={c} onChange={setC} />
      <Button
        variant="outline"
        size="sm"
        disabled={!key || existing.includes(key)}
        onClick={() => {
          if (key) onAdd(key);
          setB(undefined);
          setC(undefined);
        }}
      >
        <Plus /> Compare
      </Button>
    </div>
  );
}

function ModelSelect({
  label,
  models,
  value,
  onChange,
}: {
  label: string;
  models: ModelProgress[];
  value: string | undefined;
  onChange: (v: string) => void;
}) {
  return (
    <Select value={value ?? ""} onValueChange={onChange}>
      <SelectTrigger className="w-48" aria-label={label}>
        <SelectValue placeholder={label} />
      </SelectTrigger>
      <SelectContent>
        {models.map((m) => (
          <SelectItem key={m.provider_model_id} value={m.provider_model_id}>
            {m.display_name}
          </SelectItem>
        ))}
      </SelectContent>
    </Select>
  );
}

const TAB_LABELS: Record<Change | "all", string> = {
  regressed: "Regressed",
  improved: "Improved",
  errored: "Errored",
  unchanged: "Unchanged",
  all: "All",
};

const EMPTY: Record<Change | "all", string> = {
  regressed: "Nothing regressed: no sample that passed in the baseline fails in the candidate.",
  improved: "Nothing improved: no sample that failed in the baseline passes in the candidate.",
  errored: "No errors in either run.",
  unchanged: "Every compared sample changed.",
  all: "No samples have a result in both runs yet.",
};

function Samples({
  baseId,
  candidateId,
  pair,
  change: picked,
  onChange,
  live,
}: {
  baseId: string;
  candidateId: string;
  pair: PairComparison;
  /** `null`: not chosen; `undefined`: all. */
  change: Change | undefined | null;
  onChange: (v: string) => void;
  live: boolean;
}) {
  // Regressions first: they're why you compare. With none, show everything.
  const change = picked === null ? (pair.regressed > 0 ? "regressed" : undefined) : picked;
  const q = useComparedSamples(
    baseId,
    candidateId,
    { baseModelId: pair.base_model_id, candidateModelId: pair.candidate_model_id, change },
    live,
  );
  const [open, setOpen] = useState<string | null>(null);
  const rows = items(q.data);
  const counts: Record<Change | "all", number> = {
    regressed: pair.regressed,
    improved: pair.improved,
    errored: pair.errored,
    unchanged: pair.unchanged,
    all: pair.compared,
  };
  const tab = change ?? "all";

  return (
    <div className="grid grid-cols-1 gap-3">
      <div className="flex flex-wrap items-center justify-between gap-3">
        <h2 className="text-lg font-semibold">Samples</h2>
        <Tabs className="max-w-full" value={tab} onValueChange={onChange}>
          <TabsList className="max-w-full justify-start overflow-x-auto">
            {([...CHANGES, "all"] as const).map((t) => (
              <TabsTrigger key={t} value={t}>
                {TAB_LABELS[t]}{" "}
                <span className="text-muted-foreground tabular-nums">{formatInt(counts[t])}</span>
              </TabsTrigger>
            ))}
          </TabsList>
        </Tabs>
      </div>
      {q.isPending ? (
        <PageLoading />
      ) : q.isError ? (
        <ErrorState error={q.error} retry={() => q.refetch()} />
      ) : rows.length === 0 ? (
        <p className="text-muted-foreground py-8 text-center text-sm">{EMPTY[tab]}</p>
      ) : (
        <>
          <Table className={cn(q.isPlaceholderData && "opacity-60")}>
            <TableHeader>
              <TableRow>
                <TableHead className="w-8" />
                <TableHead className="w-12">#</TableHead>
                <TableHead>Change</TableHead>
                <TableHead>Baseline</TableHead>
                <TableHead>Candidate</TableHead>
                <TableHead className="text-right" title="Candidate score minus baseline score">
                  Score Δ
                </TableHead>
              </TableRow>
            </TableHeader>
            <TableBody>
              {rows.map((s) => {
                const expanded = open === s.sample_id;
                return (
                  <Fragment key={s.sample_id}>
                    <TableRow
                      className="cursor-pointer"
                      onClick={() => setOpen(expanded ? null : s.sample_id)}
                      aria-expanded={expanded}
                      data-testid="compared-row"
                    >
                      <TableCell>
                        <ChevronRight
                          className={cn(
                            "text-muted-foreground size-4 transition-transform",
                            expanded && "rotate-90",
                          )}
                        />
                      </TableCell>
                      <TableCell className="text-muted-foreground tabular-nums">{s.sample_ordinal}</TableCell>
                      <TableCell>
                        <ChangeBadge change={s.change} />
                      </TableCell>
                      <TableCell className="max-w-56">
                        <Side result={s.base} />
                      </TableCell>
                      <TableCell className="max-w-56">
                        <Side result={s.candidate} />
                      </TableCell>
                      <TableCell
                        className={cn(
                          "text-right font-medium tabular-nums",
                          (s.score_delta ?? 0) > 0 && "text-success",
                          (s.score_delta ?? 0) < 0 && "text-destructive",
                        )}
                      >
                        {formatDelta(s.score_delta)}
                      </TableCell>
                    </TableRow>
                    {expanded && (
                      <TableRow className="hover:bg-transparent">
                        <TableCell colSpan={6} className="bg-muted/30 p-4 whitespace-normal">
                          <SideBySide sample={s} pair={pair} />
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

function Side({ result: r }: { result: TaskResult }) {
  return (
    <div className="flex min-w-0 items-center gap-2">
      <OutcomeBadge outcome={r.outcome} />
      <span className="truncate font-mono text-xs">
        {r.output ?? <span className="text-muted-foreground">{r.error && errorKindLabel(r.error.kind)}</span>}
      </span>
    </div>
  );
}

function Block({ label, children }: { label: string; children: React.ReactNode }) {
  return (
    <div className="grid grid-cols-1 gap-1">
      <div className="text-muted-foreground text-xs font-medium">{label}</div>
      <div className="bg-background rounded-md border p-2 font-mono text-xs whitespace-pre-wrap">
        {children}
      </div>
    </div>
  );
}

function Answer({ title, result: r }: { title: string; result: TaskResult }) {
  return (
    <div className="grid content-start gap-2">
      <div className="flex items-center gap-2 text-sm font-medium">
        {title} <OutcomeBadge outcome={r.outcome} />
        <span className="text-muted-foreground ml-auto text-xs font-normal">score {r.score ?? "—"}</span>
      </div>
      <Block label="Output">{r.output ?? "—"}</Block>
      {r.score_detail && <Block label="Why">{r.score_detail}</Block>}
      {r.error && <Block label={`Error: ${errorKindLabel(r.error.kind)}`}>{r.error.message}</Block>}
    </div>
  );
}

function SideBySide({ sample: s, pair }: { sample: ComparedSample; pair: PairComparison }) {
  const samePrompt = s.base.prompt === s.candidate.prompt;
  return (
    <div className="grid grid-cols-1 gap-3">
      <div className="grid grid-cols-1 gap-3 md:grid-cols-2">
        {samePrompt ? (
          <div className="md:col-span-2">
            <Block label="Prompt (both runs)">{s.base.prompt || "(not recorded)"}</Block>
          </div>
        ) : (
          <>
            <Block label="Baseline prompt">{s.base.prompt || "(not recorded)"}</Block>
            <Block label="Candidate prompt">{s.candidate.prompt || "(not recorded)"}</Block>
          </>
        )}
        <div className="md:col-span-2">
          <Block label="Expected">{s.base.expected ?? "—"}</Block>
        </div>
      </div>
      <div className="grid grid-cols-1 gap-3 md:grid-cols-2">
        <Answer title={`Baseline · ${pair.base_display_name}`} result={s.base} />
        <Answer title={`Candidate · ${pair.candidate_display_name}`} result={s.candidate} />
      </div>
    </div>
  );
}
