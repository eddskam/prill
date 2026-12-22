import { Loader2, Play } from "lucide-react";
import { type FormEvent, useState } from "react";
import { Link, useNavigate, useSearchParams } from "react-router";

import { items, useCreateRun, useEval, useEvals, useEvalSnapshot, useModels } from "@/api/queries";
import { EmptyState, errorMessage, PageHeader } from "@/components/app/States";
import { Alert, AlertDescription } from "@/components/ui/alert";
import { Badge } from "@/components/ui/badge";
import { Button } from "@/components/ui/button";
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from "@/components/ui/card";
import { Checkbox } from "@/components/ui/checkbox";
import { Input } from "@/components/ui/input";
import { Label } from "@/components/ui/label";
import { Select, SelectContent, SelectItem, SelectTrigger, SelectValue } from "@/components/ui/select";
import { formatInt, formatPrice } from "@/lib/format";
import { cn } from "@/lib/utils";

const MAX_MODELS = 10;

export function NewRunPage() {
  const [params] = useSearchParams();
  const navigate = useNavigate();
  const evals = useEvals();
  const models = useModels();
  const [evalId, setEvalId] = useState(params.get("eval") ?? "");
  const [version, setVersion] = useState<string>("latest");
  const [chosen, setChosen] = useState<string[]>([]);
  const [maxTokens, setMaxTokens] = useState("1024");
  const detail = useEval(evalId || undefined);
  const snap = useEvalSnapshot(evalId || undefined, version === "latest" ? undefined : Number(version));
  const create = useCreateRun();

  const samples = snap.data?.dataset_version.sample_count;
  const tokens = Number(maxTokens);
  const tokensOk = Number.isInteger(tokens) && tokens >= 1 && tokens <= 32_000;
  const ready = !!evalId && chosen.length > 0 && tokensOk;
  const toggle = (id: string, on: boolean) =>
    setChosen((c) => (on ? [...c, id].slice(0, MAX_MODELS) : c.filter((x) => x !== id)));

  const submit = (e: FormEvent) => {
    e.preventDefault();
    if (!ready) return;
    create.mutate(
      {
        eval_id: evalId,
        eval_version: version === "latest" ? undefined : Number(version),
        // In the order shown, so results list models the same way.
        model_ids: (models.data ?? []).map((m) => m.id).filter((id) => chosen.includes(id)),
        max_output_tokens: tokens,
      },
      { onSuccess: (run) => navigate(`/runs/${run.id}`) },
    );
  };

  if (evals.isSuccess && items(evals.data).length === 0) {
    return (
      <>
        <PageHeader title="New run" />
        <EmptyState
          title="You need an eval first"
          action={
            <Button asChild>
              <Link to="/evals/new">New eval</Link>
            </Button>
          }
        >
          A run sends an eval's samples to the models you pick.
        </EmptyState>
      </>
    );
  }

  return (
    <>
      <PageHeader
        title="New run"
        description="Every sample is sent to every model you pick; you can watch it live."
      />
      <form onSubmit={submit} className="grid max-w-3xl grid-cols-1 gap-6">
        <div className="grid grid-cols-[minmax(0,1fr)_auto] gap-3">
          <div className="grid gap-2">
            <Label>Eval</Label>
            <Select value={evalId} onValueChange={(id) => (setEvalId(id), setVersion("latest"))}>
              <SelectTrigger aria-label="Eval" className="w-full">
                <SelectValue placeholder={evals.isPending ? "Loading…" : "Choose an eval"} />
              </SelectTrigger>
              <SelectContent>
                {items(evals.data).map((e) => (
                  <SelectItem key={e.id} value={e.id}>
                    {e.name}
                  </SelectItem>
                ))}
              </SelectContent>
            </Select>
          </div>
          <div className="grid gap-2">
            <Label>Version</Label>
            <Select value={version} onValueChange={setVersion} disabled={!detail.data}>
              <SelectTrigger aria-label="Eval version" className="w-24 sm:w-32">
                <SelectValue />
              </SelectTrigger>
              <SelectContent>
                <SelectItem value="latest">Latest</SelectItem>
                {[...(detail.data?.versions ?? [])].reverse().map((v) => (
                  <SelectItem key={v.id} value={String(v.version)}>
                    v{v.version}
                  </SelectItem>
                ))}
              </SelectContent>
            </Select>
          </div>
        </div>
        {snap.data && (
          <p className="text-muted-foreground -mt-3 text-sm">
            {snap.data.dataset_name} v{snap.data.dataset_version.version} ·{" "}
            {formatInt(snap.data.dataset_version.sample_count)} samples · scored by{" "}
            {snap.data.eval_version.scorer.type.replace("_", " ")}
          </p>
        )}

        <Card>
          <CardHeader>
            <CardTitle className="text-base">Models</CardTitle>
            <CardDescription>
              Pick up to {MAX_MODELS}. Prices are fixed into the run when it starts.
            </CardDescription>
          </CardHeader>
          <CardContent className="grid gap-2">
            {models.data?.length === 0 && (
              <p className="text-muted-foreground text-sm">
                No models are enabled. An admin can add them under Models.
              </p>
            )}
            {models.data?.map((m) => {
              const on = chosen.includes(m.id);
              return (
                <label
                  key={m.id}
                  className={cn(
                    "hover:bg-accent/50 flex cursor-pointer items-center gap-3 rounded-md border px-3 py-2",
                    on && "border-primary bg-accent/40",
                  )}
                >
                  <Checkbox
                    checked={on}
                    onCheckedChange={(v) => toggle(m.id, v === true)}
                    aria-label={m.display_name}
                  />
                  <div className="min-w-0 flex-1">
                    <div className="font-medium">{m.display_name}</div>
                    <div className="text-muted-foreground font-mono text-xs">{m.model_name}</div>
                  </div>
                  <Badge variant="secondary">{m.provider}</Badge>
                  <div className="text-muted-foreground text-right text-xs sm:w-44 tabular-nums">
                    in {formatPrice(m.price_in_micros_per_mtok)}
                    <br />
                    out {formatPrice(m.price_out_micros_per_mtok)}
                  </div>
                </label>
              );
            })}
          </CardContent>
        </Card>

        <div className="grid max-w-56 gap-2">
          <Label htmlFor="max-tokens">Max output tokens</Label>
          <Input
            id="max-tokens"
            inputMode="numeric"
            value={maxTokens}
            onChange={(e) => setMaxTokens(e.target.value)}
          />
          {!tokensOk && <p className="text-destructive text-xs">Between 1 and 32,000.</p>}
        </div>

        {create.isError && (
          <Alert variant="destructive">
            <AlertDescription>{errorMessage(create.error)}</AlertDescription>
          </Alert>
        )}
        <div className="flex items-center gap-4">
          <Button type="submit" disabled={!ready || create.isPending}>
            {create.isPending ? <Loader2 className="animate-spin" /> : <Play />}
            Start run
          </Button>
          {samples !== undefined && chosen.length > 0 && (
            <span className="text-muted-foreground text-sm">
              {formatInt(samples * chosen.length)} tasks ({formatInt(samples)} samples × {chosen.length} model
              {chosen.length === 1 ? "" : "s"})
            </span>
          )}
        </div>
      </form>
    </>
  );
}
