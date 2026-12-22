import { Loader2 } from "lucide-react";
import { type FormEvent, useState } from "react";
import { useNavigate, useSearchParams } from "react-router";
import { toast } from "sonner";

import {
  items,
  useCreateEval,
  useCreateEvalVersion,
  useDataset,
  useDatasets,
  useEvalSnapshot,
  usePromptPreview,
} from "@/api/queries";
import { ErrorState, errorMessage, PageHeader, PageLoading } from "@/components/app/States";
import {
  defaultDraft,
  draftFrom,
  ScorerEditor,
  type ScorerDraft,
  toScorer,
} from "@/components/evals/ScorerEditor";
import { Alert, AlertDescription } from "@/components/ui/alert";
import { Badge } from "@/components/ui/badge";
import { Button } from "@/components/ui/button";
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from "@/components/ui/card";
import { Input } from "@/components/ui/input";
import { Label } from "@/components/ui/label";
import { Select, SelectContent, SelectItem, SelectTrigger, SelectValue } from "@/components/ui/select";
import { Textarea } from "@/components/ui/textarea";
import { useDebounced } from "@/hooks/useDebounced";

const PLACEHOLDERS = ["{{input}}", "{{expected}}", "{{metadata.<key>}}"];

/**
 * Builds an eval, or (with `?eval=<id>`) a new version of one. The preview
 * on the right is rendered by the server with the Orchestrator's own code.
 */
export function NewEvalPage() {
  const [params] = useSearchParams();
  const evalId = params.get("eval") ?? undefined;
  const base = useEvalSnapshot(evalId);
  if (evalId && base.isPending) return <PageLoading />;
  if (evalId && base.isError) return <ErrorState error={base.error} />;
  const snap = base.data;
  return (
    <EvalForm
      key={snap?.eval_version.id ?? "new"}
      evalId={evalId}
      evalName={snap?.eval.name}
      initial={{
        datasetId: snap?.dataset_version.dataset_id ?? params.get("dataset") ?? "",
        version: snap ? String(snap.dataset_version.version) : (params.get("version") ?? ""),
        template: snap?.eval_version.prompt_template ?? "Q: {{input}}\nA:",
        scorer: snap ? draftFrom(snap.eval_version.scorer) : defaultDraft,
      }}
    />
  );
}

type Initial = { datasetId: string; version: string; template: string; scorer: ScorerDraft };

function EvalForm({ evalId, evalName, initial }: { evalId?: string; evalName?: string; initial: Initial }) {
  const navigate = useNavigate();
  const datasets = useDatasets();
  const [name, setName] = useState("");
  const [description, setDescription] = useState("");
  const [datasetId, setDatasetId] = useState(initial.datasetId);
  const [version, setVersion] = useState(initial.version);
  const [template, setTemplate] = useState(initial.template);
  const [scorer, setScorer] = useState(initial.scorer);
  const dataset = useDataset(datasetId);
  const versions = datasetId ? (dataset.data?.versions ?? []) : [];
  // The chosen version, or the newest one.
  const datasetVersion =
    versions.find((v) => String(v.version) === version) ??
    versions.reduce<(typeof versions)[number] | undefined>(
      (a, v) => (!a || v.version > a.version ? v : a),
      undefined,
    );

  const preview = usePromptPreview(datasetVersion?.id, useDebounced(template));
  const create = useCreateEval();
  const createVersion = useCreateEvalVersion(evalId ?? "");
  const mutation = evalId ? createVersion : create;
  const { scorer: scorerValue, error: scorerError } = toScorer(scorer);
  const ready = !!datasetVersion && !!template.trim() && !!scorerValue && (evalId || name.trim());

  const submit = (e: FormEvent) => {
    e.preventDefault();
    if (!ready || !scorerValue || !datasetVersion) return;
    const spec = { dataset_version_id: datasetVersion.id, prompt_template: template, scorer: scorerValue };
    const onSuccess = (v: { eval_id: string; version: number }) => {
      toast.success(evalId ? `Saved version ${v.version}` : "Eval created");
      navigate(`/evals/${v.eval_id}`);
    };
    if (evalId) createVersion.mutate(spec, { onSuccess });
    else create.mutate({ name: name.trim(), description: description.trim(), ...spec }, { onSuccess });
  };

  return (
    <>
      <PageHeader
        title={evalId ? `New version of ${evalName}` : "New eval"}
        description="Write the prompt each sample becomes, then choose how answers are scored."
      />
      <form onSubmit={submit} className="grid grid-cols-1 gap-6 lg:grid-cols-[minmax(0,1fr)_minmax(0,1fr)]">
        <div className="grid grid-cols-1 content-start gap-5">
          {!evalId && (
            <>
              <div className="grid gap-2">
                <Label htmlFor="eval-name">Name</Label>
                <Input
                  id="eval-name"
                  required
                  value={name}
                  onChange={(e) => setName(e.target.value)}
                  placeholder="arithmetic-exact"
                />
              </div>
              <div className="grid gap-2">
                <Label htmlFor="eval-desc">Description (optional)</Label>
                <Input id="eval-desc" value={description} onChange={(e) => setDescription(e.target.value)} />
              </div>
            </>
          )}
          <div className="grid grid-cols-[1fr_auto] gap-3">
            <div className="grid gap-2">
              <Label>Dataset</Label>
              <Select value={datasetId} onValueChange={(id) => (setDatasetId(id), setVersion(""))}>
                <SelectTrigger aria-label="Dataset" className="w-full">
                  <SelectValue placeholder={datasets.isPending ? "Loading…" : "Choose a dataset"} />
                </SelectTrigger>
                <SelectContent>
                  {items(datasets.data).map((d) => (
                    <SelectItem key={d.id} value={d.id}>
                      {d.name}
                    </SelectItem>
                  ))}
                </SelectContent>
              </Select>
            </div>
            <div className="grid gap-2">
              <Label>Version</Label>
              <Select
                value={datasetVersion ? String(datasetVersion.version) : ""}
                onValueChange={setVersion}
                disabled={!versions.length}
              >
                <SelectTrigger aria-label="Dataset version" className="w-24">
                  <SelectValue placeholder="—" />
                </SelectTrigger>
                <SelectContent>
                  {[...versions].reverse().map((v) => (
                    <SelectItem key={v.id} value={String(v.version)}>
                      v{v.version}
                    </SelectItem>
                  ))}
                </SelectContent>
              </Select>
            </div>
          </div>
          <div className="grid gap-2">
            <Label htmlFor="template">Prompt template</Label>
            <Textarea
              id="template"
              rows={6}
              className="font-mono text-sm"
              value={template}
              onChange={(e) => setTemplate(e.target.value)}
            />
            <div className="text-muted-foreground flex flex-wrap items-center gap-1.5 text-xs">
              Placeholders:
              {PLACEHOLDERS.map((p) => (
                <code key={p} className="bg-muted rounded px-1.5 py-0.5">
                  {p}
                </code>
              ))}
            </div>
          </div>
          <ScorerEditor value={scorer} onChange={setScorer} />
          {mutation.isError && (
            <Alert variant="destructive">
              <AlertDescription>{errorMessage(mutation.error)}</AlertDescription>
            </Alert>
          )}
          <div>
            <Button type="submit" disabled={!ready || mutation.isPending} title={scorerError}>
              {mutation.isPending && <Loader2 className="animate-spin" />}
              {evalId ? "Save new version" : "Create eval"}
            </Button>
          </div>
        </div>

        <Card className="h-fit lg:sticky lg:top-20">
          <CardHeader>
            <CardTitle className="flex items-center gap-2">
              Preview
              {preview.isFetching && <Loader2 className="text-muted-foreground size-4 animate-spin" />}
            </CardTitle>
            <CardDescription>Exactly what the models will be sent, for the first samples.</CardDescription>
          </CardHeader>
          <CardContent className="grid grid-cols-1 gap-3" aria-live="polite">
            {!datasetVersion ? (
              <p className="text-muted-foreground text-sm">Choose a dataset to see the rendered prompts.</p>
            ) : preview.isError ? (
              <Alert variant="destructive">
                <AlertDescription>{errorMessage(preview.error)}</AlertDescription>
              </Alert>
            ) : (
              preview.data?.items.map((p) => (
                <div key={p.sample_ordinal} className="rounded-md border" data-testid="preview-item">
                  <div className="text-muted-foreground flex items-center justify-between border-b px-3 py-1.5 text-xs">
                    Sample #{p.sample_ordinal}
                    {p.expected !== null && (
                      <span>
                        expected{" "}
                        <Badge variant="outline" className="font-mono">
                          {p.expected}
                        </Badge>
                      </span>
                    )}
                  </div>
                  <pre className="overflow-x-auto px-3 py-2 font-mono text-xs whitespace-pre-wrap">
                    {p.prompt}
                  </pre>
                </div>
              ))
            )}
          </CardContent>
        </Card>
      </form>
    </>
  );
}
