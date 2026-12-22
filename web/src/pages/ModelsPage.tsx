import { Loader2, Pencil, Plus } from "lucide-react";
import { type FormEvent, useState } from "react";
import { toast } from "sonner";

import { useCreateModel, useModels, useUpdateModel } from "@/api/queries";
import type { Provider, ProviderModel } from "@/api/types";
import { EmptyState, ErrorState, errorMessage, PageHeader, PageLoading } from "@/components/app/States";
import { Alert, AlertDescription } from "@/components/ui/alert";
import { Badge } from "@/components/ui/badge";
import { Button } from "@/components/ui/button";
import { Checkbox } from "@/components/ui/checkbox";
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from "@/components/ui/dialog";
import { Input } from "@/components/ui/input";
import { Label } from "@/components/ui/label";
import { Select, SelectContent, SelectItem, SelectTrigger, SelectValue } from "@/components/ui/select";
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from "@/components/ui/table";
import { formatInt, formatPrice } from "@/lib/format";

const PROVIDERS: Provider[] = ["mock", "anthropic", "openai", "ollama"];

/** Dollars per million tokens (as typed) to integer micro-dollars. */
export function toMicros(usd: string) {
  const n = Number(usd);
  return Number.isFinite(n) && n >= 0 ? Math.round(n * 1_000_000) : NaN;
}

const toUsd = (micros: number) => String(micros / 1_000_000);

export function ModelsPage() {
  const q = useModels(true);
  const update = useUpdateModel();
  const [editing, setEditing] = useState<ProviderModel | "new" | null>(null);

  return (
    <>
      <PageHeader
        title="Models"
        description="The provider models evals can run against. Prices are fixed into each run when it's created."
        actions={
          <Button onClick={() => setEditing("new")}>
            <Plus /> Add model
          </Button>
        }
      />
      {q.isPending ? (
        <PageLoading />
      ) : q.isError ? (
        <ErrorState error={q.error} retry={() => q.refetch()} />
      ) : q.data.length === 0 ? (
        <EmptyState title="No models yet">Add a mock model to try a run without any API keys.</EmptyState>
      ) : (
        <Table>
          <TableHeader>
            <TableRow>
              <TableHead>Model</TableHead>
              <TableHead>Provider</TableHead>
              <TableHead className="text-right">Input</TableHead>
              <TableHead className="text-right">Output</TableHead>
              <TableHead className="text-right">Limits (RPM / TPM)</TableHead>
              <TableHead>Enabled</TableHead>
              <TableHead />
            </TableRow>
          </TableHeader>
          <TableBody>
            {q.data.map((m) => (
              <TableRow key={m.id} className={m.enabled ? "" : "opacity-60"}>
                <TableCell>
                  <div className="font-medium">{m.display_name}</div>
                  <div className="text-muted-foreground font-mono text-xs">{m.model_name}</div>
                </TableCell>
                <TableCell>
                  <Badge variant="secondary">{m.provider}</Badge>
                </TableCell>
                <TableCell className="text-right tabular-nums">
                  {formatPrice(m.price_in_micros_per_mtok)}
                </TableCell>
                <TableCell className="text-right tabular-nums">
                  {formatPrice(m.price_out_micros_per_mtok)}
                </TableCell>
                <TableCell className="text-muted-foreground text-right tabular-nums">
                  {formatInt(m.rpm_limit)} / {formatInt(m.tpm_limit)}
                </TableCell>
                <TableCell>
                  <Checkbox
                    checked={m.enabled}
                    aria-label={`${m.display_name} enabled`}
                    onCheckedChange={(v) =>
                      update.mutate(
                        { id: m.id, enabled: v === true },
                        { onError: (e) => toast.error(errorMessage(e)) },
                      )
                    }
                  />
                </TableCell>
                <TableCell className="text-right">
                  <Button
                    variant="ghost"
                    size="icon-sm"
                    aria-label={`Edit ${m.display_name}`}
                    onClick={() => setEditing(m)}
                  >
                    <Pencil />
                  </Button>
                </TableCell>
              </TableRow>
            ))}
          </TableBody>
        </Table>
      )}
      {editing && <ModelDialog model={editing === "new" ? null : editing} onClose={() => setEditing(null)} />}
    </>
  );
}

function ModelDialog({ model, onClose }: { model: ProviderModel | null; onClose: () => void }) {
  const create = useCreateModel();
  const update = useUpdateModel();
  const mutation = model ? update : create;
  const [provider, setProvider] = useState<Provider>(model?.provider ?? "mock");
  const [modelName, setModelName] = useState(model?.model_name ?? "");
  const [displayName, setDisplayName] = useState(model?.display_name ?? "");
  const [rpm, setRpm] = useState(String(model?.rpm_limit ?? 600));
  const [tpm, setTpm] = useState(String(model?.tpm_limit ?? 1_000_000));
  const [priceIn, setPriceIn] = useState(model ? toUsd(model.price_in_micros_per_mtok) : "0");
  const [priceOut, setPriceOut] = useState(model ? toUsd(model.price_out_micros_per_mtok) : "0");

  const fields = {
    display_name: displayName.trim(),
    rpm_limit: Number(rpm),
    tpm_limit: Number(tpm),
    price_in_micros_per_mtok: toMicros(priceIn),
    price_out_micros_per_mtok: toMicros(priceOut),
  };
  const invalid = Object.values(fields).some((v) => typeof v === "number" && !Number.isFinite(v));

  const submit = (e: FormEvent) => {
    e.preventDefault();
    const done = { onSuccess: () => (toast.success(model ? "Model updated" : "Model added"), onClose()) };
    if (model) update.mutate({ id: model.id, ...fields }, done);
    else create.mutate({ provider, model_name: modelName.trim(), ...fields }, done);
  };

  return (
    <Dialog open onOpenChange={(o) => !o && onClose()}>
      <DialogContent>
        <form onSubmit={submit} className="grid grid-cols-1 gap-4">
          <DialogHeader>
            <DialogTitle>{model ? `Edit ${model.display_name}` : "Add a model"}</DialogTitle>
            <DialogDescription>
              Prices are in US dollars per million tokens. Runs already created keep the price they started
              with.
            </DialogDescription>
          </DialogHeader>
          <div className="grid grid-cols-2 gap-3">
            <div className="grid gap-2">
              <Label>Provider</Label>
              <Select value={provider} onValueChange={(v) => setProvider(v as Provider)} disabled={!!model}>
                <SelectTrigger aria-label="Provider" className="w-full">
                  <SelectValue />
                </SelectTrigger>
                <SelectContent>
                  {PROVIDERS.map((p) => (
                    <SelectItem key={p} value={p}>
                      {p}
                    </SelectItem>
                  ))}
                </SelectContent>
              </Select>
            </div>
            <div className="grid gap-2">
              <Label htmlFor="m-name">Model name</Label>
              <Input
                id="m-name"
                required
                disabled={!!model}
                value={modelName}
                onChange={(e) => setModelName(e.target.value)}
                placeholder="mock-echo"
              />
            </div>
            <div className="col-span-2 grid gap-2">
              <Label htmlFor="m-display">Display name</Label>
              <Input
                id="m-display"
                value={displayName}
                onChange={(e) => setDisplayName(e.target.value)}
                placeholder="Defaults to the model name"
              />
            </div>
            <div className="grid gap-2">
              <Label htmlFor="m-in">Input price ($ / MTok)</Label>
              <Input
                id="m-in"
                inputMode="decimal"
                value={priceIn}
                onChange={(e) => setPriceIn(e.target.value)}
              />
            </div>
            <div className="grid gap-2">
              <Label htmlFor="m-out">Output price ($ / MTok)</Label>
              <Input
                id="m-out"
                inputMode="decimal"
                value={priceOut}
                onChange={(e) => setPriceOut(e.target.value)}
              />
            </div>
            <div className="grid gap-2">
              <Label htmlFor="m-rpm">Requests / minute</Label>
              <Input id="m-rpm" inputMode="numeric" value={rpm} onChange={(e) => setRpm(e.target.value)} />
            </div>
            <div className="grid gap-2">
              <Label htmlFor="m-tpm">Tokens / minute</Label>
              <Input id="m-tpm" inputMode="numeric" value={tpm} onChange={(e) => setTpm(e.target.value)} />
            </div>
          </div>
          {mutation.isError && (
            <Alert variant="destructive">
              <AlertDescription>{errorMessage(mutation.error)}</AlertDescription>
            </Alert>
          )}
          <DialogFooter>
            <Button type="submit" disabled={invalid || mutation.isPending}>
              {mutation.isPending && <Loader2 className="animate-spin" />}
              {model ? "Save" : "Add model"}
            </Button>
          </DialogFooter>
        </form>
      </DialogContent>
    </Dialog>
  );
}
