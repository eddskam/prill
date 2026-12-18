import { Loader2, Upload } from "lucide-react";
import { useState } from "react";
import { Link, useParams, useSearchParams } from "react-router";
import { toast } from "sonner";

import { items, useDataset, useSamples, useUploadVersion } from "@/api/queries";
import type { DatasetVersion } from "@/api/types";
import { ErrorState, errorMessage, LoadMore, PageHeader, PageLoading } from "@/components/app/States";
import { FileDrop } from "@/components/datasets/FileDrop";
import { Alert, AlertDescription } from "@/components/ui/alert";
import { Button } from "@/components/ui/button";
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
  DialogTrigger,
} from "@/components/ui/dialog";
import { Select, SelectContent, SelectItem, SelectTrigger, SelectValue } from "@/components/ui/select";
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from "@/components/ui/table";
import { formatBytes, formatInt, formatRelative } from "@/lib/format";

export function DatasetPage() {
  const { datasetId = "" } = useParams();
  const q = useDataset(datasetId);
  const [params, setParams] = useSearchParams();

  if (q.isPending) return <PageLoading />;
  if (q.isError) return <ErrorState error={q.error} retry={() => q.refetch()} />;
  const { dataset, versions } = q.data;
  const latest = versions.reduce<DatasetVersion | undefined>(
    (a, v) => (!a || v.version > a.version ? v : a),
    undefined,
  );
  const selected = versions.find((v) => String(v.version) === params.get("v")) ?? latest;

  return (
    <>
      <PageHeader
        title={dataset.name}
        description={dataset.description || undefined}
        actions={
          <>
            <NewVersionDialog datasetId={dataset.id} />
            {selected && (
              <Button asChild>
                <Link to={`/evals/new?dataset=${dataset.id}&version=${selected.version}`}>Build an eval</Link>
              </Button>
            )}
          </>
        }
      />
      {selected && (
        <div className="mb-4 flex flex-wrap items-center gap-x-6 gap-y-2 text-sm">
          <Select value={String(selected.version)} onValueChange={(v) => setParams({ v }, { replace: true })}>
            <SelectTrigger className="w-28" aria-label="Version">
              <SelectValue />
            </SelectTrigger>
            <SelectContent>
              {[...versions].reverse().map((v) => (
                <SelectItem key={v.id} value={String(v.version)}>
                  v{v.version}
                </SelectItem>
              ))}
            </SelectContent>
          </Select>
          <span>{formatInt(selected.sample_count)} samples</span>
          <span className="text-muted-foreground">{formatBytes(selected.size_bytes)}</span>
          <span className="text-muted-foreground">uploaded {formatRelative(selected.created_at)}</span>
          <span className="text-muted-foreground font-mono text-xs" title="SHA-256 of the file">
            {selected.sha256.slice(0, 12)}
          </span>
        </div>
      )}
      <Samples versionId={selected?.id} />
    </>
  );
}

function Samples({ versionId }: { versionId: string | undefined }) {
  const q = useSamples(versionId);
  if (q.isPending) return <PageLoading />;
  if (q.isError) return <ErrorState error={q.error} retry={() => q.refetch()} />;
  return (
    <>
      <Table>
        <TableHeader>
          <TableRow>
            <TableHead className="w-12">#</TableHead>
            <TableHead>Input</TableHead>
            <TableHead>Expected</TableHead>
            <TableHead>Metadata</TableHead>
          </TableRow>
        </TableHeader>
        <TableBody>
          {items(q.data).map((s) => (
            <TableRow key={s.id} className="align-top">
              <TableCell className="text-muted-foreground tabular-nums">{s.ordinal}</TableCell>
              <TableCell className="max-w-md whitespace-pre-wrap">{s.input}</TableCell>
              <TableCell className="font-mono text-xs">{s.expected ?? "—"}</TableCell>
              <TableCell className="text-muted-foreground max-w-xs truncate font-mono text-xs">
                {s.metadata && Object.keys(s.metadata).length ? JSON.stringify(s.metadata) : "—"}
              </TableCell>
            </TableRow>
          ))}
        </TableBody>
      </Table>
      <LoadMore {...q} />
    </>
  );
}

function NewVersionDialog({ datasetId }: { datasetId: string }) {
  const [open, setOpen] = useState(false);
  const [file, setFile] = useState<File | null>(null);
  const upload = useUploadVersion(datasetId);
  const [, setParams] = useSearchParams();
  return (
    <Dialog
      open={open}
      onOpenChange={(o) => {
        setOpen(o);
        setFile(null);
        upload.reset();
      }}
    >
      <DialogTrigger asChild>
        <Button variant="outline">
          <Upload /> New version
        </Button>
      </DialogTrigger>
      <DialogContent>
        <DialogHeader>
          <DialogTitle>Upload a new version</DialogTitle>
          <DialogDescription>Existing versions, and evals pinned to them, don't change.</DialogDescription>
        </DialogHeader>
        <FileDrop file={file} onFile={setFile} />
        {upload.isError && (
          <Alert variant="destructive">
            <AlertDescription className="whitespace-pre-wrap">{errorMessage(upload.error)}</AlertDescription>
          </Alert>
        )}
        <DialogFooter>
          <Button
            disabled={!file || upload.isPending}
            onClick={() =>
              file &&
              upload.mutate(file, {
                onSuccess: (v) => {
                  toast.success(`Version ${v.version}: ${v.sample_count} samples`);
                  setOpen(false);
                  setParams({ v: String(v.version) });
                },
              })
            }
          >
            {upload.isPending && <Loader2 className="animate-spin" />}
            Upload
          </Button>
        </DialogFooter>
      </DialogContent>
    </Dialog>
  );
}
