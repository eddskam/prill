import { Link } from "react-router";

import { items, useDatasets } from "@/api/queries";
import { EmptyState, ErrorState, LoadMore, PageHeader, PageLoading } from "@/components/app/States";
import { UploadDatasetDialog } from "@/components/datasets/UploadDatasetDialog";
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from "@/components/ui/table";
import { formatRelative } from "@/lib/format";

export function DatasetsPage() {
  const q = useDatasets();
  const datasets = items(q.data);
  return (
    <>
      <PageHeader
        title="Datasets"
        description="The samples an eval runs over. Each upload is a new, immutable version."
        actions={<UploadDatasetDialog />}
      />
      {q.isPending ? (
        <PageLoading />
      ) : q.isError ? (
        <ErrorState error={q.error} retry={() => q.refetch()} />
      ) : datasets.length === 0 ? (
        <EmptyState title="No datasets yet">
          Upload a JSONL file to get started. <code>examples/datasets/arithmetic.jsonl</code> in the repo is a
          good first one.
        </EmptyState>
      ) : (
        <>
          <Table>
            <TableHeader>
              <TableRow>
                <TableHead>Name</TableHead>
                <TableHead>Description</TableHead>
                <TableHead className="text-right">Version</TableHead>
                <TableHead className="text-right">Updated</TableHead>
              </TableRow>
            </TableHeader>
            <TableBody>
              {datasets.map((d) => (
                <TableRow key={d.id}>
                  <TableCell className="font-medium">
                    <Link to={`/datasets/${d.id}`} className="hover:underline">
                      {d.name}
                    </Link>
                  </TableCell>
                  <TableCell className="text-muted-foreground max-w-md truncate">
                    {d.description || "—"}
                  </TableCell>
                  <TableCell className="text-right tabular-nums">v{d.latest_version}</TableCell>
                  <TableCell className="text-muted-foreground text-right">
                    {formatRelative(d.updated_at)}
                  </TableCell>
                </TableRow>
              ))}
            </TableBody>
          </Table>
          <LoadMore {...q} />
        </>
      )}
    </>
  );
}
