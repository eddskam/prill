import { Plus } from "lucide-react";
import { Link } from "react-router";

import { items, useEvals } from "@/api/queries";
import { EmptyState, ErrorState, LoadMore, PageHeader, PageLoading } from "@/components/app/States";
import { Button } from "@/components/ui/button";
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from "@/components/ui/table";
import { formatRelative } from "@/lib/format";

export function EvalsPage() {
  const q = useEvals();
  const evals = items(q.data);
  const newEval = (
    <Button asChild>
      <Link to="/evals/new">
        <Plus /> New eval
      </Link>
    </Button>
  );
  return (
    <>
      <PageHeader
        title="Evals"
        description="A dataset, a prompt template and a scorer. Every edit is a new version; runs pin the version they used."
        actions={newEval}
      />
      {q.isPending ? (
        <PageLoading />
      ) : q.isError ? (
        <ErrorState error={q.error} retry={() => q.refetch()} />
      ) : evals.length === 0 ? (
        <EmptyState title="No evals yet" action={newEval}>
          Build one from a dataset: write the prompt each sample becomes, and pick how answers are scored.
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
              {evals.map((e) => (
                <TableRow key={e.id}>
                  <TableCell className="font-medium">
                    <Link to={`/evals/${e.id}`} className="hover:underline">
                      {e.name}
                    </Link>
                  </TableCell>
                  <TableCell className="text-muted-foreground max-w-md truncate">
                    {e.description || "—"}
                  </TableCell>
                  <TableCell className="text-right tabular-nums">v{e.latest_version}</TableCell>
                  <TableCell className="text-muted-foreground text-right">
                    {formatRelative(e.updated_at)}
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
