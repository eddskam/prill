import { Link } from "react-router";

import { EmptyState } from "@/components/app/States";
import { Button } from "@/components/ui/button";

export function NotFoundPage() {
  return (
    <EmptyState
      title="Page not found"
      action={
        <Button asChild variant="outline">
          <Link to="/runs">Go to runs</Link>
        </Button>
      }
    >
      There's nothing at this address.
    </EmptyState>
  );
}
