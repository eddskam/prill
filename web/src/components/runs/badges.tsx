import {
  ArrowDown,
  ArrowUp,
  Ban,
  CheckCircle2,
  CircleAlert,
  CircleX,
  Clock,
  Equal,
  Loader2,
} from "lucide-react";

import type { Change, Outcome, ProgressState, RunStatus } from "@/api/types";
import { Badge } from "@/components/ui/badge";
import { cn } from "@/lib/utils";

const STATUS: Record<RunStatus | ProgressState, { label: string; className: string; icon: typeof Clock }> = {
  pending: { label: "Pending", className: "text-muted-foreground", icon: Clock },
  expanding: { label: "Starting", className: "text-primary", icon: Loader2 },
  running: { label: "Running", className: "text-primary", icon: Loader2 },
  cancelling: { label: "Cancelling", className: "text-muted-foreground", icon: Loader2 },
  completed: { label: "Completed", className: "text-success", icon: CheckCircle2 },
  failed: { label: "Failed", className: "text-destructive", icon: CircleX },
  cancelled: { label: "Cancelled", className: "text-muted-foreground", icon: Ban },
};

export function StatusBadge({ status }: { status: RunStatus | ProgressState }) {
  const s = STATUS[status];
  const spinning = status === "running" || status === "expanding" || status === "cancelling";
  return (
    <Badge variant="outline" className={cn("gap-1", s.className)}>
      <s.icon className={cn("size-3", spinning && "animate-spin")} aria-hidden />
      {s.label}
    </Badge>
  );
}

const OUTCOME: Record<Outcome, { label: string; className: string; icon: typeof Clock }> = {
  passed: { label: "Passed", className: "bg-success/15 text-success border-success/30", icon: CheckCircle2 },
  failed: {
    label: "Failed",
    className: "bg-destructive/10 text-destructive border-destructive/30",
    icon: CircleX,
  },
  errored: {
    label: "Error",
    className: "bg-warning/15 text-amber-700 dark:text-amber-300 border-warning/40",
    icon: CircleAlert,
  },
};

export function OutcomeBadge({ outcome }: { outcome: Outcome }) {
  const o = OUTCOME[outcome];
  return (
    <Badge variant="outline" className={cn("gap-1", o.className)}>
      <o.icon className="size-3" aria-hidden />
      {o.label}
    </Badge>
  );
}

const CHANGE: Record<Change, { label: string; className: string; icon: typeof Clock }> = {
  regressed: {
    label: "Regressed",
    className: "bg-destructive/10 text-destructive border-destructive/30",
    icon: ArrowDown,
  },
  improved: { label: "Improved", className: "bg-success/15 text-success border-success/30", icon: ArrowUp },
  errored: {
    label: "Errored",
    className: "bg-warning/15 text-amber-700 dark:text-amber-300 border-warning/40",
    icon: CircleAlert,
  },
  unchanged: { label: "Unchanged", className: "text-muted-foreground", icon: Equal },
};

/** How a sample changed from the baseline run to the candidate. */
export function ChangeBadge({ change }: { change: Change }) {
  const c = CHANGE[change];
  return (
    <Badge variant="outline" className={cn("gap-1", c.className)}>
      <c.icon className="size-3" aria-hidden />
      {c.label}
    </Badge>
  );
}
