import type { Counts } from "@/api/types";
import { cn } from "@/lib/utils";

/** Outcome colors are status colors (state, not identity), always shown with a text label. */
export const OUTCOME_FILL = {
  passed: "bg-success",
  failed: "bg-destructive",
  errored: "bg-warning",
} as const;

/**
 * A thin part-to-whole bar: passed, failed, errored, then what's left. The
 * figures are printed beside it, so the bar itself carries no text.
 */
export function SegmentedBar({ counts, className }: { counts: Counts; className?: string }) {
  const total = Math.max(counts.total, counts.done, 1);
  const parts = (["passed", "failed", "errored"] as const).filter((k) => counts[k] > 0);
  return (
    <div
      className={cn("bg-muted flex h-2 w-full gap-[2px] overflow-hidden rounded-full", className)}
      role="img"
      aria-label={`${counts.passed} passed, ${counts.failed} failed, ${counts.errored} errored, ${counts.done} of ${counts.total} done`}
    >
      {parts.map((k) => (
        <div
          key={k}
          className={cn(OUTCOME_FILL[k], "h-full transition-[width] duration-500 first:rounded-l-full")}
          style={{ width: `${(counts[k] / total) * 100}%` }}
        />
      ))}
    </div>
  );
}

export function OutcomeLegend() {
  return (
    <div className="text-muted-foreground flex flex-wrap gap-x-4 gap-y-1 text-xs">
      {(["passed", "failed", "errored"] as const).map((k) => (
        <span key={k} className="flex items-center gap-1.5">
          <span className={cn("size-2 rounded-full", OUTCOME_FILL[k])} />
          {k === "errored" ? "error (no answer to score)" : k}
        </span>
      ))}
      <span className="flex items-center gap-1.5">
        <span className="bg-muted size-2 rounded-full border" />
        remaining
      </span>
    </div>
  );
}
