import { useModels } from "@/api/queries";
import type { Scorer, ScorerType } from "@/api/types";
import { Checkbox } from "@/components/ui/checkbox";
import { Input } from "@/components/ui/input";
import { Label } from "@/components/ui/label";
import { Select, SelectContent, SelectItem, SelectTrigger, SelectValue } from "@/components/ui/select";
import { Textarea } from "@/components/ui/textarea";

export const SCORERS: { type: ScorerType; label: string; help: string; disabled?: boolean }[] = [
  {
    type: "exact_match",
    label: "Exact match",
    help: "Passes when the output equals the sample's expected answer.",
  },
  { type: "regex", label: "Regex", help: "Passes when the output matches a pattern." },
  {
    type: "json_schema",
    label: "JSON schema",
    help: "Passes when the output is JSON valid against a schema.",
  },
  {
    type: "llm_judge",
    label: "LLM judge",
    help: "Another model grades each answer against your rubric, and the expected answer when a sample has one. The judge's calls cost tokens too.",
  },
];

/** What the editor holds: the scorer, and for JSON schema the raw text being typed. */
export type ScorerDraft = {
  type: ScorerType;
  caseSensitive: boolean;
  trim: boolean;
  pattern: string;
  schema: string;
  judgeModelId: string;
  rubric: string;
};

export const defaultDraft: ScorerDraft = {
  type: "exact_match",
  caseSensitive: true,
  trim: true,
  pattern: "",
  schema: '{\n  "type": "object"\n}',
  judgeModelId: "",
  rubric: "",
};

export function draftFrom(s: Scorer): ScorerDraft {
  const c = s.config as Record<string, unknown>;
  return {
    type: s.type,
    caseSensitive: c.case_sensitive !== false,
    trim: c.trim_whitespace !== false,
    pattern: typeof c.pattern === "string" ? c.pattern : "",
    schema: c.schema ? JSON.stringify(c.schema, null, 2) : defaultDraft.schema,
    judgeModelId: typeof c.judge_provider_model_id === "string" ? c.judge_provider_model_id : "",
    rubric: typeof c.rubric === "string" ? c.rubric : "",
  };
}

/** The scorer to send, or an error to show. The server validates again. */
export function toScorer(d: ScorerDraft): { scorer?: Scorer; error?: string } {
  switch (d.type) {
    case "exact_match":
      return {
        scorer: { type: d.type, config: { case_sensitive: d.caseSensitive, trim_whitespace: d.trim } },
      };
    case "regex":
      // Rust's regex syntax differs a little from JavaScript's, so the
      // server (which compiles it) is the one to judge the pattern.
      if (!d.pattern) return { error: "Enter a pattern." };
      return { scorer: { type: d.type, config: { pattern: d.pattern, case_sensitive: d.caseSensitive } } };
    case "json_schema": {
      let schema: unknown;
      try {
        schema = JSON.parse(d.schema);
      } catch (e) {
        return { error: `The schema isn't valid JSON: ${(e as Error).message}` };
      }
      if (!schema || typeof schema !== "object" || Array.isArray(schema))
        return { error: "The schema must be a JSON object." };
      return { scorer: { type: d.type, config: { schema } } };
    }
    case "llm_judge":
      if (!d.judgeModelId) return { error: "Pick a judge model." };
      if (!d.rubric.trim()) return { error: "Write a rubric for the judge." };
      return {
        scorer: { type: d.type, config: { judge_provider_model_id: d.judgeModelId, rubric: d.rubric } },
      };
  }
}

export function ScorerEditor({
  value,
  onChange,
}: {
  value: ScorerDraft;
  onChange: (d: ScorerDraft) => void;
}) {
  const set = (patch: Partial<ScorerDraft>) => onChange({ ...value, ...patch });
  const info = SCORERS.find((s) => s.type === value.type);
  const { error } = toScorer(value);
  return (
    <div className="grid gap-3">
      <div className="grid gap-2">
        <Label>Scorer</Label>
        <Select value={value.type} onValueChange={(t) => set({ type: t as ScorerType })}>
          <SelectTrigger aria-label="Scorer" className="w-full">
            <SelectValue />
          </SelectTrigger>
          <SelectContent>
            {SCORERS.map((s) => (
              <SelectItem key={s.type} value={s.type} disabled={s.disabled}>
                {s.label}
              </SelectItem>
            ))}
          </SelectContent>
        </Select>
        <p className="text-muted-foreground text-xs">{info?.help}</p>
      </div>
      {value.type === "regex" && (
        <div className="grid gap-2">
          <Label htmlFor="pattern">Pattern</Label>
          <Input
            id="pattern"
            className="font-mono"
            value={value.pattern}
            onChange={(e) => set({ pattern: e.target.value })}
            placeholder="^\d+$"
          />
        </div>
      )}
      {value.type === "json_schema" && (
        <div className="grid gap-2">
          <Label htmlFor="schema">Schema</Label>
          <Textarea
            id="schema"
            rows={8}
            className="font-mono text-xs"
            value={value.schema}
            onChange={(e) => set({ schema: e.target.value })}
          />
        </div>
      )}
      {value.type === "llm_judge" && <JudgeFields value={value} set={set} />}
      {(value.type === "exact_match" || value.type === "regex") && (
        <div className="flex flex-wrap gap-x-6 gap-y-2 text-sm">
          <label className="flex items-center gap-2">
            <Checkbox
              checked={value.caseSensitive}
              onCheckedChange={(v) => set({ caseSensitive: v === true })}
            />
            Case sensitive
          </label>
          {value.type === "exact_match" && (
            <label className="flex items-center gap-2">
              <Checkbox checked={value.trim} onCheckedChange={(v) => set({ trim: v === true })} />
              Ignore surrounding whitespace
            </label>
          )}
        </div>
      )}
      {error && <p className="text-destructive text-xs">{error}</p>}
    </div>
  );
}

function JudgeFields({ value, set }: { value: ScorerDraft; set: (p: Partial<ScorerDraft>) => void }) {
  const models = useModels();
  return (
    <>
      <div className="grid gap-2">
        <Label>Judge model</Label>
        <Select value={value.judgeModelId} onValueChange={(id) => set({ judgeModelId: id })}>
          <SelectTrigger aria-label="Judge model" className="w-full">
            <SelectValue placeholder={models.isPending ? "Loading models…" : "Choose a model"} />
          </SelectTrigger>
          <SelectContent>
            {(models.data ?? []).map((m) => (
              <SelectItem key={m.id} value={m.id}>
                {m.display_name}
              </SelectItem>
            ))}
          </SelectContent>
        </Select>
      </div>
      <div className="grid gap-2">
        <Label htmlFor="rubric">Rubric</Label>
        <Textarea
          id="rubric"
          rows={4}
          value={value.rubric}
          onChange={(e) => set({ rubric: e.target.value })}
          placeholder="Pass if the answer gives the right number, whatever the wording."
        />
        <p className="text-muted-foreground text-xs">
          The judge replies with pass or fail, a score from 0 to 1, and a reason.
        </p>
      </div>
    </>
  );
}
