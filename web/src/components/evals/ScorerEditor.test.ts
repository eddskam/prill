import { describe, expect, it } from "vitest";

import { defaultDraft, draftFrom, toScorer } from "./ScorerEditor";
import { errorKindLabel } from "@/lib/format";

describe("LLM judge scorer", () => {
  it("needs a judge model and a rubric, and round-trips", () => {
    const draft = { ...defaultDraft, type: "llm_judge" as const };
    expect(toScorer(draft).error).toBe("Pick a judge model.");
    expect(toScorer({ ...draft, judgeModelId: "pm-1", rubric: "  " }).error).toBe(
      "Write a rubric for the judge.",
    );
    const { scorer } = toScorer({ ...draft, judgeModelId: "pm-1", rubric: "Is it right?" });
    expect(scorer).toEqual({
      type: "llm_judge",
      config: { judge_provider_model_id: "pm-1", rubric: "Is it right?" },
    });
    const back = draftFrom(scorer!);
    expect([back.judgeModelId, back.rubric]).toEqual(["pm-1", "Is it right?"]);
  });

  it("labels the new error kinds", () => {
    expect(errorKindLabel("refused")).toBe("model declined");
    expect(errorKindLabel("no_answer")).toBe("ran out of tokens before answering");
    expect(errorKindLabel("rate_limited")).toBe("rate limited");
  });
});
