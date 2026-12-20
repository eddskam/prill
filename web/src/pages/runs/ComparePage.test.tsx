import { screen, waitFor, within } from "@testing-library/react";
import { http, HttpResponse } from "msw";
import { describe, expect, it } from "vitest";

import type { ComparedSample, PairComparison, Run, RunComparison } from "@/api/types";
import { result, runDetail } from "@/test/fixtures";
import { member, renderApp, signedInAs } from "@/test/render";
import { server } from "@/test/server";

import { formatDelta } from "./ComparePage";

const BASE = "0195b3c2-aaaa-7000-8000-0000000000b1";
const CANDIDATE = "0195b3c2-aaaa-7000-8000-0000000000c2";

const run = (id: string, version: number, status: Run["status"] = "completed"): Run => {
  // eslint-disable-next-line @typescript-eslint/no-unused-vars
  const { models, ...r } = runDetail(status);
  return { ...r, id, eval_version: version, created_at: `2026-12-1${version}T10:00:00Z` };
};

const pair = (base: string, candidate: string, over: Partial<PairComparison> = {}): PairComparison => ({
  base_model_id: base,
  base_display_name: base === "m-a" ? "Mock A" : "Mock B",
  candidate_model_id: candidate,
  candidate_display_name: candidate === "m-a" ? "Mock A" : "Mock B",
  compared: 10,
  regressed: 2,
  improved: 1,
  errored: 1,
  unchanged: 6,
  only_in_base: 0,
  only_in_candidate: 0,
  base_pass_rate: 0.8,
  candidate_pass_rate: 0.7,
  mean_score_delta: -0.1,
  ...over,
});

const models = [
  {
    provider_model_id: "m-a",
    display_name: "Mock A",
    counts: { total: 10, done: 10, passed: 7, failed: 2, errored: 1 },
  },
  {
    provider_model_id: "m-b",
    display_name: "Mock B",
    counts: { total: 10, done: 10, passed: 8, failed: 2, errored: 0 },
  },
];

const sample = (ordinal: number, change: ComparedSample["change"]): ComparedSample => {
  const [b, c] =
    change === "regressed"
      ? (["passed", "failed"] as const)
      : change === "improved"
        ? (["failed", "passed"] as const)
        : change === "errored"
          ? (["errored", "passed"] as const)
          : (["passed", "passed"] as const);
  return {
    sample_id: `s-${ordinal}`,
    sample_ordinal: ordinal,
    change,
    score_delta: change === "regressed" ? -1 : change === "improved" ? 1 : change === "errored" ? null : 0,
    base: result(ordinal, b),
    candidate: { ...result(ordinal, c), prompt: `Answer with digits only. Q: What is ${ordinal} + 2?\nA:` },
  };
};

function backend(status: Run["status"] = "completed") {
  const compareRequests: URLSearchParams[] = [];
  const sampleRequests: URLSearchParams[] = [];
  signedInAs(member);
  server.use(
    http.get(`/api/v1/runs/:base/compare/:candidate`, ({ request, params }) => {
      const q = new URL(request.url).searchParams;
      compareRequests.push(q);
      const asked = (q.get("pairs") ?? "").split(",").filter(Boolean);
      const body: RunComparison = {
        base: run(params.base as string, params.base === BASE ? 1 : 2),
        candidate: run(params.candidate as string, params.candidate === BASE ? 1 : 2, status),
        base_models: models,
        candidate_models: models,
        pairs: asked.length
          ? asked.map((k) => {
              const [b = "", c = ""] = k.split(":");
              return pair(b, c, b === c ? {} : { regressed: 5, improved: 0, unchanged: 4 });
            })
          : [
              pair("m-a", "m-a"),
              pair("m-b", "m-b", { regressed: 0, improved: 2, unchanged: 7, mean_score_delta: 0.2 }),
            ],
      };
      return HttpResponse.json(body);
    }),
    http.get(`/api/v1/runs/:base/compare/:candidate/samples`, ({ request }) => {
      const q = new URL(request.url).searchParams;
      sampleRequests.push(q);
      const all = [
        sample(3, "regressed"),
        sample(7, "regressed"),
        sample(1, "improved"),
        sample(4, "errored"),
        sample(0, "unchanged"),
      ];
      return HttpResponse.json({
        items: all.filter((s) => !q.get("change") || s.change === q.get("change")),
      });
    }),
  );
  return { compareRequests, sampleRequests };
}

describe("comparing two runs", () => {
  it("shows each shared model's changes and opens on the regressions", async () => {
    const api = backend();
    const { user } = renderApp(`/runs/${BASE}/compare/${CANDIDATE}`);
    await screen.findByRole("heading", { name: "Comparing two runs" });
    expect(screen.getByTestId("baseline-run")).toHaveTextContent("arithmetic v1");
    expect(screen.getByTestId("candidate-run")).toHaveTextContent("arithmetic v2");

    const cards = screen.getAllByTestId("pair-card");
    expect(cards).toHaveLength(2);
    const a = within(cards[0]!);
    expect(a.getByText("80%")).toBeInTheDocument();
    expect(a.getByText("70%")).toBeInTheDocument();
    expect(a.getByText("−10.0 pts")).toBeInTheDocument();
    expect(a.getByText("Regressed").previousSibling).toHaveTextContent("2");
    expect(cards[0]).toHaveAttribute("aria-pressed", "true");

    // The first pair's regressions, biggest change first.
    const rows = await screen.findAllByTestId("compared-row");
    expect(rows.map((r) => r.textContent)).toEqual([
      expect.stringMatching(/^3Regressed/),
      expect.stringMatching(/^7Regressed/),
    ]);
    expect(api.sampleRequests.at(-1)?.get("change")).toBe("regressed");
    expect(api.sampleRequests.at(-1)?.get("base_model_id")).toBe("m-a");
    expect(screen.getByRole("tab", { name: /Regressed/ })).toHaveAttribute("aria-selected", "true");

    // Side by side: both prompts differ, so both are shown.
    await user.click(rows[0]!);
    expect(screen.getByText("Baseline prompt")).toBeInTheDocument();
    expect(screen.getByText(/Answer with digits only/)).toBeInTheDocument();
    expect(screen.getByText("Baseline · Mock A")).toBeInTheDocument();
  });

  it("switches tabs and pairs, and without regressions shows everything", async () => {
    const api = backend();
    const { user } = renderApp(`/runs/${BASE}/compare/${CANDIDATE}`);
    await screen.findAllByTestId("compared-row");

    await user.click(screen.getByRole("tab", { name: /Errored/ }));
    await waitFor(() => expect(api.sampleRequests.at(-1)?.get("change")).toBe("errored"));
    expect(await screen.findAllByTestId("compared-row")).toHaveLength(1);

    // Mock B has no regressions: its samples open on All.
    await user.click(screen.getAllByTestId("pair-card")[1]!);
    await waitFor(() => expect(api.sampleRequests.at(-1)?.get("base_model_id")).toBe("m-b"));
    expect(api.sampleRequests.at(-1)?.get("change")).toBeNull();
    expect(screen.getByRole("tab", { name: /All/ })).toHaveAttribute("aria-selected", "true");
    expect(await screen.findAllByTestId("compared-row")).toHaveLength(5);
  });

  it("pairs a model from each run by hand", async () => {
    const api = backend();
    const { user } = renderApp(`/runs/${BASE}/compare/${CANDIDATE}`);
    await screen.findAllByTestId("pair-card");

    await user.click(screen.getByRole("combobox", { name: "Baseline model" }));
    await user.click(await screen.findByRole("option", { name: "Mock A" }));
    await user.click(screen.getByRole("combobox", { name: "Candidate model" }));
    await user.click(await screen.findByRole("option", { name: "Mock B" }));
    await user.click(screen.getByRole("button", { name: /Compare/ }));

    await waitFor(() => expect(api.compareRequests.at(-1)?.get("pairs")).toBe("m-a:m-a,m-b:m-b,m-a:m-b"));
    const cards = await screen.findAllByTestId("pair-card");
    expect(cards).toHaveLength(3);
    expect(cards[2]).toHaveAccessibleName("Mock A against Mock B");
    expect(cards[2]).toHaveAttribute("aria-pressed", "true");
    await waitFor(() => expect(api.sampleRequests.at(-1)?.get("candidate_model_id")).toBe("m-b"));

    // Removing a pair keeps the rest.
    await user.click(within(cards[0]!).getByRole("button", { name: "Remove this pair" }));
    await waitFor(() => expect(api.compareRequests.at(-1)?.get("pairs")).toBe("m-b:m-b,m-a:m-b"));
  });

  it("swaps baseline and candidate", async () => {
    backend();
    const { user } = renderApp(`/runs/${BASE}/compare/${CANDIDATE}`);
    await screen.findAllByTestId("pair-card");
    await user.click(screen.getByRole("button", { name: /Swap/ }));
    await waitFor(() => expect(screen.getByTestId("baseline-run")).toHaveTextContent("arithmetic v2"));
  });

  it("says when a run is still going", async () => {
    backend("running");
    renderApp(`/runs/${BASE}/compare/${CANDIDATE}`);
    expect(await screen.findByText("A run is still going")).toBeInTheDocument();
  });

  it("explains why runs of different dataset versions can't be compared", async () => {
    signedInAs(member);
    server.use(
      http.get(`/api/v1/runs/:base/compare/:candidate`, () =>
        HttpResponse.json(
          { error: { code: "conflict", message: "these runs use different dataset versions" } },
          { status: 409 },
        ),
      ),
    );
    renderApp(`/runs/${BASE}/compare/${CANDIDATE}`);
    expect(await screen.findByText(/different dataset versions/)).toBeInTheDocument();
  });
});

describe("formatDelta", () => {
  it("signs changes and leaves zero bare", () => {
    expect(formatDelta(0.4)).toBe("+0.40");
    expect(formatDelta(-1)).toBe("−1.00");
    expect(formatDelta(-0.001)).toBe("0.00");
    expect(formatDelta(null)).toBe("—");
    expect(formatDelta(12.5, 1)).toBe("+12.5");
  });
});
