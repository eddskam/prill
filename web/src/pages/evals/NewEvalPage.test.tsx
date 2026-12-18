import { screen, waitFor } from "@testing-library/react";
import { http, HttpResponse } from "msw";
import { describe, expect, it } from "vitest";

import type { CreateEval, PreviewPrompt } from "@/api/types";
import { member, renderApp, signedInAs } from "@/test/render";
import { server } from "@/test/server";

describe("eval builder", () => {
  it("previews prompts rendered by the server, then creates the eval", async () => {
    signedInAs(member);
    let created: CreateEval | undefined;
    server.use(
      http.get("/api/v1/datasets", () =>
        HttpResponse.json({
          items: [
            {
              id: "d-1",
              owner_id: "u-1",
              name: "arithmetic",
              description: "",
              latest_version: 2,
              created_at: "2026-12-01T00:00:00Z",
              updated_at: "2026-12-01T00:00:00Z",
            },
          ],
        }),
      ),
      http.get("/api/v1/datasets/d-1", () =>
        HttpResponse.json({
          dataset: {
            id: "d-1",
            owner_id: "u-1",
            name: "arithmetic",
            description: "",
            latest_version: 2,
            created_at: "",
            updated_at: "",
          },
          versions: [1, 2].map((v) => ({
            id: `dv-${v}`,
            dataset_id: "d-1",
            version: v,
            sha256: "ab",
            size_bytes: 10,
            sample_count: 5,
            created_at: "2026-12-01T00:00:00Z",
          })),
        }),
      ),
      http.post("/api/v1/evals/preview", async ({ request }) => {
        const body = (await request.json()) as PreviewPrompt;
        if (body.prompt_template.includes("{{oops}}")) {
          return HttpResponse.json(
            { error: { code: "invalid_argument", message: "unknown template placeholder {{oops}}" } },
            { status: 400 },
          );
        }
        return HttpResponse.json({
          items: [0, 1].map((i) => ({
            sample_ordinal: i,
            prompt: `${body.dataset_version_id}: ${body.prompt_template.replace("{{input}}", `q${i}`)}`,
            expected: `a${i}`,
          })),
        });
      }),
      http.post("/api/v1/evals", async ({ request }) => {
        created = (await request.json()) as CreateEval;
        return HttpResponse.json(
          {
            id: "ev-1",
            eval_id: "e-9",
            version: 1,
            dataset_version_id: "dv-2",
            prompt_template: created.prompt_template,
            scorer: created.scorer,
            created_at: "",
          },
          { status: 201 },
        );
      }),
      http.get("/api/v1/evals/e-9", () =>
        HttpResponse.json({ error: { code: "not_found", message: "x" } }, { status: 404 }),
      ),
      http.get("/api/v1/evals/e-9/snapshot", () =>
        HttpResponse.json({ error: { code: "not_found", message: "x" } }, { status: 404 }),
      ),
      http.get("/api/v1/runs", () => HttpResponse.json({ items: [] })),
    );
    // Arriving from a dataset page: the dataset is chosen, newest version.
    const { user, router } = renderApp("/evals/new?dataset=d-1");

    await waitFor(() => expect(screen.getAllByTestId("preview-item")).toHaveLength(2));
    expect(screen.getByText(/dv-2: Q: q0/)).toBeInTheDocument();

    const template = screen.getByLabelText("Prompt template");
    await user.clear(template);
    await user.type(template, "Solve {{{{oops}}");
    expect(await screen.findByText("unknown template placeholder {{oops}}")).toBeInTheDocument();
    await user.clear(template);
    await user.type(template, "Solve: {{{{input}}");
    expect(await screen.findByText(/dv-2: Solve: q1/)).toBeInTheDocument();

    await user.type(screen.getByLabelText("Name"), "arith");
    await user.click(screen.getByRole("button", { name: "Create eval" }));
    await waitFor(() => expect(router.state.location.pathname).toBe("/evals/e-9"));
    expect(created).toEqual({
      name: "arith",
      description: "",
      dataset_version_id: "dv-2",
      prompt_template: "Solve: {{input}}",
      scorer: { type: "exact_match", config: { case_sensitive: true, trim_whitespace: true } },
    });
  });
});
