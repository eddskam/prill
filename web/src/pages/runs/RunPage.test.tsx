import { act, screen, waitFor, within } from "@testing-library/react";
import { http, HttpResponse } from "msw";
import { describe, expect, it } from "vitest";

import type { RunDetail, RunSummary } from "@/api/types";
import { FakeEventSource } from "@/test/FakeEventSource";
import { progress, result, RUN_ID, runDetail, summary } from "@/test/fixtures";
import { member, renderApp, signedInAs } from "@/test/render";
import { server } from "@/test/server";

function backend() {
  let detail: RunDetail = runDetail("running");
  let sum: RunSummary = summary(progress("running", [0, 0, 0], [0, 0, 0]));
  const resultRequests: URLSearchParams[] = [];
  signedInAs(member);
  server.use(
    http.get(`/api/v1/runs/${RUN_ID}`, () => HttpResponse.json(detail)),
    http.get(`/api/v1/runs/${RUN_ID}/summary`, () => HttpResponse.json(sum)),
    http.get(`/api/v1/runs/${RUN_ID}/results`, ({ request }) => {
      const q = new URL(request.url).searchParams;
      resultRequests.push(q);
      const all = [
        result(0, "passed"),
        result(1, "failed"),
        result(2, "errored"),
        result(0, "passed", "m-b"),
      ];
      const items = all.filter(
        (r) =>
          (!q.get("outcome") || r.outcome === q.get("outcome")) &&
          (!q.get("model_id") || r.provider_model_id === q.get("model_id")),
      );
      return HttpResponse.json({ items });
    }),
  );
  return {
    resultRequests,
    cancel() {
      detail = runDetail("cancelling");
    },
    finish() {
      detail = runDetail("completed");
      sum = summary(progress("completed", [7, 2, 1], [10, 0, 0]), true);
    },
  };
}

describe("run page", () => {
  it("follows the run live, then shows the final numbers", async () => {
    const api = backend();
    renderApp(`/runs/${RUN_ID}`);
    await screen.findByRole("heading", { name: /arithmetic/ });
    const stream = FakeEventSource.latest();
    expect(stream.url).toBe(`/api/v1/runs/${RUN_ID}/events`);

    act(() => stream.emit("progress", progress("running", [3, 1, 0], [4, 0, 0])));
    expect(await screen.findByText("8 / 20")).toBeInTheDocument();
    expect(screen.getByText("~3s")).toBeInTheDocument();
    expect(screen.getByTestId("connection")).toHaveTextContent("Live");

    // An older snapshot arriving late is ignored: counts never go backwards.
    act(() => stream.emit("progress", progress("running", [1, 0, 0], [1, 0, 0])));
    expect(screen.getByText("8 / 20")).toBeInTheDocument();

    // A dropped connection says so; the browser reconnects by itself.
    act(() => stream.fail());
    expect(screen.getByTestId("connection")).toHaveTextContent("Reconnecting");

    api.finish();
    act(() => {
      stream.emit("progress", progress("completed", [7, 2, 1], [10, 0, 0]));
      stream.emit("end", { state: "completed" });
    });
    expect(stream.readyState).toBe(FakeEventSource.CLOSED);
    expect(await screen.findByText("20 / 20")).toBeInTheDocument();
    expect(screen.queryByTestId("connection")).not.toBeInTheDocument();

    // The summary is refetched once the run ends.
    // The models' $0.00405 plus the judge's $0.0057.
    expect(await screen.findByTestId("total-cost")).toHaveTextContent("$0.00975");
    expect(screen.getByTestId("judge-cost")).toHaveTextContent("$0.0057");
    expect(screen.getByText("Judge: Mock judge")).toBeInTheDocument();
    expect(screen.getAllByText("77.8%").length).toBeGreaterThan(0);
    expect(screen.getByText("1 timeout")).toBeInTheDocument();
  });

  it("reloads the results when the run ends during their first request", async () => {
    // The first results request is answered with what was recorded when it
    // started, but the run ends before the page has the answer. The
    // refetch must not join that request and keep its partial list.
    let done = false;
    let release = () => {};
    const gate = new Promise<void>((r) => (release = r));
    let resultRequests = 0;
    signedInAs(member);
    server.use(
      http.get(`/api/v1/runs/${RUN_ID}`, () => HttpResponse.json(runDetail(done ? "completed" : "running"))),
      http.get(`/api/v1/runs/${RUN_ID}/summary`, () =>
        HttpResponse.json(summary(progress(done ? "completed" : "running", [1, 0, 0], [0, 0, 0]))),
      ),
      http.get(`/api/v1/runs/${RUN_ID}/results`, async () => {
        resultRequests += 1;
        const partial = !done;
        if (partial) await gate;
        return HttpResponse.json({
          items: partial
            ? [result(0, "passed")]
            : [result(0, "passed"), result(1, "failed"), result(2, "errored"), result(0, "passed", "m-b")],
        });
      }),
    );
    renderApp(`/runs/${RUN_ID}`);
    await screen.findByRole("heading", { name: /arithmetic/ });
    await waitFor(() => expect(resultRequests).toBe(1));

    done = true;
    act(() => FakeEventSource.latest().emit("end", { state: "completed" }));
    release();
    await waitFor(() => expect(screen.getAllByTestId("result-row")).toHaveLength(4));
  });

  it("filters results through the URL and expands a row", async () => {
    const api = backend();
    api.finish();
    const { user, router } = renderApp(`/runs/${RUN_ID}`);
    await screen.findByRole("heading", { name: /arithmetic/ });
    act(() => FakeEventSource.latest().emit("progress", progress("completed", [7, 2, 1], [10, 0, 0])));
    await waitFor(() => expect(screen.getAllByTestId("result-row")).toHaveLength(4));

    await user.click(screen.getByRole("tab", { name: "Failed" }));
    await waitFor(() => expect(screen.getAllByTestId("result-row")).toHaveLength(1));
    expect(router.state.location.search).toBe("?outcome=failed");
    expect(api.resultRequests.at(-1)?.get("outcome")).toBe("failed");

    const row = screen.getByTestId("result-row");
    await user.click(row);
    expect(row).toHaveAttribute("aria-expanded", "true");
    expect(screen.getByText('expected "3", got "5"')).toBeInTheDocument();
    expect(screen.getByText(/Q: What is 1 \+ 2\?/)).toBeInTheDocument();

    await user.click(screen.getByRole("tab", { name: "Errors" }));
    await waitFor(() =>
      expect(within(screen.getByTestId("result-row")).getByText("timeout")).toBeInTheDocument(),
    );
  });

  it("cancels a running run after asking", async () => {
    const api = backend();
    let cancelled = 0;
    server.use(
      http.post(`/api/v1/runs/${RUN_ID}/cancel`, () => {
        cancelled += 1;
        api.cancel();
        return HttpResponse.json({ ...runDetail("cancelling"), models: undefined });
      }),
    );
    const { user } = renderApp(`/runs/${RUN_ID}`);
    await screen.findByRole("heading", { name: /arithmetic/ });
    const stream = FakeEventSource.latest();
    act(() => stream.emit("progress", progress("running", [3, 1, 0], [4, 0, 0])));

    await user.click(screen.getByRole("button", { name: "Cancel run" }));
    const dialog = await screen.findByRole("dialog");
    await user.click(within(dialog).getByRole("button", { name: "Keep running" }));
    expect(cancelled).toBe(0);

    await user.click(screen.getByRole("button", { name: "Cancel run" }));
    await user.click(within(await screen.findByRole("dialog")).getByRole("button", { name: "Cancel run" }));
    expect(await screen.findByRole("button", { name: "Cancelling…" })).toBeDisabled();
    expect(cancelled).toBe(1);

    act(() => {
      stream.emit("progress", progress("cancelled", [3, 1, 0], [4, 0, 0]));
      stream.emit("end", { state: "cancelled" });
    });
    expect(await screen.findByText("This run was cancelled")).toBeInTheDocument();
    expect(screen.getByText(/12 of 20 tasks were cancelled before they finished/)).toBeInTheDocument();
    expect(screen.getByText("12 cancelled")).toBeInTheDocument();
    expect(screen.queryByRole("button", { name: /Cancel/ })).not.toBeInTheDocument();
  });

  it("re-runs a finished run's errors as a new run", async () => {
    const api = backend();
    api.finish();
    const NEXT = "0195b3c2-bbbb-7000-8000-000000000043";
    server.use(
      http.post(`/api/v1/runs/${RUN_ID}/rerun-errors`, () =>
        HttpResponse.json(
          { ...runDetail("running"), id: NEXT, total_tasks: 1, retry_of: RUN_ID },
          { status: 201 },
        ),
      ),
    );
    const { user, router } = renderApp(`/runs/${RUN_ID}`);
    await screen.findByRole("heading", { name: /arithmetic/ });
    act(() => FakeEventSource.latest().emit("progress", progress("completed", [7, 2, 1], [10, 0, 0])));

    await user.click(await screen.findByRole("button", { name: "Re-run 1 error" }));
    await waitFor(() => expect(router.state.location.pathname).toBe(`/runs/${NEXT}`));
  });

  it("says so when the run isn't yours", async () => {
    signedInAs(member);
    server.use(
      http.get(`/api/v1/runs/${RUN_ID}`, () =>
        HttpResponse.json({ error: { code: "not_found", message: "run not found" } }, { status: 404 }),
      ),
      http.get(`/api/v1/runs/${RUN_ID}/summary`, () =>
        HttpResponse.json({ error: { code: "not_found", message: "run not found" } }, { status: 404 }),
      ),
      http.get(`/api/v1/runs/${RUN_ID}/results`, () => HttpResponse.json({ items: [] })),
    );
    renderApp(`/runs/${RUN_ID}`);
    expect(await screen.findByText("It doesn't exist, or it isn't yours.")).toBeInTheDocument();
  });
});
