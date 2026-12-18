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
    finish() {
      detail = runDetail("completed");
      sum = summary(progress("completed", [7, 2, 1], [10, 0, 0]));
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
    expect(await screen.findByTestId("total-cost")).toHaveTextContent("$0.00405");
    expect(screen.getAllByText("77.8%").length).toBeGreaterThan(0);
    expect(screen.getByText("1 timeout")).toBeInTheDocument();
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
