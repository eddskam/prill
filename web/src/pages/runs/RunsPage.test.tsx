import { screen } from "@testing-library/react";
import { http, HttpResponse } from "msw";
import { describe, expect, it } from "vitest";

import type { Run } from "@/api/types";
import { runDetail } from "@/test/fixtures";
import { member, renderApp, signedInAs } from "@/test/render";
import { server } from "@/test/server";

const run = (id: string, datasetVersion: string, createdAt: string): Run => {
  // eslint-disable-next-line @typescript-eslint/no-unused-vars
  const { models, ...r } = runDetail("completed");
  return { ...r, id, dataset_version_id: datasetVersion, created_at: createdAt };
};

describe("runs page", () => {
  it("ticks two runs of one dataset version to compare them, older first", async () => {
    signedInAs(member);
    const runs = [
      run("run-newest-0003", "dv-1", "2026-12-19T12:00:00Z"),
      run("run-otherdv-002", "dv-2", "2026-12-19T11:00:00Z"),
      run("run-oldest-0001", "dv-1", "2026-12-19T10:00:00Z"),
    ];
    server.use(http.get("/api/v1/runs", () => HttpResponse.json({ items: runs })));
    const { user } = renderApp("/runs");

    const compare = await screen.findByRole("button", { name: /Compare 0\/2/ });
    expect(compare).toBeDisabled();
    await user.click(screen.getByRole("checkbox", { name: "Compare run est-0003" }));
    // Another dataset version can't be compared with it.
    expect(screen.getByRole("checkbox", { name: "Compare run erdv-002" })).toBeDisabled();
    await user.click(screen.getByRole("checkbox", { name: "Compare run est-0001" }));

    expect(screen.getByRole("link", { name: /Compare/ })).toHaveAttribute(
      "href",
      "/runs/run-oldest-0001/compare/run-newest-0003",
    );
  });
});
