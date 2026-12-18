import { screen, waitFor } from "@testing-library/react";
import { http, HttpResponse } from "msw";
import { describe, expect, it } from "vitest";

import type { CreateProviderModel, ProviderModel } from "@/api/types";
import { member, renderApp, signedInAs } from "@/test/render";
import { server } from "@/test/server";

import { toMicros } from "./ModelsPage";

describe("models page", () => {
  it("converts typed dollar prices to exact micro-dollars", () => {
    expect(toMicros("3")).toBe(3_000_000);
    expect(toMicros("0.25")).toBe(250_000);
    expect(toMicros("15.000001")).toBe(15_000_001);
    expect(toMicros("-1")).toBeNaN();
    expect(toMicros("abc")).toBeNaN();
  });

  it("lets an admin add a priced model", async () => {
    signedInAs({ ...member, role: "admin" });
    const models: ProviderModel[] = [];
    let sent: CreateProviderModel | undefined;
    server.use(
      http.get("/api/v1/provider-models", () => HttpResponse.json(models)),
      http.post("/api/v1/provider-models", async ({ request }) => {
        sent = (await request.json()) as CreateProviderModel;
        models.push({
          id: "m-1",
          display_name: sent.display_name || sent.model_name,
          enabled: true,
          created_at: "",
          updated_at: "",
          ...sent,
        } as ProviderModel);
        return HttpResponse.json(models[0], { status: 201 });
      }),
    );
    const { user } = renderApp("/models");
    await user.click(await screen.findByRole("button", { name: "Add model" }));
    await user.type(screen.getByLabelText("Model name"), "mock-sloppy");
    await user.clear(screen.getByLabelText("Input price ($ / MTok)"));
    await user.type(screen.getByLabelText("Input price ($ / MTok)"), "3");
    await user.clear(screen.getByLabelText("Output price ($ / MTok)"));
    await user.type(screen.getByLabelText("Output price ($ / MTok)"), "15");
    await user.click(screen.getByRole("button", { name: "Add model" }));

    await waitFor(() => expect(sent).toBeDefined());
    expect(sent).toMatchObject({
      provider: "mock",
      model_name: "mock-sloppy",
      price_in_micros_per_mtok: 3_000_000,
      price_out_micros_per_mtok: 15_000_000,
    });
    expect(await screen.findByText("$3 / MTok")).toBeInTheDocument();
    expect(screen.getByText("$15 / MTok")).toBeInTheDocument();
  });
});
