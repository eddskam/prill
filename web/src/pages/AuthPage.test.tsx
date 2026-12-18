import { screen, waitFor } from "@testing-library/react";
import { http, HttpResponse } from "msw";
import { describe, expect, it } from "vitest";

import { member, renderApp, signedInAs } from "@/test/render";
import { server } from "@/test/server";

import { safeNext } from "./AuthPage";

describe("signing in", () => {
  it("sends you to sign in, then back where you were going", async () => {
    signedInAs(null);
    server.use(
      http.post("/api/v1/auth/login", async ({ request }) => {
        const body = (await request.json()) as { email: string; password: string };
        if (body.password !== "password123") {
          return HttpResponse.json(
            { error: { code: "unauthenticated", message: "wrong email or password" } },
            { status: 401 },
          );
        }
        return HttpResponse.json({ user: member, access_token: "t", token_type: "Bearer", expires_in: 3600 });
      }),
      http.get("/api/v1/datasets", () => HttpResponse.json({ items: [] })),
    );
    const { user, router } = renderApp("/datasets");

    await screen.findByRole("heading", { name: "Sign in" });
    expect(router.state.location.search).toBe("?next=%2Fdatasets");

    await user.type(screen.getByLabelText("Email"), "ada@example.com");
    await user.type(screen.getByLabelText("Password"), "nope");
    await user.click(screen.getByRole("button", { name: "Sign in" }));
    expect(await screen.findByText("wrong email or password")).toBeInTheDocument();

    await user.clear(screen.getByLabelText("Password"));
    await user.type(screen.getByLabelText("Password"), "password123");
    await user.click(screen.getByRole("button", { name: "Sign in" }));
    await screen.findByRole("heading", { name: "Datasets" });
    expect(router.state.location.pathname).toBe("/datasets");
  });

  it("only redirects within the site afterwards", () => {
    expect(safeNext("/runs/42?outcome=failed")).toBe("/runs/42?outcome=failed");
    expect(safeNext("https://evil.example")).toBe("/runs");
    expect(safeNext("//evil.example")).toBe("/runs");
    expect(safeNext("/\\evil.example")).toBe("/runs");
    expect(safeNext(null)).toBe("/runs");
  });

  it("hides admin pages from members", async () => {
    signedInAs(member);
    server.use(http.get("/api/v1/runs", () => HttpResponse.json({ items: [] })));
    const { router } = renderApp("/models");
    await screen.findByRole("heading", { name: "Runs" });
    expect(router.state.location.pathname).toBe("/runs");
    expect(screen.queryByRole("link", { name: "Models" })).not.toBeInTheDocument();
    await waitFor(() => expect(screen.getByText("No runs yet")).toBeInTheDocument());
  });
});
