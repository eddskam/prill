import { screen, waitFor } from "@testing-library/react";
import { http, HttpResponse } from "msw";
import { describe, expect, it } from "vitest";

import { progress, RUN_ID, runDetail, summary } from "@/test/fixtures";
import { member, renderApp, signedInAs, waysIn } from "@/test/render";
import { server } from "@/test/server";

import { safeNext } from "./AuthPage";

describe("signing in", () => {
  it("sends you to sign in, then back where you were going", async () => {
    signedInAs(null);
    waysIn({ signup: true, guest: false });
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

  it("opens the demo in one click, on a run already going", async () => {
    signedInAs(null);
    waysIn({ signup: false, guest: true });
    const guest = { ...member, email: "guest-1@guest.invalid", expires_at: "2026-12-02T10:00:00Z" };
    server.use(
      http.post("/api/v1/auth/guest", async ({ request }) => {
        expect(await request.json()).toEqual({});
        return HttpResponse.json(
          { user: guest, access_token: "t", token_type: "Bearer", expires_in: 86400, run_id: RUN_ID },
          { status: 201 },
        );
      }),
      http.get("/api/v1/runs/:id", () => HttpResponse.json(runDetail("completed"))),
      http.get("/api/v1/runs/:id/summary", () =>
        HttpResponse.json(summary(progress("completed", [7, 2, 1], [10, 0, 0]))),
      ),
      http.get("/api/v1/runs/:id/results", () => HttpResponse.json({ items: [] })),
      http.get("/api/v1/runs", () => HttpResponse.json({ items: [] })),
    );
    const { user, router } = renderApp("/");

    await user.click(await screen.findByRole("button", { name: "Try the demo" }));
    expect(await screen.findByText(/trying Prill as a guest/)).toBeInTheDocument();
    await waitFor(() => expect(router.state.location.pathname).toBe(`/runs/${RUN_ID}`));
    // Not the address made up for them.
    expect(screen.queryByText(guest.email)).not.toBeInTheDocument();
    await user.click(screen.getByRole("button", { name: "Guest" }));
    expect(await screen.findByRole("menuitem", { name: "Leave the demo" })).toBeInTheDocument();
  });

  it("says why the demo can't start", async () => {
    signedInAs(null);
    waysIn({ signup: true, guest: true });
    server.use(
      http.post("/api/v1/auth/guest", () =>
        HttpResponse.json(
          { error: { code: "rate_limited", message: "too many attempts; try again in 5 minutes" } },
          { status: 429 },
        ),
      ),
    );
    const { user } = renderApp("/login");
    await user.click(await screen.findByRole("button", { name: "Try the demo" }));
    expect(await screen.findByText(/try again in 5 minutes/)).toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Try the demo" })).toBeEnabled();
  });

  it("offers only the ways in that the server has", async () => {
    signedInAs(null);
    waysIn({ signup: false, guest: false });
    const { router } = renderApp("/register?next=%2Fevals");
    await screen.findByRole("heading", { name: "Sign in" });
    expect(router.state.location.pathname + router.state.location.search).toBe("/login?next=%2Fevals");
    expect(screen.queryByRole("link", { name: "Create an account" })).not.toBeInTheDocument();
    expect(screen.queryByRole("button", { name: "Try the demo" })).not.toBeInTheDocument();
  });

  it("offers sign-up on a server from before these options", async () => {
    signedInAs(null);
    server.use(http.get("/api/v1/auth/options", () => new HttpResponse(null, { status: 404 })));
    renderApp("/login");
    expect(await screen.findByRole("link", { name: "Create an account" })).toBeInTheDocument();
    expect(screen.queryByRole("button", { name: "Try the demo" })).not.toBeInTheDocument();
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
