import { http as mock, HttpResponse } from "msw";
import { describe, expect, it, vi } from "vitest";

import { server } from "@/test/server";

import { ApiError, http, onUnauthenticated, query } from "./client";

describe("API client", () => {
  it("turns the BFF's error body into an ApiError", async () => {
    server.use(
      mock.post("/api/v1/evals", () =>
        HttpResponse.json(
          { error: { code: "invalid_argument", message: "prompt_template must reference {{input}}" } },
          { status: 400 },
        ),
      ),
    );
    const err = await http.post("/evals", {}).catch((e: unknown) => e);
    expect(err).toBeInstanceOf(ApiError);
    expect(err).toMatchObject({
      status: 400,
      code: "invalid_argument",
      message: "prompt_template must reference {{input}}",
    });
  });

  it("reports an expired session, but not a failed sign-in", async () => {
    const expired = vi.fn();
    const stop = onUnauthenticated(expired);
    server.use(
      mock.get("/api/v1/runs", () =>
        HttpResponse.json({ error: { code: "unauthenticated", message: "x" } }, { status: 401 }),
      ),
      mock.post("/api/v1/auth/login", () =>
        HttpResponse.json(
          { error: { code: "unauthenticated", message: "wrong email or password" } },
          { status: 401 },
        ),
      ),
    );
    await expect(http.post("/auth/login", {})).rejects.toThrow("wrong email or password");
    expect(expired).not.toHaveBeenCalled();
    await expect(http.get("/runs")).rejects.toBeInstanceOf(ApiError);
    expect(expired).toHaveBeenCalledOnce();
    stop();
  });

  it("builds query strings without empty values", () => {
    expect(query({ eval_id: "e1", cursor: "", limit: 50, outcome: undefined })).toBe("?eval_id=e1&limit=50");
    expect(query({ cursor: "" })).toBe("");
  });
});
