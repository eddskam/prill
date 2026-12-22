import { QueryClientProvider } from "@tanstack/react-query";
import { render } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { http, HttpResponse } from "msw";
import { createMemoryRouter, RouterProvider } from "react-router";

import type { AuthOptions, User } from "@/api/types";
import { makeQueryClient } from "@/App";
import { TooltipProvider } from "@/components/ui/tooltip";
import { routes } from "@/router";

import { server } from "./server";

export const member: User = {
  id: "u-1",
  email: "ada@example.com",
  role: "member",
  created_at: "2026-12-01T10:00:00Z",
  expires_at: null,
};

/** The BFF answering `GET /auth/me` for `user` (or 401 for `null`). */
export function signedInAs(user: User | null) {
  server.use(
    http.get("/api/v1/auth/me", () =>
      user
        ? HttpResponse.json(user)
        : HttpResponse.json({ error: { code: "unauthenticated", message: "sign in" } }, { status: 401 }),
    ),
  );
}

/** The ways in that `GET /auth/options` reports. */
export function waysIn(options: AuthOptions) {
  server.use(http.get("/api/v1/auth/options", () => HttpResponse.json(options)));
}

/** Renders the whole app at `path`, with fresh caches. */
export function renderApp(path: string) {
  const client = makeQueryClient();
  client.setDefaultOptions({ queries: { ...client.getDefaultOptions().queries, retry: false } });
  const router = createMemoryRouter(routes, { initialEntries: [path] });
  const user = userEvent.setup();
  const view = render(
    <QueryClientProvider client={client}>
      <TooltipProvider>
        <RouterProvider router={router} />
      </TooltipProvider>
    </QueryClientProvider>,
  );
  return { ...view, user, router, client };
}
