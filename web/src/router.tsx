import { createBrowserRouter, Navigate, type RouteObject } from "react-router";

import { AppShell } from "./components/app/AppShell";
import { RequireAdmin, RequireAuth } from "./components/app/RequireAuth";
import { AuthPage } from "./pages/AuthPage";
import { DatasetPage } from "./pages/datasets/DatasetPage";
import { DatasetsPage } from "./pages/datasets/DatasetsPage";
import { EvalPage } from "./pages/evals/EvalPage";
import { EvalsPage } from "./pages/evals/EvalsPage";
import { NewEvalPage } from "./pages/evals/NewEvalPage";
import { ModelsPage } from "./pages/ModelsPage";
import { NotFoundPage } from "./pages/NotFoundPage";
import { NewRunPage } from "./pages/runs/NewRunPage";
import { RunsPage } from "./pages/runs/RunsPage";

export const routes: RouteObject[] = [
  { path: "/login", element: <AuthPage mode="login" /> },
  { path: "/register", element: <AuthPage mode="register" /> },
  {
    element: (
      <RequireAuth>
        <AppShell />
      </RequireAuth>
    ),
    children: [
      { index: true, element: <Navigate to="/runs" replace /> },
      { path: "runs", element: <RunsPage /> },
      { path: "runs/new", element: <NewRunPage /> },
      // The run page carries the charting library: load it when first visited.
      {
        path: "runs/:runId",
        lazy: async () => ({ Component: (await import("./pages/runs/RunPage")).RunPage }),
      },
      {
        path: "runs/:baseId/compare/:candidateId",
        lazy: async () => ({ Component: (await import("./pages/runs/ComparePage")).ComparePage }),
      },
      { path: "evals", element: <EvalsPage /> },
      { path: "evals/new", element: <NewEvalPage /> },
      { path: "evals/:evalId", element: <EvalPage /> },
      { path: "datasets", element: <DatasetsPage /> },
      { path: "datasets/:datasetId", element: <DatasetPage /> },
      {
        path: "models",
        element: (
          <RequireAdmin>
            <ModelsPage />
          </RequireAdmin>
        ),
      },
      { path: "*", element: <NotFoundPage /> },
    ],
  },
];

export const router = createBrowserRouter(routes);
