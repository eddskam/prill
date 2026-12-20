import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { useState } from "react";
import { RouterProvider } from "react-router";

import { ApiError } from "./api/client";
import { desktop, isDesktop } from "./lib/desktop";
import { ConnectPage } from "./pages/ConnectPage";
import { Toaster } from "./components/ui/sonner";
import { TooltipProvider } from "./components/ui/tooltip";
import { router } from "./router";

export function makeQueryClient() {
  return new QueryClient({
    defaultOptions: {
      queries: {
        staleTime: 10_000,
        // Client errors (404, 403, ...) won't fix themselves; retry the rest once.
        retry: (failures, error) =>
          failures < 1 && !(error instanceof ApiError && error.status >= 400 && error.status < 500),
      },
    },
  });
}

export function App() {
  const [queryClient] = useState(makeQueryClient);
  // The desktop app first asks which server to use.
  const [connected, setConnected] = useState(() => !isDesktop || desktop.server() !== null);
  return (
    <QueryClientProvider client={queryClient}>
      <TooltipProvider delayDuration={300}>
        {connected ? (
          <RouterProvider router={router} />
        ) : (
          <ConnectPage
            onConnected={() => {
              queryClient.clear();
              setConnected(true);
            }}
          />
        )}
        <Toaster richColors position="bottom-right" />
      </TooltipProvider>
    </QueryClientProvider>
  );
}
