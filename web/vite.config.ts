import path from "node:path";

import tailwindcss from "@tailwindcss/vite";
import react from "@vitejs/plugin-react";
import { defineConfig } from "vite";

// In development the app and the API share an origin: the dev server
// forwards /api (including the SSE streams) to the BFF, so the session
// cookie just works and no CORS is needed. In production the BFF serves
// the built app itself (BFF_WEB_DIR).
export default defineConfig({
  plugins: [react(), tailwindcss()],
  resolve: { alias: { "@": path.resolve(import.meta.dirname, "src") } },
  server: {
    port: 5173,
    strictPort: true,
    proxy: { "/api": process.env.BFF_URL ?? "http://127.0.0.1:8000" },
  },
  // React, the router, Radix and TanStack Query are ~190 KB gzipped; charts load with the run page.
  build: { sourcemap: true, chunkSizeWarningLimit: 700 },
});
