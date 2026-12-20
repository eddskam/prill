import { defineConfig, devices } from "@playwright/test";

// Records the README's demo (`make demo-gif`): the golden path, paced for a
// person to follow, as a video that scripts/demo-gif.sh turns into a GIF.
// Runs against `make dev`, like the browser test.
const size = { width: 1280, height: 800 };

export default defineConfig({
  testDir: "./demo",
  outputDir: "./demo-results",
  timeout: 300_000,
  expect: { timeout: 30_000 },
  reporter: [["list"]],
  use: {
    ...devices["Desktop Chrome"],
    baseURL: process.env.E2E_BASE_URL ?? "http://localhost:5173",
    viewport: size,
    deviceScaleFactor: 1,
    colorScheme: "dark",
    video: { mode: "on", size },
    launchOptions: { slowMo: 60 },
  },
});
