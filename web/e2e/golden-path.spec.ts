import path from "node:path";

import { expect, test } from "@playwright/test";

const DATASET = path.resolve(import.meta.dirname, "../../examples/datasets/arithmetic.jsonl");

// The whole product through the browser: sign up, upload a dataset, build an
// eval, run it against the mock models, watch it finish live, and dig into
// the failures. Everything below the UI is real (BFF, Kafka, Workers, Redis).
test("a new user evaluates two models end to end", async ({ page }) => {
  const id = Date.now().toString(36);

  await page.goto("/");
  await expect(page.getByRole("heading", { name: "Sign in" })).toBeVisible();
  await page.getByRole("link", { name: "Create an account" }).click();
  await page.getByLabel("Email").fill(`e2e-${id}@example.com`);
  await page.getByLabel("Password").fill("password123");
  await page.getByRole("button", { name: "Create account" }).click();
  await expect(page.getByRole("heading", { name: "Runs", exact: true })).toBeVisible();

  // Upload the example dataset.
  await page.getByRole("link", { name: "Datasets" }).click();
  await page.getByRole("button", { name: "Upload dataset" }).click();
  await page.getByLabel("Name").fill(`arithmetic-${id}`);
  await page.getByTestId("file-input").setInputFiles(DATASET);
  await page.getByRole("button", { name: "Upload", exact: true }).click();
  await expect(page.getByRole("heading", { name: `arithmetic-${id}` })).toBeVisible();
  await expect(page.getByText("8 samples", { exact: true })).toBeVisible();

  // Build an eval; the preview is rendered by the server.
  await page.getByRole("link", { name: "Build an eval" }).click();
  await page.getByLabel("Name").fill(`arith-${id}`);
  await page.getByLabel("Prompt template").fill("{{input}}");
  await expect(page.getByTestId("preview-item").first()).toContainText("What is 2 + 2?");
  await page.getByLabel("Prompt template").fill("{{inptu}}");
  await expect(page.getByText(/unknown template placeholder/)).toBeVisible();
  await page.getByLabel("Prompt template").fill("{{input}}");
  await page.getByRole("button", { name: "Create eval" }).click();
  await expect(page.getByRole("heading", { name: `arith-${id}` })).toBeVisible();

  // Run it against up to two of the enabled mock models.
  await page.getByRole("link", { name: "Run this eval" }).click();
  const models = page.getByRole("checkbox");
  await expect(models.first()).toBeVisible();
  const n = Math.min(await models.count(), 2);
  for (let i = 0; i < n; i++) await models.nth(i).click();
  await expect(page.getByText(`${8 * n} tasks`)).toBeVisible();
  await page.getByRole("button", { name: "Start run" }).click();

  // Watch it live until it completes.
  await expect(page).toHaveURL(/\/runs\/[0-9a-f-]{36}$/);
  await expect(page.getByTestId("overall-progress")).toBeVisible();
  await expect(page.getByText("Completed").first()).toBeVisible({ timeout: 90_000 });
  await expect(page.getByText(`${8 * n} / ${8 * n}`)).toBeVisible();
  await expect(page.getByTestId("total-cost")).toBeVisible();

  // Every sample's result, filterable; expand one to see what was sent.
  await expect(page.getByTestId("result-row")).toHaveCount(8 * n);
  await page.getByRole("tab", { name: "Passed" }).click();
  await expect(page).toHaveURL(/outcome=passed/);
  await page.getByTestId("result-row").first().click();
  await expect(page.getByText("Prompt (as sent)")).toBeVisible();

  // The run is in the list, completed.
  await page.getByRole("link", { name: "Runs", exact: true }).click();
  await expect(
    page.getByRole("row", { name: new RegExp(`arith-${id}`) }).getByText("Completed"),
  ).toBeVisible();

  // Run the eval again and compare the two runs, sample by sample.
  await page.getByRole("link", { name: "Evals", exact: true }).click();
  await page.getByRole("link", { name: `arith-${id}` }).click();
  await page.getByRole("link", { name: "Run this eval" }).click();
  await expect(models.first()).toBeVisible();
  for (let i = 0; i < n; i++) await models.nth(i).click();
  await page.getByRole("button", { name: "Start run" }).click();
  await expect(page).toHaveURL(/\/runs\/[0-9a-f-]{36}$/);
  await expect(page.getByText("Completed").first()).toBeVisible({ timeout: 90_000 });
  await page.getByRole("button", { name: "Compare with…" }).click();
  await page
    .getByRole("dialog")
    .getByRole("link", { name: new RegExp(`arith-${id}`) })
    .click();
  await expect(page).toHaveURL(/\/runs\/[0-9a-f-]{36}\/compare\/[0-9a-f-]{36}$/);
  await expect(page.getByRole("heading", { name: "Comparing two runs" })).toBeVisible();
  await expect(page.getByTestId("pair-card")).toHaveCount(n);
  // Regressions if any, else every sample; either way at least one row.
  await expect(page.getByTestId("compared-row").first()).toBeVisible();
  await page.getByRole("tab", { name: /All/ }).click();
  await expect(page.getByTestId("compared-row")).toHaveCount(8);
});
