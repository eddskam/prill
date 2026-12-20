import fs from "node:fs";
import os from "node:os";
import path from "node:path";

import { expect, type Page, test } from "@playwright/test";

// A 200-sample arithmetic dataset, so the live progress has something to show.
function dataset(): string {
  const file = path.join(fs.mkdtempSync(path.join(os.tmpdir(), "prill-demo-")), "arithmetic.jsonl");
  const lines = Array.from({ length: 200 }, (_, i) => {
    const a = (i * 7) % 50;
    const b = (i * 13) % 50;
    return JSON.stringify({ input: `What is ${a} + ${b}?`, expected: String(a + b) });
  });
  fs.writeFileSync(file, lines.join("\n") + "\n");
  return file;
}

const pause = (page: Page, ms = 900) => page.waitForTimeout(ms);
const type = (page: Page, label: string, text: string) =>
  page.getByLabel(label).pressSequentially(text, { delay: 35 });

test("demo", async ({ page }) => {
  const id = Date.now().toString(36).slice(-4);

  await page.goto("/");
  await page.getByRole("link", { name: "Create an account" }).click();
  await type(page, "Email", `demo-${id}@example.com`);
  await type(page, "Password", "password123");
  await page.getByRole("button", { name: "Create account" }).click();
  await expect(page.getByRole("heading", { name: "Runs", exact: true })).toBeVisible();
  await pause(page);

  // Upload a dataset.
  await page.getByRole("link", { name: "Datasets" }).click();
  await page.getByRole("button", { name: "Upload dataset" }).click();
  await type(page, "Name", "arithmetic");
  await page.getByTestId("file-input").setInputFiles(dataset());
  await pause(page, 500);
  await page.getByRole("button", { name: "Upload", exact: true }).click();
  await expect(page.getByText("200 samples", { exact: true })).toBeVisible();
  await pause(page, 1500);

  // Build an eval; the server renders the preview as you type.
  await page.getByRole("link", { name: "Build an eval" }).click();
  await type(page, "Name", "arithmetic-exact");
  await page.getByLabel("Prompt template").fill("");
  await type(page, "Prompt template", "Answer with a number only. {{input}}");
  await expect(page.getByTestId("preview-item").first()).toContainText("What is");
  await pause(page, 1500);
  await page.getByRole("button", { name: "Create eval" }).click();
  await expect(page.getByRole("heading", { name: "arithmetic-exact" })).toBeVisible();
  await pause(page);

  // Run it on two models and watch it live.
  const startRun = async () => {
    await page.getByRole("link", { name: "Run this eval" }).click();
    const models = page.getByRole("checkbox");
    await expect(models.first()).toBeVisible();
    for (let i = 0; i < Math.min(await models.count(), 2); i++) await models.nth(i).click();
    await pause(page, 700);
    await page.getByRole("button", { name: "Start run" }).click();
    await expect(page).toHaveURL(/\/runs\/[0-9a-f-]{36}$/);
    await expect(page.getByText("Completed").first()).toBeVisible({ timeout: 120_000 });
  };
  await startRun();
  await pause(page, 2000);
  await page.mouse.wheel(0, 500);
  await pause(page, 1500);
  await page.getByRole("tab", { name: "Failed" }).click();
  await pause(page, 700);
  await page.getByTestId("result-row").first().click();
  await pause(page, 2000);

  // Run it again and compare the two runs sample by sample.
  await page.getByRole("link", { name: "Evals", exact: true }).click();
  await page.getByRole("link", { name: "arithmetic-exact" }).click();
  await startRun();
  await pause(page, 1000);
  await page.getByRole("button", { name: "Compare with…" }).click();
  await page.getByRole("dialog").getByRole("link").first().click();
  await expect(page.getByRole("heading", { name: "Comparing two runs" })).toBeVisible();
  await pause(page, 1500);

  // The mock answers the same way each time, so pair different models to
  // see regressions and improvements.
  await page.getByRole("combobox", { name: "Baseline model" }).click();
  await page.getByRole("option", { name: "Mock (echo)" }).click();
  await page.getByRole("combobox", { name: "Candidate model" }).click();
  await page.getByRole("option", { name: "Mock Sloppy" }).click();
  await pause(page, 500);
  await page.getByRole("button", { name: "Compare", exact: true }).click();
  await page.getByRole("button", { name: "Mock (echo) against Mock Sloppy" }).click();
  await pause(page, 1500);
  await page.getByRole("tab", { name: /Regressed/ }).click();
  await pause(page, 3000);
});
