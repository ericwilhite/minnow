import { expect, test } from "@playwright/test";

test("the SQL compatibility page explains its checks", async ({ page }) => {
  await page.goto("/docs/conformance/");
  await expect(page.locator("h1")).toHaveText("SQL compatibility checks");
  const pgliteClaim = page
    .getByRole("listitem")
    .filter({ hasText: "PostgreSQL differential testing (PGlite):" });
  await expect(pgliteClaim).toContainText(
    "checked row-for-row and type-for-type, including error SQLSTATEs.",
  );
  await expect(page.getByText(/Thousands of database-neutral queries/)).toBeVisible();

  const sidebar = page.locator("#nd-sidebar");
  await expect(
    sidebar.getByText("SQL compatibility checks", { exact: true }).first(),
  ).toBeVisible();
});

test("the home page links to PostgreSQL compatibility and its checks", async ({ page }) => {
  await page.goto("/");
  await expect(
    page.getByRole("heading", { name: "Know which PostgreSQL features work" }),
  ).toBeVisible();
  await expect(page.getByRole("link", { name: "See PostgreSQL compatibility" })).toHaveAttribute(
    "href",
    "/docs/sql/feature-matrix/",
  );
  await expect(page.getByRole("link", { name: "See how it is tested" })).toHaveAttribute(
    "href",
    "/docs/conformance/",
  );
});
