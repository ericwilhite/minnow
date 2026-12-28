/* eslint-disable no-restricted-imports -- Node-only browser harness reads the frozen 1.0 fixtures. */
/**
 * The frozen 1.0 stored-format fixtures (`format-fixtures/next-v1/`, written by
 * `scripts/write-next-format-fixture.mts`) in a real browser: each image is hydrated into the
 * browser's own OPFS files and IndexedDB database, opened through the ordinary API
 * (`chooseBackend` + `MinnowDatabase.open`) in a dedicated worker, and must read every row, pass
 * `checkIntegrity()`, accept new writes, and reopen with them (AGENTS.md "Changes"). The Node
 * suite (`src/next/testing/format-v1-compat.test.ts`) checks the same bytes over the storage
 * shims; this proves them over the platform's real storage.
 *
 * Expected values come from the fixture's manifest and the dataset its generator writes (11
 * tables, 61,493 rows, of which 61,441 are the bulk table's), not from engine output.
 */
import { readFileSync } from "node:fs";
import { gunzipSync } from "node:zlib";
import { expect } from "@playwright/test";
import type { CompatRequest, FixtureImages } from "../browser/format-v1-compat-worker.js";
import { requireWorkerOpfs, test } from "./fixtures.js";

type Run = typeof import("../browser/format-v1-compat-run.js");
const RUN = "/packages/core/browser/format-v1-compat-run.ts";

const directory = new URL("../format-fixtures/next-v1/", import.meta.url);
const raw = (name: string) => readFileSync(new URL(name, directory));
const manifest = JSON.parse(raw("manifest.json").toString("utf8")) as {
  readonly databaseName: string;
  readonly snapshot: { readonly tableCount: number; readonly rowCount: number };
};
const images: FixtureImages = {
  name: manifest.databaseName,
  opfs: JSON.parse(gunzipSync(raw("opfs-v1.json.gz")).toString("utf8")) as FixtureImages["opfs"],
  indexeddb: JSON.parse(
    gunzipSync(raw("indexeddb-v1.json.gz")).toString("utf8"),
  ) as FixtureImages["indexeddb"],
};

/** The bulk table: one row of -1, then 4,096 rows of each value 0..14. */
const BULK = [{ v: -1, c: 1 }, ...Array.from({ length: 15 }, (_, v) => ({ v, c: 4096 }))];
const BULK_ROWS = BULK.reduce((sum, row) => sum + row.c, 0);

for (const kind of ["opfs", "indexeddb"] as const)
  test(`the frozen 1.0 ${kind} image opens in real browser storage, keeps every row, writes and reopens`, async ({
    page,
  }) => {
    test.setTimeout(180_000);
    await page.goto("/packages/core/browser/");
    if (kind === "opfs") await requireWorkerOpfs(page);
    // One JSON string: the images are large, and Playwright's serializable-argument type
    // cannot follow their depth.
    const payload = JSON.stringify({ kind, images });
    const result = await page.evaluate(
      async ({ url, json }) =>
        ((await import(url)) as Run).runFrozenFixture(JSON.parse(json) as CompatRequest),
      { url: RUN, json: payload },
    );
    expect(manifest.snapshot).toMatchObject({ tableCount: 11, rowCount: 61_493 });
    expect(BULK_ROWS).toBe(61_441);
    expect(result.chosen).toBe(kind);
    expect(Object.keys(result.tables)).toHaveLength(manifest.snapshot.tableCount);
    expect(result.tables.bulk).toBe(BULK_ROWS);
    expect(result.totalRows).toBe(manifest.snapshot.rowCount);
    expect(result.bulk).toEqual(BULK);
    expect(result.lookup).toEqual([{ id: 4, tier: 3 }]);
    expect(result.docsMatch).toEqual([{ id: 1 }, { id: 4 }, { id: 7 }]);
    // 5 was merged into 6, and the old key of 7 has expired.
    expect(result.keys).toEqual([42, 42, 30, 6, 7]);
    expect(result.integrity).toEqual({ ok: true, checkedTables: 11, checkedIndexes: 12 });
    // New writes survive a close and reopen over the same real storage.
    expect(result.afterWrite).toEqual({
      totalRows: manifest.snapshot.rowCount + 1,
      written: [
        { id: 500, body: "written in the browser" },
        { id: 4, tier: 2 },
      ],
      integrity: { ok: true, checkedTables: 11, checkedIndexes: 12 },
    });
    expect(result.secondReopen).toEqual({ totalRows: manifest.snapshot.rowCount + 2, ok: true });
  });
