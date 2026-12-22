/** Real worker negative controls. Generate S01/W50K references before running with vite-node. */
import assert from "node:assert/strict";
import { mkdir, mkdtemp, rm } from "node:fs/promises";
import path from "node:path";
import {
  analyticsCells,
  analyticsDataset,
  principalRows,
  sqlFor,
} from "./browser-perf/catalogue.ts";
import { WrongResult } from "./browser-perf/page/canonical.ts";
import { wideSpec } from "./browser-perf/page/wide-data.ts";
import { checkReferenceSample } from "./lib/browser-perf-reference-check.mts";
import { openReferenceStore } from "./lib/browser-perf-reference-store.mts";
import { LaneBrowser } from "./lib/browser-perf-session.mts";

const reference = process.env.MINNOW_BROWSER_PERF_REFERENCE;
assert(reference, "Set MINNOW_BROWSER_PERF_REFERENCE to the generated bundles");
const root = path.resolve(process.env.MINNOW_BROWSER_PERF_DIR ?? ".amp/in/orb-backup");
await mkdir(root, { recursive: true });
const scratch = await mkdtemp(path.join(root, "comparison-chromium-"));
const timeoutMs = 60_000;
const projection = (name: string, expression: string) =>
  wideSpec(200)
    .map((c) => (c.name === name ? `${expression} AS ${name}` : c.name))
    .join(", ");

try {
  for (const minnowVariant of ["next-opfs", "next-idb"] as const) {
    const browser = new LaneBrowser({
      minnowVariant,
      port: Number(process.env.MINNOW_BROWSER_PERF_PORT ?? 8971),
      laneDirectory: path.join(scratch, minnowVariant),
      log: console.log,
    });
    try {
      await browser.start();
      for (const id of ["S01", "W50K"] as const) {
        const dataset = analyticsDataset(id);
        const db = openReferenceStore(reference, id);
        try {
          for (const engine of ["minnow", "duckdb"] as const) {
            const page = await browser.openPage();
            try {
              const open = await page.call("open", { engine, db: id, fresh: true }, 120_000);
              assert(open.ok, JSON.stringify(open));
              const load =
                dataset.kind !== "W"
                  ? await page.call(
                      "loadStar",
                      { kind: dataset.kind, scale: dataset.scale },
                      600_000,
                    )
                  : await page.call(
                      "loadWide",
                      { rows: dataset.rows, columns: dataset.columns },
                      600_000,
                    );
              assert(load.ok, JSON.stringify(load));
              async function measure(query: string, mutate?: (sql: string) => string) {
                const cell = analyticsCells(dataset).find((c) => c.query.id === query);
                assert(cell);
                const original = sqlFor(cell.query, engine, principalRows(dataset));
                const sql = mutate === undefined ? original : mutate(original);
                const stream = cell.query.kind === "export";
                const sample = await page.call(
                  "startMeasuredSample",
                  {
                    sql,
                    timeoutMs,
                    ...(stream ? { stream: true } : {}),
                  },
                  90_000,
                );
                assert(sample.ok, JSON.stringify(sample));
                const metadata = await page.call("describeMeasuredSample", undefined, 90_000);
                assert(metadata.ok, JSON.stringify(metadata));
                const total = sample.rows;
                // Drain even after a host-side rejection; the next negative control uses this owner.
                let read = 0;
                async function* chunks() {
                  while (read < total) {
                    const batch = await page.call("takeMeasuredRows", undefined, 60_000);
                    assert(batch.ok, JSON.stringify(batch));
                    assert(batch.rows.length > 0 && batch.rows.length <= 512);
                    read += batch.rows.length;
                    yield batch.rows;
                  }
                }
                try {
                  return await checkReferenceSample(
                    db,
                    cell,
                    engine,
                    { ...sample, fields: metadata.fields },
                    chunks(),
                  );
                } finally {
                  for await (const batch of chunks()) assert(batch.length > 0);
                }
              }
              async function reject(
                query: string,
                mutant: (sql: string) => string,
                reason: RegExp,
              ) {
                await assert.rejects(
                  measure(query, mutant),
                  (error) => error instanceof WrongResult && reason.test(error.message),
                );
              }

              if (id === "S01") {
                for (const query of ["S_q6", "S_q8", "S_q10", "S_q11", "S_m2m"])
                  await measure(query);
                await reject(
                  "S_q6",
                  (sql) =>
                    `SELECT customer_id, CASE WHEN customer_id IN (14,16) THEN CAST(3 AS BIGINT) ELSE orders END AS orders FROM (${sql}) t`,
                  /absent from PostgreSQL/,
                );
                if (engine === "minnow") {
                  await reject(
                    "S_q10",
                    (sql) =>
                      `SELECT category, CAST(items AS INTEGER) AS items, returns, return_rate FROM (${sql}) t ORDER BY category`,
                    /PG type bigint/,
                  );
                } else {
                  await reject(
                    "S_q8",
                    (sql) =>
                      sql.replace(
                        "SELECT cohort_month,",
                        "SELECT cohort_month + 1 AS cohort_month,",
                      ),
                    /absent from PostgreSQL reference/,
                  );
                  await reject(
                    "S_q4",
                    (sql) =>
                      `SELECT customer_id, segment, t.revenue + CASE WHEN customer_id=1196 THEN 4.547473508864641e-13 ELSE 0 END AS revenue FROM (${sql}) t ORDER BY t.revenue DESC, customer_id`,
                    /PG ORDER BY inversion/,
                  );
                  await reject(
                    "S_m2m",
                    (sql) =>
                      sql.replace("SUM(i.quantity)", "CAST(SUM(i.quantity) AS DECIMAL(38,0))"),
                    /PG type bigint/,
                  );
                }
              } else {
                await measure("scan_first_page");
                await measure(
                  "scan_first_page",
                  () => "SELECT * FROM events_wide WHERE id > 1 LIMIT 100",
                );
                await reject(
                  "scan_first_page",
                  () => "SELECT * FROM events_wide WHERE id < 100 LIMIT 100",
                  /reference shape/,
                );
                await reject(
                  "scan_first_page",
                  () =>
                    `SELECT ${projection("i00", "CAST(i00 + 1 AS INTEGER)")} FROM events_wide LIMIT 100`,
                  /\/i00 differs/,
                );
                await reject(
                  "scan_first_page",
                  () =>
                    "SELECT * FROM (SELECT * FROM events_wide WHERE id < 100 UNION ALL SELECT * FROM events_wide WHERE id = 99) t LIMIT 100",
                  /repeated generated id 99/,
                );
                await measure("agg_highcard_text");
                await reject(
                  "agg_highcard_text",
                  (sql) => `${sql} OFFSET 1`,
                  /mandatory PostgreSQL top-k/,
                );
                if (engine === "minnow") {
                  await reject(
                    "scan_first_page",
                    () =>
                      `SELECT ${projection("id", "CAST(id AS INTEGER)")} FROM events_wide LIMIT 100`,
                    /PG type bigint/,
                  );
                  await reject(
                    "scan_first_page",
                    () =>
                      `SELECT ${projection("n01", "CAST(n01 AS NUMERIC(14,3))")} FROM events_wide LIMIT 100`,
                    /PG type numeric\(12,2\)/,
                  );
                } else {
                  await measure(
                    "scan_first_page",
                    () =>
                      `SELECT ${projection("n00", "CAST(n00 AS DECIMAL(14,3))")} FROM events_wide LIMIT 100`,
                  );
                  await reject(
                    "scan_first_page",
                    () =>
                      `SELECT ${projection("h00", "CAST(h00 AS UUID)")} FROM events_wide LIMIT 100`,
                    /measured h00:uuid/,
                  );
                }
              }
              if (id === "S01" && engine === "minnow") {
                await page.page.evaluate(() => {
                  document.documentElement.dataset.dropped = "0";
                  MessagePort.prototype.postMessage = function () {
                    const { dataset } = document.documentElement;
                    dataset.dropped = String(Number(dataset.dropped) + 1);
                  };
                });
                const lost = await page.call(
                  "startMeasuredSample",
                  { sql: "SELECT 1", timeoutMs: 1500 },
                  5000,
                );
                assert(!lost.ok);
                assert.deepEqual(
                  [lost.failure.name, lost.failure.timeout, lost.failure.infrastructure],
                  ["DeadlineError", true, true],
                );
                assert(
                  await page.page.evaluate(
                    () => Number(document.documentElement.dataset.dropped) > 0,
                  ),
                );
              }
              console.log(
                `${minnowVariant}/${engine}/${id}: correct controls accepted, wrong replies rejected`,
              );
            } finally {
              await page.close();
            }
          }
        } finally {
          db.close();
        }
      }
    } finally {
      await browser.stop();
    }
  }
} finally {
  await rm(scratch, { force: true, recursive: true });
}
