/** Print legacy-spill-answers.json: npx vite-node scripts/browser-perf/generate-legacy-spill-answers.mts */
import assert from "node:assert/strict";
import { browserWorkload } from "../lib/browser-perf-workload.mts";
import { analyticsCells, analyticsDataset, sqlFor } from "./catalogue.ts";
import { legacyDigestResult } from "./page/legacy-digest.ts";
import { wideSpec, wideValue } from "./page/wide-data.ts";

// Compute the deterministic result directly from the generator, without running either engine.
const dataset = analyticsDataset("W1M");
assert(dataset.kind === "W" && dataset.rows === 1_000_000 && dataset.columns === 200);
const { rows, columns } = dataset;
const names = ["id", "d00", "h01", "h02", "f09"];
const fields = names.map((name) => {
  const column = wideSpec(columns).find((c) => c.name === name);
  assert(column);
  return column;
});
const sortField = fields[3];
assert(sortField);
const offset = 990_000;
interface Key {
  index: number;
  text: string;
}
let suffix: Key[] = [];
for (let start = 0; start < rows; start += 25_000) {
  for (let index = start; index < Math.min(start + 25_000, rows); index++) {
    const text = wideValue(sortField, index, rows);
    assert(typeof text === "string");
    suffix.push({ index, text });
  }
  suffix.sort((a, b) => (a.text < b.text ? -1 : a.text > b.text ? 1 : a.index - b.index));
  suffix = suffix.slice(-(rows - offset));
}
const result = suffix.slice(0, 10).map(({ index }) => fields.map((c) => wideValue(c, index, rows)));
const digest = legacyDigestResult(
  { names, rows: result.length, columns: names.length, get: (r, c) => result[r]?.[c] },
  true,
);
const cells = analyticsCells(dataset).filter(({ query }) => query.id === "spill_sort_wide_text");
assert.equal(cells.length, 2);
const answers = cells.map(({ id, query }) => {
  assert(query.ordered);
  for (const engine of ["minnow", "duckdb"] as const) {
    assert.equal(
      sqlFor(query, engine, rows),
      `SELECT ${names.join(", ")} FROM events_wide ORDER BY h02, id LIMIT 10 OFFSET ${String(offset)}`,
    );
  }
  return [
    browserWorkload(id),
    { rows: digest.rows, columns: digest.columns, hash: digest.hash },
  ] as const;
});
console.log(
  JSON.stringify(Object.fromEntries(answers.sort(([a], [b]) => a.localeCompare(b))), null, 2),
);
