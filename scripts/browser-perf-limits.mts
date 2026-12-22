/**
 * Records the 1.0 lanes' time limits from hosted runs (`scripts/lib/browser-perf-limits.mts`).
 *
 *   pnpm exec vite-node scripts/browser-perf-limits.mts next-opfs <cells.jsonl>...
 *
 * Each file is `browser-perf-results/cells.jsonl` from one run's `browser-perf-<variant>-smoke`
 * artifact. Give it at least five runs of the same workloads: nightly ones, or dispatches of the
 * workflow with scale=smoke. Cells the runs did not complete keep the entry they have.
 */
import { readFileSync, writeFileSync } from "node:fs";
import {
  MINNOW_VARIANTS,
  SMOKE_DATASETS,
  analyticsCells,
  analyticsDataset,
} from "./browser-perf/catalogue.ts";
import { parseBrowserPerfBaseline } from "./lib/browser-perf-baseline.mts";
import { limitSamples, recordedLimits } from "./lib/browser-perf-limits.mts";
import { browserWorkload } from "./lib/browser-perf-workload.mts";

const [variantName, ...files] = process.argv.slice(2);
const variant = MINNOW_VARIANTS.find((name) => name !== "legacy" && name === variantName);
if (variant === undefined || files.length === 0)
  throw new Error("Usage: browser-perf-limits.mts next-opfs|next-idb <cells.jsonl>...");

const file =
  process.env.MINNOW_BROWSER_PERF_BASELINE ??
  new URL("../packages/core/browser-perf-baseline.json", import.meta.url);
const text = JSON.parse(readFileSync(file, "utf8")) as Record<string, unknown>;
const { limits: previous } = parseBrowserPerfBaseline(text);
const current = new Map(
  SMOKE_DATASETS.flatMap((id) => analyticsCells(analyticsDataset(id))).map((cell) => [
    cell.id,
    browserWorkload(cell.id, variant),
  ]),
);
const limits = recordedLimits(
  previous[variant],
  files.map((path) => limitSamples(variant, readFileSync(path, "utf8"))),
  current,
  `${new Date().toISOString().slice(0, 10)} from ${String(files.length)} hosted runs`,
);
writeFileSync(
  file,
  `${JSON.stringify({ ...text, limits: { ...previous, [variant]: limits } }, null, 2)}\n`,
);
const unset = [...current.keys()].filter((cell) => {
  const limit = limits.cells[cell];
  return limit === undefined || "pending" in limit;
});
console.log(
  `${variant}: ${String(current.size - unset.length)} cells have limits${unset.length > 0 ? `; still without: ${unset.join(", ")}` : ""}`,
);
