/** whole-partition frames over one huge window partition under a 64 MiB grant: one of the three frame
 * classes of window-large.test-support.ts (ruling on review B7-p2d), in a file of its own so
 * parallel runners can run them side by side. */
import { describe, expect, it } from "vitest";
import {
  asFlat,
  asc,
  BatchCheck,
  int64NumberAt,
  isValid,
  ROWS,
  runBatches,
} from "./window-large.test-support.js";
import type { PhysicalType } from "../types.js";
import { BIG, DBL, INT, rowsOf } from "./join-fixtures.js";
import { type WindowSpec } from "./window.js";

describe(`one ${String(ROWS)}-row partition under a 64 MiB grant`, () => {
  it("whole-partition frames: ntile, percent_rank, cume_dist, a whole count, a suffix sum", async () => {
    const types: PhysicalType[] = [INT, INT];
    const spec: WindowSpec = {
      types,
      partitionBy: [0],
      orderBy: [asc(1)],
      functions: [
        { fn: "ntile", arg: null, amount: 4, frame: null, type: INT },
        { fn: "percent_rank", arg: null, frame: null, type: DBL },
        { fn: "cume_dist", arg: null, frame: null, type: DBL },
        {
          fn: "count_star",
          arg: null,
          frame: {
            unit: "rows",
            start: { kind: "unbounded-preceding", offset: null },
            end: { kind: "unbounded-following", offset: null },
            exclude: "no-others",
          },
          type: BIG,
        },
        {
          fn: "sum",
          arg: 1,
          frame: {
            unit: "rows",
            start: { kind: "current-row", offset: null },
            end: { kind: "unbounded-following", offset: null },
            exclude: "no-others",
          },
          type: BIG,
        },
      ],
    };
    const n = ROWS;
    const size = Math.floor(n / 4);
    const larger = n % 4;
    const boundary = larger * (size + 1);
    const total = ((n - 1) * n) / 2;
    const profile = await runBatches(
      spec,
      (at, length) => {
        const c0 = new Int32Array(length);
        const c1 = new Int32Array(length);
        for (let k = 0; k < length; k++) c1[k] = at + k;
        return {
          length,
          columns: [
            {
              form: "flat",
              type: INT,
              length,
              validity: null,
              data: { layout: "i32", values: c0 },
            },
            {
              form: "flat",
              type: INT,
              length,
              validity: null,
              data: { layout: "i32", values: c1 },
            },
          ],
          selection: null,
        };
      },
      new BatchCheck((batch, startRow) => {
        const c1 = asFlat(batch.columns[1]);
        const c2 = asFlat(batch.columns[2]);
        const c3 = asFlat(batch.columns[3]);
        const c4 = asFlat(batch.columns[4]);
        const c5 = asFlat(batch.columns[5]);
        const c6 = asFlat(batch.columns[6]);
        if (
          c1?.data.layout === "i32" &&
          c2?.data.layout === "i32" &&
          c3?.data.layout === "f64" &&
          c4?.data.layout === "f64" &&
          c5?.data.layout === "int64" &&
          c6?.data.layout === "int64"
        ) {
          const v1 = c1.data.values;
          const v2 = c2.data.values;
          const v3 = c3.data.values;
          const v4 = c4.data.values;
          const v5 = c5.data.values;
          const v6 = c6.data.values;
          const val1 = c1.validity;
          const val2 = c2.validity;
          const val3 = c3.validity;
          const val4 = c4.validity;
          const val5 = c5.validity;
          const val6 = c6.validity;
          const sel = batch.selection;
          const sizeDen = Math.max(size, 1);
          const pctDen = n - 1;
          if (
            sel === null &&
            val1 === null &&
            val2 === null &&
            val3 === null &&
            val4 === null &&
            val5 === null &&
            val6 === null &&
            v5.repr === "safe" &&
            v6.repr === "safe"
          ) {
            const v5a = v5.values;
            const v6a = v6.values;
            const len = batch.length;
            for (let j = 0; j < len; j++) {
              const i = startRow + j;
              const ntile =
                i < boundary
                  ? Math.floor(i / (size + 1)) + 1
                  : larger + Math.floor((i - boundary) / sizeDen) + 1;
              const suffix = total - ((i - 1) * i) / 2;
              if (
                v1[j] !== i ||
                v2[j] !== ntile ||
                v3[j] !== (n <= 1 ? 0 : i / pctDen) ||
                v4[j] !== (i + 1) / n ||
                v5a[j] !== n ||
                v6a[j] !== suffix
              ) {
                const row = rowsOf(batch)[j] ?? [];
                throw new Error(`row ${String(i)}: ${JSON.stringify(row.map(String))}`);
              }
            }
            return;
          }
          const count = sel === null ? batch.length : sel.count;
          const selRows = sel?.rows;
          for (let j = 0; j < count; j++) {
            const slot = selRows === undefined ? j : (selRows[j] ?? 0);
            const i = startRow + j;
            const ntile =
              i < boundary
                ? Math.floor(i / (size + 1)) + 1
                : larger + Math.floor((i - boundary) / sizeDen) + 1;
            const suffix = total - ((i - 1) * i) / 2;
            const ok =
              isValid(val1, slot) &&
              v1[slot] === i &&
              isValid(val2, slot) &&
              v2[slot] === ntile &&
              isValid(val3, slot) &&
              v3[slot] === (n <= 1 ? 0 : i / pctDen) &&
              isValid(val4, slot) &&
              v4[slot] === (i + 1) / n &&
              isValid(val5, slot) &&
              int64NumberAt(v5, slot) === n &&
              isValid(val6, slot) &&
              int64NumberAt(v6, slot) === suffix;
            if (!ok) {
              const row = rowsOf(batch)[j] ?? [];
              throw new Error(`row ${String(i)}: ${JSON.stringify(row.map(String))}`);
            }
          }
          return;
        }
        let i = startRow;
        for (const row of rowsOf(batch)) {
          const ntile =
            i < boundary
              ? Math.floor(i / (size + 1)) + 1
              : larger + Math.floor((i - boundary) / Math.max(size, 1)) + 1;
          const suffix = total - ((i - 1) * i) / 2;
          if (
            row[1] !== i ||
            row[2] !== ntile ||
            row[3] !== (n <= 1 ? 0 : i / (n - 1)) ||
            row[4] !== (i + 1) / n ||
            row[5] !== BigInt(n) ||
            row[6] !== BigInt(suffix)
          )
            throw new Error(`row ${String(i)}: ${JSON.stringify(row.map(String))}`);
          i++;
        }
      }),
    );
    expect(profile.streamedPartitions).toBe(1);
  }, 1_800_000);
});
