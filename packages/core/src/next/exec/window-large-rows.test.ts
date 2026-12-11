/** ROWS frames and running aggregates over one huge window partition under a 64 MiB grant: one of the three frame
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
  x,
} from "./window-large.test-support.js";
import type { PhysicalType } from "../types.js";
import { BIG, DBL, INT, rowsOf } from "./join-fixtures.js";
import { type WindowSpec } from "./window.js";

describe(`one ${String(ROWS)}-row partition under a 64 MiB grant`, () => {
  it("ROWS frames and running aggregates: row_number, running sum, moving average, lag, lead", async () => {
    const types: PhysicalType[] = [INT, INT, DBL];
    const spec: WindowSpec = {
      types,
      partitionBy: [0],
      orderBy: [asc(1)],
      functions: [
        { fn: "row_number", arg: null, frame: null, type: BIG },
        {
          fn: "sum",
          arg: 2,
          frame: {
            unit: "rows",
            start: { kind: "unbounded-preceding", offset: null },
            end: { kind: "current-row", offset: null },
            exclude: "no-others",
          },
          type: DBL,
        },
        {
          fn: "avg",
          arg: 2,
          frame: {
            unit: "rows",
            start: { kind: "preceding", offset: 9 },
            end: { kind: "current-row", offset: null },
            exclude: "no-others",
          },
          type: DBL,
        },
        { fn: "lag", arg: 1, frame: null, type: INT },
        { fn: "lead", arg: 1, frame: null, type: INT },
      ],
    };
    let running = 0;
    // Every `x(i) = (i % 1000) / 8` is an exact binary multiple of 1/8 with 10-element sum <= 1250,
    // so sliding-window add/subtract is bit-for-bit identical to summing `[max(0, i - 9)..i]`.
    let moving = 0;
    const profile = await runBatches(
      spec,
      (at, length) => {
        const c0 = new Int32Array(length);
        const c1 = new Int32Array(length);
        const c2 = new Float64Array(length);
        for (let k = 0; k < length; k++) {
          const i = at + k;
          c1[k] = i;
          c2[k] = (i % 1000) * 0.125;
        }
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
            {
              form: "flat",
              type: DBL,
              length,
              validity: null,
              data: { layout: "f64", values: c2 },
            },
          ],
          selection: null,
        };
      },
      new BatchCheck((batch, startRow) => {
        const c1 = asFlat(batch.columns[1]);
        const c3 = asFlat(batch.columns[3]);
        const c4 = asFlat(batch.columns[4]);
        const c5 = asFlat(batch.columns[5]);
        const c6 = asFlat(batch.columns[6]);
        const c7 = asFlat(batch.columns[7]);
        if (
          c1?.data.layout === "i32" &&
          c3?.data.layout === "int64" &&
          c4?.data.layout === "f64" &&
          c5?.data.layout === "f64" &&
          c6?.data.layout === "i32" &&
          c7?.data.layout === "i32"
        ) {
          const v1 = c1.data.values;
          const v3 = c3.data.values;
          const v4 = c4.data.values;
          const v5 = c5.data.values;
          const v6 = c6.data.values;
          const v7 = c7.data.values;
          const val1 = c1.validity;
          const val3 = c3.validity;
          const val4 = c4.validity;
          const val5 = c5.validity;
          const val6 = c6.validity;
          const val7 = c7.validity;
          const sel = batch.selection;
          if (
            sel === null &&
            val1 === null &&
            val3 === null &&
            val4 === null &&
            val5 === null &&
            v3.repr === "safe"
          ) {
            const v3a = v3.values;
            const len = batch.length;
            for (let k = 0; k < len; k++) {
              const i = startRow + k;
              const xi = (i % 1000) * 0.125;
              running += xi;
              moving += xi;
              if (i >= 10) moving -= ((i - 10) % 1000) * 0.125;
              const width = i < 9 ? i + 1 : 10;
              const lagNull = val6 !== null && ((val6[k >>> 5] ?? 0) & (1 << (k & 31))) === 0;
              const leadNull = val7 !== null && ((val7[k >>> 5] ?? 0) & (1 << (k & 31))) === 0;
              if (
                v1[k] !== i ||
                v3a[k] !== i + 1 ||
                v4[k] !== running ||
                v5[k] !== moving / width ||
                (i > 0 ? lagNull || v6[k] !== i - 1 : !lagNull) ||
                (i + 1 < ROWS ? leadNull || v7[k] !== i + 1 : !leadNull)
              ) {
                const row = rowsOf(batch)[k] ?? [];
                throw new Error(`row ${String(i)}: ${JSON.stringify(row.map(String))}`);
              }
            }
            return;
          }
          const count = sel === null ? batch.length : sel.count;
          const selRows = sel?.rows;
          for (let k = 0; k < count; k++) {
            const slot = selRows === undefined ? k : (selRows[k] ?? 0);
            const i = startRow + k;
            const xi = x(i);
            running += xi;
            moving += xi;
            if (i >= 10) moving -= x(i - 10);
            const width = i < 9 ? i + 1 : 10;
            const lagNull = !isValid(val6, slot);
            const leadNull = !isValid(val7, slot);
            const ok =
              isValid(val1, slot) &&
              v1[slot] === i &&
              isValid(val3, slot) &&
              int64NumberAt(v3, slot) === i + 1 &&
              isValid(val4, slot) &&
              v4[slot] === running &&
              isValid(val5, slot) &&
              v5[slot] === moving / width &&
              (i > 0 ? !lagNull && v6[slot] === i - 1 : lagNull) &&
              (i + 1 < ROWS ? !leadNull && v7[slot] === i + 1 : leadNull);
            if (!ok) {
              const row = rowsOf(batch)[k] ?? [];
              throw new Error(`row ${String(i)}: ${JSON.stringify(row.map(String))}`);
            }
          }
          return;
        }
        let i = startRow;
        for (const row of rowsOf(batch)) {
          const xi = x(i);
          running += xi;
          moving += xi;
          if (i >= 10) moving -= x(i - 10);
          const width = Math.min(10, i + 1);
          if (
            row[1] !== i ||
            row[3] !== BigInt(i + 1) ||
            row[4] !== running ||
            row[5] !== moving / width ||
            row[6] !== (i > 0 ? i - 1 : null) ||
            row[7] !== (i + 1 < ROWS ? i + 1 : null)
          )
            throw new Error(`row ${String(i)}: ${JSON.stringify(row.map(String))}`);
          i++;
        }
      }),
    );
    expect(profile.streamedPartitions).toBe(1);
    expect(profile.sort.runs).toBeGreaterThan(0);
  }, 1_800_000);
});
