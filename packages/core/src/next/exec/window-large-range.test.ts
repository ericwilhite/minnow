/** RANGE and GROUPS frames over one huge window partition under a 64 MiB grant: one of the three frame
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
import { BIG, INT, rowsOf } from "./join-fixtures.js";
import { type WindowSpec } from "./window.js";

describe(`one ${String(ROWS)}-row partition under a 64 MiB grant`, () => {
  it("RANGE and GROUPS frames: rank, a RANGE ±2 count, a GROUPS ±1 sum over peers of 4", async () => {
    const types: PhysicalType[] = [INT, INT, INT];
    const g = (i: number) => i >> 2;
    const spec: WindowSpec = {
      types,
      partitionBy: [0],
      orderBy: [asc(1)],
      functions: [
        { fn: "rank", arg: null, frame: null, type: BIG },
        {
          fn: "count_star",
          arg: null,
          frame: {
            unit: "range",
            start: { kind: "preceding", offset: 2 },
            end: { kind: "following", offset: 2 },
            exclude: "no-others",
          },
          type: BIG,
        },
        {
          fn: "sum",
          arg: 2,
          frame: {
            unit: "groups",
            start: { kind: "preceding", offset: 1 },
            end: { kind: "following", offset: 1 },
            exclude: "no-others",
          },
          type: BIG,
        },
      ],
    };
    const groups = Math.ceil(ROWS / 4);
    const maxGroup = groups - 1;
    const maxRow = ROWS - 1;
    const rowsIn = (a: number, b: number) =>
      Math.max(0, Math.min(maxRow, 4 * b + 3) - Math.max(0, 4 * a) + 1);
    const sumIn = (a: number, b: number) => {
      const lo = Math.max(0, 4 * a);
      const hi = Math.min(maxRow, 4 * b + 3);
      return hi < lo ? 0 : ((lo + hi) * (hi - lo + 1)) / 2;
    };
    const profile = await runBatches(
      spec,
      (at, length) => {
        const c0 = new Int32Array(length);
        const c1 = new Int32Array(length);
        const c2 = new Int32Array(length);
        for (let k = 0; k < length; k++) {
          const i = at + k;
          c1[k] = i >> 2;
          c2[k] = i;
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
              type: INT,
              length,
              validity: null,
              data: { layout: "i32", values: c2 },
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
        if (
          c1?.data.layout === "i32" &&
          c3?.data.layout === "int64" &&
          c4?.data.layout === "int64" &&
          c5?.data.layout === "int64"
        ) {
          const v1 = c1.data.values;
          const v3 = c3.data.values;
          const v4 = c4.data.values;
          const v5 = c5.data.values;
          const val1 = c1.validity;
          const val3 = c3.validity;
          const val4 = c4.validity;
          const val5 = c5.validity;
          const sel = batch.selection;
          if (
            sel === null &&
            val1 === null &&
            val3 === null &&
            val4 === null &&
            val5 === null &&
            v3.repr === "safe" &&
            v4.repr === "safe" &&
            v5.repr === "safe"
          ) {
            const v3a = v3.values;
            const v4a = v4.values;
            const v5a = v5.values;
            const len = batch.length;
            for (let j = 0; j < len; j++) {
              const i = startRow + j;
              const k = i >> 2;
              const ra = k > 2 ? 4 * (k - 2) : 0;
              const rb = k + 2 < maxGroup ? 4 * (k + 2) + 3 : maxRow;
              const range = rb >= ra ? rb - ra + 1 : 0;
              const sa = k > 1 ? 4 * (k - 1) : 0;
              const sb = k + 1 < maxGroup ? 4 * (k + 1) + 3 : maxRow;
              const sum = sb < sa ? 0 : ((sa + sb) * (sb - sa + 1)) / 2;
              if (v1[j] !== k || v3a[j] !== 4 * k + 1 || v4a[j] !== range || v5a[j] !== sum) {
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
            const k = g(i);
            const range = rowsIn(Math.max(0, k - 2), Math.min(maxGroup, k + 2));
            const sum = sumIn(Math.max(0, k - 1), Math.min(maxGroup, k + 1));
            const ok =
              isValid(val1, slot) &&
              v1[slot] === k &&
              isValid(val3, slot) &&
              int64NumberAt(v3, slot) === 4 * k + 1 &&
              isValid(val4, slot) &&
              int64NumberAt(v4, slot) === range &&
              isValid(val5, slot) &&
              int64NumberAt(v5, slot) === sum;
            if (!ok) {
              const row = rowsOf(batch)[j] ?? [];
              throw new Error(`row ${String(i)}: ${JSON.stringify(row.map(String))}`);
            }
          }
          return;
        }
        let i = startRow;
        for (const row of rowsOf(batch)) {
          const k = g(i);
          const range = rowsIn(Math.max(0, k - 2), Math.min(maxGroup, k + 2));
          const sum = sumIn(Math.max(0, k - 1), Math.min(maxGroup, k + 1));
          if (
            row[1] !== k ||
            row[3] !== BigInt(4 * k + 1) ||
            row[4] !== BigInt(range) ||
            row[5] !== BigInt(sum)
          )
            throw new Error(`row ${String(i)}: ${JSON.stringify(row.map(String))}`);
          i++;
        }
      }),
    );
    expect(profile.streamedPartitions).toBe(1);
  }, 1_800_000);
});
