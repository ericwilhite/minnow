/**
 * A grouped streaming window copies a partition's rows into a block store before staging them.
 * When not even the block's first row fits (here 2,048 NUMERIC coefficients of 2^32768 each at a
 * 14 MiB cap), it used to make room for one row and retry the whole block, which took nothing
 * again: the same request without end. It must now take that one row, or refuse with 53200.
 *
 * Real `WindowOperator` and `Governor` (the reviewer's shape; smaller ones do not reach the retry). The
 * old retry needs no new loan, so it shows as a timeout. About 30 s.
 */
import { expect, it } from "vitest";
import { Governor } from "../memory/governor.js";
import { MemorySpillService } from "../spill/memory-spill.js";
import type { PhysicalType } from "../types.js";
import type { Batch, Vector } from "../vector/vector.js";
import type { Operator, PushResult } from "./pipeline.js";
import { WindowOperator, windowMinimumBytes, type WindowSpec } from "./window.js";

const MiB = 1 << 20;
const NUMERIC: PhysicalType = { kind: "decimal", precision: null, scale: null };
const BIG: PhysicalType = { kind: "int64" };
const ROWS = 2048;

it("takes a block's first row alone or refuses 53200, never retrying the block forever", async () => {
  const spec: WindowSpec = {
    types: [NUMERIC],
    partitionBy: [],
    orderBy: [],
    functions: [{ fn: "row_number", arg: null, frame: null, type: BIG }],
    streamRows: 1,
    sortPath: "grouped",
  };
  const coefficient = 2n ** 32768n;
  const column: Vector = {
    form: "flat",
    type: NUMERIC,
    length: ROWS,
    validity: null,
    data: {
      layout: "decimal",
      scale: 0,
      scales: null,
      coefficients: { repr: "wide", values: Array.from({ length: ROWS }, () => coefficient) },
      specials: null,
    },
  };
  const batch: Batch = { length: ROWS, columns: [column], selection: null };
  const governor = new Governor(14 * MiB);
  const admitted = await governor.admit({
    label: "window",
    minimumBytes: windowMinimumBytes(spec.types, spec.functions.length),
    spillable: true,
  });
  // A window that makes room and then takes nothing asks again with no end: stop it here.
  let loans = 0;
  const grant = new Proxy(admitted, {
    get(target, key, receiver) {
      const value: unknown = Reflect.get(target, key, receiver);
      if (key === "borrow" && typeof value === "function")
        return (...args: unknown[]) => {
          if (++loans > 200) throw new Error("the window borrowed 200 times without progress");
          return (value as (...a: unknown[]) => unknown).apply(target, args);
        };
      return typeof value === "function" ? (value as () => unknown).bind(target) : value;
    },
  });
  let rows = 0;
  const sink: Operator = {
    push(out: Batch): PushResult {
      rows += out.selection === null ? out.length : out.selection.count;
      return "ready";
    },
    ready: () => Promise.resolve(),
    finish: () => undefined,
    abort: () => undefined,
  };
  const op = new WindowOperator(spec, { grant, spill: new MemorySpillService(), queryId: 1 }, sink);
  let refused: unknown = null;
  try {
    if (op.push(batch) === "blocked") await op.ready();
    await op.finish();
  } catch (error) {
    refused = error;
    op.abort(error);
  }
  await op.closed;
  admitted.close();
  if (refused === null) expect(rows).toBe(ROWS);
  else expect(refused).toMatchObject({ sqlState: "53200", code: "MINNOW_MEMORY_ADMISSION" });
}, 120_000);
