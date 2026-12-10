/**
 * PostgreSQL's mark (IN) law: `x IN (…)` is false when no build row's tested keys equal the
 * probe's, and NULL only when a build row is equal or NULL on every tested key. A mark test
 * whose wide key the encoder could not fit must not compare empty keys as equal.
 */
import { expect, it } from "vitest";
import { Governor } from "../memory/governor.js";
import { MemorySpillService } from "../spill/memory-spill.js";
import type { PhysicalType } from "../types.js";
import type { Batch, FlatVector, Vector } from "../vector/vector.js";
import { ArraySource } from "./join-fixtures.js";
import { HashJoin, hashJoinMinimumBytes, type HashJoinSpec } from "./join.js";
import { drive, type Operator, type PushResult } from "./pipeline.js";

const MiB = 1 << 20;
const DECIMAL: PhysicalType = { kind: "decimal", precision: null, scale: null };
const TEXT: PhysicalType = { kind: "text" };

function decimals(values: bigint[]): Vector {
  return {
    form: "flat",
    type: DECIMAL,
    length: values.length,
    validity: null,
    data: {
      layout: "decimal",
      scale: 0,
      scales: null,
      coefficients: { repr: "wide", values },
      specials: null,
    },
  };
}

function texts(rows: number, width: number, fill: number, nullRow = false): Vector {
  return {
    form: "flat",
    type: TEXT,
    length: rows,
    validity: nullRow ? new Uint32Array(Math.ceil(rows / 32)) : null,
    data: {
      layout: "varlen",
      bytes: new Uint8Array(nullRow ? 0 : rows * width).fill(fill),
      offsets: Int32Array.from({ length: rows + 1 }, (_, i) => (nullRow ? 0 : i * width)),
    },
  };
}

const spec: HashJoinSpec = {
  kind: "mark",
  buildTypes: [DECIMAL, TEXT, TEXT],
  probeTypes: [DECIMAL, TEXT],
  buildKeys: [0, 1],
  probeKeys: [0, 1],
  nullSafe: [false, false],
  correlated: 0,
  residual: null,
  publishes: [],
};

// 40 padding build rows hold most of an 8 MiB cap; the tested pair is a 400,001-digit probe
// key against a different 400,001-digit build key whose text key is NULL.
const padding: Batch = {
  length: 40,
  columns: [
    decimals(Array.from({ length: 40 }, (_, i) => BigInt(i + 1))),
    texts(40, 1, 120),
    texts(40, 100 * 1024, 66),
  ],
  selection: null,
};
const nullKey: Batch = {
  length: 1,
  columns: [decimals([2n * 10n ** 400_000n + 1n]), texts(1, 0, 0, true), texts(1, 0, 0)],
  selection: null,
};
const probe: Batch = {
  length: 1,
  columns: [decimals([10n ** 400_000n + 1n]), texts(1, 2100 * 1024, 65)],
  selection: null,
};

async function mark(capBytes: number): Promise<boolean | null | undefined> {
  const governor = new Governor(capBytes);
  const grant = await governor.admit({
    label: "join",
    minimumBytes: hashJoinMinimumBytes(spec),
    spillable: true,
  });
  const join = new HashJoin(spec, { grant, spill: new MemorySpillService(), queryId: 1 });
  try {
    await drive(new ArraySource([padding, nullKey]), join.build);
    let result: boolean | null | undefined;
    const sink: Operator = {
      push(batch: Batch): PushResult {
        const column = batch.columns[2] as FlatVector;
        const row = batch.selection?.rows[0] ?? 0;
        const valid =
          column.validity === null || ((column.validity[row >>> 5] ?? 0) & (1 << (row & 31))) !== 0;
        result = valid ? (column.data as { values: Uint8Array }).values[row] !== 0 : null;
        return "ready";
      },
      ready: () => Promise.resolve(),
      finish: () => undefined,
      abort: () => undefined,
    };
    await drive(new ArraySource([probe]), join.probe(sink));
    return result;
  } finally {
    await join.closed;
    grant.close();
  }
}

it("a mark test whose wide key needs memory stays false, never NULL", async () => {
  expect(await mark(64 * MiB)).toBe(false);
  // At 8.25 and 8.5 MiB the routing and lookup fit, but the mark test's key encoder is refused
  // memory; at 8.25 MiB the unchecked count made the mark NULL.
  expect(await mark(8.25 * MiB)).toBe(false);
  expect(await mark(8.5 * MiB)).toBe(false);
}, 60_000);
