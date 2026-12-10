/**
 * A retry after making room must hold its step until the work it was made for is done: the key
 * encoder and multi-column appends free each buffer they replace, and a free that settles the
 * pool repaid the progress loan mid-operation, so the retry failed at the same point (a bare
 * RangeError, a borrow loop without end, or a spurious 53200). Each case here, from the
 * adversarial review of #154, must now give PostgreSQL's exact result. Real `HashJoin`,
 * `PartitionStream`, `Pool` and `Governor`; a bystander grant holds the rest of the cap.
 */
import { describe, expect, it } from "vitest";
import { Governor } from "../memory/governor.js";
import { MemorySpillService } from "../spill/memory-spill.js";
import type { SpillPageRef } from "../spill/contract.js";
import type { PhysicalType } from "../types.js";
import type { Batch, FlatVector, Vector } from "../vector/vector.js";
import { ArraySource } from "./join-fixtures.js";
import { HashJoin, hashJoinMinimumBytes, type HashJoinSpec, type VectorPredicate } from "./join.js";
import { Slice, runSliced, type SlicedJob } from "./slices.js";
import { SpilledRun } from "./spill-pages.js";
import { Charge, Pool, type SpillIo } from "./spill-pool.js";
import { PartitionStream, type StreamHost } from "./window-stream.js";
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

const trueResidual: VectorPredicate = {
  filter(b, out) {
    out.count = b.length;
    for (let i = 0; i < b.length; i++) out.rows[i] = i;
    return out;
  },
  unknown(_b, out) {
    out.count = 0;
    return out;
  },
};

function markSink(colIdx: number, out: Array<boolean | null>): Operator {
  return {
    push(b: Batch): PushResult {
      const col = b.columns[colIdx] as FlatVector;
      const n = b.selection ? b.selection.count : b.length;
      for (let k = 0; k < n; k++) {
        const row = b.selection ? (b.selection.rows[k] ?? 0) : k;
        const valid =
          col.validity === null || ((col.validity[row >>> 5] ?? 0) & (1 << (row & 31))) !== 0;
        out.push(valid ? (col.data as { values: Uint8Array }).values[row] !== 0 : null);
      }
      return "ready";
    },
    ready: () => Promise.resolve(),
    finish: () => undefined,
    abort: () => undefined,
  };
}

describe("a retry holds the step it made room for", () => {
  it("a correlated mark join's 3.5 MiB group key at 8 MiB: false", async () => {
    const spec: HashJoinSpec = {
      kind: "mark",
      buildTypes: [TEXT, TEXT, TEXT],
      probeTypes: [TEXT, TEXT, TEXT],
      buildKeys: [0, 1, 2],
      probeKeys: [0, 1, 2],
      nullSafe: [false, false, false],
      correlated: 2,
      residual: null,
      publishes: [],
    };
    const governor = new Governor(8 * MiB);
    const grant = await governor.admit({
      label: "join",
      minimumBytes: hashJoinMinimumBytes(spec),
      spillable: true,
    });
    const join = new HashJoin(spec, { grant, spill: new MemorySpillService(), queryId: 1 });
    const marks: Array<boolean | null> = [];
    let caught: unknown = null;
    try {
      await drive(
        new ArraySource([
          {
            length: 1,
            columns: [texts(1, 1, 65), texts(1, 1, 66), texts(1, 0, 0, true)],
            selection: null,
          },
        ]),
        join.build,
      );
      try {
        await drive(
          new ArraySource([
            {
              length: 1,
              columns: [texts(1, 1, 65), texts(1, 3500 * 1024, 68), texts(1, 0, 0, true)],
              selection: null,
            },
          ]),
          join.probe(markSink(3, marks)),
        );
      } catch (e) {
        caught = e;
      }
    } finally {
      await join.closed;
      grant.close();
    }
    expect(caught).toBeNull();
    expect(marks).toEqual([false]);
    expect(governor.usedBytes).toBe(0);
  });

  for (const [name, second] of [
    [
      "probe lookup",
      { length: 1, columns: [decimals([9n]), texts(1, 1, 110), texts(1, 1, 66)], selection: null },
    ],
    [
      "mark test",
      {
        length: 1,
        columns: [decimals([10n ** 100_000n + 1n]), texts(1, 0, 0, true), texts(1, 0, 0)],
        selection: null,
      },
    ],
  ] as const)
    it(`a 50 KB NUMERIC key in the ${name} at 24 MiB: one loan, exact marks`, async () => {
      const spec: HashJoinSpec = {
        kind: "mark",
        buildTypes: [DECIMAL, TEXT, TEXT],
        probeTypes: [DECIMAL, TEXT],
        buildKeys: [0, 1],
        probeKeys: [0, 1],
        nullSafe: [false, false],
        correlated: 0,
        residual: trueResidual,
        publishes: [],
      };
      const d50a = 10n ** 100_000n + 1n;
      const governor = new Governor(24 * MiB);
      const grant = await governor.admit({
        label: "join",
        minimumBytes: hashJoinMinimumBytes(spec),
        spillable: true,
      });
      const borrowed: number[] = [];
      const origBorrow = grant.borrow.bind(grant);
      grant.borrow = async (bytes, sig) => {
        borrowed.push(bytes);
        if (borrowed.length > 10) throw new Error("the join borrowed 10 times without progress");
        return origBorrow(bytes, sig);
      };
      const join = new HashJoin(spec, { grant, spill: new MemorySpillService(), queryId: 1 });
      let bystander: Awaited<ReturnType<Governor["admit"]>> | null = null;
      const marks: Array<boolean | null> = [];
      let caught: unknown = null;
      try {
        await drive(
          new ArraySource([
            {
              length: 1,
              columns: [decimals([1n]), texts(1, 1, 109), texts(1, 2535 * 1024, 66)],
              selection: null,
            },
            second,
          ]),
          join.build,
        );
        const probeOp = join.probe(markSink(2, marks));
        const w = probeOp.push({
          length: 1,
          columns: [decimals([1n]), texts(1, 1, 109)],
          selection: null,
        });
        if (w === "blocked") await probeOp.ready();
        const hold = governor.capBytes - governor.reserveBytes - governor.usedBytes;
        bystander = await governor.admit({
          label: "bystander",
          minimumBytes: hold,
          spillable: false,
        });
        expect(bystander.allocate(hold)).toBe(true);
        try {
          const probe =
            name === "probe lookup"
              ? { length: 1, columns: [decimals([d50a]), texts(1, 1, 109)], selection: null }
              : { length: 1, columns: [decimals([2n]), texts(1, 0, 0, true)], selection: null };
          const r = probeOp.push(probe);
          if (r === "blocked") await probeOp.ready();
          await probeOp.finish();
        } catch (e) {
          caught = e;
        }
      } finally {
        await join.closed;
        grant.close();
        bystander?.close();
      }
      expect(caught).toBeNull();
      expect(marks).toEqual([true, false]);
      expect(borrowed).toHaveLength(1);
      expect(governor.usedBytes).toBe(0);
    });

  it("a window stream's single-row retry writes both columns under its one loan", async () => {
    const POOL_BYTES = 256 * 1024;
    const governor = new Governor(16 * MiB);
    const grant = await governor.admit({ label: "win", minimumBytes: POOL_BYTES, spillable: true });
    const stateGrant = await governor.admit({
      label: "state",
      minimumBytes: 64 * 1024,
      spillable: true,
    });
    const hold = governor.capBytes - governor.reserveBytes - governor.usedBytes;
    const bystander = await governor.admit({
      label: "bystander",
      minimumBytes: hold,
      spillable: false,
    });
    expect(bystander.allocate(hold)).toBe(true);
    let borrows = 0;
    let repays = 0;
    const origBorrow = grant.borrow.bind(grant);
    grant.borrow = async (bytes, sig) => {
      borrows++;
      const loan = await origBorrow(bytes, sig);
      const origRepay = loan.repay.bind(loan);
      loan.repay = () => {
        repays++;
        origRepay();
      };
      return loan;
    };
    const pool = new Pool(new Charge(grant), POOL_BYTES);
    const stateCharge = new Charge(stateGrant);
    const pages: FlatVector[][] = [
      [texts(1, 1, 65) as FlatVector, texts(1, 1, 66) as FlatVector],
      [texts(1, 40 * 1024, 65) as FlatVector, texts(1, 1100 * 1024, 66) as FlatVector],
    ];
    let pinned = 0;
    const io = {
      readPage: (_run: SpilledRun, p: number) => {
        let charged = 0;
        if (p === 1 && pool.room > 50 * 1024) {
          charged = pool.room - 50 * 1024;
          expect(pool.allocate(charged)).toBe(true);
          pinned = charged;
        }
        return Promise.resolve({ bytes: new Uint8Array([p]), charged });
      },
      decode: (held: { bytes: Uint8Array }) =>
        Promise.resolve({ columns: pages[held.bytes[0] ?? 0] ?? [], rows: 1 }),
      releasePage: (held: { charged: number }) => {
        if (held.charged > 0) {
          pool.free(held.charged);
          pinned -= held.charged;
        }
      },
      need: (bytes: number) => pool.need(bytes, grant, undefined, false),
      needOrRefuse: (bytes: number, label: string) =>
        pool.need(bytes, grant, undefined, false, label),
    } as unknown as SpillIo;
    const host: StreamHost = {
      io,
      charge: stateCharge,
      pool,
      slice: new Slice(Infinity),
      *push(): SlicedJob<void> {
        yield;
      },
      resultVector: () => {
        throw new Error("no numeric resultVector");
      },
    };
    const stream = new PartitionStream({ types: [TEXT, TEXT], orderBy: [], functions: [] }, host);
    const run = new SpilledRun();
    run.pages.push({} as SpillPageRef, {} as SpillPageRef);
    run.rows = 2;
    let caught: unknown = null;
    try {
      await runSliced(stream.run(run), host.slice, () => undefined);
    } catch (e) {
      caught = e;
    } finally {
      stream.close();
      if (pinned > 0) pool.free(pinned);
      pool.close();
      stateGrant.close();
      grant.close();
      bystander.close();
    }
    expect(caught).toBeNull();
    expect(borrows).toBe(1);
    expect(repays).toBe(1);
    expect(governor.usedBytes).toBe(0);
  });
});
