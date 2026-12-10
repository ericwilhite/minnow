/**
 * A retry after making room must hold its step until the work it was made for is done: the key
 * encoder and multi-column appends free each buffer they replace, and a free that settles the
 * pool repaid the progress loan mid-operation, so the retry failed at the same point (a bare
 * RangeError, a borrow loop without end, or a spurious 53200). Each case here, from the
 * adversarial review of #154, must now give PostgreSQL's exact result. Real `HashJoin`,
 * `PartitionStream`, `Pool` and `Governor`; a bystander grant holds the rest of the cap.
 */
import { describe, expect, it, vi } from "vitest";
import { Governor, MemoryAdmissionError } from "../memory/governor.js";
import { MemorySpillService } from "../spill/memory-spill.js";
import type { SpillPageRef } from "../spill/contract.js";
import type { PhysicalType } from "../types.js";
import type { Batch, FlatVector, Vector } from "../vector/vector.js";
import { ANYNUM, ArraySource, CollectSink, INT, batchesOf, type Row } from "./join-fixtures.js";
import { HashJoin, hashJoinMinimumBytes, type HashJoinSpec, type VectorPredicate } from "./join.js";
import { Slice, runSliced, type SlicedJob } from "./slices.js";
import { PageWriter, SpillFiles, SpilledRun } from "./spill-pages.js";
import { Charge, Pool, SpillIo } from "./spill-pool.js";
import { PartitionStream, type StreamHost } from "./window-stream.js";
import { WindowOperator, windowMinimumBytes, type WindowSpec } from "./window.js";
import { KeyBatch } from "../keys/key-encoding.js";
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

/** Counts output rows and the first byte of text column `col` in each. */
function textSink(col: number, out: number[]): Operator {
  return {
    push(b: Batch): PushResult {
      const v = b.columns[col] as FlatVector;
      const data = v.data as { bytes: Uint8Array; offsets: Int32Array };
      const n = b.selection ? b.selection.count : b.length;
      for (let k = 0; k < n; k++) {
        const row = b.selection ? (b.selection.rows[k] ?? 0) : k;
        out.push(data.bytes[data.offsets[row] ?? 0] ?? -1);
      }
      return "ready";
    },
    ready: () => Promise.resolve(),
    finish: () => undefined,
    abort: () => undefined,
  };
}

/** Holds every byte of the cap above the reserve, so each further step is a progress loan. */
async function holdHeadroom(governor: Governor) {
  const hold = governor.capBytes - governor.reserveBytes - governor.usedBytes;
  const bystander = await governor.admit({
    label: "bystander",
    minimumBytes: hold,
    spillable: false,
  });
  expect(bystander.allocate(hold)).toBe(true);
  return bystander;
}

describe("a held step does not ask for a second loan (review round 3 of #154)", () => {
  it("a chunk replay pairs its one 1.4 MiB build row borrowed: all 6 pairs", async () => {
    const spec: HashJoinSpec = {
      kind: "inner",
      buildTypes: [DECIMAL, TEXT, TEXT],
      probeTypes: [DECIMAL, TEXT, TEXT],
      buildKeys: [0, 1],
      probeKeys: [0, 1],
      nullSafe: [false, false],
      correlated: 0,
      residual: trueResidual,
      publishes: [],
    };
    const governor = new Governor(24 * MiB);
    const grant = await governor.admit({
      label: "join",
      minimumBytes: hashJoinMinimumBytes(spec),
      spillable: true,
    });
    const join = new HashJoin(spec, { grant, spill: new MemorySpillService(), queryId: 1 });
    const bystander = await holdHeadroom(governor);
    const fills: number[] = [];
    try {
      await drive(
        new ArraySource(
          [65, 66, 67].map((fill) => ({
            length: 1,
            columns: [decimals([1n]), texts(1, 1, 107), texts(1, 1400 * 1024, fill)],
            selection: null,
          })),
        ),
        join.build,
      );
      await drive(
        new ArraySource([
          {
            length: 2,
            columns: [decimals([1n, 1n]), texts(2, 1, 107), texts(2, 16, 80)],
            selection: null,
          },
        ]),
        join.probe(textSink(5, fills)),
      );
    } finally {
      await join.closed;
      grant.close();
      bystander.close();
    }
    expect(fills.sort()).toEqual([65, 65, 66, 66, 67, 67]);
    expect(governor.usedBytes).toBe(0);
  });

  it("a build overflow's 1,000 wide keys retry pinned and doubling: all 1,000 match", async () => {
    const spec: HashJoinSpec = {
      kind: "inner",
      buildTypes: [DECIMAL, TEXT],
      probeTypes: [DECIMAL, TEXT],
      buildKeys: [0, 1],
      probeKeys: [0, 1],
      nullSafe: [false, false],
      correlated: 0,
      residual: null,
      publishes: [],
    };
    const governor = new Governor(96 * MiB);
    const grant = await governor.admit({
      label: "join",
      minimumBytes: hashJoinMinimumBytes(spec),
      spillable: true,
    });
    const join = new HashJoin(spec, { grant, spill: new MemorySpillService(), queryId: 1 });
    let bystander: Awaited<ReturnType<typeof holdHeadroom>> | null = null;
    const fills: number[] = [];
    const wide = 1n << 16_000n;
    const n = 1000;
    // A pair batch that keeps asking for room it then spends elsewhere never yields to a timer:
    // count the room requests, so that livelock fails here by name.
    const need = Object.getOwnPropertyDescriptor(Pool.prototype, "need")?.value as Pool["need"];
    let needs = 0;
    const spy = vi.spyOn(Pool.prototype, "need").mockImplementation(function (this: Pool, ...a) {
      if (++needs > 100_000) throw new Error("pair batch livelock");
      return need.apply(this, a);
    });
    try {
      const first = join.build.push({
        length: n,
        columns: [decimals(Array<bigint>(n).fill(wide)), texts(n, 6 * 1024, 120)],
        selection: null,
      });
      if (first === "blocked") await join.build.ready();
      bystander = await holdHeadroom(governor);
      const second = join.build.push({
        length: 1,
        columns: [decimals([1n]), texts(1, 2 * MiB, 65)],
        selection: null,
      });
      if (second === "blocked") await join.build.ready();
      await join.build.finish();
      await drive(
        new ArraySource([
          { length: 1, columns: [decimals([wide]), texts(1, 6 * 1024, 120)], selection: null },
        ]),
        join.probe(textSink(3, fills)),
      );
    } finally {
      spy.mockRestore();
      await join.closed;
      grant.close();
      bystander?.close();
    }
    expect(fills).toEqual(Array<number>(n).fill(120));
    expect(governor.usedBytes).toBe(0);
  });

  it("a misaligned page's wide decimal decodes in a second room request without a label", async () => {
    const governor = new Governor(8 * MiB);
    const grant = await governor.admit({
      label: "decode",
      minimumBytes: 64 * 1024,
      spillable: true,
    });
    const bystander = await holdHeadroom(governor);
    const pool = new Pool(grant, 64 * 1024);
    expect(pool.allocate(64 * 1024 - 100)).toBe(true);
    const free = { allocate: () => true, free: () => undefined };
    const writer = new PageWriter(free, 16 * 1024);
    const io = new SpillIo(
      pool,
      new SpillFiles(new MemorySpillService(), 1, free),
      writer,
      { grant, queryId: 1 },
      () => undefined,
    );
    const value = 1n << 200_000n;
    const encoded = writer.encode(
      { queryId: 1, run: 0, partition: 0, sequence: 0 },
      [decimals([value]) as FlatVector],
      1,
    );
    if (encoded === null) throw new Error("The page was not encoded");
    const shifted = new Uint8Array(encoded.length + 1);
    shifted.set(encoded, 1);
    const page = { bytes: shifted.subarray(1), charged: 0 };
    let decoded: bigint | undefined;
    try {
      const out = await io.decode(page, [DECIMAL]);
      const data = out.columns[0]?.data as { coefficients: { repr: string; values: bigint[] } };
      decoded = data.coefficients.values[0];
      pool.free(page.charged);
    } finally {
      pool.free(64 * 1024 - 100);
      pool.close();
      grant.close();
      bystander.close();
    }
    expect(decoded).toBe(value);
    expect(governor.usedBytes).toBe(0);
  });

  it("probe keys grown inside a loan give their offsets back: 1 true, 2,048 false", async () => {
    const spec: HashJoinSpec = {
      kind: "mark",
      buildTypes: [DECIMAL, DECIMAL, TEXT, TEXT, DECIMAL],
      probeTypes: [DECIMAL, DECIMAL, TEXT, TEXT],
      buildKeys: [0, 1, 2],
      probeKeys: [0, 1, 2],
      nullSafe: [false, false, false],
      correlated: 0,
      residual: trueResidual,
      publishes: [],
    };
    const governor = new Governor(24 * MiB);
    const grant = await governor.admit({
      label: "join",
      minimumBytes: hashJoinMinimumBytes(spec),
      spillable: true,
    });
    const join = new HashJoin(spec, { grant, spill: new MemorySpillService(), queryId: 1 });
    let bystander: Awaited<ReturnType<typeof holdHeadroom>> | null = null;
    const marks: Array<boolean | null> = [];
    const n = 2048;
    try {
      await drive(
        new ArraySource([
          {
            length: 1,
            columns: [
              decimals([1n]),
              decimals([1n]),
              texts(1, 1, 109),
              texts(1, 2980 * 1024, 66),
              decimals([1n << 120_000n]),
            ],
            selection: null,
          },
          {
            length: 1,
            columns: [
              decimals([3n]),
              decimals([3n]),
              texts(1, 1, 107),
              texts(1, 1, 66),
              decimals([0n]),
            ],
            selection: null,
          },
        ]),
        join.build,
      );
      const probe = join.probe(markSink(4, marks));
      const warm = probe.push({
        length: 1,
        columns: [decimals([1n]), decimals([1n]), texts(1, 1, 109), texts(1, 1, 65)],
        selection: null,
      });
      if (warm === "blocked") await probe.ready();
      bystander = await holdHeadroom(governor);
      const rest = probe.push({
        length: n,
        columns: [
          decimals(Array<bigint>(n).fill(99n)),
          decimals(Array<bigint>(n).fill(99n)),
          texts(n, 1, 120),
          texts(n, 1, 65),
        ],
        selection: null,
      });
      if (rest === "blocked") await probe.ready();
      await probe.finish();
    } finally {
      await join.closed;
      grant.close();
      bystander?.close();
    }
    expect(marks).toEqual([true, ...Array<boolean>(n).fill(false)]);
    expect(governor.usedBytes).toBe(0);
  });

  it("an abort while a loan is granted reports the abort", async () => {
    const spec: HashJoinSpec = {
      kind: "inner",
      buildTypes: [TEXT, TEXT],
      probeTypes: [TEXT, TEXT],
      buildKeys: [0],
      probeKeys: [0],
      nullSafe: [false],
      correlated: 0,
      residual: trueResidual,
      publishes: [],
    };
    const governor = new Governor(32 * MiB);
    const grant = await governor.admit({
      label: "join",
      minimumBytes: hashJoinMinimumBytes(spec),
      spillable: true,
    });
    const join = new HashJoin(spec, { grant, spill: new MemorySpillService(), queryId: 1 });
    const borrow = grant.borrow.bind(grant);
    grant.borrow = async (bytes, signal) => {
      const loan = await borrow(bytes, signal);
      join.abort(new Error("user abort"));
      return loan;
    };
    let bystander: Awaited<ReturnType<typeof holdHeadroom>> | null = null;
    let caught: unknown = null;
    try {
      await drive(
        new ArraySource([
          { length: 1, columns: [texts(1, 1, 97), texts(1, 1, 66)], selection: null },
          { length: 1, columns: [texts(1, 1, 98), texts(1, 1, 66)], selection: null },
        ]),
        join.build,
      );
      bystander = await holdHeadroom(governor);
      await drive(
        new ArraySource([
          { length: 2, columns: [texts(2, 1, 97), texts(2, 3000 * 1024, 65)], selection: null },
        ]),
        join.probe(textSink(1, [])),
      );
    } catch (e) {
      caught = e;
    } finally {
      await join.closed;
      grant.close();
      bystander?.close();
    }
    expect((caught as Error).message).toBe("user abort");
    expect(caught).not.toBeInstanceOf(MemoryAdmissionError);
    expect(governor.usedBytes).toBe(0);
  });
});

describe("review round 4 of #154", () => {
  it("key offsets grown inside a loaned step shrink without taking their minimum back", async () => {
    const size = 64 * 1024;
    const governor = new Governor(8 * MiB);
    const grant = await governor.admit({ label: "join", minimumBytes: size, spillable: true });
    const pool = new Pool(new Charge(grant), size);
    const keys = new KeyBatch(pool); // 4,096 + 260 bytes of the pool
    const hold = governor.capBytes - governor.reserveBytes - governor.usedBytes;
    const bystander = await governor.admit({
      label: "bystander",
      minimumBytes: hold,
      spillable: false,
    });
    expect(bystander.allocate(hold)).toBe(true);
    try {
      expect(pool.allocate(size - 4096 - 260 - 100)).toBe(true); // 100 bytes short of full
      await pool.need(20_000, grant);
      expect(keys.reserveOffsets(2049)).toBe(true); // offsets grow inside the loan
      expect(pool.allocate(200)).toBe(true); // another live buffer of the same step
      // Freeing every offset repaid the loan mid-call; taking 260 bytes back then threw the bare
      // "A key batch's minimum must be held".
      keys.shrink();
      expect(keys.offsets.length).toBe(65);
    } finally {
      keys.writer.close();
      pool.close();
      grant.close();
      bystander.close();
    }
  });

  it("lag over 2,048 wide NUMERIC values at 24 MiB keeps no head copy: every value exact", async () => {
    const BIG: PhysicalType = { kind: "int64" };
    const spec: WindowSpec = {
      types: [BIG, DECIMAL],
      partitionBy: [],
      orderBy: [{ column: 0, direction: "asc", nulls: "last", collation: "C" }],
      functions: [{ fn: "lag", arg: 1, frame: null, type: DECIMAL }],
    };
    const rows = 2048;
    const base = 1n << 32_768n; // about 4 KiB each, 8.4 MB in all
    const governor = new Governor(24 * MiB);
    const grant = await governor.admit({
      label: "window",
      minimumBytes: windowMinimumBytes(spec.types, spec.functions.length),
      spillable: true,
    });
    const got = new Map<number, bigint | null>();
    const sink: Operator = {
      push(out: Batch): PushResult {
        const ids = out.columns[0] as FlatVector;
        const lag = out.columns[2] as FlatVector;
        const n = out.selection === null ? out.length : out.selection.count;
        for (let k = 0; k < n; k++) {
          const r = out.selection === null ? k : (out.selection.rows[k] ?? 0);
          const id = (ids.data as { values: { values: ArrayLike<number> } }).values.values[r];
          const valid =
            lag.validity === null || ((lag.validity[r >>> 5] ?? 0) & (1 << (r & 31))) !== 0;
          const coefficients = (
            lag.data as { coefficients: { values: ArrayLike<bigint | number> } }
          ).coefficients.values;
          got.set(Number(id), valid ? BigInt(coefficients[r] ?? -1) : null);
        }
        return "ready";
      },
      ready: () => Promise.resolve(),
      finish: () => undefined,
      abort: () => undefined,
    };
    const op = new WindowOperator(
      spec,
      { grant, spill: new MemorySpillService(), queryId: 1 },
      sink,
    );
    const ids: Vector = {
      form: "flat",
      type: BIG,
      length: rows,
      validity: null,
      data: {
        layout: "int64",
        values: { repr: "safe", values: Float64Array.from({ length: rows }, (_, i) => i + 1) },
      } as never,
    };
    const values: Vector = {
      form: "flat",
      type: DECIMAL,
      length: rows,
      validity: null,
      data: {
        layout: "decimal",
        scale: 0,
        scales: null,
        coefficients: {
          repr: "wide",
          values: Array.from({ length: rows }, (_, i) => base + BigInt(i + 1)),
        },
        specials: null,
      } as never,
    };
    // The unread head copy of 4,096 values was refused 53200 ("window stream page") here.
    if (op.push({ length: rows, columns: [ids, values], selection: null }) === "blocked")
      await op.ready();
    await op.finish();
    await op.closed;
    grant.close();
    expect(got.size).toBe(rows);
    for (let id = 1; id <= rows; id++)
      expect(got.get(id), `row ${String(id)}`).toBe(id === 1 ? null : base + BigInt(id - 1));
    expect(governor.usedBytes).toBe(0);
  }, 120_000);

  // The adversarial review of de9f0ea1: every value function kept the partition's head, so a
  // refused head row failed frames that never read it, where the parent returned the values.
  for (const fn of ["first_value", "last_value"] as const)
    it(`${fn} that never reads the partition's head keeps none: 300 wide rows at 48 MiB`, async () => {
      const spec: WindowSpec = {
        types: [INT, ANYNUM],
        partitionBy: [],
        orderBy: [{ column: 0, direction: "asc", nulls: "last", collation: null }],
        functions: [
          fn === "first_value"
            ? {
                fn,
                arg: 1,
                type: ANYNUM,
                frame: {
                  unit: "rows",
                  start: { kind: "following", offset: 1 },
                  end: { kind: "following", offset: 2 },
                  exclude: "no-others",
                },
              }
            : { fn, arg: 1, type: ANYNUM, frame: null },
        ],
        streamRows: 2,
      };
      const n = 300;
      const widths = [60_000n, 4_000n, 200_000n, 120_000n];
      const values = Array.from({ length: n }, (_, i) =>
        i % 13 === 6
          ? null
          : i % 3 === 0
            ? (1n << (widths[(i / 3) % 4] ?? 60_000n)) - BigInt(i + 1)
            : BigInt(i + 1),
      );
      const order = values
        .map((_, i) => i)
        .sort((a, b) => ((a * 2654435761) % 1000) - ((b * 2654435761) % 1000));
      const rows: Row[] = order.map((i) => [i, values[i] ?? null]);
      const governor = new Governor(48 * MiB);
      const grant = await governor.admit({
        label: "window",
        minimumBytes: windowMinimumBytes(spec.types),
        spillable: true,
      });
      const sink = new CollectSink();
      const op = new WindowOperator(
        spec,
        { grant, spill: new MemorySpillService(), queryId: 1 },
        sink,
      );
      let bystander: Awaited<ReturnType<Governor["admit"]>> | null = null;
      try {
        const batches = batchesOf(spec.types, rows, { batchRows: 2 });
        for (const [j, batch] of batches.entries()) {
          // The rest of the cap is held from mid-input on: head rows past it were refused.
          if (j === Math.floor(batches.length / 2)) {
            const hold = governor.capBytes - governor.reserveBytes - governor.usedBytes;
            bystander = await governor.admit({
              label: "bystander",
              minimumBytes: hold,
              spillable: false,
            });
            expect(bystander.allocate(hold)).toBe(true);
          }
          if (op.push(batch) === "blocked") await op.ready();
        }
        await op.finish();
        await op.closed;
      } finally {
        await op.closed.catch(() => undefined);
        grant.close();
        bystander?.close();
      }
      expect(governor.usedBytes).toBe(0);
      const got = new Map(sink.rows.map((row) => [row[0] as number, row[2]]));
      for (let i = 0; i < n; i++)
        expect(got.get(i), `row ${String(i)}`).toBe(
          fn === "first_value" ? (i + 1 < n ? values[i + 1] : null) : values[i],
        );
    }, 300_000);
});
