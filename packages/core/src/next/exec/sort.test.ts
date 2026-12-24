/**
 * Sort, top-N and per-group top-k against an oracle with PostgreSQL's ORDER BY semantics (NaN
 * above every number, −0 = 0, NULLS FIRST/LAST, DESC, UTF-8 byte order for C, `Intl.Collator`
 * then bytes for an ICU collation: DECISIONS.md C8), resident and spilled (tight grants force
 * runs and merge passes). Ties make the order of equal-key rows free, so the checks are: the
 * output is a sub-multiset of the input, it is sorted, and its key sequence is the oracle's.
 * sort-pglite.test.ts holds the key order itself to PostgreSQL.
 */
import { describe, expect, it } from "vitest";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import { Governor } from "../memory/governor.js";
import type { SpillService } from "../spill/contract.js";
import { MemorySpillService } from "../spill/memory-spill.js";
import { TaskClock } from "../task.js";
import type { PhysicalType } from "../types.js";
import {
  ArraySource,
  defined,
  BIG,
  BOOL,
  CollectSink,
  DBL,
  INT,
  TEXT,
  batchesOf,
  canonical,
  type Row,
  type Value,
} from "./join-fixtures.js";
import { drive } from "./pipeline.js";
import type { SortColumn } from "./sort-keys.js";
import { GroupTopKOperator, SortOperator, sortMinimumBytes, type SortProfile } from "./sort.js";

const SEEDS = seedsFor("next-sort", [0x50e7, 0xa11]);
const encoder = new TextEncoder();

function compareValue(type: PhysicalType, a: Value, b: Value, collation: string | null): number {
  if (typeof a === "number" && typeof b === "number") {
    if (Number.isNaN(a)) return Number.isNaN(b) ? 0 : 1;
    if (Number.isNaN(b)) return -1;
    return a < b ? -1 : a > b ? 1 : 0;
  }
  if (typeof a === "bigint" && typeof b === "bigint") return a < b ? -1 : a > b ? 1 : 0;
  if (typeof a === "boolean" && typeof b === "boolean") return a === b ? 0 : a ? 1 : -1;
  if (typeof a === "string" && typeof b === "string") {
    if (collation !== null && type.kind === "text") {
      const order = new Intl.Collator(collation).compare(a, b);
      if (order !== 0) return order < 0 ? -1 : 1;
    }
    return Buffer.compare(encoder.encode(a), encoder.encode(b));
  }
  throw new Error(`cannot compare ${typeof a} and ${typeof b}`);
}

function oracleCompare(types: readonly PhysicalType[], keys: readonly SortColumn[]) {
  return (x: Row, y: Row): number => {
    for (const key of keys) {
      const a = x[key.column] ?? null;
      const b = y[key.column] ?? null;
      if (a === null || b === null) {
        if (a === null && b === null) continue;
        return (a === null) === (key.nulls === "first") ? -1 : 1;
      }
      const order = compareValue(defined(types[key.column]), a, b, key.collation);
      if (order !== 0) return key.direction === "desc" ? -order : order;
    }
    return 0;
  };
}

interface Run {
  readonly rows: Row[];
  readonly profile: SortProfile;
  readonly governor: Governor;
  readonly spill: MemorySpillService;
}

async function runSort(
  types: readonly PhysicalType[],
  keys: readonly SortColumn[],
  rows: readonly Row[],
  options: {
    limit?: number | null;
    offset?: number;
    withTies?: boolean;
    groupBy?: readonly number[];
    k?: number;
    tight?: number;
    blockEvery?: number;
    batchRows?: number;
    dictionary?: boolean;
  } = {},
): Promise<Run> {
  const minimum = sortMinimumBytes(types);
  const cap =
    options.tight === undefined
      ? 512 << 20
      : Math.max(
          minimum + options.tight + (1 << 20),
          Math.ceil(((minimum + options.tight) * 8) / 7),
        );
  const governor = new Governor(cap);
  const spill = new MemorySpillService();
  const grant = await governor.admit({ label: "sort", minimumBytes: minimum, spillable: true });
  const sink = new CollectSink(options.blockEvery ?? 0);
  const context = { grant, spill, queryId: 3 };
  const operator =
    options.groupBy === undefined
      ? new SortOperator(
          {
            types,
            keys,
            limit: options.limit ?? null,
            offset: options.offset ?? 0,
            withTies: options.withTies ?? false,
          },
          context,
          sink,
        )
      : new GroupTopKOperator(
          { types, partitionBy: options.groupBy, orderBy: keys, k: options.k ?? 1 },
          context,
          sink,
        );
  await drive(
    new ArraySource(
      batchesOf(types, rows, {
        batchRows: options.batchRows ?? 2048,
        dictionary: options.dictionary ?? false,
      }),
    ),
    operator,
  );
  expect(sink.finished).toBe(true);
  await operator.closed;
  expect(governor.usedBytes).toBe(0);
  expect(spill.bytesInUse).toBe(0);
  return { rows: sink.rows, profile: operator.profile, governor, spill };
}

/** Output ⊆ input, sorted, and with the oracle's key sequence. */
function checkOrder(
  types: readonly PhysicalType[],
  keys: readonly SortColumn[],
  input: readonly Row[],
  output: readonly Row[],
  expected: readonly Row[],
): void {
  const cmp = oracleCompare(types, keys);
  expect(output.length).toBe(expected.length);
  for (let i = 1; i < output.length; i++)
    expect(cmp(defined(output[i - 1]), defined(output[i]))).toBeLessThanOrEqual(0);
  const keyOf = (row: Row) => keys.map((key) => row[key.column] ?? null);
  expect(canonical(output.map(keyOf))).toEqual(canonical(expected.map(keyOf)));
  const pool = new Map<string, number>();
  for (const row of canonical(input)) pool.set(row, (pool.get(row) ?? 0) + 1);
  for (const row of canonical(output)) {
    const left = pool.get(row) ?? 0;
    expect(left, `row ${row} not in the input`).toBeGreaterThan(0);
    pool.set(row, left - 1);
  }
}

function generate(random: () => number, n: number, domain: number): Row[] {
  return Array.from({ length: n }, (_, i): Row => [
    random() < 0.1 ? null : Math.floor(random() * domain) - domain / 2,
    random() < 0.1 ? null : BigInt(Math.floor(random() * domain)) * 1_000_000_007n,
    random() < 0.1
      ? null
      : random() < 0.05
        ? Number.NaN
        : random() < 0.05
          ? -0
          : Math.floor(random() * domain) / 4,
    random() < 0.1
      ? null
      : `${["", "a", "ab", "b", "é", "Z", "z", "😀", "ä", "ae"][Math.floor(random() * 10)] ?? ""}${String(Math.floor(random() * 3))}`,
    random() < 0.1 ? null : random() < 0.5,
    i,
  ]);
}
const TYPES = [INT, BIG, DBL, TEXT, BOOL, INT];

function randomKeys(random: () => number, collation: string | null = null): SortColumn[] {
  const columns = [0, 1, 2, 3, 4].sort(() => random() - 0.5).slice(0, 1 + Math.floor(random() * 3));
  return columns.map((column) => ({
    column,
    direction: random() < 0.5 ? "asc" : "desc",
    nulls: random() < 0.5 ? "first" : "last",
    collation: column === 3 ? collation : null,
  }));
}

// The rows of an output batch are held past the sort's pool, and the abort closes the pool first.
it.each([
  { wideEvery: 10, room: 24 << 20, merged: false },
  { wideEvery: 1, room: 6 << 20, merged: true },
])("ends with its consumer's own error (merged: $merged)", async ({ wideEvery, room, merged }) => {
  const types = [INT, TEXT];
  const rows = Array.from({ length: 40 }, (_, i): Row => {
    return [i, "w".repeat(i % wideEvery === 0 ? 300_000 : 300)];
  });
  const minimum = sortMinimumBytes(types);
  const governor = new Governor(minimum + room);
  const spill = new MemorySpillService();
  const grant = await governor.admit({ label: "sort", minimumBytes: minimum, spillable: true });
  const failure = new Error("the consumer failed");
  const sort = new SortOperator(
    {
      types,
      keys: [{ column: 0, direction: "asc", nulls: "last", collation: null }],
      limit: null,
      offset: 0,
      withTies: false,
    },
    { grant, spill, queryId: 3 },
    {
      push: () => {
        throw failure;
      },
      ready: () => Promise.resolve(),
      finish: () => undefined,
      abort: () => undefined,
    },
  );
  await expect(drive(new ArraySource(batchesOf(types, rows, { batchRows: 4 })), sort)).rejects.toBe(
    failure,
  );
  expect(sort.profile.spilledBytes > 0).toBe(merged);
  await sort.closed;
  expect(governor.usedBytes).toBe(0);
  expect(spill.bytesInUse).toBe(0);
});

describe("sort", () => {
  for (const seed of SEEDS)
    for (const tight of [undefined, 64 * 1024])
      it(`full sort, top-N, offsets and ties (seed ${String(seed)}${tight === undefined ? "" : ", spilled"})`, async () => {
        const random = mulberry32(seed + (tight ?? 0));
        for (let round = 0; round < 6; round++) {
          const rows = generate(
            random,
            tight === undefined ? 1 + Math.floor(random() * 3000) : 20_000,
            40,
          );
          const keys = randomKeys(random);
          const sorted = [...rows].sort(oracleCompare(TYPES, keys));
          const common = {
            ...(tight === undefined ? {} : { tight }),
            blockEvery: random() < 0.4 ? 2 : 0,
            batchRows: 1 + Math.floor(random() * 2048),
            dictionary: random() < 0.3,
          };
          const full = await runSort(TYPES, keys, rows, common);
          checkOrder(TYPES, keys, rows, full.rows, sorted);
          if (tight !== undefined) expect(full.profile.runs).toBeGreaterThan(0);
          const limit = Math.floor(random() * 50);
          const offset = Math.floor(random() * 100);
          const withTies = random() < 0.5;
          const top = await runSort(TYPES, keys, rows, { ...common, limit, offset, withTies });
          let end = Math.min(sorted.length, offset + limit);
          const cmp = oracleCompare(TYPES, keys);
          if (withTies && end > offset)
            while (end < sorted.length && cmp(defined(sorted[end - 1]), defined(sorted[end])) === 0)
              end++;
          checkOrder(TYPES, keys, rows, top.rows, sorted.slice(offset, end));
        }
      }, 120_000);

  it("a top-N rejects most rows before storing them and stays O(k)", async () => {
    const random = mulberry32(5);
    const rows = generate(random, 100_000, 1_000_000);
    const keys: SortColumn[] = [
      { column: 2, direction: "desc", nulls: "last", collation: null },
      { column: 5, direction: "asc", nulls: "last", collation: null },
    ];
    const result = await runSort(TYPES, keys, rows, { limit: 100, offset: 0 });
    checkOrder(
      TYPES,
      keys,
      rows,
      result.rows,
      [...rows].sort(oracleCompare(TYPES, keys)).slice(0, 100),
    );
    expect(result.profile.rejected).toBeGreaterThan(80_000);
    expect(result.profile.runs).toBe(0);
  });

  it("WITH TIES survives the top-N threshold: rows equal to the k-th are kept", async () => {
    // Low-cardinality key: the threshold forms after compaction and must not drop the ties.
    const random = mulberry32(17);
    const rows = generate(random, 60_000, 6);
    const keys: SortColumn[] = [{ column: 0, direction: "asc", nulls: "last", collation: null }];
    const result = await runSort(TYPES, keys, rows, { limit: 10, offset: 0, withTies: true });
    const sorted = [...rows].sort(oracleCompare(TYPES, keys));
    const cmp = oracleCompare(TYPES, keys);
    let end = 10;
    while (end < sorted.length && cmp(defined(sorted[end - 1]), defined(sorted[end])) === 0) end++;
    expect(result.profile.compactions).toBeGreaterThan(0);
    checkOrder(TYPES, keys, rows, result.rows, sorted.slice(0, end));
  });

  it("merges in passes when there are more runs than one merge reads", async () => {
    const random = mulberry32(9);
    // With zero-copy page views (`1 * page` per open merge cursor), a 1 MiB pool merges ~16 runs
    // in one pass; 250,000 rows exceed one pass's fan-in so multi-pass merging is exercised.
    const rows = generate(random, 250_000, 1_000_000);
    const keys: SortColumn[] = [
      { column: 3, direction: "asc", nulls: "first", collation: null },
      { column: 5, direction: "asc", nulls: "first", collation: null },
    ];
    const result = await runSort(TYPES, keys, rows, { tight: 0, limit: 10, offset: 200_000 });
    expect(result.profile.runs).toBeGreaterThan(16);
    expect(result.profile.mergePasses).toBeGreaterThan(1);
    checkOrder(
      TYPES,
      keys,
      rows,
      result.rows,
      [...rows].sort(oracleCompare(TYPES, keys)).slice(200_000, 200_010),
    );
  }, 120_000);

  for (const seed of SEEDS)
    for (const tight of [undefined, 64 * 1024])
      it(`ICU collation: query-wide ranks, compare mode when spilled (seed ${String(seed)}${tight === undefined ? "" : ", spilled"})`, async () => {
        const random = mulberry32(seed ^ 0xc011);
        for (const collation of ["en-US", "de", "sv"]) {
          const rows = generate(random, tight === undefined ? 2000 : 12_000, 30);
          const keys: SortColumn[] = [
            { column: 3, direction: random() < 0.5 ? "asc" : "desc", nulls: "last", collation },
            { column: 5, direction: "asc", nulls: "last", collation: null },
          ];
          const result = await runSort(TYPES, keys, rows, tight === undefined ? {} : { tight });
          expect(result.profile.mode).toBe(tight === undefined ? "ranks" : "compare");
          checkOrder(TYPES, keys, rows, result.rows, [...rows].sort(oracleCompare(TYPES, keys)));
        }
      }, 120_000);
});

describe("per-group top-k (ROW_NUMBER() <= k)", () => {
  it("per-partition thresholds reject most rows before storing them", async () => {
    const random = mulberry32(31);
    const rows = generate(random, 200_000, 1_000_000);
    const order: SortColumn[] = [
      { column: 2, direction: "desc", nulls: "last", collation: null },
      { column: 5, direction: "asc", nulls: "last", collation: null },
    ];
    const result = await runSort(TYPES, order, rows, { groupBy: [3], k: 2 });
    expect(result.profile.rejected).toBeGreaterThan(100_000);
    const groups = new Set(rows.map((row) => JSON.stringify(row[3] ?? null)));
    expect(result.rows.length).toBe(2 * groups.size);
  });

  for (const seed of SEEDS)
    for (const tight of [undefined, 32 * 1024])
      it(`first k rows of every partition, numbered (seed ${String(seed)}${tight === undefined ? "" : ", spilled"})`, async () => {
        const random = mulberry32(seed + 77);
        for (let round = 0; round < 4; round++) {
          const rows = generate(random, tight === undefined ? 5000 : 30_000, 50);
          const k = 1 + Math.floor(random() * 4);
          const partition = [3];
          const order: SortColumn[] = [
            { column: 2, direction: "desc", nulls: "last", collation: null },
            { column: 5, direction: "asc", nulls: "last", collation: null },
          ];
          const result = await runSort(TYPES, order, rows, {
            groupBy: partition,
            k,
            ...(tight === undefined ? {} : { tight }),
            blockEvery: random() < 0.5 ? 3 : 0,
          });
          // Expected: per partition (text bytes equality), the first k by the order.
          const groups = new Map<string, Row[]>();
          for (const row of rows) {
            const g = JSON.stringify(row[3] ?? null);
            groups.set(g, [...(groups.get(g) ?? []), row]);
          }
          const cmp = oracleCompare(TYPES, order);
          let expected = 0;
          const seen = new Map<string, number>();
          for (const out of result.rows) {
            const g = JSON.stringify(out[3] ?? null);
            const n = (seen.get(g) ?? 0) + 1;
            seen.set(g, n);
            expect(out[6]).toBe(BigInt(n));
            const best = [...(groups.get(g) ?? [])].sort(cmp);
            expect(cmp(out, defined(best[n - 1]))).toBe(0);
          }
          for (const [, members] of groups) expected += Math.min(k, members.length);
          expect(result.rows.length).toBe(expected);
          if (tight !== undefined)
            expect(result.profile.runs + result.profile.compactions).toBeGreaterThan(0);
        }
      }, 120_000);
});

describe("sort: ownership across statements and errors", () => {
  const keys: SortColumn[] = [{ column: 0, direction: "asc", nulls: "last", collation: null }];
  const types = [INT, TEXT];

  /** A clock that is always past its slice, so a columnar spill yields between chunks. */
  function busyClock(): TaskClock {
    let now = 0;
    const clock = new TaskClock(() => (now += 100));
    clock.begin();
    return clock;
  }

  // signal: A's cancel signal fires; owner: A's driver aborts the operator directly (a phase
  // handoff or a pipeline error), with the signal still live. The columnar sort (every numeric
  // ORDER BY without LIMIT) spills enough rows to yield while it does.
  it.each(
    (["general", "columnar"] as const).flatMap((route) =>
      (
        [
          ["signal", "before"],
          ["signal", "while"],
          ["owner", "while"],
        ] as const
      ).map(([by, when]) => [route, by, when] as const),
    ),
  )(
    "a cancelled statement's sort never fails another statement's reclaim (%s, %s, %s A spills)",
    async (route, by, when) => {
      // Statement A's sort holds resident rows. Its cancel signal fires before or while it spills
      // for statement B, which needs room only A can give back; the driver aborts A afterwards.
      const governor = new Governor(32 << 20);
      const a = await governor.admit({
        label: "a",
        minimumBytes: sortMinimumBytes(types),
        spillable: true,
      });
      const cancel = new AbortController();
      const sort = new SortOperator(
        { types, keys, limit: null, offset: 0, withTies: false },
        {
          grant: a,
          spill: new MemorySpillService(),
          queryId: 1,
          signal: cancel.signal,
          ...(route === "columnar" ? { columnar: true, clock: busyClock() } : {}),
        },
        new CollectSink(),
      );
      const rows =
        route === "columnar"
          ? Array.from({ length: 200_000 }, (_, i): Row => [i, "v".repeat(16)])
          : Array.from({ length: 20_000 }, (_, i): Row => [i, "v".repeat(200)]);
      for (const batch of batchesOf(types, rows))
        if (sort.push(batch) === "blocked") await sort.ready();
      expect(a.allocated).toBeGreaterThan(1 << 20);
      expect("columnarRows" in sort.profile, "the route under test").toBe(route === "columnar");
      const b = await governor.admit({ label: "b", minimumBytes: 1 << 20, spillable: true });
      // B keeps what it was given. The room requested below is more than is free, so only A
      // can make it.
      const asked = governor.capBytes - governor.usedBytes + (1 << 20);
      const reason = new Error("statement A cancelled");
      if (when === "before") cancel.abort(reason);
      if (b.reclaimRoom === undefined) throw new TypeError("A spillable grant can reclaim");
      const outcome = b.reclaimRoom(asked);
      void outcome.catch(() => undefined);
      if (when === "while") {
        if (by === "signal") cancel.abort(reason);
        else sort.abort(reason);
      }
      // The driver delivers the cancellation to A's operator afterwards.
      await new Promise<void>((resolve) => setImmediate(resolve));
      sort.abort(reason);
      await sort.closed.catch(() => undefined);
      // B may or may not get its room; A's cancellation reason is never B's error.
      await expect(outcome, "B is not failed by A's cancellation").resolves.toBeTypeOf("boolean");
      // A sort already cancelled writes no run for another statement: its abort frees the rows.
      if (when === "before") expect(sort.profile.runs).toBe(0);
      b.close();
      expect(governor.usedBytes).toBe(0);
    },
  );

  it("a genuine spill failure still fails the requester and reaches the sort's statement", async () => {
    // A is live; its spill file refuses writes. Only a cancelled sort's reason is withheld.
    const failure = new Error("disk full");
    let failing = false;
    const inner = new MemorySpillService();
    const spill: SpillService = {
      get bytesInUse() {
        return inner.bytesInUse;
      },
      sweep: () => inner.sweep(),
      async create(queryId) {
        const file = await inner.create(queryId);
        return {
          queryId: file.queryId,
          get length() {
            return file.length;
          },
          append: async (page) => {
            if (failing) throw failure;
            return file.append(page);
          },
          read: (ref) => file.read(ref),
          readInto: (ref, target) => file.readInto(ref, target),
          close: () => file.close(),
        };
      },
    };
    const governor = new Governor(32 << 20);
    const a = await governor.admit({
      label: "a",
      minimumBytes: sortMinimumBytes(types),
      spillable: true,
    });
    const sort = new SortOperator(
      { types, keys, limit: null, offset: 0, withTies: false },
      { grant: a, spill, queryId: 1 },
      new CollectSink(),
    );
    for (const batch of batchesOf(
      types,
      Array.from({ length: 20_000 }, (_, i): Row => [i, "v".repeat(200)]),
    ))
      if (sort.push(batch) === "blocked") await sort.ready();
    failing = true;
    const b = await governor.admit({ label: "b", minimumBytes: 1 << 20, spillable: true });
    if (b.reclaimRoom === undefined) throw new TypeError("A spillable grant can reclaim");
    await expect(b.reclaimRoom(governor.capBytes - governor.usedBytes + (1 << 20))).rejects.toBe(
      failure,
    );
    await expect(Promise.resolve().then(() => sort.finish())).rejects.toBe(failure);
    await sort.closed.catch(() => undefined);
    b.close();
  });

  for (const kind of ["sort", "per-group top-k"] as const)
    it(`a ${kind} push that throws returns the batch's credit once`, async () => {
      // A batch the sort cannot key (a text column where an integer key is declared) throws
      // synchronously from its first row: not an abort.
      const governor = new Governor(32 << 20);
      const grant = await governor.admit({
        label: kind,
        minimumBytes: sortMinimumBytes([INT]),
        spillable: true,
      });
      const context = { grant, spill: new MemorySpillService(), queryId: 1 };
      const op =
        kind === "sort"
          ? new SortOperator(
              { types: [INT], keys, limit: null, offset: 0, withTies: false },
              context,
              new CollectSink(),
            )
          : new GroupTopKOperator(
              { types: [INT], partitionBy: [0], orderBy: keys, k: 1 },
              context,
              new CollectSink(),
            );
      const [batch] = batchesOf([TEXT], [["x"], ["y"]]);
      if (batch === undefined) throw new RangeError("No batch");
      let releases = 0;
      expect(() => op.push(batch, { release: () => releases++ })).toThrow(TypeError);
      await op.closed.catch(() => undefined);
      expect(releases, "the credit returns exactly once").toBe(1);
      expect(governor.usedBytes).toBe(0);
    });

  it("FirstKeyThreshold heap bootstraps on batch 1 and stays exact across NaN, NULL, ties, and safe-to-wide int64", async () => {
    const { FirstKeyThreshold } = await import("./sort-keys.js");
    // 1. Safe int64 fast filter + heap bootstrap + safe->wide transition
    for (const direction of ["asc", "desc"] as const)
      for (const nulls of ["first", "last"] as const) {
        const gate = new FirstKeyThreshold({ column: 0, direction, nulls, collation: null }, 5);
        const safeVals = [50, 10, null, 30, 20, 40, 5, 100, 15, 25];
        const [safeBatch] = batchesOf(
          [BIG],
          safeVals.map((v) => [v === null ? null : BigInt(v)]),
          {
            int64: "safe",
            batchRows: 10,
          },
        );
        const safeVec = safeBatch?.columns[0];
        if (!safeVec) throw new Error("missing safeVec");
        gate.observeBatch(safeVec, null, safeVals.length);
        expect(gate.ready).toBe(true);
        const out = new Uint16Array(10);
        const kept = gate.filter(safeVec, null, safeVals.length, out);
        // Must reject rows strictly worse than the 5th-best value in batch 1!
        expect(kept).toBeLessThan(safeVals.length);
        expect(kept).toBeGreaterThanOrEqual(5);

        // Transition to wide BigInt64Array batch: heap disables cleanly and exact 64-bit accepts() keeps extreme values.
        const wideVals = [-(1n << 60n), 0n, 1n << 60n, null];
        const [wideBatch] = batchesOf(
          [BIG],
          wideVals.map((v) => [v]),
          {
            int64: "int64",
            batchRows: 4,
          },
        );
        const wideVec = wideBatch?.columns[0];
        if (!wideVec) throw new Error("missing wideVec");
        gate.observeBatch(wideVec, null, wideVals.length);
        const wideKept = gate.filter(wideVec, null, wideVals.length, out);
        const wideRows = [...out.subarray(0, wideKept)];
        if (direction === "asc") expect(wideRows).toContain(0);
        else expect(wideRows).toContain(2);
        if (nulls === "first") expect(wideRows).toContain(3);
      }

    // 2. Float64 NaN + NULLS FIRST saturation + DESC NaN saturation + ties
    const nanGate = new FirstKeyThreshold(
      { column: 0, direction: "desc", nulls: "last", collation: null },
      2,
    );
    const [nanBatch] = batchesOf([DBL], [[1.0], [NaN], [Infinity], [NaN], [-Infinity], [null]], {
      batchRows: 6,
    });
    const nanVec = nanBatch?.columns[0];
    if (!nanVec) throw new Error("missing nanVec");
    nanGate.observeBatch(nanVec, null, 6);
    expect(nanGate.ready).toBe(true);
    const nanOut = new Uint16Array(6);
    const nanKept = nanGate.filter(nanVec, null, 6, nanOut);
    // Only the two NaNs can match/tie NaN DESC NULLS LAST!
    expect([...nanOut.subarray(0, nanKept)]).toEqual([1, 3]);

    // 3. End-to-end Top-N rejects rows on batch 1 before storing them
    const random = mulberry32(42);
    const data: Row[] = Array.from({ length: 2048 }, (_, i) => [
      BigInt(i),
      Math.floor(random() * 1_000_000) / 100,
      `p-${String(i)}`,
    ]);
    const topTypes: PhysicalType[] = [BIG, DBL, TEXT];
    const topKeys: SortColumn[] = [
      { column: 1, direction: "desc", nulls: "last", collation: null },
      { column: 0, direction: "asc", nulls: "last", collation: null },
    ];
    const res = await runSort(topTypes, topKeys, data, { limit: 50, offset: 0 });
    expect(res.profile.rejected).toBeGreaterThan(1900);
    checkOrder(
      topTypes,
      topKeys,
      data,
      res.rows,
      [...data].sort(oracleCompare(topTypes, topKeys)).slice(0, 50),
    );
  });

  it("omits duplicate normalized keys on spilled runs and breaks >16-byte prefix ties accurately", async () => {
    const types: PhysicalType[] = [INT, TEXT];
    const keys: SortColumn[] = [
      { column: 1, direction: "desc", nulls: "first", collation: null },
      { column: 0, direction: "asc", nulls: "last", collation: null },
    ];
    const prefix = "p".repeat(32);
    const tail = "q".repeat(260);
    const data: Row[] = Array.from({ length: 2400 }, (_, i) => [
      i,
      i % 17 === 0 ? null : `${prefix}${String(i % 200).padStart(4, "0")}${tail}`,
    ]);
    const res = await runSort(types, keys, data, { tight: 256 * 1024 });
    expect(res.profile.spilledBytes).toBeGreaterThan(0);
    checkOrder(types, keys, data, res.rows, [...data].sort(oracleCompare(types, keys)));
    // Raw text is ~700 KiB; omitting the duplicate normalized key keeps spilled bytes well below 2x raw.
    expect(res.profile.spilledBytes).toBeLessThan(1_150_000);
  });

  it("batches spilled GroupTopKOperator merged output across partitions and tied rank runs (C6)", async () => {
    const types: PhysicalType[] = [INT, INT, TEXT];
    const keys: SortColumn[] = [{ column: 1, direction: "asc", nulls: "last", collation: null }];
    // Interleaved partitions and ties across multiple spilled runs force range boundaries inside
    // tied peer runs and across partition boundaries.
    const rows: Row[] = Array.from({ length: 6_000 }, (_, i) => [
      (i * 37) % 12,
      (i * 13) % 7,
      `${"p".repeat(120)}${String(i)}`,
    ]);
    for (const ranking of ["row_number", "rank"] as const) {
      const minimum = sortMinimumBytes(types);
      const cap = Math.max(
        minimum + 192 * 1024 + (1 << 20),
        Math.ceil(((minimum + 192 * 1024) * 8) / 7),
      );
      const governor = new Governor(cap);
      const spill = new MemorySpillService();
      const grant = await governor.admit({ label: "sort", minimumBytes: minimum, spillable: true });
      const sink = new CollectSink(3);
      const op = new GroupTopKOperator(
        { types, partitionBy: [0], orderBy: keys, k: 250, ranking },
        { grant, spill, queryId: 9 },
        sink,
      );
      await drive(new ArraySource(batchesOf(types, rows, { batchRows: 512 })), op);
      await op.closed;
      expect(op.profile.runs).toBeGreaterThanOrEqual(2);
      expect(governor.usedBytes).toBe(0);
      expect(spill.bytesInUse).toBe(0);

      // Compute exact expected (partition, key, rank) multiset.
      const byPart = new Map<number, Row[]>();
      for (const r of rows) {
        const p = r[0] as number;
        let list = byPart.get(p);
        if (!list) {
          list = [];
          byPart.set(p, list);
        }
        list.push(r);
      }
      const expected: string[] = [];
      for (const list of byPart.values()) {
        list.sort((a, b) => (a[1] as number) - (b[1] as number));
        let rn = 0,
          rk = 1;
        for (let i = 0; i < list.length; i++) {
          const curRow = list[i];
          const prevRow = i > 0 ? list[i - 1] : undefined;
          if (curRow === undefined) continue;
          if (prevRow !== undefined && curRow[1] !== prevRow[1]) rk = rn + 1;
          rn++;
          const v = ranking === "rank" ? rk : rn;
          if (v <= 250) expected.push(`${String(curRow[0])}:${String(curRow[1])}:${String(v)}`);
        }
      }
      const actual = sink.rows.map((r) => `${String(r[0])}:${String(r[1])}:${String(r[3])}`);
      expect(actual.sort()).toEqual(expected.sort());
    }
  });

  it("sets spilled top-N threshold at the k-th row, not k-1 (kills D5 keep-2 mutant)", async () => {
    // Batch 1 has 4 small keys (1..4) and the rest >= 1000, so the 5th-best key is 1000 while the
    // 4th-best is 4. Reclaiming spills run 1 and captures the threshold at `ids[keep - 1]` (1000).
    // Batch 2 delivers key 500 (strictly between 4 and 1000): mutating `keep - 1` to `keep - 2`
    // tightens the threshold to 4, falsely rejects 500, and outputs 1000 instead of 500.
    const runCase = async (
      types: readonly PhysicalType[],
      keys: readonly SortColumn[],
      batch1: readonly Row[],
      batch2: readonly Row[],
      expectedKeys: ReadonlyArray<number | string>,
    ) => {
      const minimum = sortMinimumBytes(types);
      const governor = new Governor(minimum + (8 << 20));
      const spill = new MemorySpillService();
      const grant = await governor.admit({ label: "sort", minimumBytes: minimum, spillable: true });
      const sink = new CollectSink();
      const op = new SortOperator(
        { types, keys, limit: 5, offset: 0, withTies: false },
        { grant, spill, queryId: 11 },
        sink,
      );
      for (const batch of batchesOf(types, batch1, { batchRows: 512 })) {
        if (op.push(batch) === "blocked") await op.ready();
      }
      // Force `#spillRun()` before batch 2 arrives so the spilled threshold gate governs batch 2.
      const peer = await governor.admit({ label: "peer", minimumBytes: 1 << 20, spillable: true });
      try {
        if (peer.reclaimRoom === undefined) throw new TypeError("spillable grant can reclaim");
        await peer.reclaimRoom(governor.capBytes - governor.usedBytes + (1 << 20));
      } finally {
        peer.close();
      }
      expect(op.profile.runs).toBeGreaterThanOrEqual(1);
      for (const batch of batchesOf(types, batch2, { batchRows: 512 })) {
        if (op.push(batch) === "blocked") await op.ready();
      }
      await op.finish();
      await op.closed;
      expect(governor.usedBytes).toBe(0);
      expect(spill.bytesInUse).toBe(0);
      expect(sink.rows.map((r) => r[0])).toEqual(expectedKeys);
    };

    const pad = "w".repeat(180);
    await runCase(
      [INT, TEXT],
      [{ column: 0, direction: "asc", nulls: "last", collation: null }],
      [
        [1, pad],
        [2, pad],
        [3, pad],
        [4, pad],
        ...Array.from({ length: 50 }, (_, i): Row => [1000 + i, `${pad}${String(i)}`]),
      ],
      [
        [500, `${pad}target`],
        [2000, `${pad}tail`],
      ],
      [1, 2, 3, 4, 500],
    );

    const longPrefix = "k".repeat(24);
    const fmt = (n: number) => `${longPrefix}${String(n).padStart(6, "0")}`;
    await runCase(
      [TEXT, TEXT],
      [{ column: 0, direction: "asc", nulls: "last", collation: null }],
      [
        [fmt(1), pad],
        [fmt(2), pad],
        [fmt(3), pad],
        [fmt(4), pad],
        ...Array.from({ length: 50 }, (_, i): Row => [fmt(1000 + i), `${pad}${String(i)}`]),
      ],
      [
        [fmt(500), `${pad}target`],
        [fmt(2000), `${pad}tail`],
      ],
      [fmt(1), fmt(2), fmt(3), fmt(4), fmt(500)],
    );
  });
});
