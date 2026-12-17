/**
 * Regression tests for the hot loops of an inner hash join whose residual is one comparison of a
 * probe column with a build column (`a.k = b.k AND a.x < b.x`).
 *
 * Such a join decides the residual while it produces candidate pairs, so the residual callback
 * never runs. Two loops do that:
 * - the linked walk, which follows each key's chain through the build rows and keeps a pair by
 *   advancing the output cursor by the comparison's result (no branch on the data);
 * - the packed sweep, which reads the same candidates from contiguous `(build row, operand)`
 *   entries. The join packs a build only when its chains are long and scattered, and only after
 *   the probe has scanned enough candidates to pay for it; `chainPacking` is the test seam that
 *   forces either loop.
 *
 * The law in every test is an independent reference written here from the SQL rule, not the
 * engine's own output: PostgreSQL's comparison (NaN equals NaN and sorts above every other float,
 * -0 equals 0), and an inner join never matches a NULL key or keeps a pair whose residual is NULL.
 */
import { describe, expect, it, vi } from "vitest";
import {
  HashJoin,
  hashJoinMinimumBytes,
  type HashJoinContext,
  type HashJoinSpec,
} from "../exec/join.js";
import {
  F32,
  F64,
  I32,
  I64,
  batchOf,
  cmp,
  col,
  numbers,
  valueAt,
} from "../exec/kernels/test-support.js";
import type { Operator, PushResult } from "../exec/pipeline.js";
import { Governor } from "../memory/governor.js";
import { MemorySpillService } from "../spill/memory-spill.js";
import type { PhysicalType } from "../types.js";
import { BATCH_ROWS, type Batch, type Selection, type Vector } from "../vector/vector.js";

// Each test runs a matrix of joins; the heaviest takes a few seconds alone and several times
// that under coverage or a loaded machine.
vi.setConfig({ testTimeout: 180_000 });

type Cmp = "=" | "<>" | "<" | "<=" | ">" | ">=";
type Policy = NonNullable<HashJoinContext["chainPacking"]>;
const CMPS: readonly Cmp[] = ["=", "<>", "<", "<=", ">", ">="];

/** PostgreSQL order: NaN equals NaN and is above every other value; -0 equals 0. */
function order(x: number, y: number): number {
  if (Number.isNaN(x)) return Number.isNaN(y) ? 0 : 1;
  if (Number.isNaN(y)) return -1;
  return x < y ? -1 : x > y ? 1 : 0;
}

function holds(op: Cmp, x: number, y: number): boolean {
  const o = order(x, y);
  switch (op) {
    case "=":
      return o === 0;
    case "<>":
      return o !== 0;
    case "<":
      return o < 0;
    case "<=":
      return o <= 0;
    case ">":
      return o > 0;
    case ">=":
      return o >= 0;
  }
}

function columnOf(batch: Batch, index: number): Vector {
  const column = batch.columns[index];
  if (column === undefined) throw new Error(`Expected column ${String(index)}`);
  return column;
}

function selectionOf(rows: readonly number[]): Selection {
  return { rows: Uint16Array.from(rows), count: rows.length };
}

const FLOATS = [-Infinity, -2.5, -0, 0, 1, 1.5, 3, Infinity, NaN];
const INTS = [-7, -1, 0, 1, 2, 5, 1000];
const WIDE = [-(2 ** 40), -1, 0, 1, 2 ** 40, 2 ** 52];

interface Layout {
  readonly name: string;
  readonly type: PhysicalType;
  readonly domain: readonly number[];
  /** Bytes of one packed operand; 0 when the layout has no packed sweep. */
  readonly packedValueBytes: number;
}

const LAYOUTS: readonly Layout[] = [
  { name: "float64", type: F64, domain: FLOATS, packedValueBytes: 8 },
  { name: "float32", type: F32, domain: FLOATS, packedValueBytes: 0 },
  { name: "int32", type: I32, domain: INTS, packedValueBytes: 4 },
  { name: "int64", type: I64, domain: WIDE, packedValueBytes: 8 },
];

const PROBE_ROWS = 2 * BATCH_ROWS;
/** Pair ids are `probe id × PAIR_BASE + build id`. */
const PAIR_BASE = 65_536;

interface JoinCase {
  readonly label: string;
  readonly layout: Layout;
  readonly op: Cmp;
  readonly buildRows: number;
  /** The join key of a build row and of a probe row (null: a NULL key, which matches nothing). */
  readonly buildKey: (bid: number) => number | null;
  readonly probeKey: (pid: number) => number | null;
  /** NULL operands on both sides, with a value in the dead slot that would pass. */
  readonly nullOperands?: boolean;
  readonly probeRows?: number;
  /** Probe batches carry a selection (two rows in three). */
  readonly selected?: boolean;
  readonly policy?: Policy;
  /** A governor with 64 KiB of growth beyond the join's minimum (default: ample room). */
  readonly tight?: boolean;
  /** The grant refuses every allocation of exactly this size. */
  readonly refuseBytes?: number;
  /** Some pair must match (default true). */
  readonly expectPairs?: boolean;
}

interface JoinRun {
  readonly pairs: number;
  /** Calls of the row-at-a-time residual. */
  readonly filterCalls: number;
  readonly packedBytes: number;
  readonly spilledBytes: number;
  /** Bytes a full packing of this build is charged: start offsets, rows and operands. */
  readonly packableBytes: number;
  readonly refused: number;
  /** Allocations of exactly `packableBytes` the grant saw. */
  readonly packAllocations: number;
}

const operandIsNull = (side: "probe" | "build", id: number): boolean =>
  side === "probe" ? id % 13 === 5 : id % 11 === 3;

/**
 * Runs one inner join `probe.key = build.key AND probe.value OP build.value` through `HashJoin`
 * and checks its pairs against the reference, each pair carrying its own rows' values.
 */
async function runJoin(options: JoinCase): Promise<JoinRun> {
  const { label, layout, op, buildRows, buildKey, probeKey } = options;
  const { type, domain } = layout;
  const probeRows = options.probeRows ?? PROBE_ROWS;
  const nullOperands = options.nullOperands === true;
  const valueOf = (side: "probe" | "build", id: number): number | null =>
    nullOperands && operandIsNull(side, id)
      ? null
      : (domain[(id * (side === "probe" ? 7 : 5) + 1) % domain.length] ?? 0);
  // What sits in a NULL operand's slot: a value that passes against most of the domain.
  const garbage = op === "<" || op === "<=" ? Math.min(...INTS) : Math.max(...INTS);
  let filterCalls = 0;
  const spec: HashJoinSpec = {
    kind: "inner",
    probeTypes: [I32, type, I32],
    buildTypes: [I32, type, I32],
    probeKeys: [0],
    buildKeys: [0],
    nullSafe: [false],
    residual: {
      expr: cmp(op, col(1, type), col(4, type)),
      // The row-at-a-time residual: correct, and counted, since these shapes must not need it.
      filter(batch: Batch, out: Selection): Selection {
        filterCalls++;
        const selection = batch.selection;
        const n = selection === null ? batch.length : selection.count;
        let count = 0;
        for (let k = 0; k < n; k++) {
          const row = selection === null ? k : (selection.rows[k] ?? 0);
          const x = valueAt(columnOf(batch, 1), row);
          const y = valueAt(columnOf(batch, 4), row);
          if (x !== null && y !== null && holds(op, Number(x), Number(y))) out.rows[count++] = row;
        }
        out.count = count;
        return out;
      },
    },
    publishes: [],
  };
  const minimum = hashJoinMinimumBytes(spec);
  // Tight: cap − reserve leaves the grant 64 KiB to grow (the reserve is 1 MiB or an eighth).
  const governor = new Governor(
    options.tight === true
      ? Math.max(minimum + (1 << 20) + 65_536, Math.ceil(((minimum + 65_536) * 8) / 7))
      : Math.max(minimum + (8 << 20), 32 << 20),
  );
  const spill = new MemorySpillService();
  const admitted = await governor.admit({ label, minimumBytes: minimum, spillable: true });
  let entries = 0;
  for (let bid = 0; bid < buildRows; bid++) if (valueOf("build", bid) !== null) entries++;
  const packableBytes =
    layout.packedValueBytes === 0
      ? 0
      : (buildRows + 1) * 4 + entries * (4 + layout.packedValueBytes);
  let refused = 0;
  let packAllocations = 0;
  // The join's grant, refusing one allocation size and counting the packed chains' charge.
  const grant = new Proxy(admitted, {
    get(target, property): unknown {
      if (property === "allocate")
        return (bytes: number): boolean => {
          if (bytes === options.refuseBytes) {
            refused++;
            return false;
          }
          if (bytes === packableBytes && target.allocate(bytes)) {
            packAllocations++;
            return true;
          }
          return target.allocate(bytes);
        };
      const value: unknown = Reflect.get(target, property, target);
      return typeof value === "function"
        ? (value as (...args: unknown[]) => unknown).bind(target)
        : value;
    },
  });
  const pairs: number[] = [];
  const sink: Operator = {
    push(batch: Batch): PushResult {
      const selection = batch.selection;
      const count = selection === null ? batch.length : selection.count;
      for (let k = 0; k < count; k++) {
        const row = selection === null ? k : (selection.rows[k] ?? 0);
        const pid = valueAt(columnOf(batch, 2), row) as number;
        const bid = valueAt(columnOf(batch, 5), row) as number;
        const x = valueAt(columnOf(batch, 1), row);
        const y = valueAt(columnOf(batch, 4), row);
        // Each emitted pair carries its own rows' keys and (never NULL) operands.
        if (
          valueAt(columnOf(batch, 0), row) !== probeKey(pid) ||
          valueAt(columnOf(batch, 3), row) !== buildKey(bid) ||
          x === null ||
          y === null ||
          !Object.is(Number(x), valueOf("probe", pid)) ||
          !Object.is(Number(y), valueOf("build", bid))
        )
          throw new Error(`${label}: pair (${String(pid)}, ${String(bid)}) has foreign values`);
        pairs.push(pid * PAIR_BASE + bid);
      }
      return "ready";
    },
    ready: () => Promise.resolve(),
    finish: () => undefined,
    abort: () => undefined,
  };
  const join = new HashJoin(spec, {
    grant,
    spill,
    queryId: 1,
    ...(options.policy === undefined ? {} : { chainPacking: options.policy }),
  });
  const active: number[] = [];
  try {
    for (let from = 0; from < buildRows; from += BATCH_ROWS) {
      const ids = Array.from(
        { length: Math.min(BATCH_ROWS, buildRows - from) },
        (_, k) => from + k,
      );
      const batch = batchOf([
        numbers(I32, ids.map(buildKey), 1),
        numbers(
          type,
          ids.map((bid) => valueOf("build", bid)),
          garbage,
        ),
        numbers(I32, ids),
      ]);
      if (join.build.push(batch) === "blocked") await join.build.ready();
    }
    await join.build.finish();
    const probe = join.probe(sink);
    for (let from = 0; from < probeRows; from += BATCH_ROWS) {
      const ids = Array.from(
        { length: Math.min(BATCH_ROWS, probeRows - from) },
        (_, k) => from + k,
      );
      const rows =
        options.selected === true ? ids.map((_, k) => k).filter((k) => k % 3 !== 1) : null;
      for (const k of rows ?? ids.map((_, k) => k)) active.push(from + k);
      const batch = batchOf(
        [
          numbers(I32, ids.map(probeKey), 1),
          numbers(
            type,
            ids.map((pid) => valueOf("probe", pid)),
            garbage,
          ),
          numbers(I32, ids),
        ],
        rows === null ? null : selectionOf(rows),
      );
      if (probe.push(batch) === "blocked") await probe.ready();
    }
    await probe.finish();
  } finally {
    await join.closed;
    grant.close();
  }
  // Everything the join charged, the packed chains included, is given back.
  expect(governor.usedBytes, label).toBe(0);
  expect(spill.bytesInUse, label).toBe(0);
  const expected: number[] = [];
  const byKey = new Map<number, number[]>();
  for (let bid = 0; bid < buildRows; bid++) {
    const key = buildKey(bid);
    if (key === null) continue;
    const list = byKey.get(key);
    if (list === undefined) byKey.set(key, [bid]);
    else list.push(bid);
  }
  for (const pid of active) {
    const key = probeKey(pid);
    const x = valueOf("probe", pid);
    if (key === null || x === null) continue;
    for (const bid of byKey.get(key) ?? []) {
      const y = valueOf("build", bid);
      if (y !== null && holds(op, x, y)) expected.push(pid * PAIR_BASE + bid);
    }
  }
  if (options.expectPairs !== false) expect(expected.length, label).toBeGreaterThan(0);
  expect(Float64Array.from(pairs).sort(), label).toEqual(Float64Array.from(expected).sort());
  const profile = join.profile;
  return {
    pairs: pairs.length,
    filterCalls,
    packedBytes: profile.packedChainBytes ?? 0,
    spilledBytes: profile.spilledBytes,
    packableBytes,
    refused,
    packAllocations,
  };
}

/** Keys `bid % keys`: every key's rows are `keys` rows apart; probes hit all of them and miss a few. */
const spread = (keys: number): Pick<JoinCase, "buildKey" | "probeKey"> => ({
  buildKey: (bid) => bid % keys,
  probeKey: (pid) => (pid * 13 + 5) % (keys + 3),
});

/** As `spread`, with NULL keys on both sides. */
const spreadWithNullKeys = (keys: number): Pick<JoinCase, "buildKey" | "probeKey"> => ({
  buildKey: (bid) => (bid % 17 === 9 ? null : bid % keys),
  probeKey: (pid) => (pid % 19 === 7 ? null : (pid * 13 + 5) % (keys + 3)),
});

describe("inner hash join residual decided on candidate pairs", () => {
  it("matches the PostgreSQL comparison for every comparator, layout, build shape and probe shape", async () => {
    // One 2,048-row chunk or three; unique keys (one candidate a probe row) or chains of six.
    // Only the last shape is packed by itself: long chains whose rows are far apart (833 rows),
    // probed by several times as many candidates as the build has rows. Chains 250 rows apart
    // stay on the linked walk, as do unique keys.
    const shapes = [
      { name: "unique, one chunk", buildRows: 1500, keys: 1500, packs: false },
      { name: "chained, one chunk", buildRows: 1500, keys: 250, packs: false },
      { name: "unique, chunked", buildRows: 5000, keys: 5000, packs: false },
      { name: "chained, chunked", buildRows: 5000, keys: 833, packs: true },
    ];
    for (const layout of LAYOUTS) {
      for (const shape of shapes) {
        for (const selected of [false, true]) {
          for (const op of CMPS) {
            const label = `${layout.name} ${op} ${shape.name} selected=${String(selected)}`;
            const run = await runJoin({
              label,
              layout,
              op,
              buildRows: shape.buildRows,
              ...spread(shape.keys),
              selected,
            });
            expect(run.filterCalls, label).toBe(0);
            // The packed chains are charged exactly, or not at all.
            expect(run.packedBytes, label).toBe(shape.packs ? run.packableBytes : 0);
            expect(run.packAllocations, label).toBe(
              shape.packs && layout.packedValueBytes > 0 ? 1 : 0,
            );
          }
        }
      }
    }
  });

  it("gives the same pairs under every packing policy, with NULL keys and NULL operands on both sides", async () => {
    // 5,000 build rows in chains of six, 833 rows apart. NULL operands have no packed entry and
    // a NULL probe operand skips its chain; the dead slots hold a value that would pass.
    const policies: readonly Policy[] = ["never", "auto", "always", "eager"];
    for (const policy of policies) {
      for (const layout of LAYOUTS) {
        for (const op of CMPS) {
          for (const selected of [false, true]) {
            const label = `${policy} ${layout.name} ${op} nulls selected=${String(selected)}`;
            const run = await runJoin({
              label,
              layout,
              op,
              buildRows: 5000,
              ...spreadWithNullKeys(833),
              nullOperands: true,
              selected,
              policy,
            });
            expect(run.filterCalls, label).toBe(0);
            expect(run.packedBytes, label).toBe(policy === "never" ? 0 : run.packableBytes);
          }
        }
      }
    }
  });

  it("resumes long chains across output batches and the per-call candidate budget", async () => {
    // 40 build rows a key: one 2,048-row probe batch has 81,920 candidates, more than one call
    // may scan, and far more than one output batch holds. Under `auto` these chains (40 or 120
    // rows apart) stay on the linked walk; `eager` sweeps them packed from the first row.
    for (const policy of ["auto", "eager"] as const) {
      for (const layout of LAYOUTS) {
        for (const buildRows of [1600, 4800]) {
          for (const op of ["<", ">=", "<>", "="] as const) {
            const label = `${policy} ${layout.name} ${op} skewed build of ${String(buildRows)}`;
            const run = await runJoin({
              label,
              layout,
              op,
              buildRows,
              ...spread(buildRows / 40),
              policy,
            });
            expect(run.filterCalls, label).toBe(0);
            expect(run.packedBytes, label).toBe(policy === "eager" ? run.packableBytes : 0);
          }
        }
      }
    }
  });

  it("reads operands from build chunks when the build is too large to flatten", async () => {
    // Up to 32,768 build rows the join copies a non-null operand column into one array; a
    // larger build is read chunk by chunk (20 chunks here), by its own loops. Chains of five.
    for (const policy of ["never", "eager"] as const) {
      for (const layout of LAYOUTS) {
        for (const op of CMPS) {
          const label = `${policy} ${layout.name} ${op} 40,000 build rows`;
          const run = await runJoin({
            label,
            layout,
            op,
            buildRows: 40_000,
            ...spread(8000),
            policy,
          });
          expect(run.filterCalls, label).toBe(0);
          expect(run.packedBytes, label).toBe(policy === "eager" ? run.packableBytes : 0);
        }
      }
    }
  });

  it("walks and sweeps a heavy-hitter chain longer than an output batch", async () => {
    // Five build rows in six share key 0: a chain of 5,000, more than two output batches. The
    // other keys have chains of 20. Half the probe rows hit the heavy key.
    const buildRows = 6000;
    const heavy: Pick<JoinCase, "buildKey" | "probeKey"> = {
      buildKey: (bid) => (bid % 6 === 0 ? 1 + ((bid / 6) % 50) : 0),
      probeKey: (pid) => (pid % 2 === 0 ? 0 : 1 + (pid % 53)),
    };
    for (const nullOperands of [false, true]) {
      // `always` starts on the linked walk and packs once 6,000 candidates were scanned. That
      // point falls inside a heavy chain: the linked walk finishes that chain and the next probe
      // row is the first one swept. `eager` sweeps from the first row.
      for (const policy of ["never", "always", "eager"] as const) {
        for (const layout of LAYOUTS) {
          for (const op of ["<", "<>", "="] as const) {
            const label = `${policy} ${layout.name} ${op} heavy hitter nulls=${String(nullOperands)}`;
            const run = await runJoin({
              label,
              layout,
              op,
              buildRows,
              ...heavy,
              nullOperands,
              probeRows: 48,
              policy,
            });
            expect(run.filterCalls, label).toBe(0);
            expect(run.packedBytes, label).toBe(policy === "never" ? 0 : run.packableBytes);
            // More pairs than one output batch for the probe rows of the heavy key.
            expect(run.pairs, label).toBeGreaterThan(BATCH_ROWS);
          }
        }
      }
    }
  });

  it("falls back to the linked walk when the grant refuses the packed chains", async () => {
    for (const layout of LAYOUTS.filter((entry) => entry.packedValueBytes > 0)) {
      for (const op of ["<", "<>"] as const) {
        const base = {
          layout,
          op,
          buildRows: 5000,
          ...spreadWithNullKeys(833),
          nullOperands: true,
          policy: "eager",
        } as const;
        const packed = await runJoin({ ...base, label: `${layout.name} ${op} packed` });
        // The control: the chains are packed, charged once, exactly.
        expect(packed.packedBytes).toBe(packed.packableBytes);
        expect(packed.packAllocations).toBe(1);
        const label = `${layout.name} ${op} refused`;
        const refused = await runJoin({ ...base, label, refuseBytes: packed.packableBytes });
        // One refusal, no retry, no packed chains, the same pairs (checked in `runJoin`), and
        // still no row-at-a-time residual.
        expect(refused.refused, label).toBe(1);
        expect(refused.packedBytes, label).toBe(0);
        expect(refused.pairs, label).toBe(packed.pairs);
        expect(refused.filterCalls, label).toBe(0);
      }
    }
  });

  it("never packs a build that spilled", async () => {
    // 20,000 build rows do not fit in the 64 KiB the grant may grow: the build partitions to
    // spill and every partition is joined without packed chains, even under `eager`.
    for (const layout of LAYOUTS) {
      for (const op of ["<", "="] as const) {
        const label = `${layout.name} ${op} spilled`;
        const run = await runJoin({
          label,
          layout,
          op,
          buildRows: 20_000,
          ...spreadWithNullKeys(2500),
          nullOperands: true,
          policy: "eager",
          tight: true,
        });
        expect(run.spilledBytes, label).toBeGreaterThan(0);
        expect(run.packedBytes, label).toBe(0);
      }
    }
  });
});
