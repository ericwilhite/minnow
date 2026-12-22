/**
 * Replay of a crash tail through the native open (owner/native-boot.ts `openOwner`), over
 * generated tails, memory caps, competing memory and outcomes.
 *
 * Law: the governor contract (memory/governor.ts rules 2/4/5/7, PROPOSAL "One memory governor")
 * and docs/engine/memory.mdx "Opening after a crash": below the cap an open completes, waits for
 * a temporary holder (cancellable through the open's signal), or is refused with a typed 53200
 * (`ReplayMemoryError`) whose requirement N exceeds the capacity M it was measured against and is
 * a lower bound of what the open needs; never an untyped failure or a livelock. A refused,
 * cancelled or crashed open leaves the log as it was: every committed row opens at a larger cap.
 *
 * Reopens when it fits (review of #70): N is what the open needs, not a multiple of it. An
 * unpressured open at 256 MiB measures the exact peak: N's own sum (`WriteCredits.growTo`) with
 * what replay actually allocates in place of each step's charge. Every refusal's N is at most that
 * peak plus the stated slack (`slackBound`: one step's key batch and leaves) and one prepaid state
 * pin, and an open at the smallest cap whose ordinary capacity holds that much is never a replay
 * refusal (it opens, or the owner's fixed minimum is refused), unpressured or beside competition. Two tails aim at a charge past what replay allocates: one value of 12 to 15 MiB (one
 * resize of a fresh arena), and a small row after a memtable filled by rows or bytes (the full
 * memtable's arena is never grown).
 *
 * Tails are written through a `Harness` whose flushes never publish (`beforeFlushPublish`), so the
 * rows stay in the log, then abandoned as a crashed process abandons them. The native open runs on
 * its own governor; the test reaches that governor only to add a competing holder or a queued
 * admission once the write owner's minimum is granted, and to watch the replay's growth wait.
 */
import { orderedSlabBytes } from "../write/ordered-entries.js";
import fc from "fast-check";
import { afterEach, beforeEach, expect, it, vi } from "vitest";
import { createReach, REPLAY_ADMISSION_REACH } from "../../testing/reach.js";
import { committedSeeds, seedsFor } from "../../testing/seeds.js";
import { StorageCore } from "./storage-core.js";
import {
  replaySites,
  watchReplayAllocations,
  type AllocationWatch,
  type ReplayStep,
  type Unadmitted,
} from "./replay-allocations.js";
import { simDiskBytes } from "./replay-heap.js";
import { RECOVERY_SCAN_BYTES } from "../format/log-frame.js";
import { Governor, type Grant } from "../memory/governor.js";
import type { WritePath } from "../access/write-path.js";
import { MemoryAdmissionError } from "../memory-values.js";
import { ProtocolClient } from "../owner/client.js";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import { openOwner, type Owner } from "../owner/native-boot.js";
import { pinBytes } from "../storage/root-pins.js";
import { SimDisk, type SimBackend, type SimDiskOptions } from "../storage/sim-disk.js";
import type { PhysicalType } from "../types.js";
import { setInt128 } from "../vector/int128.js";
import {
  DecimalSpecial,
  type FlatVector,
  type Int128Values,
  type Int64Values,
} from "../vector/vector.js";
import { yieldTask } from "../task.js";
import { need } from "../write/bytes.js";
import { WriteCredits } from "../write/credits.js";
import { REPLAY_ACTIVITY, ReplayMemoryError, WritePathImpl } from "../write/engine.js";
import { ReplayReadBudget, type ReplayRetry } from "../write/replay-read-budget.js";
import {
  autocommit,
  batch,
  column,
  Harness,
  INT,
  ints,
  locators,
  rowsOf,
  tableInput,
  TEXT,
  texts,
  onGroupWait,
  powerLossImage,
  rules,
} from "../write/test-support.js";

const MiB = 1 << 20;
const BIGINT: PhysicalType = { kind: "int64" };
const INTERVAL: PhysicalType = { kind: "interval" };
const columnBatch = (columns: FlatVector[]) => ({
  columns,
  length: columns[0]?.length ?? 0,
  selection: null,
});
/** The replay's row growth (write/credits.ts `growTo` on the write path's row account). */
const GROWTH = "complete grow write path";

const SHAPES = [
  "rows",
  "wide",
  "commit",
  "deletes",
  "index",
  "indexRows",
  "indexWide",
  "staged",
  "keys",
  "gap",
  "huge",
  "afterFull",
  "alter",
  "sharedDeletes",
  "groups",
  "padIndex",
  "kitchen",
  "projection",
  "deleteIndexes",
  "memtableDeletes",
  "markGroups",
  "nullText",
  "tornTail",
  "intColumns",
] as const;
type Shape = (typeof SHAPES)[number];
/** none; a temporary holder that leaves at the replay's first row-growth wait; a queued
 * admission; or (round 8) a temporary holder that leaves on a timer, whatever the open waits for
 * then (a metadata wait, a flush after the open). */
type Pressure = "none" | "holder" | "queued" | "timed";
type Outcome = "complete" | "cancel" | "crash";

interface Case {
  readonly shape: Shape;
  /** Tail size class: about 2 MiB, or about 12 MiB (beyond the owner's idle forecasts). */
  readonly large: boolean;
  readonly capMiB: number;
  readonly pressure: Pressure;
  readonly outcome: Outcome;
  /** The "huge" tail's one value (MiB); 14 when absent. */
  readonly valueMiB?: number;
  /** The index tails' values (#70 round 5): one per row, few, or one for every row; or
   * (INDEX_BACKFILL_EXISTING_KEY_RECHARGE) `recurringKeys` of them in turn, so a backfill's later
   * chunks repeat the keys its first chunk stored. */
  readonly values?: "distinct" | "duplicate" | "identical" | "recurring";
  /** How many: up to 1,023, whose 4 KiB keys fill a key arena of up to 4 MiB, more than half (a
   * delta grows its arena by doubling); 511 fill 2 MiB to 2,563 bytes short. */
  readonly recurringKeys?: number;
  /** The "keys" tail's index (#70 round 5): its column count and type, and NULL keys. "nul" is
   * distinct text keys led by eight 0x00 bytes, which the key encoding escapes to two bytes each
   * (round 9: a step's upper bound must cover them). */
  readonly keyColumns?: number;
  readonly keyType?: "int" | "bigint" | "text" | "nul";
  readonly nullKeys?: boolean;
  /** The "timed" pressure's holder: it leaves after this many ms (round 8). */
  readonly holderMs?: number;
  /** The "groups" tail's stored groups (#70 round 7): rows per group, and each row's KiB. */
  readonly groupRows?: 1 | 8;
  readonly rowKiB?: 16 | 32;
  /** The "projection" tail (#70 round 9 review): a table of `width` columns still in memory,
   * and an index over `projected` of them. */
  readonly width?: 4 | 16 | 32;
  readonly projected?: number;
  /** The "memtableDeletes" and "markGroups" tails (#70 round 12 review, P1): the fraction of each
   * memtable's or durable group's rows deleted, plus one (just past a growth point). */
  readonly deleteFraction?: 0.25 | 0.5 | 0.75 | 1;
  /** The "nullText" tail (#70 round 12 review, P1): one text value of `textBytes` and NULLs in
   * one nullable step, the NULLs first or after it. */
  readonly textBytes?: number;
  readonly nullFirst?: boolean;
  /** The "tornTail" tail (#70 round 13 review, P1a): the share of one multipart transaction's
   * frames durable at the power loss, or null for the whole transaction, committed. */
  readonly tornFraction?: number | null;
  /** That transaction's values (MiB): the uncommitted tail's length is `tornFraction` of it. */
  readonly tornMiB?: 2 | 12 | 36;
  /** The "intColumns" tail (#70 round 13 review, P1b): BIGINT columns, rows, and how they are
   * stored: safe integers, one value past 2^53 in each column (widened), or a NULL in each. */
  readonly intColumns?: 16 | 128 | 512 | 1024;
  readonly intRows?: 1 | 64 | 2048;
  readonly intRepr?: "safe" | "widened" | "nullable";
  /** Their type (#70 round 16 review, P1): BIGINT, NUMERIC (NUMERIC(18,0) unless a coefficient
   * passes 64 bits), or INTERVAL (its micros widen as a BIGINT does). */
  readonly intType?: "bigint" | "numeric" | "interval";
  /** A widened NUMERIC's coefficient tier: past 2^53 (int64) or past 2^64 (128-bit limbs). A
   * stored coefficient is at most 128 bits (write/columns.ts `#putDecimal`). */
  readonly decimalTier?: "int64" | "int128";
  /** A NUMERIC column's last row is NaN (its specials array; after a widened first row when
   * there are rows after it). */
  readonly decimalSpecial?: boolean;
}

export type Reach = ReturnType<typeof createReach<(typeof REPLAY_ADMISSION_REACH)[number]>>;

type SimFileState = SimDisk["files"] extends Map<string, infer S> ? S : never;
type SimOp = SimFileState["pending"][number];

/** mulberry32, stream-identical to storage/sim-disk.ts `generator`. */
function simGenerator(seed: number): () => number {
  let state = seed >>> 0;
  return () => {
    state = (state + 0x6d2b79f5) >>> 0;
    let mixed = state;
    mixed = Math.imul(mixed ^ (mixed >>> 15), mixed | 1);
    mixed ^= mixed + Math.imul(mixed ^ (mixed >>> 7), mixed | 61);
    return ((mixed ^ (mixed >>> 14)) >>> 0) / 4_294_967_296;
  };
}

/**
 * Drop-in honest-flush `SimDisk` avoiding full-file copies (e.g. 1.47 MiB `space-meta`) on every
 * in-place write. Every buffer stays reachable via `disk.files` so `simDiskBytes(disk)` accounts
 * for it accurately, and `powerLoss()` is bit-for-bit identical to `SimDisk`.
 */
class FastSimDisk extends SimDisk {
  readonly #random: () => number;
  readonly #durableCap = new WeakMap<SimFileState, Uint8Array>();

  constructor(options: SimDiskOptions = {}) {
    if (options.flush === "lying") {
      throw new Error("FastSimDisk supports honest-flush runs only");
    }
    super(options);
    this.#random = simGenerator(options.seed ?? 1);
  }

  override powerLoss(): void {
    this.crashes += 1;
    const random = this.#random;
    for (const state of this.files.values()) {
      state.append = null;
      state.appendEnd = 0;
      let image = state.durable;
      let cap = this.#durableCap.get(state) ?? null;
      if (cap !== null && (cap.buffer !== image.buffer || image.byteOffset !== 0)) cap = null;
      const ensureCap = (needed: number): Uint8Array => {
        if (cap?.buffer !== image.buffer || image.byteOffset !== 0 || needed > cap.length) {
          const next = new Uint8Array(Math.max(needed, 4096, image.length * 2));
          next.set(image);
          cap = next;
          image = next.subarray(0, image.length);
        }
        return cap;
      };
      for (const op of state.pending) {
        const outcome = random();
        if (op.kind === "truncate") {
          if (outcome < 0.5) {
            const curLen = image.length;
            if (op.size > curLen) {
              const buf = ensureCap(op.size);
              buf.fill(0, curLen, op.size);
              image = buf.subarray(0, op.size);
            } else {
              image = image.subarray(0, op.size);
            }
          }
        } else if (outcome < 2 / 3) {
          const len = op.bytes.length;
          const end = op.at + len;
          const curLen = image.length;
          const nextLen = Math.max(end, curLen);
          const buf = ensureCap(nextLen);
          if (outcome < 1 / 3) {
            if (op.at > curLen) buf.fill(0, curLen, op.at);
            buf.set(op.bytes, op.at);
          } else {
            if (end > curLen) buf.fill(0, curLen, end);
            const sectors = Math.ceil(len / 512);
            const torn = Math.floor(random() * sectors);
            for (let sector = 0; sector < sectors; sector++) {
              const start = sector * 512;
              const sectorEnd = Math.min(len, start + 512);
              if (sector === torn) {
                const cut = start + Math.floor(random() * (sectorEnd - start));
                buf.set(op.bytes.subarray(start, cut), op.at + start);
              } else if (random() < 0.5) {
                buf.set(op.bytes.subarray(start, sectorEnd), op.at + start);
              }
            }
          }
          image = buf.subarray(0, nextLen);
        }
      }
      state.durable = image;
      state.current = image;
      if (cap !== null && cap.buffer === image.buffer && image.byteOffset === 0) {
        state.append = cap;
        state.appendEnd = image.length;
      }
      this.#durableCap.delete(state);
      state.pending = [];
      state.queued = [];
      for (const handle of state.handles) handle.dead = true;
      state.handles.clear();
    }
  }

  override step(state: SimFileState, operation: SimOp | null): void {
    this.steps++;
    if (operation === null) return;
    if (operation.kind === "write") {
      const end = operation.at + operation.bytes.length;
      const curLen = state.current.length;
      const nextLen = Math.max(end, curLen);
      let buf = state.append;
      if (
        state.current.buffer === state.durable.buffer ||
        buf?.buffer !== state.current.buffer ||
        state.current.byteOffset !== 0 ||
        end > buf.length
      ) {
        buf = new Uint8Array(Math.max(nextLen, 4096, curLen * 2));
        buf.set(state.current);
        state.append = buf;
      }
      if (operation.at > curLen) buf.fill(0, curLen, operation.at);
      buf.set(operation.bytes, operation.at);
      state.current = buf.subarray(0, nextLen);
      state.appendEnd = nextLen;
    } else {
      const size = operation.size;
      const curLen = state.current.length;
      let buf = state.append;
      if (
        state.current.buffer === state.durable.buffer ||
        buf?.buffer !== state.current.buffer ||
        state.current.byteOffset !== 0 ||
        size > buf.length
      ) {
        buf = new Uint8Array(Math.max(size, 4096));
        buf.set(state.current.subarray(0, Math.min(size, curLen)));
        state.append = buf;
      } else if (size > curLen) {
        buf.fill(0, curLen, size);
      }
      state.current = buf.subarray(0, size);
      state.appendEnd = size;
    }
    state.pending.push(operation);
  }

  override flushFile(state: SimFileState): void {
    this.step(state, null);
    if (state.pending.length === 0) return;
    let dBuf = state.durable;
    let dCap = this.#durableCap.get(state) ?? null;
    for (const op of state.pending) {
      if (op.kind === "write") {
        const end = op.at + op.bytes.length;
        const dLen = dBuf.length;
        const nextLen = Math.max(end, dLen);
        if (
          dCap?.buffer !== dBuf.buffer ||
          dBuf.byteOffset !== 0 ||
          dBuf.buffer === state.current.buffer ||
          end > dCap.length
        ) {
          dCap = new Uint8Array(Math.max(nextLen, 4096, dLen * 2));
          dCap.set(dBuf);
          this.#durableCap.set(state, dCap);
        }
        if (op.at > dLen) dCap.fill(0, dLen, op.at);
        dCap.set(op.bytes, op.at);
        dBuf = dCap.subarray(0, nextLen);
      } else {
        const size = op.size;
        const dLen = dBuf.length;
        if (
          dCap?.buffer !== dBuf.buffer ||
          dBuf.byteOffset !== 0 ||
          dBuf.buffer === state.current.buffer ||
          size > dCap.length
        ) {
          dCap = new Uint8Array(Math.max(size, 4096));
          dCap.set(dBuf.subarray(0, Math.min(size, dLen)));
          this.#durableCap.set(state, dCap);
        } else if (size > dLen) {
          dCap.fill(0, dLen, size);
        }
        dBuf = dCap.subarray(0, size);
      }
    }
    state.durable = dBuf;
    state.pending = [];
  }
}

interface CompactTable {
  readonly size: number;
  readonly denseMax?: number;
  readonly get: (id: number) => string | number | null | undefined;
}
/** Table id → expected rows (either a Map or a compact zero-GC verifier). */
type Model = Map<number, Map<number, string | null> | CompactTable>;
/** Table id → expected full row verifier (zero-GC during exactPeak). */
interface CompactFull {
  readonly size: number;
  readonly getRow: (id: number) => readonly unknown[] | undefined;
}
type Full = Map<number, Map<number, readonly unknown[]> | CompactFull>;
/** SQL the admitted owner must answer with exactly `rows` (each cell as a string, or null). */
interface Lookup {
  readonly sql: string;
  readonly params: readonly string[];
  readonly rows: unknown[][];
}

/** A BIGINT vector: safe integers, or with any BigInt the wide representation. */
function int64s(values: ReadonlyArray<number | bigint | null>): FlatVector {
  const nulls = values.some((value) => value === null);
  const validity = nulls ? new Uint32Array(Math.ceil(values.length / 32)) : null;
  values.forEach((value, k) => {
    if (validity !== null && value !== null)
      validity[k >>> 5] = (validity[k >>> 5] ?? 0) | (1 << (k & 31));
  });
  const wide = values.some((value) => typeof value === "bigint");
  return {
    form: "flat",
    type: BIGINT,
    length: values.length,
    validity,
    data: {
      layout: "int64",
      values: wide
        ? { repr: "int64", values: BigInt64Array.from(values, (value) => BigInt(value ?? 0)) }
        : { repr: "safe", values: Float64Array.from(values, (value) => Number(value ?? 0)) },
    },
  };
}

const value = (id: number, bytes: number) => String(id).padEnd(bytes, "x");

/** A NUMERIC vector at scale 0: the coefficients' smallest tier (vector.ts), NaN for "NaN". */
function numerics(type: PhysicalType, values: ReadonlyArray<number | bigint | "NaN" | null>) {
  const nulls = values.some((v) => v === null);
  const validity = nulls ? new Uint32Array(Math.ceil(values.length / 32)) : null;
  const big = values.map((v) =>
    typeof v === "number" ? BigInt(v) : typeof v === "bigint" ? v : 0n,
  );
  values.forEach((v, k) => {
    if (validity !== null && v !== null)
      validity[k >>> 5] = (validity[k >>> 5] ?? 0) | (1 << (k & 31));
  });
  const fits = (bits: bigint) => big.every((v) => v >= -(2n ** bits) && v < 2n ** bits);
  let coefficients: Int64Values | Int128Values;
  if (big.every((v) => v <= 2n ** 53n - 1n && v >= -(2n ** 53n - 1n)))
    coefficients = { repr: "safe", values: Float64Array.from(big, Number) };
  else if (fits(63n)) coefficients = { repr: "int64", values: BigInt64Array.from(big) };
  else {
    const limbs = new Uint32Array(4 * big.length);
    big.forEach((v, k) => {
      setInt128(limbs, k, v);
    });
    coefficients = { repr: "int128", limbs };
  }
  const specials = values.includes("NaN")
    ? Uint8Array.from(values, (v) => (v === "NaN" ? DecimalSpecial.nan : DecimalSpecial.finite))
    : null;
  const vector: FlatVector = {
    form: "flat",
    type,
    length: values.length,
    validity,
    data: { layout: "decimal", scale: 0, scales: null, coefficients, specials },
  };
  return vector;
}

/** An INTERVAL vector: months, days, and micros (safe, or with any BigInt the int64 form). */
function intervals(values: ReadonlyArray<readonly [number, number, number | bigint] | null>) {
  const nulls = values.some((v) => v === null);
  const validity = nulls ? new Uint32Array(Math.ceil(values.length / 32)) : null;
  values.forEach((v, k) => {
    if (validity !== null && v !== null)
      validity[k >>> 5] = (validity[k >>> 5] ?? 0) | (1 << (k & 31));
  });
  const wide = values.some((v) => typeof v?.[2] === "bigint");
  const vector: FlatVector = {
    form: "flat",
    type: INTERVAL,
    length: values.length,
    validity,
    data: {
      layout: "interval",
      months: Int32Array.from(values, (v) => v?.[0] ?? 0),
      days: Int32Array.from(values, (v) => v?.[1] ?? 0),
      micros: wide
        ? { repr: "int64", values: BigInt64Array.from(values, (v) => BigInt(v?.[2] ?? 0)) }
        : { repr: "safe", values: Float64Array.from(values, (v) => Number(v?.[2] ?? 0)) },
    },
  };
  return vector;
}

/**
 * Writes a tail of `shape` and abandons the path (a crashed process). Rows written before the
 * tail are flushed; the tail's are only in the log.
 */
async function writeTail(c: Case, reach: Reach) {
  let holding = false;
  // Small memtables where the shape needs freezes before its tail (row limits; bytes stay below).
  const memtableRows =
    c.shape === "kitchen"
      ? 64
      : c.shape === "groups"
        ? (c.groupRows ?? 8)
        : c.shape === "gap" || c.shape === "staged"
          ? 8
          : c.shape === "deletes"
            ? 64
            : c.shape === "markGroups"
              ? 65_536
              : c.shape === "afterFull" && !c.large
                ? 4
                : undefined;
  const h = new Harness("strict", "sim", memtableRows, new FastSimDisk(), {
    beforeFlushPublish: () => (holding ? new Promise<never>(() => undefined) : Promise.resolve()),
    logRecycleBytes: 1 << 30,
    merges: { mode: "off" },
  });
  /** "tornTail": the store as a power loss leaves it once the transaction's `at`-th frame is
   * durable (the frames before it too, none after), taken as the frame is appended. */
  const torn: { at: number; parts: number; image: SimDisk | null } = {
    at: 0,
    parts: 0,
    image: null,
  };
  if (c.shape === "tornTail") {
    const openSession = h.backend.open.bind(h.backend);
    h.backend.open = async (lease) => {
      const session = await openSession(lease);
      const append = session.appendLog.bind(session);
      session.appendLog = async (bytes) => {
        const offset = await append(bytes);
        if (torn.at > 0 && ++torn.parts === torn.at) {
          await session.flushLog();
          torn.image = powerLossImage(h.disk);
        }
        return offset;
      };
      return session;
    };
  }
  /** "tornTail": the store before the transaction (what the open must hold, and no more). */
  let reference: SimDisk | null = null;
  const path = await h.open();
  const model: Model = new Map();
  const full: Full = new Map();
  const lookups: Lookup[] = [];
  let written = 0;
  const create = async (name: string, wideKey = false) => {
    let id = 0;
    await autocommit(path, async (s) => {
      id =
        (
          await s.changeCatalog({
            kind: "createTable",
            table: tableInput(
              name,
              [column("id", INT, false), column("v", TEXT, false)],
              wideKey ? { primaryKey: [1] } : {},
            ),
          })
        ).id ?? 0;
    });
    model.set(id, new Map());
    return id;
  };
  // The index tails' values: distinct, seven of them, or one (#70 round 5); or recurring.
  const values = c.shape === "index" || c.shape === "indexRows" ? c.values : "distinct";
  const valueOf = (id: number, bytes: number) =>
    value(
      values === "identical"
        ? 0
        : values === "duplicate"
          ? id % 7
          : values === "recurring"
            ? id % (c.recurringKeys ?? 511)
            : id,
      bytes,
    );
  const insert = async (t: number, ids: number[], bytes: number, record = true) => {
    written += ids.length;
    await autocommit(path, (s) =>
      s.table(t).insert(batch(ints(ids), texts(ids.map((id) => valueOf(id, bytes)))), null),
    );
    if (record) {
      const m = need(model.get(t)) as Map<number, string | null>;
      for (const id of ids) m.set(id, valueOf(id, bytes));
    }
  };
  /** A table of (id, v) and `extra` columns, with an index over each of `indexed` (or one over
   * all of them, `composite`). */
  const createWith = async (
    name: string,
    extra: Array<ReturnType<typeof column>>,
    indexed: number[][],
  ) => {
    let t = 0;
    await autocommit(path, async (s) => {
      t =
        (
          await s.changeCatalog({
            kind: "createTable",
            table: tableInput(name, [column("id", INT, false), column("v", TEXT, false), ...extra]),
          })
        ).id ?? 0;
    });
    for (const [k, positions] of indexed.entries())
      await autocommit(path, async (s) => {
        await s.changeCatalog({
          kind: "createIndex",
          index: {
            name: `${name}_${String(k)}`,
            tableId: t,
            columnIds: positions.map((at) => need(path.catalog.table(t)?.columns[at]).id),
            unique: false,
            role: "secondary",
          },
        });
      });
    model.set(t, new Map());
    return t;
  };
  const total = c.large ? 12 * MiB : 2 * MiB;
  const range = (from: number, count: number) => Array.from({ length: count }, (_, k) => from + k);
  switch (c.shape) {
    case "rows": {
      // Multi-row commits of mid-size values over four tables: each memtable stays below its
      // byte limit, so none freezes (a freeze would start a flush, which this tail holds).
      const tables = [await create("a"), await create("b"), await create("c"), await create("d")];
      holding = true;
      const bytes = 16 * 1024;
      for (let k = 0; k * 32 * bytes < total; k++)
        await insert(need(tables[k % tables.length]), range(k * 32, 32), bytes);
      reach.reach("multi-row tail");
      break;
    }
    case "wide": {
      // Large varlen values in one commit: `projected` rows (1 to 4), one large value alone, or
      // several just past a power of two in one multi-row step (#70 round 11 review, P1: two
      // 4 MiB + 8 B values were quoted an 8 MiB arena the dense append never makes).
      const t = await create("w");
      holding = true;
      const rows = c.projected ?? 1;
      const bytes = rows === 1 ? (c.large ? 9 * MiB : 2 * MiB) : (c.large ? 4 * MiB : MiB) + 8;
      await insert(t, range(1, rows), bytes);
      reach.reach(rows === 1 ? "large value tail" : "large values in one step tail");
      break;
    }
    case "commit": {
      // One commit past 2,048 rows: several replay steps for one logged insert (at most 6 MiB, so
      // its memtable does not freeze).
      const t = await create("c");
      holding = true;
      const count = 3000;
      await insert(t, range(1, count), c.large ? 2048 : 64);
      reach.reach("multi-step commit tail");
      break;
    }
    case "deletes": {
      // Wide-keyed rows flushed first, then a tail of deletes only (tombstones with their keys).
      const t = await create("d", true);
      // Large: twice the other tails, so the tombstones' keys outgrow the owner's idle credit.
      const bytes = 8 * 1024;
      const count = Math.floor((c.large ? 2 * total : total) / bytes);
      for (let from = 0; from < count; from += 64)
        await insert(t, range(from, Math.min(64, count - from)), bytes);
      // A row past them freezes the last full memtable: every row above is flushed, this one not.
      await insert(t, [-1], bytes);
      await path.quiesce();
      const view = path.pin();
      const located: number[] = [];
      try {
        const table = view.internalTable(t);
        for (const segment of table.segments)
          if (segment.kind !== "memory")
            for (let position = 0; position < segment.rowCount; position++)
              located.push(segment.index * 65_536 + position);
      } finally {
        view.release();
      }
      expect(located.length, "every row flushed before the deletes").toBe(count);
      holding = true;
      for (let from = 0; from < located.length; from += 128)
        await autocommit(path, (s) =>
          s.table(t).delete(batch(locators(located.slice(from, from + 128), t)), null),
        );
      const m = need(model.get(t)) as Map<number, string | null>;
      for (let id = 0; id < count; id++) m.delete(id);
      reach.reach("delete-only tail");
      break;
    }
    case "index":
    case "indexRows": {
      // Rows flushed, then CREATE INDEX in the tail: replay backfills it from the stored rows.
      // indexRows (#70 round 4): then rows in the same tail. The backfill fills a new, empty
      // memtable by its key deltas (past its byte limit when large: 13 MiB of keys), and the rows
      // land in that memtable. Its entry count is a power of two, so its key delta's arrays are
      // exactly full and double for the rows.
      const t = await create("i");
      const bytes = c.shape === "indexRows" ? 100 : 4 * 1024;
      const count =
        c.shape === "indexRows" ? (c.large ? 131_072 : 16_384) : Math.floor(total / bytes);
      const per = bytes < 1024 ? 2048 : 256;
      for (let from = 0; from < count; from += per)
        await insert(t, range(from, Math.min(per, count - from)), bytes, false);
      await path.quiesce();
      // The log holds the tail alone: the stored rows' commits are recycled.
      if (c.shape === "indexRows") await path.recycleLog();
      holding = true;
      await autocommit(path, async (s) => {
        await s.changeCatalog({
          kind: "createIndex",
          index: {
            name: "i_v",
            tableId: t,
            columnIds: [need(path.catalog.table(t)?.columns[1]).id],
            unique: false,
            role: "secondary",
          },
        });
      });
      if (values === "duplicate") reach.reach("duplicate index values");
      if (values === "identical") reach.reach("identical index values");
      // A large tail is 3,072 rows (more than a backfill chunk's 2,048), its first segment more
      // than the 1,023 keys: the first chunk stores every key, a later one only repeats them.
      if (values === "recurring" && c.shape === "index" && c.large) {
        reach.reach("backfill chunk repeating stored keys");
        if ((c.recurringKeys ?? 511) * (bytes + 3) > MiB)
          reach.reach("backfill chunk repeating a stored key arena past 1 MiB");
      }
      if (c.shape === "indexRows") {
        // One commit: a second would find the backfilled memtable holding rows and full,
        // freeze it, and wait for a flush this tail holds.
        await insert(t, range(1_000_000, 2048), bytes, false);
        // Large: 13 MiB of 100-byte keys, past the memtable's 8 MiB.
        if (c.large) reach.reach("index build then rows tail");
        model.set(t, {
          size: count + 2048,
          get: (id) =>
            (id >= 0 && id < count) || (id >= 1_000_000 && id < 1_002_048)
              ? valueOf(id, bytes)
              : undefined,
        });
      } else {
        reach.reach("index backfill tail");
        model.set(t, {
          size: count,
          denseMax: count,
          get: (id) => (id >= 0 && id < count ? valueOf(id, bytes) : undefined),
        });
      }
      break;
    }
    case "indexWide": {
      // #70 round 5's P1: w(id, n INT, v TEXT), 2,048 rows of one wide value, the same for every
      // row, flushed and recycled from the log; the tail is CREATE INDEX ON w(n). The backfill's
      // reads are refused by the chunk reader's directory charge (PageBudgetError), which replay
      // retries with its need admitted, as an extent read's refusal (at 64 and 96 MiB it escaped
      // untyped). The model compares n (the second column) for this table.
      const bytes = c.large ? 64 * 1024 : 8 * 1024;
      const wide = "w".repeat(bytes);
      const wideVec = texts(Array.from({ length: 32 }, () => wide));
      let t = 0;
      await autocommit(path, async (s) => {
        t =
          (
            await s.changeCatalog({
              kind: "createTable",
              table: tableInput("w", [
                column("id", INT, false),
                column("n", INT, false),
                column("v", TEXT, false),
              ]),
            })
          ).id ?? 0;
      });
      for (let from = 0; from < 2048; from += 32) {
        const ids = range(from, 32);
        written += ids.length;
        await autocommit(path, (s) =>
          s.table(t).insert(batch(ints(ids), ints(ids.map((id) => id * 7)), wideVec), null),
        );
      }
      model.set(t, {
        size: 2048,
        denseMax: 2048,
        get: (id) => (id >= 0 && id < 2048 ? id * 7 : undefined),
      });
      await path.quiesce();
      await path.recycleLog();
      holding = true;
      await autocommit(path, async (s) => {
        await s.changeCatalog({
          kind: "createIndex",
          index: {
            name: "w_n",
            tableId: t,
            columnIds: [need(path.catalog.table(t)?.columns[1]).id],
            unique: false,
            role: "secondary",
          },
        });
      });
      reach.reach("wide rows index backfill");
      break;
    }
    case "staged": {
      // #70 round 5: a committed large transaction whose staged groups were never folded (its
      // flushes are held): replay makes a staged memtable per group, with a key delta per index.
      const indexes = c.large ? 12 : 4;
      const t = await createWith(
        "p",
        Array.from({ length: indexes }, (_, k) => column(`n${String(k)}`, INT, false)),
        Array.from({ length: indexes }, (_, k) => [2 + k]),
      );
      holding = true;
      const rows = c.large ? 8000 : 1000;
      const tx = await path.begin();
      for (let from = 0; from < rows; from += 500) {
        const s = tx.statement({ rules });
        const ids = range(from, Math.min(500, rows - from));
        await s
          .table(t)
          .insert(
            columnBatch([
              ints(ids),
              texts(ids.map((id) => value(id, 200))),
              ...Array.from({ length: indexes }, (_, k) =>
                ints(ids.map((id) => (id * (k + 3)) % 9973)),
              ),
            ]),
            null,
          );
        await s.end();
      }
      await (
        await tx.commit(null)
      ).durable;
      written += rows;
      model.set(t, {
        size: rows,
        denseMax: rows,
        get: (id) => (id >= 0 && id < rows ? value(id, 200) : undefined),
      });
      if ((path.state().root.tables.find((table) => table.tableId === t)?.staged.length ?? 0) > 0)
        reach.reach("staged commit tail");
      break;
    }
    case "keys": {
      // #70 round 5: a composite index of narrow keys, `keyColumns` columns of one type, each
      // value shared by eight rows, with NULL keys when asked.
      const n = c.keyColumns ?? 3;
      const type = c.keyType ?? "int";
      const physical = type === "int" ? INT : type === "bigint" ? BIGINT : TEXT;
      const text = (value: number | null) =>
        value === null
          ? null
          : type === "nul"
            ? `${"\0".repeat(8)}${String(value)}`
            : String(value);
      const nullable = c.nullKeys === true;
      const t = await createWith(
        "k",
        Array.from({ length: n }, (_, k) => column(`k${String(k)}`, physical, nullable)),
        [Array.from({ length: n }, (_, k) => 2 + k)],
      );
      holding = true;
      const rows = c.large ? 16_384 : 4096;
      // Keys with 0x00 bytes are distinct, so a step's bound has no shared keys to spare.
      const key = (id: number, k: number) =>
        nullable && (id + k) % 5 === 0 ? null : (type === "nul" ? id : id >> 3) * (k + 1);
      for (let from = 0; from < rows; from += 2048) {
        const ids = range(from, 2048);
        const keys = Array.from({ length: n }, (_, k) =>
          physical === TEXT
            ? texts(ids.map((id) => text(key(id, k))))
            : ints(
                ids.map((id) => key(id, k)),
                physical,
              ),
        );
        written += ids.length;
        await autocommit(path, (s) =>
          s
            .table(t)
            .insert(columnBatch([ints(ids), texts(ids.map((id) => value(id, 16))), ...keys]), null),
        );
      }
      model.set(t, {
        size: rows,
        denseMax: rows,
        get: (id) => (id >= 0 && id < rows ? value(id, 16) : undefined),
      });
      reach.reach("duplicate keys");
      if (n > 1) reach.reach("composite narrow keys");
      if (nullable) reach.reach("null keys");
      if (type === "nul") reach.reach("keys with 0x00 bytes");
      break;
    }
    case "gap": {
      // A transaction stages rows past the small memtable, then rolls back (its flushes publish);
      // the tail's rows then start past the ids it used (a forward gap in the log). Five rows stay
      // below the memtable's row and byte limits, so the held tail never freezes.
      const t = await create("g");
      const tx = await path.begin();
      for (let k = 0; k < 5; k++) {
        const s = tx.statement({ rules });
        const ids = range(1000 + k * 8, 8);
        await s.table(t).insert(batch(ints(ids), texts(ids.map((id) => value(id, 4096)))), null);
        await s.end();
      }
      tx.rollback();
      await path.quiesce();
      holding = true;
      for (let k = 0; k < 5; k++) await insert(t, [k], c.large ? 1536 * 1024 : 256 * 1024);
      if (path.maintenance.stagingRollbacks > 0) reach.reach("staged rollback gap tail");
      break;
    }
    case "huge": {
      // One value past the 8 MiB memtable bytes: its fresh arena resizes once, to 16 MiB.
      const t = await create("h");
      holding = true;
      await insert(t, [1], (c.valueMiB ?? 14) * MiB);
      reach.reach("huge value tail");
      break;
    }
    case "afterFull": {
      // A memtable full by bytes (one 8 MiB value) or by rows (four 1 MiB values, four rows per
      // memtable), its last arena exactly full; then a one-byte row, which opens a new memtable.
      const t = await create("f");
      holding = true;
      if (c.large) await insert(t, [1], 8 * MiB);
      else for (let id = 1; id <= 4; id++) await insert(t, [id], MiB);
      await insert(t, [100], 1);
      reach.reach("row after a full memtable");
      break;
    }
    case "alter":
    case "sharedDeletes": {
      // Round 6, as SQL over this harness: stored rows, flushed and recycled from the log, then
      // a tail. alter: ADD COLUMN with a default, rows, an index on the new column, another
      // column and a composite index over both (their backfills), and deletes. sharedDeletes:
      // rows whose indexed value is one of seven wide ones, then deletes of most of them (each
      // tombstone's key shared by many: charged once, as KeyDelta.add stores it).
      const core = new StorageCore(undefined, undefined, h);
      const sql = (text: string, params: string[] = []) => core.execute(text, params);
      const alter = c.shape === "alter";
      const name = alter ? "a" : "e";
      const stored = alter ? (c.large ? 4000 : 1000) : c.large ? 3000 : 800;
      const width = alter ? 1000 : c.large ? 8000 : 2000;
      await sql(`CREATE TABLE ${name} (id INT PRIMARY KEY, v TEXT)`);
      if (!alter) await sql(`CREATE INDEX e_v ON e (v)`);
      const t = need(path.catalog.tableByName(name)).id;
      model.set(t, new Map());
      const padChar = (alter ? "v" : "e").repeat(width);
      const valueAt = (id: number) => (alter ? String(id) + padChar : String(id % 7) + padChar);
      for (let from = 1; from <= stored; from += 250) {
        const to = Math.min(stored, from + 249);
        written += to - from + 1;
        await sql(
          alter
            ? `INSERT INTO a SELECT g, g::text || $1 FROM generate_series(${String(from)}, ${String(to)}) AS s(g)`
            : `INSERT INTO e SELECT g, (g % 7)::text || $1 FROM generate_series(${String(from)}, ${String(to)}) AS s(g)`,
          [padChar],
        );
      }
      await path.quiesce();
      await path.recycleLog();
      holding = true;
      if (alter) {
        const more = c.large ? 2000 : 500;
        await sql("ALTER TABLE a ADD COLUMN w TEXT DEFAULT 'dflt'");
        await sql(
          `INSERT INTO a SELECT g, g::text || $1, (g % 11)::text || $2 FROM generate_series(${String(stored + 1)}, ${String(stored + more)}) AS s(g)`,
          [padChar, "w".repeat(300)],
        );
        written += more;
        await sql("CREATE INDEX a_w ON a (w)");
        await sql("ALTER TABLE a ADD COLUMN z INT");
        await sql("CREATE INDEX a_zw ON a (z, w)");
        await sql("DELETE FROM a WHERE id % 3 = 0");
        // A table the tail creates: replay creates it (its state published in a step).
        await sql("CREATE TABLE a2 (id INT PRIMARY KEY, v TEXT)");
        await sql("INSERT INTO a2 VALUES (1, 'one'), (2, 'two')");
        const t2 = need(path.catalog.tableByName("a2")).id;
        model.set(
          t2,
          new Map([
            [1, "one"],
            [2, "two"],
          ]),
        );
        written += 2;
        const maxId = stored + more;
        model.set(t, {
          size: maxId - Math.floor(maxId / 3),
          denseMax: maxId + 1,
          get: (id) => (id >= 1 && id <= maxId && id % 3 !== 0 ? valueAt(id) : undefined),
        });
        reach.reach("alter tail");
      } else {
        const deleted = c.large ? 2048 : 512;
        await sql(`DELETE FROM e WHERE id <= ${String(deleted)}`);
        model.set(t, {
          size: stored - deleted,
          denseMax: stored + 1,
          get: (id) => (id > deleted && id <= stored ? valueAt(id) : undefined),
        });
        reach.reach("shared-key deletes tail");
      }
      break;
    }
    case "memtableDeletes":
    case "markGroups": {
      // #70 round 12 review (P1): deletion marks replayed in the tail. memtableDeletes: narrow
      // rows inserted in the tail too, so their marks go to replayed memtables (a `Map` no grant
      // saw). markGroups: rows stored in groups of 65,536 first, so their marks go to each
      // group's table, every group just past the same growth point (priced at 32 B a mark,
      // 25 MB more than paid for). The fraction of each memtable's or group's rows deleted.
      // No primary key: only the rows and their marks grow (the review's probes), and frozen
      // memtables that never publish hold no key deltas.
      let t = 0;
      await autocommit(path, async (s) => {
        t =
          (
            await s.changeCatalog({
              kind: "createTable",
              table: tableInput("m", [column("id", INT, false), column("v", TEXT, false)], {
                primaryKey: null,
              }),
            })
          ).id ?? 0;
      });
      const memory = c.shape === "memtableDeletes";
      const rows = memory ? (c.large ? 524_288 : 131_072) : c.large ? 2_097_152 : 262_144;
      const fraction = c.deleteFraction ?? 0.5;
      if (memory) holding = true;
      const chunk = 2048;
      const vVec = texts(Array.from({ length: chunk }, () => "v"));
      for (let from = 0; from < rows; from += chunk) {
        const ids = range(from, chunk);
        written += chunk;
        await autocommit(path, (s) => s.table(t).insert(batch(ints(ids), vVec), null));
      }
      if (!memory) {
        await path.quiesce();
        await path.recycleLog();
      }
      const view = path.pin();
      const located: number[] = [];
      const alive = new Uint8Array(rows).fill(1);
      let deletedCount = 0;
      try {
        let first = 0;
        for (const segment of view.internalTable(t).segments) {
          if ((segment.kind === "memory") === memory) {
            const count = Math.min(segment.rowCount, Math.floor(segment.rowCount * fraction) + 1);
            for (let position = 0; position < count; position++) {
              located.push(segment.index * 65_536 + position);
              alive[first + position] = 0;
              deletedCount++;
            }
          }
          first += segment.rowCount;
        }
      } finally {
        view.release();
      }
      // Just past the fraction of each segment; all of them at a fraction of 1.
      expect(located.length, "rows to delete").toBeGreaterThan(Math.min(rows * fraction, rows - 1));
      holding = true;
      for (let from = 0; from < located.length; from += chunk)
        await autocommit(path, (s) =>
          s.table(t).delete(batch(locators(located.slice(from, from + chunk), t)), null),
        );
      model.set(t, {
        size: rows - deletedCount,
        denseMax: rows,
        get: (id) => (id >= 0 && id < rows && alive[id] === 1 ? "v" : undefined),
      });
      reach.reach(memory ? "memtable deletes tail" : "partly deleted durable groups tail");
      if (fraction === 0.5)
        reach.reach(memory ? "memtables deleted just past half" : "groups deleted just past half");
      break;
    }
    case "tornTail": {
      // #70 round 13 review (P1a): one transaction over four tables in frames of up to 1 MiB,
      // after an acknowledged row, cut by a power loss once `tornFraction` of its frames are
      // durable (a prefix with no commit marker) or whole. Round 13 held each frame of the prefix
      // charged as it arrived, and refused an open the store before the transaction fits (21.9
      // MiB asked at 24 MiB; main opened). The prefix is discarded and costs nothing to hold: the
      // law after the opens compares it with the store before it (`reference`).
      const tables = [await create("a"), await create("b"), await create("c"), await create("d")];
      await insert(need(tables[0]), [0], 16);
      await path.quiesce();
      reference = powerLossImage(h.disk);
      const bytes = 64 * 1024;
      const size = (c.tornMiB ?? (c.large ? 12 : 2)) * MiB;
      const ids = range(1, size / tables.length / bytes);
      const fraction = c.tornFraction ?? null;
      // A frame body holds less than 1 MiB of values: the transaction has more frames than whole
      // MiB of values, so the cut is always inside it.
      if (fraction !== null) torn.at = Math.max(1, Math.floor((fraction * size) / MiB));
      holding = true;
      const vs = texts(ids.map((id) => valueOf(id, bytes)));
      await autocommit(path, async (s) => {
        for (const t of tables) await s.table(t).insert(batch(ints(ids), vs), null);
      });
      if (fraction === null) {
        written += ids.length * tables.length;
        for (const t of tables) {
          const m = need(model.get(t)) as Map<number, string | null>;
          for (const id of ids) m.set(id, valueOf(id, bytes));
        }
        reach.reach("whole multipart transaction tail");
      } else {
        expect(torn.image, "the cut was taken").not.toBeNull();
        expect(torn.parts, "the cut lies inside the transaction").toBeGreaterThan(torn.at);
        reach.reach("torn multipart tail");
        if (torn.at * 2 > torn.parts) reach.reach("torn past half its frames");
      }
      break;
    }
    case "intColumns": {
      // #70 round 13 review (P1b): BIGINT columns stored safe, widened past 2^53 (a BigInt in
      // each column), or with a NULL in each, their count independent of the rows. Round 13
      // quoted each safe non-null column a NULL bitmap and a widened array it never makes (1,024
      // columns: 16.25 MiB more than the step allocates; refused at 40 MiB where main opened).
      // Round 16 review (P1): the same for NUMERIC, at each coefficient tier and with specials,
      // and INTERVAL. Round 16 quoted a safe NUMERIC column every tier's arrays (512 columns of
      // NUMERIC(18,0): refused at 32 MiB, needing 37.2, where main opened).
      const width = c.intColumns ?? 1024,
        rows = c.intRows ?? 1,
        repr = c.intRepr ?? "safe",
        kind = c.intType ?? "bigint",
        tier = c.decimalTier ?? "int64",
        special = kind === "numeric" && c.decimalSpecial === true;
      const past = tier === "int64" ? 2n ** 60n : 2n ** 100n;
      const type: PhysicalType =
        kind === "bigint"
          ? BIGINT
          : kind === "interval"
            ? INTERVAL
            : repr === "widened" && tier !== "int64"
              ? { kind: "decimal", precision: null, scale: null }
              : { kind: "decimal", precision: 18, scale: 0 };
      let t = 0;
      await autocommit(path, async (s) => {
        t =
          (
            await s.changeCatalog({
              kind: "createTable",
              table: tableInput(
                "i",
                [
                  column("id", INT, false),
                  column("v", TEXT, false),
                  ...range(0, width).map((k) =>
                    column(`c${String(k)}`, type, repr === "nullable" || special),
                  ),
                ],
                { primaryKey: null },
              ),
            })
          ).id ?? 0;
      });
      model.set(t, new Map());
      full.set(t, new Map());
      holding = true;
      const ids = range(0, rows);
      const integer = (row: number, k: number): number | bigint | null =>
        row === 0 && repr === "widened"
          ? (kind === "numeric" ? past : 2n ** 60n) + BigInt(k)
          : row === 0 && repr === "nullable"
            ? null
            : row * width + k;
      const numeric = (row: number, k: number) =>
        special && row === rows - 1 ? ("NaN" as const) : integer(row, k);
      const interval = (row: number, k: number) => {
        const micros = integer(row, k);
        return micros === null ? null : ([k % 12, row, micros] as const);
      };
      const vectorOf = (k: number): FlatVector =>
        kind === "bigint"
          ? int64s(ids.map((row) => integer(row, k)))
          : kind === "numeric"
            ? numerics(
                type,
                ids.map((row) => numeric(row, k)),
              )
            : intervals(ids.map((row) => interval(row, k)));
      /** A cell as the test reader returns it (write/test-support.ts `valueAt`). */
      const cell = (row: number, k: number): unknown => {
        if (kind === "bigint") return integer(row, k);
        if (kind === "numeric") return numeric(row, k);
        const v = interval(row, k);
        return v === null ? null : v.map(String).join("/");
      };
      await autocommit(path, (s) =>
        s
          .table(t)
          .insert(
            columnBatch([
              ints(ids),
              texts(ids.map((id) => value(id, 8))),
              ...range(0, width).map(vectorOf),
            ]),
            null,
          ),
      );
      written += rows;
      model.set(t, {
        size: rows,
        denseMax: rows,
        get: (id) => (id >= 0 && id < rows ? value(id, 8) : undefined),
      });
      full.set(t, {
        size: rows,
        getRow: (id) =>
          id >= 0 && id < rows
            ? [id, value(id, 8), ...range(0, width).map((k) => cell(id, k))]
            : undefined,
      });
      if (kind === "bigint") {
        reach.reach(`${repr} bigint columns tail`);
        if (width === 1024) reach.reach("a thousand bigint columns");
      } else if (kind === "interval") {
        reach.reach(repr === "widened" ? "widened interval columns tail" : "interval columns tail");
      } else {
        if (repr === "safe" && !special) reach.reach("safe numeric columns tail");
        if (repr === "nullable") reach.reach("nullable numeric columns tail");
        if (repr === "widened")
          reach.reach(
            tier === "int64"
              ? "numeric coefficients past 2^53"
              : "numeric coefficients in 128-bit limbs",
          );
        if (special && repr === "widened" && rows > 1)
          reach.reach("a numeric special after a widened coefficient");
      }
      break;
    }
    case "nullText": {
      // #70 round 12 review (P1): a nullable text step of one value at an arena growth point and
      // NULLs, in either order. With NULL first and 8 MiB + 16 B, the quote paid for an 8 MiB
      // arena more than the dense append makes (refused at 32-40 MiB, main opened at 38).
      let t = 0;
      await autocommit(path, async (s) => {
        t =
          (
            await s.changeCatalog({
              kind: "createTable",
              table: tableInput("n", [column("id", INT, false), column("v", TEXT, true)]),
            })
          ).id ?? 0;
      });
      model.set(t, new Map());
      holding = true;
      const wide = "w".repeat(c.textBytes ?? 8 * MiB + 16);
      const nulls = c.large ? 63 : 1;
      const vs: Array<string | null> = Array.from({ length: nulls }, () => null);
      if (c.nullFirst === false) vs.unshift(wide);
      else vs.push(wide);
      const ids = range(0, vs.length);
      written += ids.length;
      await autocommit(path, (s) => s.table(t).insert(batch(ints(ids), texts(vs)), null));
      const m = need(model.get(t)) as Map<number, string | null>;
      ids.forEach((id, k) => m.set(id, vs[k] ?? null));
      reach.reach("mixed-validity text tail");
      if (c.nullFirst !== false && c.textBytes === 8 * MiB + 16)
        reach.reach("NULL before a value past an arena growth point");
      break;
    }
    case "deleteIndexes": {
      // #70 round 10 review (P1): one DELETE commit of many rows with small keys over one to
      // eight indexes. Its decoder built an array for each key and a list for each row, 30.5 MB
      // beyond its charge at 16,384 rows and eight indexes; the heap is sampled as it returns.
      // Round 11 review (P1): with no index at all, the replay's deletion marks of durable rows
      // were all that grew, uncharged (29.6 MB for a million): that tail deletes enough durable
      // rows that uncharged marks would pass the heap allowance (`HEAP_ALLOWANCE`).
      const core = new StorageCore(undefined, undefined, h);
      const sql = (text: string) => core.execute(text, []);
      const indexes = deleteSecondaries(c);
      const rows = indexes === 0 ? (c.large ? 524_288 : 393_216) : c.large ? 16_384 : 4096;
      const columns = Array.from(
        { length: Math.max(1, indexes) },
        (_, k) => `c${String(k)} int`,
      ).join(", ");
      await sql(`CREATE TABLE x (id int${indexes === 0 ? "" : " PRIMARY KEY"}, ${columns})`);
      for (let k = 0; k < indexes; k++)
        await sql(`CREATE INDEX x_${String(k)} ON x (c${String(k)})`);
      const t = need(path.catalog.tableByName("x")).id;
      model.set(t, new Map());
      const values = Array.from(
        { length: Math.max(1, indexes) },
        (_, k) => `g * ${String(k + 3)}`,
      ).join(", ");
      await sql(
        `INSERT INTO x SELECT g, ${values} FROM generate_series(1, ${String(rows)}) AS s(g)`,
      );
      written += rows;
      await path.quiesce();
      await path.recycleLog();
      holding = true;
      await sql("DELETE FROM x");
      reach.reach("delete × index count tail");
      if (indexes === 0) reach.reach("delete with no index tail");
      break;
    }
    case "groups": {
      // #70 round 7 (the round-6 review's P1 and P2): incompressible wide rows stored in small
      // groups (one or eight rows each), flushed and recycled; the tail is CREATE INDEX. Each
      // backfill read is one group's pages: retried attempts converge, the refusal is a lower
      // bound (a read capped at its admission), and the read's need does not vary by attempt.
      const bytes = (c.rowKiB ?? 16) * 1024;
      const rows = c.large ? 2048 : 256;
      let t = 0;
      await autocommit(path, async (s) => {
        t =
          (
            await s.changeCatalog({
              kind: "createTable",
              table: tableInput("w", [
                column("id", INT, false),
                column("n", INT, false),
                column("v", TEXT, false),
              ]),
            })
          ).id ?? 0;
      });
      model.set(t, new Map());
      let state = 12345;
      const ALPHABET = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
      const alphabetBytes = new Uint8Array(64);
      for (let i = 0; i < 64; i++) alphabetBytes[i] = ALPHABET.charCodeAt(i);
      const randBuf = Buffer.allocUnsafe(bytes);
      const random = (id: number) => {
        for (let i = 0; i < bytes; i++) {
          state = (Math.imul(state, 1103515245) + 12345) >>> 0;
          randBuf[i] = alphabetBytes[state & 63] ?? 65;
        }
        return `${String(id)}:${randBuf.toString("latin1")}`;
      };
      // These commits are recycled before the crash tail. Publish the same small groups in
      // larger transactions; the backfill still has to visit each of them on reopen.
      for (let from = 0; from < rows; from += 256) {
        const ids = range(from, Math.min(256, rows - from));
        written += ids.length;
        await autocommit(path, (s) =>
          s
            .table(t)
            .insert(batch(ints(ids), ints(ids.map((id) => id * 7)), texts(ids.map(random))), null),
        );
        await path.quiesce();
      }
      model.set(t, {
        size: rows,
        denseMax: rows,
        get: (id) => (id >= 0 && id < rows ? id * 7 : undefined),
      });
      await path.recycleLog();
      const table = need(path.state().root.tables.find((entry) => entry.tableId === t));
      expect(table.groupCount, "the backfill's durable groups").toBe(rows / (c.groupRows ?? 8));
      holding = true;
      await autocommit(path, async (s) => {
        await s.changeCatalog({
          kind: "createIndex",
          index: {
            name: "w_n",
            tableId: t,
            columnIds: [need(path.catalog.table(t)?.columns[1]).id],
            unique: false,
            role: "secondary",
          },
        });
      });
      reach.reach(
        c.groupRows === 1 ? "one-row groups index backfill" : "small groups index backfill",
      );
      break;
    }
    case "projection": {
      // #70 round 9 review's P1: an index built over rows still in memory, of a table of
      // `width` columns, `projected` of them indexed. Its read made a placeholder for every
      // other column of every row (9.9 MB for 512 rows of 32 columns) before its first charge.
      const width = c.width ?? 32;
      const projected = Math.min(c.projected ?? 1, width - 2);
      const extra = Array.from({ length: width - 2 }, (_, k) =>
        column(`c${String(k)}`, INT, false),
      );
      const t = await createWith("x", extra, []);
      const rows = c.large ? 512 : 128;
      holding = true;
      const ids = range(0, rows);
      written += rows;
      await autocommit(path, (s) =>
        s
          .table(t)
          .insert(
            columnBatch([
              ints(ids),
              texts(ids.map((id) => value(id, 16))),
              ...extra.map((_, k) => ints(ids.map((id) => id * (k + 1)))),
            ]),
            null,
          ),
      );
      model.set(t, {
        size: rows,
        denseMax: rows,
        get: (id) => (id >= 0 && id < rows ? value(id, 16) : undefined),
      });
      await autocommit(path, async (s) => {
        await s.changeCatalog({
          kind: "createIndex",
          index: {
            name: "x_p",
            tableId: t,
            columnIds: Array.from(
              { length: projected },
              (_, k) => need(path.catalog.table(t)?.columns[2 + k]).id,
            ),
            unique: false,
            role: "secondary",
          },
        });
      });
      reach.reach("index over a wide memtable");
      if (width >= 32 && projected === 1) reach.reach("one of 32 columns indexed");
      break;
    }
    case "padIndex": {
      // #70 round 7 (the round-6 review's compose 10 and 11): stored rows in g (two indexes) and
      // q (one), a DELETE flushed into g's group bitmaps, recycled; then a tail past the
      // recovery row floor (wide rows in three other tables) before the backfills: CREATE INDEX
      // on g (its bitmaps read, a new memtable for its delta), rows in g, a second index on g
      // (a key delta in the live memtable), and an index on q.
      const core = new StorageCore(undefined, undefined, h);
      const sql = (text: string, params: string[] = []) => core.execute(text, params);
      const stored = c.large ? 20_000 : 5000;
      await sql("CREATE TABLE g (id INT PRIMARY KEY, v TEXT, w TEXT)");
      await sql("CREATE INDEX g_w ON g (w)");
      await sql("CREATE TABLE q (id INT PRIMARY KEY, v TEXT)");
      const g = need(path.catalog.tableByName("g")).id;
      const q = need(path.catalog.tableByName("q")).id;
      model.set(g, new Map());
      model.set(q, new Map());
      for (let from = 1; from <= stored; from += 2500) {
        const to = Math.min(stored, from + 2499);
        written += 2 * (to - from + 1);
        const span = `generate_series(${String(from)}, ${String(to)}) AS s(k)`;
        await sql(`INSERT INTO g SELECT k, 'g' || k::text, (k % 13)::text FROM ${span}`);
        await sql(`INSERT INTO q SELECT k, 'q' || k::text FROM ${span}`);
      }
      await path.quiesce();
      await sql("DELETE FROM g WHERE id % 4 = 0");
      await path.quiesce();
      await path.recycleLog();
      // The deletes are in stored groups' bitmaps (what the backfill reads), not in a memtable.
      const pinned = path.pin();
      let bitmaps = 0;
      try {
        for (const segment of pinned.internalTable(g).segments)
          if (segment.kind !== "memory" && (await segment.deletions()) !== null) bitmaps++;
      } finally {
        pinned.release();
      }
      expect(bitmaps, "the DELETE is stored in group bitmaps").toBeGreaterThan(0);
      holding = true;
      const pads = c.large ? 3 : 2;
      for (let k = 0; k < 3; k++) {
        await sql(`CREATE TABLE p${String(k)} (id INT PRIMARY KEY, v TEXT)`);
        const p = need(path.catalog.tableByName(`p${String(k)}`)).id;
        const pm = new Map<number, string | null>();
        model.set(p, pm);
        for (let id = 1; id <= pads; id++) {
          written++;
          const padded = String(id).padEnd(MiB, "p");
          await sql(`INSERT INTO p${String(k)} VALUES (${String(id)}, $1)`, [padded]);
          pm.set(id, padded);
        }
      }
      await sql("CREATE INDEX g_v ON g (v)");
      await sql(
        `INSERT INTO g SELECT k, 'g' || k::text, $1 FROM generate_series(${String(stored + 1)}, ${String(stored + 500)}) AS s(k)`,
        ["x".repeat(2000)],
      );
      written += 500;
      model.set(g, {
        size: stored - Math.floor(stored / 4) + 500,
        denseMax: stored + 501,
        get: (id) =>
          (id >= 1 && id <= stored && id % 4 !== 0) || (id > stored && id <= stored + 500)
            ? `g${String(id)}`
            : undefined,
      });
      model.set(q, {
        size: stored,
        denseMax: stored + 1,
        get: (id) => (id >= 1 && id <= stored ? `q${String(id)}` : undefined),
      });
      await sql("CREATE INDEX g_vw ON g (v, w)");
      await sql("CREATE INDEX q_v ON q (v)");
      reach.reach("index backfill past the row floor");
      reach.reach("stored deletions under a tail index");
      break;
    }
    case "kitchen": {
      // Round 8 (the round-7 review's compose 9): stored rows under four indexes in 64-row
      // memtables; a tail of wide pad rows past the log's recycle size, so the open recycles and
      // flushes at once, with index builds still pending; ALTER, more rows, index builds, updates
      // and deletes. Beside a holder that leaves on a timer, that first flush's freeze needed
      // metadata the holder had: the flush loop died, and close() threw untyped with 18 MB held.
      const core = new StorageCore(undefined, undefined, h);
      // `repeat('c', n)` as a bound parameter (the lowering has no repeat()).
      const sql = (text: string) => {
        const params: string[] = [];
        const q = text.replace(/repeat\('([^']*)', (\d+)\)/g, (_m, ch: string, n: string) => {
          params.push(ch.repeat(Number(n)));
          return "$" + String(params.length);
        });
        return core.execute(q, params);
      };
      const W = 600,
        N = 1000,
        pads = c.large ? 3 : 1;
      await sql("CREATE TABLE k(id INT PRIMARY KEY, t TEXT, u TEXT, n INT, m INT, body TEXT)");
      for (const index of ["k_t ON k(t)", "k_ut ON k(u, t)", "k_n ON k(n)", "k_nm ON k(n, m)"])
        await sql(`CREATE INDEX ${index}`);
      for (const pad of ["pad1", "pad2", "pad3"])
        await sql(`CREATE TABLE ${pad}(id INT PRIMARY KEY, v TEXT)`);
      const k = need(path.catalog.tableByName("k")).id;
      const tPad = "t".repeat(W);
      const vPad = "v".repeat(W);
      const pPad = "p".repeat(MiB);
      const ins = async (from: number, to: number) => {
        written += to - from + 1;
        await sql(
          `INSERT INTO k(id, t, u, n, m, body) SELECT g, (g % 13)::text || repeat('t', ${String(W)}), CASE WHEN g % 3 = 0 THEN NULL ELSE (g % 5)::text || repeat('u', ${String(W)}) END, CASE WHEN g % 4 = 0 THEN NULL ELSE g % 17 END, g, g::text || repeat(' alpha beta', 30) FROM generate_series(${String(from)}, ${String(to)}) AS s(g)`,
        );
      };
      for (let from = 1; from <= N; from += 500) await ins(from, Math.min(N, from + 499));
      await path.quiesce();
      await path.recycleLog();
      holding = true;
      for (const pad of ["pad1", "pad2", "pad3"]) {
        const p = need(path.catalog.tableByName(pad)).id;
        const pm = new Map<number, string | null>();
        model.set(p, pm);
        for (let id = 0; id < pads; id++) {
          written++;
          await sql(`INSERT INTO ${pad} SELECT ${String(id)}, repeat('p', ${String(MiB)})`);
          pm.set(id, pPad);
        }
      }
      await sql("ALTER TABLE k ADD COLUMN w TEXT DEFAULT 'dflt'");
      await ins(N + 1, N + 1500);
      await sql("CREATE INDEX k_w ON k(w)");
      await sql(`UPDATE k SET w = (id % 7)::text || repeat('w', ${String(W)}) WHERE id % 4 = 0`);
      await sql("DELETE FROM k WHERE id % 5 = 0");
      await sql("ALTER TABLE k ADD COLUMN z INT");
      await sql("CREATE INDEX k_zw ON k(z, w)");
      await sql("UPDATE k SET z = id % 9 WHERE id % 6 = 1");
      await sql("CREATE TABLE k2(id INT PRIMARY KEY, v TEXT)");
      await sql("CREATE INDEX k2_v ON k2(v)");
      await sql(
        `INSERT INTO k2 SELECT g, (g % 3)::text || repeat('v', ${String(W)}) FROM generate_series(1, 1000) AS s(g)`,
      );
      written += 1000;
      await sql("DELETE FROM k2 WHERE id <= 600");
      await sql("DELETE FROM k WHERE id <= 900 AND id % 5 <> 0");
      const k2 = need(path.catalog.tableByName("k2")).id;
      model.set(k2, {
        size: 400,
        denseMax: 1001,
        get: (id) => (id >= 601 && id <= 1000 ? String(id % 3) + vPad : undefined),
      });
      const kMax = N + 1500;
      const live: number[] = [];
      for (let id = 901; id <= kMax; id++) if (id % 5 !== 0) live.push(id);
      model.set(k, {
        size: live.length,
        denseMax: kMax + 1,
        get: (id) => (id > 900 && id <= kMax && id % 5 !== 0 ? String(id % 13) + tPad : undefined),
      });
      // #70 round 16 review (P2): the columns replay changed (w's default and update, z's
      // update after its ALTER) and selective lookups through the rebuilt secondary indexes,
      // among them keys the updates and deletes made obsolete: `w = 'dflt'` of an updated row,
      // `t` of a deleted one. The model above sees only id and t.
      const ids = (keep: (id: number) => boolean) => live.filter(keep).map((id) => [String(id)]);
      lookups.push(
        {
          sql: "SELECT id, z FROM k ORDER BY id",
          params: [],
          rows: live.map((id) => [String(id), id % 6 === 1 ? String(id % 9) : null]),
        },
        {
          sql: "SELECT id FROM k WHERE w = 'dflt' ORDER BY id",
          params: [],
          rows: ids((id) => id % 4 !== 0),
        },
        {
          sql: "SELECT id FROM k WHERE w = $1 ORDER BY id",
          params: ["3" + "w".repeat(W)],
          rows: ids((id) => id % 4 === 0 && id % 7 === 3),
        },
        {
          sql: "SELECT id FROM k WHERE z = 4 ORDER BY id",
          params: [],
          rows: ids((id) => id % 6 === 1 && id % 9 === 4),
        },
        {
          sql: "SELECT id FROM k WHERE t = $1 ORDER BY id",
          params: ["0" + "t".repeat(W)],
          rows: ids((id) => id % 13 === 0),
        },
      );
      reach.reach("kitchen tail");
      break;
    }
  }
  const disk = h.disk;
  await h.abandon();
  // Return a fresh Harness holding only `disk`, severing writeTail's abandoned WritePath,
  // ExtentSpace, and beforeFlushPublish closure so exactPeak's full GCs do not trace them.
  const fresh = new Harness("strict", "sim", undefined, disk, {
    logRecycleBytes: 1 << 30,
    merges: { mode: "off" },
  });
  if (c.shape !== "tornTail")
    return { h: fresh, model, full, lookups, written, reference: null, torn: null, tornFrames: 0 };
  // The torn store is the case's (its first open replays the prefix and discards it).
  return {
    h: torn.image === null ? fresh : forkStore(torn.image),
    model,
    full,
    lookups,
    written,
    reference,
    torn: torn.image,
    tornFrames: torn.at,
  };
}

/** A harness over a copy of `disk` as a power loss leaves it: a fresh store each call. */
function forkStore(disk: SimDisk): Harness {
  const image = powerLossImage(disk);
  const fast = new FastSimDisk({ seed: 0x86 });
  fast.epoch = image.epoch;
  for (const [name, file] of image.files)
    fast.files.set(name, {
      ...file,
      handles: new Set(),
      append: null,
      appendEnd: 0,
    });
  return new Harness("strict", "sim", undefined, fast, {
    logRecycleBytes: 1 << 30,
    merges: { mode: "off" },
  });
}

/** A value as a check compares it: an integer of either representation as its digits. */
const cellOf = (value: unknown): unknown =>
  typeof value === "bigint" || typeof value === "number" ? String(value) : value;

/** Every row of `model`, exactly, in a harness opened at 256 MiB on a fresh governor; every
 * column of the tables `full` lists. */
async function checkRows(h: Harness, model: Model, full: Full = new Map()): Promise<void> {
  Object.defineProperty(h, "governor", { value: new Governor(256 * MiB), configurable: true });
  const path = await h.open();
  try {
    await checkView(path, model, full);
  } finally {
    await h.close();
  }
  expect(h.governor.usedBytes).toBe(0);
}

/** Every committed row in `path`'s current state: each table's row count, and its rows by id (`id`
 * and `v`, or every column for the tables in `full`), duplicates counted. */
async function checkView(path: WritePath, model: Model, full: Full): Promise<void> {
  const view = path.pin();
  try {
    for (const [t, rows] of model) {
      // id and v: an altered table's added columns are not in its stored rows' groups.
      const found = await rowsOf(view, t, 2);
      if (found.length !== rows.size)
        expect(found, `table ${String(t)} row count`).toHaveLength(rows.size);
      if (rows instanceof Map) {
        const seen = new Set<number>();
        let ok = true;
        for (const row of found) {
          const id = Number(row[0]);
          if (seen.has(id) || !rows.has(id) || !Object.is(row[1], rows.get(id))) {
            ok = false;
            break;
          }
          seen.add(id);
        }
        if (!ok)
          expect(
            new Map(found.map((row) => [Number(row[0]), row[1]])),
            `table ${String(t)}`,
          ).toEqual(rows);
      } else {
        const denseMax = rows.denseMax;
        const seenBits = denseMax !== undefined ? new Uint8Array(denseMax) : null;
        const seenSet = seenBits === null ? new Set<number>() : null;
        for (const row of found) {
          const id = Number(row[0]);
          const expected = rows.get(id);
          if (expected === undefined) {
            expect(expected, `table ${String(t)}: unexpected row id ${String(id)}`).toBeDefined();
          }
          if (seenBits !== null && denseMax !== undefined) {
            if (id < 0 || id >= denseMax || seenBits[id] !== 0)
              expect(seenBits[id], `table ${String(t)}: duplicate row id ${String(id)}`).toBe(0);
            seenBits[id] = 1;
          } else if (seenSet !== null) {
            if (seenSet.has(id))
              expect(seenSet.has(id), `table ${String(t)}: duplicate row id ${String(id)}`).toBe(
                false,
              );
            seenSet.add(id);
          }
          if (!Object.is(row[1], expected))
            expect(row[1], `table ${String(t)} row ${String(id)}`).toEqual(expected);
        }
      }
    }
    for (const [t, rows] of full) {
      const found = await rowsOf(view, t);
      if (found.length !== rows.size)
        expect(found, `table ${String(t)} row count`).toHaveLength(rows.size);
      const seen = new Set<number>();
      for (const row of found) {
        const id = Number(row[0]);
        if (seen.has(id))
          expect(seen.has(id), `table ${String(t)}: duplicate row id ${String(id)}`).toBe(false);
        seen.add(id);
        const want = rows instanceof Map ? rows.get(id) : rows.getRow(id);
        if (want === undefined)
          expect(want, `table ${String(t)}: unexpected row id ${String(id)}`).toBeDefined();
        let match = want?.length === row.length;
        if (match && want !== undefined) {
          for (let col = 0; col < row.length; col++) {
            if (!Object.is(cellOf(row[col]), cellOf(want[col]))) {
              match = false;
              break;
            }
          }
        }
        if (!match)
          expect(row.map(cellOf), `table ${String(t)} row ${String(id)}, every column`).toEqual(
            want?.map(cellOf),
          );
      }
    }
  } finally {
    view.release();
  }
}

/** The admitted owner answers each lookup exactly, through a client of its own. */
async function checkLookups(owner: Owner, lookups: readonly Lookup[]): Promise<void> {
  if (lookups.length === 0) return;
  const ports = new MessageChannel();
  const raw = new ProtocolClient();
  owner.accept(ports.port2);
  try {
    await raw.connect(ports.port1);
    const client = new MinnowDatabaseClient(raw, { ready: Promise.resolve() });
    for (const lookup of lookups) {
      const found = (await client.query(lookup.sql, [...lookup.params]))
        .tuples()
        .map((row) => row.map((cell) => (cell === null ? null : String(cell))));
      expect(found, lookup.sql).toEqual(lookup.rows);
    }
  } finally {
    raw.close();
    ports.port1.close();
    ports.port2.close();
  }
}

/**
 * Opens `backend` natively at `capMiB` with `pressure` added on the owner's governor once its
 * write owner minimum is granted. `onWait` runs when the replay's row growth waits.
 */
async function nativeOpen(
  h: Harness,
  capMiB: number,
  pressure: Pressure,
  onWait: (release: () => void) => void,
  signal?: AbortSignal,
  holderMs = 250,
) {
  let timer: ReturnType<typeof setTimeout> | null = null;
  // Whether the timed holder's timer fired while the open was still running.
  const timed = { fired: false, settled: false };
  const competing: {
    reader: Grant | null;
    queued: Promise<Grant> | null;
    governor: Governor | null;
  } = { reader: null, queued: null, governor: null };
  const queuedAbort = new AbortController();
  let waits: ReturnType<typeof onGroupWait> | null = null;
  const release = () => {
    competing.reader?.close();
    competing.reader = null;
  };
  // eslint-disable-next-line @typescript-eslint/unbound-method -- called with its receiver below
  const admitGroup = Governor.prototype.admitGroup;
  const spy = vi.spyOn(Governor.prototype, "admitGroup").mockImplementation(function (
    this: Governor,
    options,
  ) {
    if (competing.governor === null) {
      // The native owner's governor: its first group admission is the write owner minimum.
      const governor = (competing.governor = this);
      const stop = governor.observeGrants((event) => {
        if (event.label !== "write owner minimum") return;
        stop();
        queueMicrotask(() => {
          const free = governor.capBytes - governor.reserveBytes - governor.usedBytes;
          if (pressure === "holder" || pressure === "timed")
            competing.reader = governor.tryAdmit({
              label: "temporary reader",
              minimumBytes: free,
              spillable: false,
            });
          // The timed holder leaves on its timer only (the case's onWait decides: release,
          // cancel or power loss), whatever the open waits for then.
          if (pressure === "timed")
            timer = setTimeout(() => {
              timer = null;
              // After the open settled the holder just leaves (no cancel or power loss then).
              if (timed.settled) {
                release();
                return;
              }
              timed.fired = true;
              onWait(release);
            }, holderMs);
          // Reader A leaves the replay room; query B queues for more than A leaves plus what the
          // owner's idle credit can return, so the replay grows while an admission is queued
          // (served as holder growth, ahead of B).
          if (pressure === "queued") {
            competing.reader = governor.tryAdmit({
              label: "reader A",
              minimumBytes: Math.floor(free * 0.45),
              spillable: false,
            });
            const queued = governor.admit({
              label: "queued query B",
              // More than the owner's idle credit could make room for: it stays queued.
              minimumBytes: Math.min(
                governor.capBytes - governor.reserveBytes,
                free - Math.floor(free * 0.45) + 32 * MiB,
              ),
              spillable: false,
              signal: queuedAbort.signal,
            });
            queued.catch(() => undefined);
            competing.queued = queued;
          }
        });
      });
      waits = onGroupWait(governor, GROWTH, () => {
        if (pressure !== "timed") onWait(release);
      });
    }
    return admitGroup.call(this, options);
  });
  // The owner's write path, to read the admitted owner's own rows (#70 round 13 review, P2).
  let path: WritePath | null = null;
  // eslint-disable-next-line @typescript-eslint/unbound-method -- called with its receiver below
  const openPath = WritePathImpl.open;
  const pathSpy = vi.spyOn(WritePathImpl, "open").mockImplementation(async (input) => {
    const opened = await openPath.call(WritePathImpl, input);
    path = opened;
    return opened;
  });
  let owner: Owner | null = null;
  let error: unknown = null;
  try {
    owner = await openOwner({
      backend: h.backend,
      memoryLimitBytes: capMiB * MiB,
      ...(signal === undefined ? {} : { signal }),
    });
  } catch (caught) {
    error = caught;
  } finally {
    timed.settled = true;
    spy.mockRestore();
    pathSpy.mockRestore();
  }
  const settle = async () => {
    if (timer !== null) clearTimeout(timer);
    timer = null;
    release();
    queuedAbort.abort();
    const queued = competing.queued;
    if (queued !== null)
      await queued.then(
        (grant) => grant.close(),
        () => undefined,
      );
  };
  return {
    owner,
    path: path as WritePath | null,
    error,
    timedFired: timed.fired,
    waits: waits as ReturnType<typeof onGroupWait> | null,
    governor: competing.governor,
    settle,
  };
}

/**
 * A cancelled open rejects at once; a read it had in flight returns its buffers when that I/O
 * completes. Waits a bounded number of task turns for that.
 */
async function drained(governor: Governor): Promise<void> {
  for (let turn = 0; turn < 100 && governor.usedBytes > 0; turn++) await yieldTask();
}

/** The capacity `growTo` measures a refusal against: the cap less its reserve. */
const ordinary = (capBytes: number) => {
  const governor = new Governor(capBytes);
  return governor.capBytes - governor.reserveBytes;
};

/**
 * The exact peak of an unpressured open at 256 MiB, as N counts it but with what replay actually
 * allocates in place of each step's charge: the most the write owner's accounts allocate at once
 * (their `allocated` and loans, not the credit they hold), plus the owner's mandatory holdings
 * every growth counts (`WriteCredits.ownerHoldingsBytes`: the fixed cache floor and the space's
 * permanent bytes). With it, every replay step and every allocation nothing admitted
 * (testing/replay-allocations.ts).
 */
async function exactPeak(h: Harness): Promise<{
  peak: number;
  steps: ReplayStep[];
  unadmitted: Unadmitted[];
  heap: NonNullable<ReturnType<AllocationWatch["heap"]>>;
  readHeap: ReturnType<AllocationWatch["readHeap"]>;
}> {
  // With the heap side (round 8): live memory against all the governor holds, at sampled steps.
  const watch = watchReplayAllocations(RECOVERY_SCAN_BYTES, () => simDiskBytes(h.disk));
  try {
    const opened = await nativeOpen(h, 256, "none", (release) => {
      release();
    });
    watch.opened();
    await opened.settle();
    // The open's own error, if it failed (#70 round 8: reported as "a write-path invariant does
    // not hold" from need()).
    if (opened.error !== null)
      throw opened.error instanceof Error
        ? opened.error
        : new Error("The open failed", { cause: opened.error });
    await need(opened.owner).close();
    return {
      peak: watch.peak() + watch.owner(),
      steps: watch.steps,
      unadmitted: watch.unadmitted(),
      heap: need(watch.heap()),
      readHeap: watch.readHeap(),
    };
  } finally {
    watch.stop();
    const sites = replaySites();
    // MINNOW_REPLAY_SITES: every allocation's site so far, for the README's inventory.
    if (sites !== undefined)
      console.info(
        [...sites].map(([site, bytes]) => `replay site\t${String(bytes)}\t${site}`).join("\n"),
      );
  }
}

/** One replay step as `watchRefusals` saw it. */
interface WatchedStep {
  readonly charged: number;
  /** The first allocation the row account refused in a store step (0 if none). A read attempt's
   * failing request is its budget's `fatal`, set once `#replayRead` has caught it. */
  refused: number;
  /** Its own admission was refused (`growTo` or the prepaid pin): its work never ran. */
  admissionRefused: boolean;
  /** A read attempt's budget (null for a store). */
  readonly budget: ReplayReadBudget | null;
}

/**
 * Replay steps (`holdRowsWhileWaiting`), the first allocation refused in each, and whether the
 * step's own admission was refused, while an open runs.
 */
function watchRefusals() {
  const steps: WatchedStep[] = [];
  let current: WatchedStep | null = null;
  let read: ReplayReadBudget | null = null;
  const patched = new WeakSet();
  const observe = ReplayReadBudget.observe;
  const observing = (ReplayReadBudget.observe = (budget) => {
    observe?.(budget);
    read = budget;
  });
  // eslint-disable-next-line @typescript-eslint/unbound-method -- called with its receiver below
  const hold = WriteCredits.prototype.holdRowsWhileWaiting;
  const spy = vi.spyOn(WriteCredits.prototype, "holdRowsWhileWaiting").mockImplementation(function (
    this: WriteCredits,
    bytes: number,
  ) {
    const rows = this.rows as unknown as { allocate: (bytes: number) => boolean };
    if (!patched.has(rows)) {
      patched.add(rows);
      const allocate = rows.allocate.bind(rows);
      rows.allocate = (wanted: number) => {
        const ok = allocate(wanted);
        if (!ok && current !== null && current.refused === 0) current.refused = wanted;
        return ok;
      };
    }
    const release = hold.call(this, bytes);
    const budget = read;
    read = null;
    const step: WatchedStep = { charged: bytes, refused: 0, admissionRefused: false, budget };
    current = step;
    steps.push(step);
    return () => {
      // A read's own budget refuses past its admission without asking the account.
      if (budget !== null && budget.fatal > 0) step.refused = budget.fatal;
      if (current === step) current = null;
      release();
    };
  });
  // A step's admission (write/engine.ts #replayStep): a refusal there ends the step unrun.
  const refusedAdmission = <T>(result: T): T => {
    const step = current;
    const mark = (error: unknown) => {
      if (error instanceof MemoryAdmissionError && step !== null) step.admissionRefused = true;
    };
    if (result instanceof Promise) result.catch(mark);
    return result;
  };
  // eslint-disable-next-line @typescript-eslint/unbound-method -- called with its receiver below
  const grow = WriteCredits.prototype.growTo;
  const growing = vi.spyOn(WriteCredits.prototype, "growTo").mockImplementation(function (
    this: WriteCredits,
    ...args: Parameters<WriteCredits["growTo"]>
  ) {
    return refusedAdmission(grow.apply(this, args));
  });
  // eslint-disable-next-line @typescript-eslint/unbound-method -- called with its receiver below
  const prepare = WriteCredits.prototype.prepareMetadata;
  const preparing = vi
    .spyOn(WriteCredits.prototype, "prepareMetadata")
    .mockImplementation(function (this: WriteCredits, ...args) {
      try {
        return refusedAdmission(prepare.apply(this, args));
      } catch (error) {
        if (error instanceof MemoryAdmissionError && current !== null)
          current.admissionRefused = true;
        throw error;
      }
    });
  return {
    steps,
    stop: () => {
      spy.mockRestore();
      growing.mockRestore();
      preparing.mockRestore();
      if (ReplayReadBudget.observe === observing) ReplayReadBudget.observe = observe;
    },
  };
}

/**
 * The most a replay step's charge may exceed what it allocates (docs/engine/memory.mdx "Opening
 * after a crash"), for a tail that wrote `rows` rows: its key batch (1.5 MiB: the 1 MiB target and
 * the replaced half beside it), 64 KiB of rounding, and for each of a table's indexes (a primary
 * key, and the built index for the index tails) the leaves of a split of every leaf the step's
 * 2,048 entries may reach: 2,049 leaves in slabs of 16 (`orderedSlabBytes`), the leaf list's two
 * arrays' headers, and 16 bytes for each leaf before and after.
 */
/** The deleteIndexes tail's secondary indexes: `keyColumns - 1` (0 to 7; 8 in a pinned example). */
const deleteSecondaries = (c: Case): number => (c.keyColumns ?? 5) - 1;
/** Its indexes in all: none without a secondary (no primary key either), else those and the key. */
const deleteIndexTotal = (c: Case): number =>
  deleteSecondaries(c) === 0 ? 0 : deleteSecondaries(c) + 1;

/** How far a step's charge may exceed its use, as a factor, beyond the stated slack. */
const QUOTE_FACTOR = 1.25;

const slackBound = (rows: number, indexes: number) =>
  1.5 * MiB +
  64 * 1024 +
  indexes * (orderedSlabBytes(2049) + 512 + 16 * (2049 + Math.ceil(rows / 32)));

/** The state pin each replay step prepays as metadata before it runs (write/engine.ts
 * `#replayStep`), whether or not it publishes one: in N, never in what replay allocates. */
const REPLAY_PIN = pinBytes("current state");
/**
 * What replay may hold beyond the governor's holdings, live after a full collection: its JS
 * objects (states, catalogs, memtables' bookkeeping), which no account charges by design, plus
 * collector noise. Deletion marks of durable rows are charged (`GroupDeletes`; #70 round 11 review,
 * P1: a million of them were 29.6 MB here). Every buffer the size of the data is charged. Measured on the
 * committed seeds (testing/replay-heap.ts): at most 5.6 MB, an index build over 2,048 one-row
 * groups (its snapshot's segments and parsed group roots, about 2.8 KB a group), and 3.3 MB, an
 * index build over 15 MiB values. Before round 8 a 14 MiB value showed 14.5 MB here (its decoded
 * copies) and 1,000 staged groups with 13 key deltas each 38.7 MB (the deltas' array headers).
 */
const HEAP_ALLOWANCE = 8 * MiB;
/**
 * An index build over many small groups holds no per-group object past its group (#70 round 8
 * review: each visited group's root and entry stayed until the build's end, about 2.9 KB a group,
 * 12.6 MB at 4,096 groups; and the page cache charged 64 bytes an entry for about 500 live). The
 * groups tails walk up to 2,048 groups: about 0.5 MB measured, 3.6 MB with the roots kept.
 */
const GROUP_WALK_ALLOWANCE = MiB;
/** Inside a read attempt, against what it and the owner's accounts charged meanwhile: the
 * collector's noise (the review's 128 KiB). Coverage's own counters land on this heap the first time
 * a read runs a function: at most 12 KB measured without them, 117 KB with them here and 129 KB on
 * CI, so a coverage run allows 512 KiB. Every other run keeps 128 KiB, and both are far below what
 * the check is for (9.9 MB of uncharged workspace). */
const READ_ALLOWANCE = (process.env.MINNOW_COVERAGE_RUN === "1" ? 512 : 128) * 1024;

/** The smallest whole-MiB cap whose ordinary capacity holds `bytes`. */
const fitCap = (bytes: number) => {
  let capMiB = Math.max(1, Math.ceil(bytes / MiB));
  while (ordinary(capMiB * MiB) < bytes) capMiB++;
  return capMiB;
};

const EXAMPLES: Array<[Case]> = [
  // #70 round 12 review (P1): 524,288 deletes of rows still in replayed memtables, just past
  // half of each, and partial deletes of 32 durable groups of 65,536 rows, just past half of each.
  [
    {
      shape: "memtableDeletes",
      large: true,
      capMiB: 64,
      pressure: "none",
      outcome: "complete",
      deleteFraction: 0.5,
    },
  ],
  [
    {
      shape: "markGroups",
      large: true,
      capMiB: 128,
      pressure: "none",
      outcome: "complete",
      deleteFraction: 0.5,
    },
  ],
  // #70 round 12 review (P1): a NULL, then 8 MiB + 16 B of text, in one nullable step at 34 MiB
  // (refused up to 40 MiB, quoted an 8 MiB arena the dense append never makes).
  [
    {
      shape: "nullText",
      large: false,
      capMiB: 34,
      pressure: "none",
      outcome: "complete",
      textBytes: 8 * MiB + 16,
      nullFirst: true,
    },
  ],
  // #70 round 10 review (P1): one DELETE of 16,384 rows over eight indexes, sampled at decode,
  // beside a queued admission.
  [
    {
      shape: "deleteIndexes",
      large: true,
      capMiB: 256,
      pressure: "queued",
      outcome: "complete",
      keyColumns: 9,
    },
  ],
  // #70 round 11 review (P1): 524,288 durable rows deleted with no index at all.
  [
    {
      shape: "deleteIndexes",
      large: true,
      capMiB: 64,
      pressure: "none",
      outcome: "complete",
      keyColumns: 1,
    },
  ],
  // The review's P0: a queued admission while the replay grows (a livelock before).
  [{ shape: "rows", large: true, capMiB: 256, pressure: "queued", outcome: "complete" }],
  // One 9 MiB value at 32 MiB: fits (refused before, as 24 MiB).
  [{ shape: "wide", large: true, capMiB: 32, pressure: "none", outcome: "complete" }],
  // #70 round 11 review (P1): two 4 MiB + 8 B values in one step, refused at 40 MiB (quoted an
  // 8 MiB arena the dense append never makes).
  [
    {
      shape: "wide",
      large: true,
      capMiB: 40,
      pressure: "none",
      outcome: "complete",
      projected: 2,
    },
  ],
  [{ shape: "deletes", large: true, capMiB: 96, pressure: "holder", outcome: "complete" }],
  [{ shape: "index", large: true, capMiB: 96, pressure: "holder", outcome: "complete" }],
  [{ shape: "gap", large: true, capMiB: 96, pressure: "holder", outcome: "complete" }],
  [{ shape: "commit", large: true, capMiB: 96, pressure: "holder", outcome: "cancel" }],
  [{ shape: "rows", large: true, capMiB: 96, pressure: "holder", outcome: "crash" }],
  // Round 6: random caps make the fixed ones rarer; a cancel mid-wait, pinned.
  [{ shape: "rows", large: true, capMiB: 96, pressure: "holder", outcome: "cancel" }],
  // Round 6's P1 (the review's wide-retry shape): the backfill's read retried beside a queued
  // admission and beside a holder near its fit (it was refused at 143-175 MiB, its peak 124 MiB:
  // the retry counted the denied attempt's other segment reads, still in flight).
  [
    {
      shape: "indexWide",
      large: true,
      capMiB: 147,
      pressure: "queued",
      outcome: "complete",
      values: "identical",
    },
  ],
  [
    {
      shape: "indexWide",
      large: true,
      capMiB: 151,
      pressure: "holder",
      outcome: "complete",
      values: "identical",
    },
  ],
  // Round 6: an ALTER tail beside a queued admission (an unpaid state pin failed it untyped), and
  // deletes of rows sharing 8 KB keys (charged 24 MiB for 0.26 MiB used).
  [{ shape: "alter", large: true, capMiB: 48, pressure: "queued", outcome: "complete" }],
  [{ shape: "sharedDeletes", large: true, capMiB: 32, pressure: "none", outcome: "complete" }],
  // Round 6: a cap just above a denied attempt, where the most that fits is no more than it had:
  // the refusal names that attempt plus one byte (a proven lower bound), not its doubled guess.
  [
    {
      shape: "indexWide",
      large: true,
      capMiB: 72,
      pressure: "none",
      outcome: "complete",
      values: "identical",
    },
  ],
  [{ shape: "rows", large: true, capMiB: 32, pressure: "none", outcome: "complete" }],
  // Round 7 (the round-6 review): a backfill over 2,048 one-row groups of 16 KiB beside a queued
  // admission (its read retries gave up after 16 attempts, untyped, at 49-53 MiB); 256 groups of
  // eight 32 KiB rows unpressured and beside a holder at 77 MiB (refused unpressured where it
  // opened beside the holder); a backfill past the row floor beside a queued admission (its key
  // delta and its stored deletions were refused untyped at every cap from 24 to 256 MiB).
  [
    {
      shape: "groups",
      large: true,
      capMiB: 50,
      pressure: "queued",
      outcome: "complete",
      groupRows: 1,
      rowKiB: 16,
    },
  ],
  [
    {
      shape: "groups",
      large: true,
      capMiB: 77,
      pressure: "none",
      outcome: "complete",
      groupRows: 8,
      rowKiB: 32,
    },
  ],
  [
    {
      shape: "groups",
      large: true,
      capMiB: 77,
      pressure: "holder",
      outcome: "complete",
      groupRows: 8,
      rowKiB: 32,
    },
  ],
  [{ shape: "padIndex", large: true, capMiB: 48, pressure: "queued", outcome: "complete" }],
  // Round 8 (the round-7 review): the kitchen tail beside a holder that leaves after 4 s, at 40
  // and 256 MiB (close() threw untyped and 18 MB stayed held), and cancelled while it waits.
  [
    {
      shape: "kitchen",
      large: true,
      capMiB: 40,
      pressure: "timed",
      outcome: "complete",
      holderMs: 4000,
    },
  ],
  [
    {
      shape: "kitchen",
      large: true,
      capMiB: 256,
      pressure: "timed",
      outcome: "complete",
      holderMs: 4000,
    },
  ],
  [
    {
      shape: "kitchen",
      large: true,
      capMiB: 48,
      pressure: "timed",
      outcome: "cancel",
      holderMs: 1000,
    },
  ],
  [{ shape: "padIndex", large: false, capMiB: 32, pressure: "queued", outcome: "cancel" }],
  // The second review's P1s: one 14 MiB value at 32 MiB (refused asking 31.9 MiB; it peaks at
  // about 17 MiB), and a one-byte row after an 8 MiB value at 28 MiB (refused asking 28 MiB).
  [{ shape: "huge", large: true, capMiB: 32, pressure: "none", outcome: "complete", valueMiB: 14 }],
  [{ shape: "afterFull", large: true, capMiB: 32, pressure: "none", outcome: "complete" }],
  // #70 round 4's P1: an index build then rows, the backfill's memtable full by bytes when large.
  [{ shape: "indexRows", large: true, capMiB: 32, pressure: "none", outcome: "complete" }],
  [{ shape: "indexRows", large: false, capMiB: 32, pressure: "holder", outcome: "complete" }],
  // #70 round 5: the P1 (a backfill over wide identical rows, refused by the chunk reader at
  // 64 MiB), the P2s (a committed staged transaction beside a holder; composite narrow keys with
  // NULLs) and an index over one value for every row.
  [{ shape: "indexWide", large: true, capMiB: 64, pressure: "none", outcome: "complete" }],
  [{ shape: "indexWide", large: true, capMiB: 96, pressure: "none", outcome: "complete" }],
  [{ shape: "staged", large: true, capMiB: 48, pressure: "holder", outcome: "complete" }],
  // MINNOW_SEED=1: a staged commit beside a queued admission, whose reclaim took the headroom
  // the published view's state pin used (ParseBudgetError, untyped).
  [{ shape: "staged", large: false, capMiB: 256, pressure: "queued", outcome: "cancel" }],
  // MINNOW_SEED=4: the backfill over wide identical rows beside a queued admission. Its read
  // doubled what it asked on each denial, and was refused asking 237 MB at 256 MiB, where its
  // peak is 127 MB; the most that fits is now tried first.
  [
    {
      shape: "indexWide",
      large: true,
      capMiB: 256,
      pressure: "queued",
      outcome: "complete",
      values: "identical",
    },
  ],
  [
    {
      shape: "keys",
      large: true,
      capMiB: 32,
      pressure: "none",
      outcome: "complete",
      keyColumns: 8,
      keyType: "int",
      nullKeys: true,
    },
  ],
  [
    {
      shape: "keys",
      large: false,
      capMiB: 32,
      pressure: "holder",
      outcome: "complete",
      keyColumns: 3,
      keyType: "text",
      nullKeys: false,
    },
  ],
  // #70 round 9: text keys with 0x00 bytes (each escaped to two), unpressured so every step is
  // admitted its upper bound, which must cover the escapes.
  [
    {
      shape: "keys",
      large: true,
      capMiB: 256,
      pressure: "none",
      outcome: "complete",
      keyColumns: 4,
      keyType: "nul",
      nullKeys: false,
    },
  ],
  // #70 round 9 review: one of 32 columns indexed over 512 rows still in memory, and four of 16
  // under a tight cap.
  [
    {
      shape: "projection",
      large: true,
      capMiB: 256,
      pressure: "none",
      outcome: "complete",
      width: 32,
      projected: 1,
    },
  ],
  [
    {
      shape: "projection",
      large: false,
      capMiB: 32,
      pressure: "queued",
      outcome: "complete",
      width: 16,
      projected: 4,
    },
  ],
  [
    {
      shape: "index",
      large: true,
      capMiB: 96,
      pressure: "none",
      outcome: "complete",
      values: "identical",
    },
  ],
  [
    {
      shape: "indexRows",
      large: true,
      capMiB: 48,
      pressure: "holder",
      outcome: "complete",
      values: "duplicate",
    },
  ],
  // #70 round 16 review (P1): one row of 512 NUMERIC(18,0) columns (0 … 511), which main opens at
  // 32 MiB; round 16 quoted each column every coefficient tier's arrays and refused, asking 37.2
  // MiB. And 64 rows whose first widens each column to 128-bit limbs and whose last is NaN (the
  // specials array, after the limbs).
  [
    {
      shape: "intColumns",
      large: false,
      capMiB: 32,
      pressure: "none",
      outcome: "complete",
      intType: "numeric",
      intColumns: 512,
      intRows: 1,
      intRepr: "safe",
      decimalSpecial: false,
    },
  ],
  [
    {
      shape: "intColumns",
      large: false,
      capMiB: 48,
      pressure: "none",
      outcome: "complete",
      intType: "numeric",
      intColumns: 128,
      intRows: 64,
      intRepr: "widened",
      decimalTier: "int128",
      decimalSpecial: true,
    },
  ],
];

const caseFields = {
  // constantFrom's uniform index draw, without spreading the shape list into a call.
  shape: fc.noBias(fc.nat(SHAPES.length - 1)).map((i) => need(SHAPES[i])),
  large: fc.boolean(),
  // Round 6: any cap from below the owner's minimum to past most peaks, beside the fixed ones.
  capMiB: fc.oneof(
    { weight: 1, arbitrary: fc.constantFrom(32, 48, 96, 256) },
    { weight: 1, arbitrary: fc.integer({ min: 20, max: 288 }) },
  ),
  pressure: fc.constantFrom<Pressure>("none", "holder", "queued", "timed"),
  holderMs: fc.integer({ min: 20, max: 1500 }),
  outcome: fc.constantFrom<Outcome>("complete", "cancel", "crash"),
  valueMiB: fc.constantFrom(12, 14, 15),
  values: fc.constantFrom<"distinct" | "duplicate" | "identical" | "recurring">(
    "distinct",
    "duplicate",
    "identical",
    "recurring",
  ),
  keyColumns: fc.integer({ min: 1, max: 8 }),
  keyType: fc.constantFrom<"int" | "bigint" | "text" | "nul">("int", "bigint", "text", "nul"),
  nullKeys: fc.boolean(),
  groupRows: fc.constantFrom<1 | 8>(1, 8),
  rowKiB: fc.constantFrom<16 | 32>(16, 32),
  width: fc.constantFrom<4 | 16 | 32>(4, 16, 32),
  projected: fc.integer({ min: 1, max: 4 }),
  deleteFraction: fc.constantFrom<0.25 | 0.5 | 0.75 | 1>(0.25, 0.5, 0.75, 1),
  textBytes: fc.constantFrom(4 * MiB + 16, 8 * MiB - 16, 8 * MiB + 16),
  tornFraction: fc.constantFrom(null, 0.25, 0.5, 0.75, 0.97),
  tornMiB: fc.constantFrom<2 | 12 | 36>(2, 12, 36),
  intColumns: fc.constantFrom<16 | 128 | 512 | 1024>(16, 128, 512, 1024),
  intRows: fc.constantFrom<1 | 64 | 2048>(1, 64, 2048),
  intRepr: fc.constantFrom<"safe" | "widened" | "nullable">("safe", "widened", "nullable"),
  intType: fc.constantFrom<"bigint" | "numeric" | "interval">("bigint", "numeric", "interval"),
  decimalTier: fc.constantFrom<"int64" | "int128">("int64", "int128"),
  decimalSpecial: fc.boolean(),
  nullFirst: fc.boolean(),
  recurringKeys: fc.integer({ min: 2, max: 1023 }),
};
const caseArb: fc.Arbitrary<Case> = fc.record(caseFields);

/**
 * The corners the declared reach needs, each drawn once a seed beside its 64 histories (#70 round
 * 13 review, P2: in 64 draws of 26 shapes a seed may never draw a shape, or the one value of a
 * dimension a state needs, and such states were reached only by pinned examples). Every shape at
 * least once, and each shape's reach-bearing values: deletes just past half of each memtable or
 * stored group, a NULL before a value just past an arena growth point, a 36 MiB transaction torn
 * past half its frames and one whole, a thousand BIGINT columns in each representation, one
 * value or several in one step, one of 32 columns indexed, a delete with no index, groups of one
 * row and of eight. A corner fixes those dimensions; the rest (cap, competition, outcome, size)
 * are drawn as in `caseArb`.
 */
const CORNERS: ReadonlyArray<Partial<Case> & { readonly shape: Shape }> = [
  ...SHAPES.filter(
    (shape) =>
      ![
        "wide",
        "groups",
        "projection",
        "deleteIndexes",
        "memtableDeletes",
        "markGroups",
        "nullText",
        "tornTail",
        "intColumns",
      ].includes(shape),
  ).map((shape) => ({ shape })),
  { shape: "index", values: "identical" },
  { shape: "indexRows", large: true, values: "duplicate" },
  { shape: "keys", keyType: "nul", keyColumns: 2, nullKeys: true },
  // An open that waits beside a temporary holder, and completes once it leaves, is cancelled, or
  // dies; and one beside a timed holder.
  ...(["complete", "cancel", "crash"] as const).map((outcome) => ({
    shape: "huge" as const,
    large: true,
    capMiB: 256,
    pressure: "holder" as const,
    outcome,
  })),
  {
    shape: "huge",
    large: true,
    capMiB: 256,
    pressure: "timed",
    outcome: "complete",
    holderMs: 1500,
  },
  // A replay of more than 4,096 steps (about 10,000), its heap sampled to the end.
  { shape: "groups", large: true, groupRows: 1 },
  { shape: "wide", projected: 1 },
  { shape: "wide", projected: 4 },
  { shape: "groups", groupRows: 1 },
  { shape: "groups", groupRows: 8 },
  { shape: "projection", width: 32, projected: 1 },
  { shape: "deleteIndexes", keyColumns: 1 },
  { shape: "deleteIndexes", keyColumns: 8 },
  { shape: "memtableDeletes", deleteFraction: 0.5 },
  { shape: "markGroups", deleteFraction: 0.5 },
  { shape: "nullText", textBytes: 8 * MiB + 16, nullFirst: true },
  { shape: "tornTail", tornMiB: 36, tornFraction: 0.75 },
  { shape: "tornTail", tornFraction: null },
  { shape: "intColumns", intType: "bigint", intColumns: 1024, intRepr: "safe" },
  { shape: "intColumns", intType: "bigint", intRepr: "widened" },
  { shape: "intColumns", intType: "bigint", intRepr: "nullable" },
  { shape: "intColumns", intType: "numeric", intRepr: "safe", decimalSpecial: false },
  { shape: "intColumns", intType: "numeric", intRepr: "nullable" },
  { shape: "intColumns", intType: "numeric", intRepr: "widened", decimalTier: "int64" },
  {
    shape: "intColumns",
    intType: "numeric",
    intRepr: "widened",
    decimalTier: "int128",
    decimalSpecial: true,
    intRows: 64,
  },
  { shape: "intColumns", intType: "interval", intRepr: "safe" },
  { shape: "intColumns", intType: "interval", intRepr: "widened" },
  // A backfill whose later chunks repeat the keys of a 2 MiB key arena (last, so the corners
  // before it keep their seeds).
  { shape: "index", large: true, values: "recurring", recurringKeys: 511 },
];

/** A corner's case: its fixed dimensions, the rest drawn. */
const cornerArb = (corner: (typeof CORNERS)[number]): fc.Arbitrary<Case> =>
  fc.record({
    ...caseFields,
    ...Object.fromEntries(Object.entries(corner).map(([key, value]) => [key, fc.constant(value)])),
  });

/**
 * The last seed's property, until it ends. A test that times out fails, but its property keeps
 * running its current case; the next test waits for it rather than overlap it, since they share
 * this file's spies and hooks (#70 round 12: after seed 112 timed out under load, seed 113 read
 * another run's governor, 26.5 MB "held after close", and nested the admission spy until the
 * stack overflowed). With the property stopping at its next case (the test's signal), the wait
 * is one case at most.
 */
let running: Promise<unknown> = Promise.resolve();

/**
 * The settle of the last case's open (its holder, timer and queued grant), run when the next case
 * starts and after each test. Not a test-end hook per case: vitest keeps those until the test
 * ends, and each reached its case's harness (its disk, model and abandoned write path), so a
 * seed kept every case's, about 80 MB a case (2.2 GB after 27 cases, then out of memory).
 */
const unsettled: Array<() => Promise<void>> = [];
async function settlePrevious(): Promise<void> {
  for (const settle of unsettled.splice(0)) await settle();
}

/**
 * One crash tail through the native open, checked against every law below: a drawn history of the
 * generated properties, or a pinned one.
 */
async function replayCase(c: Case, reach: Reach, signal: AbortSignal): Promise<void> {
  // A test that timed out stops at its next case (`running`).
  signal.throwIfAborted();
  await settlePrevious();
  reach.beginHistory();
  const fallbacks = ReplayMemoryError.fallbacks;
  // Steps that took their exact charge, as the decision counts them (`#replayStepBounded`).
  const exactSteps = REPLAY_ACTIVITY.fallbacks;
  const { h, model, full, lookups, written, reference, torn, tornFrames } = await writeTail(
    c,
    reach,
  );
  const measured = await exactPeak(h);
  const exact = measured.peak;
  // The allocation oracle (testing/replay-allocations.ts): every byte the write owner's
  // accounts allocate while replaying was admitted. A step allocates within its charge in
  // the row account, steps charged 0 and read attempts too (#70 round 7: a backfill's key
  // delta was made in a step charged 0, refused untyped beside a queued admission), and
  // within its prepaid state pin in the metadata account; nothing else allocates outside an
  // admission (the boot minimum's log-scan buffer, a metadata retry).
  for (const step of measured.steps) {
    expect(
      step.used,
      `${c.shape}: a replay ${step.read ? "read" : "step"} allocates within its charge`,
    ).toBeLessThanOrEqual(step.charged);
    expect(step.metadata, `${c.shape}: a step's metadata within its pin`).toBeLessThanOrEqual(
      REPLAY_PIN,
    );
    expect(step.others, `${c.shape}: no commit or merge credit in a step`).toBe(0);
    if (step.charged === 0) reach.reach("a step charged 0");
    if (step.read) reach.reach("a read attempt");
  }
  reach.reach("every step within its charge");
  expect(measured.unadmitted, `${c.shape}: allocated without an admission`).toEqual([]);
  // The heap side (round 8): what replay holds that no account charges, live after a full
  // collection against everything the governor holds, at sampled steps. The round-7 review
  // found a logged commit's body held about 3.3 times over, uncharged (46 MiB for one
  // 15 MiB value), and an index build's every live row id.
  const { heap } = measured;
  // Sampled to the end, whatever stride the oracle reports: its stride doubles after each 16
  // samples from 64, so one of s is reached after 16(s - 64) steps, and the last sample is
  // within steps / 16 + 64 of the last step (#70 round 8 review: 64 samples, the last at
  // step 4,032 of 17,094).
  const steps = measured.steps.length;
  if (steps > 0)
    expect(heap.lastSampled, `${c.shape}: heap sampled near the end`).toBeGreaterThanOrEqual(
      steps - Math.floor(steps / 16) - 64,
    );
  if (measured.steps.length > 4096) reach.reach("heap sampled near the end");
  if (heap.decodes > 0) reach.reach("a heap sample at a decoder's return");
  if (process.env.MINNOW_HEAP_SUMMARY !== undefined)
    (await import("node:fs")).appendFileSync(
      process.env.MINNOW_HEAP_SUMMARY,
      `${String(heap.uncharged)}\t${heap.at}\t${String(measured.steps.length)}\t${JSON.stringify(c)}\n`,
    );
  expect(
    heap.uncharged,
    `${c.shape}: live memory beyond the governor's holdings (${String(heap.live)} live, ${String(heap.charged)} held, at ${heap.at})`,
  ).toBeLessThanOrEqual(c.shape === "groups" ? GROUP_WALK_ALLOWANCE : HEAP_ALLOWANCE);
  if (c.shape === "groups") reach.reach("an index build's heap independent of its groups");
  // Inside a read (round 9 review): what it builds uncharged stays within its unspent
  // admission, but for the collector's noise (its workspace is charged before it exists).
  expect(
    measured.readHeap.excess,
    `${c.shape}: live memory inside a read beyond its charges (at ${measured.readHeap.at})`,
  ).toBeLessThanOrEqual(READ_ALLOWANCE);
  if (measured.readHeap.reads > 0) reach.reach("heap sampled inside reads");
  reach.reach("heap within the governor's holdings");
  reach.reach("nothing unadmitted");
  // A step's charge is the sum of its parts' peaks, which need not coincide; the parts
  // that are not exact are bounded (docs/engine/memory.mdx "Opening after a crash"): the
  // key batch, at most its 1 MiB target and the replaced half, and the ordered-entry
  // leaves, sized for a split of every leaf a step's entries may reach (step-charge.ts
  // `leafBytes`). So N is the exact peak plus at most one step's slack, and the open fits
  // at the smallest cap that holds that (below). A read is charged an estimate (the last
  // read's peak), cut to what fits when it does not, so its slack never raises N. A step
  // charged its cheap upper bound fit at once (write/engine.ts `#replayStepBounded`); at a
  // cap where it must wait, or is refused, it is charged exactly: its slack is its exact
  // charge's (`step.exact`).
  const slack = measured.steps.reduce(
    (most, step) => (step.read ? most : Math.max(most, step.exact - step.used)),
    0,
  );
  // A bound covers what the step stores, as an exact charge does.
  for (const step of measured.steps)
    if (step.bounded)
      expect(step.charged, `${c.shape}: a bound at least the exact charge`).toBeGreaterThanOrEqual(
        step.exact,
      );
  if (measured.steps.some((step) => step.bounded)) reach.reach("a step charged its bound");
  // The exact fallback as its decision recorded it (#70 round 9 review: every step not
  // charged a bound was credited, and none had taken it).
  for (const step of measured.steps)
    if (step.fallback)
      expect(step.charged, `${c.shape}: a fallback charges its exact need`).toBe(step.exact);
  if (measured.steps.some((step) => step.fallback)) reach.reach("a step charged exactly");
  const stated = slackBound(
    written,
    c.shape === "staged"
      ? 1 + (c.large ? 12 : 4)
      : c.shape === "deleteIndexes"
        ? deleteIndexTotal(c)
        : c.shape === "kitchen"
          ? 8
          : c.shape === "alter" || c.shape === "padIndex"
            ? 3
            : c.shape === "index" ||
                c.shape === "indexRows" ||
                c.shape === "indexWide" ||
                c.shape === "keys" ||
                c.shape === "sharedDeletes" ||
                c.shape === "groups"
              ? 2
              : 1,
  );
  expect(slack, `${c.shape}: one step's slack within the stated bound`).toBeLessThanOrEqual(stated);
  // What a step is charged, its cheap bound included, and its exact charge (the one a wait
  // or a refusal names) are at most a small factor over what it uses, plus the stated slack
  // (#70 round 11 review, P1: two 4 MiB text rows were quoted 25.2 MB for a step that peaks
  // at 16.8 MB, refusing caps up to 40 MiB; the lead's ruling: a cheap bound too, as a bound
  // other work waits behind: a shared-key delete step was bound at 25.5 MB for 334 KB).
  for (const step of measured.steps)
    if (!step.read)
      for (const [name, quote] of [
        ["charge", step.charged],
        ["exact charge", step.exact],
      ] as const)
        expect(
          quote,
          `${c.shape}: a step's ${name} against its use (${String(step.used)} B)`,
        ).toBeLessThanOrEqual(QUOTE_FACTOR * step.used + stated);
  const controller = new AbortController();
  // A holder: the callback's write is invisible to narrowing.
  const crash: { done: boolean; backstop: boolean; timer: ReturnType<typeof setTimeout> | null } = {
    done: false,
    backstop: false,
    timer: null,
  };
  const watched = watchRefusals();
  const opened = await nativeOpen(
    h,
    c.capMiB,
    c.pressure,
    (release) => {
      reach.reach("replay waited");
      if (c.pressure === "timed") reach.reach("a timed holder left while the open ran");
      if (c.outcome === "cancel") {
        controller.abort(new Error("open cancelled while replaying"));
        // Backstop: an open that ignores its signal would wait for this holder forever.
        // The holder leaves later, and the open must not have completed (checked below).
        crash.timer = setTimeout(() => {
          crash.timer = null;
          crash.backstop = true;
          release();
        }, 2000);
      } else if (c.outcome === "crash") {
        crash.done = true;
        // A dead process's steps are not checked: what it does after the power loss
        // (an in-flight read failing, a reopen) is not this open's retry.
        watched.stop();
        h.disk.powerLoss();
        release();
      } else release();
    },
    controller.signal,
    c.holderMs,
  );
  if (crash.timer !== null) clearTimeout(crash.timer);
  unsettled.push(opened.settle);
  watched.stop();
  // A read attempt that was denied past its admission (its capped budget refused it:
  // write/replay-read-budget.ts) is retried with what it had plus its first refused
  // request (#70 round 7: this watched the last refusal, the engine adds the first); an
  // attempt whose own admission was refused is retried cut to less than it asked, and
  // more than the last denied attempt had (it needs more than that: it could allocate no
  // more). The relation comes from the engine (`ReplayReadBudget.retries`), the numbers
  // from the steps watched: a read may be refused inside and still succeed (a reader that
  // retries an allocation), and that is no denial of the attempt.
  const stepOf = new Map<ReplayReadBudget, WatchedStep>();
  for (const step of watched.steps) if (step.budget !== null) stepOf.set(step.budget, step);
  for (const step of watched.steps) {
    const retry = step.budget?.retries;
    if (retry === undefined || retry === null) continue;
    const previous = stepOf.get(retry.attempt);
    if (previous === undefined) continue;
    if (retry.after === "denied") {
      // The request that failed it (round 8: not a refusal the reader tolerated).
      const fatal = retry.attempt.fatal;
      expect(fatal, `${c.shape}: a denied read was refused`).toBeGreaterThan(0);
      expect(
        step.charged,
        `${c.shape}: a refused read is retried with its need admitted`,
      ).toBeGreaterThanOrEqual(previous.charged + fatal);
      reach.reach("refused read retried");
    } else {
      expect(previous.admissionRefused, `${c.shape}: a cut read was not admitted`).toBe(true);
      expect(step.charged, `${c.shape}: a cut retry asks less`).toBeLessThan(previous.charged);
      let floor = -1;
      for (let link: ReplayRetry | null = retry; link !== null; link = link.attempt.retries)
        if (link.after === "denied") {
          floor = Math.max(floor, stepOf.get(link.attempt)?.charged ?? -1);
        }
      expect(
        step.charged,
        `${c.shape}: a capped retry admits more than was denied`,
      ).toBeGreaterThan(floor);
    }
  }
  // It waited at a row-growth wait, or (timed) its holder's timer fired while it ran.
  const waited = (opened.waits?.waits ?? 0) > 0 || opened.timedFired;
  const { error, owner, governor } = opened;
  // A refusal is replay's own, never the open's fallback for a budget refusal that
  // escaped replay (write/engine.ts ReplayMemoryError.fromEscaped): checked here for this
  // open and after the checks below for theirs.
  expect(ReplayMemoryError.fallbacks, `${c.shape}: a budget refusal escaped replay`).toBe(
    fallbacks,
  );
  if (crash.done) {
    // A dead process's open: whatever it did, the store restarts and keeps its log.
    reach.reach("crashed mid-wait");
    await opened.settle();
    if (owner !== null) await owner.close().catch(() => undefined);
    (h.backend as SimBackend).restart();
  } else if (owner !== null) {
    // Opened: with every committed row (checked below), and nothing held after close.
    if (c.outcome === "cancel")
      expect(waited, "an open aborted while its replay waited does not complete").toBe(false);
    if (c.pressure === "holder" && waited) reach.reach("opened beside a temporary holder");
    if (c.pressure === "timed" && waited) reach.reach("opened beside a timed holder");
    if (c.pressure === "queued") reach.reach("opened beside a queued admission");
    await opened.settle();
    // The admitted owner itself, its pressure gone, before it closes: every committed row
    // once (the generous reopen below checks the log as it was).
    await checkView(need(opened.path), model, full);
    await checkLookups(owner, lookups);
    reach.reach("the admitted owner reads every committed row");
    await owner.close();
    expect(need(governor).usedBytes, "the closed owner holds nothing").toBe(0);
  } else if (c.outcome === "cancel" && waited) {
    // With its own reason (round 8: a cancel while it waited on metadata rejected with an
    // AggregateError of the abort and a MetadataPressure, and leaked 18 MB).
    expect(error, "the cancelled open rejects with its reason").toBe(controller.signal.reason);
    expect(crash.backstop, "it rejects while the holder still holds its room").toBe(false);
    expect(error).not.toBeInstanceOf(ReplayMemoryError);
    reach.reach("cancelled mid-wait");
    await opened.settle();
    await drained(need(governor));
    expect(need(governor).usedBytes, "the cancelled open holds nothing").toBe(0);
  } else if (error instanceof MemoryAdmissionError && !(error instanceof ReplayMemoryError)) {
    // Below the owner's fixed minimum (a store of many indexes at a small cap): the boot is
    // refused, typed (53200), before any replay.
    expect(error).toMatchObject({ sqlState: "53200", code: "MINNOW_MEMORY_ADMISSION" });
    await opened.settle();
    // Refused before the owner's governor served its first admission, or with it held.
    if (governor !== null) {
      await drained(governor);
      expect(governor.usedBytes, "the refused boot holds nothing").toBe(0);
    }
  } else {
    // Refused: typed, N above M, and N a lower bound of what the open needs.
    expect(error, `${c.shape} at ${String(c.capMiB)} MiB`).toBeInstanceOf(ReplayMemoryError);
    const refused = error as ReplayMemoryError;
    expect(refused).toMatchObject({ sqlState: "53200", code: "MINNOW_MEMORY_ADMISSION" });
    expect(refused.bytes, "N exceeds the capacity it was refused at").toBeGreaterThan(
      refused.capacity,
    );
    expect(refused.bytes, "N is within the exact peak of the open").toBeLessThanOrEqual(
      exact + slack + REPLAY_PIN,
    );
    reach.reach("refusal within the exact peak");
    expect(refused.message).toMatch(
      /^Opening this database needs at least (?:[\d.]+ MiB|[\d,]+ bytes) to replay its recently written rows, more than its memory cap allows for them \((?:[\d.]+ MiB|[\d,]+ bytes)\)\. The data is intact; open it with a larger memory cap\.$/,
    );
    reach.reach("refused 53200");
    await opened.settle();
    // As a cancelled open, a refused one may reject before a read it had in flight returns
    // its buffers (a backfill over wide rows); they come back when that read completes.
    await drained(need(governor));
    expect(need(governor).usedBytes, "the refused open holds nothing").toBe(0);
    // Lower bound: a cap whose ordinary capacity is below N refuses too, without pressure
    // and beside a temporary holder (#70 round 7, P2: an open refused at 76 MiB opened
    // there beside a holder, whose loan let the same read need less).
    let below = Math.floor((refused.bytes - MiB) / MiB) * MiB;
    while (ordinary(below) >= refused.bytes) below -= MiB;
    if (ordinary(below) > 16 * MiB)
      for (const pressure of ["none", "holder"] as const) {
        const again = await nativeOpen(h, below / MiB, pressure, (release) => {
          release();
        });
        await again.settle();
        if (again.owner !== null) await again.owner.close();
        // Refused by replay, or (round 6's caps go that low) by the owner's fixed minimum
        // before replay: either is the typed 53200.
        expect(
          again.error,
          `a cap below N (${String(below / MiB)} MiB, ${pressure}) refuses too`,
        ).toBeInstanceOf(MemoryAdmissionError);
        expect(again.error).toMatchObject({ sqlState: "53200" });
        if (again.error instanceof ReplayMemoryError) reach.reach("refusal is a lower bound");
      }
  }
  // Reopens when it fits: at the smallest cap whose ordinary capacity holds the exact peak
  // and at which the owner's fixed minimum is admitted, it opens (a replay refusal there
  // would ask more than the open needs).
  // Round 6: beside the case's competition too (a holder leaves, and a queued admission is
  // served, once the replay waits): the fit holds what the open needs, not what it is lent.
  // Round 7: unpressured and beside a queued admission whatever the case's competition.
  for (const pressure of new Set<Pressure>([c.pressure, "none", "queued"]))
    for (let capMiB = fitCap(exact + slack + REPLAY_PIN); ; capMiB++) {
      const fit = await nativeOpen(h, capMiB, pressure, (release) => {
        release();
      });
      await fit.settle();
      if (fit.owner !== null) {
        await fit.owner.close();
        reach.reach("opened at the exact fit");
        if (pressure === "queued") reach.reach("opened at the exact fit beside a queued admission");
        break;
      }
      expect(
        fit.error,
        `${c.shape} at ${String(capMiB)} MiB (${pressure}) holds its exact peak (${String(exact)} B)`,
      ).not.toBeInstanceOf(ReplayMemoryError);
      // Below the owner's fixed minimum: the boot is refused before any replay.
      expect(fit.error, "only the owner's fixed minimum").toBeInstanceOf(MemoryAdmissionError);
      expect(capMiB, "the owner's minimum is admitted below 64 MiB").toBeLessThan(64);
    }
  if (reference !== null && torn !== null) {
    // A torn prefix costs nothing to hold (#70 round 13 review, P1a; format/log-frame.ts:
    // only a complete, validated transaction is committed): wherever the store before the
    // transaction opens unpressured, the torn store opens. At the case's cap, and at the
    // smallest cap that store opens at.
    const before = (await exactPeak(forkStore(reference))).peak;
    let smallest = fitCap(before + slack + REPLAY_PIN);
    for (; ; smallest++) {
      const opened = await nativeOpen(forkStore(reference), smallest, "none", (release) => {
        release();
      });
      await opened.settle();
      if (opened.owner !== null) {
        await opened.owner.close();
        break;
      }
      expect(smallest, "the store before the transaction opens below 64 MiB").toBeLessThan(64);
    }
    // A prefix of more frames (each up to 1 MiB) than half the smallest cap: held, it would
    // not fit there beside the owner's minimum (round 13 refused 28 MiB of frames at 24 MiB).
    if (tornFrames * 2 > smallest) reach.reach("torn prefix past half its smallest cap");
    for (const capMiB of new Set([c.capMiB, smallest])) {
      const before = await nativeOpen(forkStore(reference), capMiB, "none", (release) => {
        release();
      });
      await before.settle();
      if (before.owner === null) continue;
      await before.owner.close();
      const after = await nativeOpen(forkStore(torn), capMiB, "none", (release) => {
        release();
      });
      await after.settle();
      expect(
        after.error,
        `a torn prefix at ${String(capMiB)} MiB opens where the store before it does`,
      ).toBeNull();
      if (after.owner !== null) await after.owner.close();
      reach.reach("torn tail opens where its committed state opens");
    }
  }
  // The log as it was: a generous open finds every committed row.
  await checkRows(h, model, full);
  reach.reach("every committed row after");
  if (REPLAY_ACTIVITY.fallbacks > exactSteps) reach.reach("a step charged exactly");
  // Every refusal above was replay's own: none came from the open's typed fallback for a
  // budget refusal that escaped replay (write/engine.ts ReplayMemoryError.fromEscaped).
  expect(ReplayMemoryError.fallbacks, `${c.shape}: a budget refusal escaped replay`).toBe(
    fallbacks,
  );
}

/**
 * The seeds seed slot `slot`'s files run: each seed's histories run in six parts there
 * (`replayAdmissionSeed`). A seed's slot is its place in the committed list, so `MINNOW_SEED`
 * replays a committed seed in the files whose names its failure gave; any other seed replays in
 * slot 1's files.
 */
export function slotSeeds(slot: 1 | 2): number[] {
  const committed = committedSeeds("next-replay-admission", [0x70, 0x71]);
  const slotOf = (seed: number) => (Math.max(0, committed.indexOf(seed)) % 2 === 0 ? 1 : 2);
  return seedsFor("next-replay-admission", [0x70, 0x71]).filter((seed) => slotOf(seed) === slot);
}
/** How many test files the campaign is split across (replay-admission-generated-1..16.test.ts): six
 * per seed slot (the four quarters of its 64 drawn histories, then its corners in two halves), then
 * four of pinned examples. Each file runs its tests one after another, so the slowest file bounds
 * any part it lands in: at eight files one took 12 minutes on a hosted runner. */
export const PARTS = 16;
/** The drawn histories of one seed, split across `draws-1` to `draws-4`. */
const DRAWS = 64;
/** The first corner of `corners-2`: a multiple of the tests' four histories, so each test replays
 * the same corners as when one file held them all. */
const SECOND_CORNERS = 24;

/** One part of a seed slot's histories: a quarter of its `DRAWS` of every shape, or one of two runs of `CORNERS`. */
export type SeedPart = "draws-1" | "draws-2" | "draws-3" | "draws-4" | "corners-1" | "corners-2";

/**
 * Defines the pinned part `part` (13 to 16) of the campaign in the calling test file: its slot of the
 * pinned examples, each a test of its own that asserts no reach; and, in part 16, the named tails.
 * Parts 1 to 12 are `replayAdmissionSeed`.
 */
export function replayAdmissionPart(part: 13 | 14 | 15 | 16): void {
  beforeEach(() => running, 1_800_000);
  afterEach(settlePrevious);
  pinnedTails(part - 12);
  if (part === PARTS) namedTails();
}

/**
 * Defines part `which` of seed slot `slot`'s histories in the calling test file, counted in `reach`:
 * the test file's record of its split campaign (testing/reach-union.ts), whose `*.reach.test.ts`
 * file asserts the slot's reach over its six parts' drawn histories alone. A seed's histories were
 * one test (#70 round 14) until it took 1,877 s on a loaded host against its 1,800 s timeout, and its
 * 64 draws alone 1,304 s beside two other campaign files; split, the parts are the same histories.
 * Every quarter of the draws runs the same property (same seed and run count, so a failure's path
 * replays as before) and each replays only its own runs: fast-check draws every run's case from the
 * seed's one stream, so skipping a run's work changes no other run's case.
 */
function shapeWeight(c: Case): number {
  switch (c.shape) {
    case "groups":
      return c.large ? 16 : 4;
    case "kitchen":
      return c.large ? 12 : 4;
    case "markGroups":
    case "memtableDeletes":
    case "indexWide":
    case "indexRows":
    case "staged":
      return c.large ? 8 : 3;
    case "deleteIndexes":
    case "padIndex":
    case "alter":
    case "index":
    case "deletes":
      return c.large ? 5 : 2;
    default:
      return c.large ? 2 : 1;
  }
}

/** Partition a seed's 64 drawn indices into 4 balanced quarters by shape weight. */
function drawQuarters(seed: number): ReadonlyArray<readonly number[]> {
  const samples = fc.sample(caseArb, { seed, numRuns: DRAWS });
  const indexed = samples.map((c, idx) => ({ idx, weight: shapeWeight(c) }));
  indexed.sort((a, b) => b.weight - a.weight || a.idx - b.idx);
  const quarters: number[][] = [[], [], [], []];
  const loads = [0, 0, 0, 0];
  for (const item of indexed) {
    let best = 0;
    for (let q = 1; q < 4; q++) if ((loads[q] ?? 0) < (loads[best] ?? 0)) best = q;
    need(quarters[best]).push(item.idx);
    loads[best] = (loads[best] ?? 0) + item.weight;
  }
  for (const quarter of quarters) quarter.sort((a, b) => a - b);
  return quarters;
}

export function replayAdmissionSeed(slot: 1 | 2, which: SeedPart, reach: Reach): void {
  beforeEach(() => running, 1_800_000);
  afterEach(settlePrevious);
  // Keep each test's deadline local to a few independent histories. All tests in this file
  // record into the same reach, and draws always come from the original 64-run stream.
  const corners = which.startsWith("corners");
  const index = Number(which.slice(-1));
  const groupSize = 4;
  const seeds = slotSeeds(slot);
  // Under `MINNOW_SEED` the other slot's files run nothing; say so rather than fail to collect.
  if (seeds.length === 0)
    it.skip(`seed slot ${String(slot)} runs no seed under MINNOW_SEED`, () => undefined);
  const firstCorner = (index - 1) * SECOND_CORNERS;
  const endCorner = index === 1 ? SECOND_CORNERS : CORNERS.length;
  for (const seed of seeds) {
    if (corners) {
      for (let from = firstCorner; from < endCorner; from += groupSize) {
        const to = Math.min(endCorner, from + groupSize);
        it(`replays generated crash tails through the native open (seed ${String(seed)}, ${which}, ${String(from + 1)}–${String(to)})`, async ({
          signal,
        }) => {
          const draws: Array<[fc.Arbitrary<Case>, number, number]> = CORNERS.slice(from, to).map(
            (corner, i): [fc.Arbitrary<Case>, number, number] => [
              cornerArb(corner),
              1,
              (Math.imul(seed, 0x9e3779b1) + 1 + from + i) | 0,
            ],
          );
          let replayed = 0;
          for (const [arbitrary, numRuns, runSeed] of draws) {
            const property = fc.assert(
              fc.asyncProperty(arbitrary, async (c) => {
                replayed += 1;
                await replayCase(c, reach, signal);
              }),
              { seed: runSeed, numRuns, endOnFailure: true },
            );
            running = property.catch(() => undefined);
            await property;
          }
          expect(replayed, "histories this test replayed").toBe(to - from);
        }, 900_000);
      }
    } else {
      const mine = drawQuarters(seed)[index - 1] ?? [];
      for (let offset = 0; offset < mine.length; offset += groupSize) {
        const slice = mine.slice(offset, offset + groupSize);
        const target = new Set(slice);
        it(`replays generated crash tails through the native open (seed ${String(seed)}, ${which}, ${String(offset + 1)}–${String(offset + slice.length)})`, async ({
          signal,
        }) => {
          let replayed = 0;
          let run = 0;
          const property = fc.assert(
            fc.asyncProperty(caseArb, async (c) => {
              const isMine = target.has(run);
              run += 1;
              if (!isMine) return;
              replayed += 1;
              await replayCase(c, reach, signal);
            }),
            { seed, numRuns: DRAWS, endOnFailure: true },
          );
          running = property.catch(() => undefined);
          await property;
          expect(replayed, "histories this test replayed").toBe(slice.length);
        }, 900_000);
      }
    }
  }
}

/** Partition `EXAMPLES` across 4 balanced slots by shape weight. */
const PINNED_SLOTS: ReadonlyArray<ReadonlyArray<readonly [number, Case]>> = (() => {
  const indexed = EXAMPLES.map(([c], i) => ({ entry: [i, c] as const, weight: shapeWeight(c) }));
  indexed.sort((a, b) => b.weight - a.weight || a.entry[0] - b.entry[0]);
  const slots: Array<Array<readonly [number, Case]>> = [[], [], [], []];
  const loads = [0, 0, 0, 0];
  for (const item of indexed) {
    let best = 0;
    for (let s = 1; s < 4; s++) if ((loads[s] ?? 0) < (loads[best] ?? 0)) best = s;
    need(slots[best]).push(item.entry);
    loads[best] = (loads[best] ?? 0) + item.weight;
  }
  return slots;
})();

/** Slot `slot` (1 to 4) of the pinned examples: the reviews' reproducers, each a test of its own. */
function pinnedTails(slot: number): void {
  const entries = PINNED_SLOTS[slot - 1] ?? [];
  for (const [i, c] of entries) {
    it(`replays pinned crash tail ${String(i)} (${c.shape})`, async ({ signal }) => {
      const reach = createReach("replay admission (pinned)", REPLAY_ADMISSION_REACH);
      await replayCase(c, reach, signal);
    }, 900_000);
  }
}

/** Tails pinned with their own checks (the reviews' reproducers). */
function namedTails(): void {
  /**
   * A replay that fits is not refused (review of #70, P1/P3). One 9 MiB value replays into one
   * 16 MiB arena (a single row resizes its arena once: write/columns.ts `#putBytes`), and recovery
   * keeps only the log appender's header of the commit window. It was refused at 28 MiB, asking
   * 27.9 MiB (a 1-row step charged a doubling overlap it never makes) or 27.8 MiB (the whole 6 MiB
   * commit window held through recovery). Since #70 round 8 replay also charges the value's copies
   * (its logged frames, their concatenation, its column blob), which it held uncharged: its decoded
   * values view the blob, which stays charged beside the arena until the row is stored, so it needs
   * 29.0 MiB (refused at 33 MiB, which leaves 28.9 MiB for it) and opens at 34 MiB.
   */
  it("replays one 9 MiB value at a 34 MiB cap", async () => {
    // writeTail records its shape; this pinned case asserts no reach.
    const reach = createReach("replay admission (pinned)", REPLAY_ADMISSION_REACH);
    reach.beginHistory();
    const { h, model } = await writeTail(
      { shape: "wide", large: true, capMiB: 34, pressure: "none", outcome: "complete" },
      reach,
    );
    const opened = await nativeOpen(h, 34, "none", (release) => {
      release();
    });
    expect(opened.error, "the open completes").toBeNull();
    const owner = need(opened.owner);
    expect(owner.governor.peakBytes).toBeLessThanOrEqual(
      owner.governor.capBytes - owner.governor.reserveBytes,
    );
    await opened.settle();
    await owner.close();
    await checkRows(h, model);
  }, 120_000);

  /**
   * The second review of #70: two tails that fit were refused. One 14 MiB value replays into one
   * 16 MiB arena; it was charged twice the value (28 MiB) for the arena and refused at 32 MiB,
   * asking 31.9 MiB. Since #70 round 8 its column blob is charged too (held uncharged before), and
   * its decoded values view it beside the arena: it needs 34.0 MiB, is refused at 38 MiB (which
   * leaves 33.3 MiB) and opens at 39 MiB.
   * A one-byte row after an 8 MiB value (a memtable full by bytes, its arena exactly full) was
   * charged a doubling of that arena, which only a row stored there makes, and refused at 28 MiB,
   * asking 28 MiB. Both open at those caps, within the cap less its reserve.
   */
  for (const [name, c] of [
    ["one 14 MiB value at a 39 MiB cap", { shape: "huge", large: true, capMiB: 39, valueMiB: 14 }],
    [
      "a one-byte row after a full memtable at a 28 MiB cap",
      { shape: "afterFull", large: true, capMiB: 28 },
    ],
  ] as const)
    it(`replays ${name}`, async () => {
      const reach = createReach("replay admission (pinned)", REPLAY_ADMISSION_REACH);
      reach.beginHistory();
      const { h, model } = await writeTail({ ...c, pressure: "none", outcome: "complete" }, reach);
      const opened = await nativeOpen(h, c.capMiB, "none", (release) => {
        release();
      });
      expect(opened.error, "the open completes").toBeNull();
      const owner = need(opened.owner);
      expect(owner.governor.peakBytes).toBeLessThanOrEqual(
        owner.governor.capBytes - owner.governor.reserveBytes,
      );
      await opened.settle();
      await owner.close();
      await checkRows(h, model);
    }, 120_000);

  /**
   * The open's signal reaches the open's own metadata waits (#70 round 4 review, P2): the write
   * owner's metadata minimum (`#prepareMinimum`), `#load`'s metadata retries, `#rememberIndex` and
   * the replay's column mappings. Before, they waited on the metadata budget's own growth, which no
   * signal ends: an open aborted while its minimum waited for a temporary reader rejected only when
   * the reader left (1.5 s here). A reader holding every free byte makes the open's minimum wait;
   * the open is aborted at once and must reject before the reader leaves.
   */
  it("cancels an open whose metadata minimum waits, through the open's signal", async () => {
    const h = new Harness("relaxed", "sim", 2);
    const path = await h.open();
    let t = 0;
    await autocommit(path, async (s) => {
      t =
        (
          await s.changeCatalog({
            kind: "createTable",
            table: tableInput("m", [column("id", INT, false)]),
          })
        ).id ?? 0;
    });
    await autocommit(path, (s) => s.table(t).insert(batch(ints([1])), null));
    await h.close();
    let reader: Grant | null = null;
    const controller = new AbortController();
    const events: string[] = [];
    let backstop: ReturnType<typeof setTimeout> | undefined;
    // eslint-disable-next-line @typescript-eslint/unbound-method -- called with its receiver below
    const admitGroup = Governor.prototype.admitGroup;
    const admitting = vi.spyOn(Governor.prototype, "admitGroup").mockImplementation(function (
      this: Governor,
      options,
    ) {
      if (options.label === `${GROWTH} metadata` && reader !== null) {
        events.push("metadata growth waits");
        queueMicrotask(() => {
          controller.abort(new Error("open cancelled"));
          // Backstop: an open that ignores its signal waits for this reader to leave.
          backstop = setTimeout(() => {
            events.push("reader leaves");
            reader?.close();
            reader = null;
          }, 1500);
        });
      }
      return admitGroup.call(this, options);
    });
    // eslint-disable-next-line @typescript-eslint/unbound-method -- called with its receiver below
    const prepare = WriteCredits.prototype.prepareMetadata;
    let first = true;
    const preparing = vi
      .spyOn(WriteCredits.prototype, "prepareMetadata")
      .mockImplementation(function (this: WriteCredits, bytes, signal, progress, holdings) {
        if (!first) return prepare.call(this, bytes, signal, progress, holdings);
        first = false;
        // The minimum's first preparation: a temporary reader takes every free byte, and the
        // minimum asks 12 MiB, so its growth must wait for the reader.
        const governor = this.governor;
        reader = governor.tryAdmit({
          label: "temporary reader",
          minimumBytes: governor.capBytes - governor.reserveBytes - governor.usedBytes,
          spillable: false,
        });
        return prepare.call(this, 12 * MiB, signal, progress, holdings);
      });
    let error: unknown = null;
    try {
      const owner = await openOwner({
        backend: h.backend,
        memoryLimitBytes: 64 * MiB,
        signal: controller.signal,
      });
      await owner.close();
    } catch (caught) {
      error = caught;
      events.push("rejected");
    } finally {
      admitting.mockRestore();
      preparing.mockRestore();
      clearTimeout(backstop);
      (reader as Grant | null)?.close();
    }
    expect(error, "the aborted open rejects").toBeInstanceOf(Error);
    expect((error as Error).message).toBe("open cancelled");
    expect(events, "it rejects while the reader still holds its room").toEqual([
      "metadata growth waits",
      "rejected",
    ]);
  }, 60_000);

  /**
   * A metadata wait inside replay ends with the open's signal too (#70 round 5 review, P3): the
   * state pin a replay step prepays (`#replayStep`'s `prepareMetadata`) waits for a temporary
   * reader holding every free byte; the open is aborted at once and must reject before the reader
   * leaves.
   */
  it("cancels an open whose replay step's metadata waits, through the open's signal", async () => {
    const h = new Harness("relaxed", "sim", 2, undefined, {
      beforeFlushPublish: () => new Promise<never>(() => undefined),
      logRecycleBytes: 1 << 30,
      merges: { mode: "off" },
    });
    const path = await h.open();
    let t = 0;
    await autocommit(path, async (s) => {
      t =
        (
          await s.changeCatalog({
            kind: "createTable",
            table: tableInput("m", [column("id", INT, false)]),
          })
        ).id ?? 0;
    });
    await autocommit(path, (s) => s.table(t).insert(batch(ints([1])), null));
    await h.abandon();
    let reader: Grant | null = null;
    const controller = new AbortController();
    const events: string[] = [];
    let backstop: ReturnType<typeof setTimeout> | undefined;
    // eslint-disable-next-line @typescript-eslint/unbound-method -- called with its receiver below
    const admitGroup = Governor.prototype.admitGroup;
    const admitting = vi.spyOn(Governor.prototype, "admitGroup").mockImplementation(function (
      this: Governor,
      options,
    ) {
      if (options.label === `${GROWTH} metadata` && reader !== null) {
        events.push("metadata growth waits");
        queueMicrotask(() => {
          controller.abort(new Error("open cancelled"));
          backstop = setTimeout(() => {
            events.push("reader leaves");
            reader?.close();
            reader = null;
          }, 1500);
        });
      }
      return admitGroup.call(this, options);
    });
    // eslint-disable-next-line @typescript-eslint/unbound-method -- called with its receiver below
    const prepare = WriteCredits.prototype.prepareMetadata;
    let armed = true;
    const preparing = vi
      .spyOn(WriteCredits.prototype, "prepareMetadata")
      .mockImplementation(function (this: WriteCredits, bytes, signal, progress, holdings) {
        // A replay step's prepaid pin: a reader takes every free byte, and it asks 12 MiB.
        if (!armed || bytes !== REPLAY_PIN)
          return prepare.call(this, bytes, signal, progress, holdings);
        armed = false;
        const governor = this.governor;
        reader = governor.tryAdmit({
          label: "temporary reader",
          minimumBytes: governor.capBytes - governor.reserveBytes - governor.usedBytes,
          spillable: false,
        });
        return prepare.call(this, 12 * MiB, signal, progress, holdings);
      });
    let error: unknown = null;
    try {
      const owner = await openOwner({
        backend: h.backend,
        memoryLimitBytes: 64 * MiB,
        signal: controller.signal,
      });
      await owner.close();
    } catch (caught) {
      error = caught;
      events.push("rejected");
    } finally {
      admitting.mockRestore();
      preparing.mockRestore();
      clearTimeout(backstop);
      (reader as Grant | null)?.close();
    }
    expect(armed, "a replay step prepared its pin").toBe(false);
    expect(error, "the aborted open rejects").toBeInstanceOf(Error);
    expect((error as Error).message).toBe("open cancelled");
    expect(events, "it rejects while the reader still holds its room").toEqual([
      "metadata growth waits",
      "rejected",
    ]);
  }, 60_000);
}
