/**
 * What one row costs a column store, before and after the fact (exec/column-store.ts).
 *
 * Law (the contract of `appendNeed`/`appendFromNeed`): the answer is an upper bound of the bytes
 * the append asks for, in every column type and mix, so a caller that was granted exactly that
 * much always gets its row in. A store holds nothing it did not ask for, and gives back exactly
 * what it asked for. An operator that gets a smaller answer asks for the same row forever.
 */
import { afterAll, describe, expect, it } from "vitest";
import { COLUMN_STORE_NEED_REACH, createReach } from "../../testing/reach.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import { bigintBytes } from "../memory-values.js";
import { layoutOf, type PhysicalType } from "../types.js";
import type { FlatVector, Vector } from "../vector/vector.js";
import { ColumnStore, TIER_WIDE, type ColumnStoreOptions } from "./column-store.js";
import {
  ANYNUM,
  BIG,
  BOOL,
  DATE,
  DBL,
  INT,
  TEXT,
  defined,
  exactCoefficients,
  valueAt,
  vectorOf,
  type Value,
} from "./join-fixtures.js";

const needReach = createReach("next-column-store-need", COLUMN_STORE_NEED_REACH);
afterAll(() => needReach.assertReached());

const DECIMAL: PhysicalType = { kind: "decimal", precision: 900, scale: 2 };
const TYPES: readonly PhysicalType[] = [
  BOOL,
  INT,
  BIG,
  DBL,
  { kind: "float32" },
  DECIMAL,
  ANYNUM,
  DATE,
  { kind: "time" },
  { kind: "timestamp", zoned: false },
  { kind: "interval" },
  TEXT,
  { kind: "bytes" },
  { kind: "json", binary: true },
  { kind: "uuid" },
  { kind: "enum", name: "mood", labels: ["a"] },
  { kind: "array", element: INT },
  { kind: "locator", tableId: 1 },
];

/** A cell of a column its row left out; the store may hold anything there. */
const UNWRITTEN = Symbol("unwritten");
type Cell = Value | typeof UNWRITTEN;

/** Bytes asked for: the highest total, and whether the last request was refused. */
class Ledger {
  held = 0;
  peak = 0;
  limit = Infinity;
  refused = 0;
  allocate = (bytes: number) => {
    if (this.held + bytes > this.limit) {
      this.refused++;
      return false;
    }
    this.held += bytes;
    this.peak = Math.max(this.peak, this.held);
    return true;
  };
  free = (bytes: number) => {
    this.held -= bytes;
    if (this.held < 0) throw new Error("freed more than allocated");
  };
}

/** Bytes of the buffers and BigInts a store really holds, counted without its own figures. */
function heldBytes(store: ColumnStore, types: readonly PhysicalType[]) {
  const buffers = new Set<ArrayBufferLike>();
  let integers = 0;
  const visit = (part: unknown): void => {
    if (ArrayBuffer.isView(part)) buffers.add(part.buffer);
    else if (part !== null && typeof part === "object" && !Array.isArray(part))
      Object.values(part).forEach(visit);
  };
  for (let k = 0; k < store.chunkCount; k++)
    types.forEach((_, c) => {
      const chunk = store.chunk(c, k);
      visit(chunk.validity);
      visit(chunk.data);
      if (chunk.data.layout !== "decimal" || chunk.data.coefficients.repr !== "wide") return;
      for (let i = 0; i < chunk.length; i++) {
        const value = valueAt(chunk, i);
        if (typeof value === "bigint") integers += bigintBytes(value);
      }
    });
  let total = integers;
  for (const buffer of buffers) total += buffer.byteLength;
  return { total, integers };
}

for (const seed of seedsFor("next-column-store-need", [0x4eed, 0x4eee, 0x4eef]))
  describe(`the bytes of one more row (seed ${String(seed)})`, () => {
    const random = mulberry32(seed);
    const under = (n: number) => Math.floor(random() * n);
    const pick = <T>(from: readonly T[]): T => from[under(from.length)] as T;

    /** `rows` values of one type; integers and decimals draw a magnitude per batch. */
    function column(type: PhysicalType, rows: number): Vector {
      const present = Array.from({ length: rows }, () => random() >= 0.15);
      const magnitude = pick([0n, 0n, 1n << 60n, 1n << 100n, 1n << 700n]);
      const integer = (largest: bigint) =>
        random() < 0.4 && largest > 0n
          ? (random() < 0.5 ? largest : -largest) + BigInt(under(9))
          : BigInt(under(1000));
      const base = vectorOf(
        INT,
        present.map((p) => (p ? 1 : null)),
      ) as FlatVector;
      const flat = (data: FlatVector["data"]): FlatVector => ({ ...base, type, data });
      switch (layoutOf(type)) {
        case "varlen": {
          const width = pick([3, 200, 9000, 40_000, 90_000]);
          const dictionary = random() < 0.3;
          // An array of `n` four-byte integers, or `n` letters under any other type's name.
          if (type.kind === "array") {
            const list = () => `[${"7,".repeat(under(width) >> 2)}7]`;
            return vectorOf(
              type,
              present.map((p) => (p ? list() : null)),
              { dictionary },
            );
          }
          const text = vectorOf(
            TEXT,
            present.map((p) => (p ? "x".repeat(under(width)) : null)),
            { dictionary },
          );
          return { ...text, type };
        }
        case "decimal": {
          const values = present.map((p) => (p ? integer(magnitude) : null));
          const mixed = type.kind === "decimal" && type.scale === null;
          return flat({
            layout: "decimal",
            scale: mixed ? null : 2,
            scales: mixed ? new Uint16Array(rows) : null,
            coefficients: exactCoefficients(values),
            specials: null,
          });
        }
        case "int64": {
          const values = present.map((p) =>
            p ? integer(magnitude === 0n ? 0n : 1n << 60n) : null,
          );
          return { ...vectorOf(BIG, values, { int64: "int64" }), type };
        }
        case "interval":
          return flat({
            layout: "interval",
            months: new Int32Array(rows),
            days: new Int32Array(rows),
            micros: {
              repr: "int64",
              values: BigInt64Array.from(present, () => integer(1n << 60n)),
            },
          });
        case "fixed16":
          return flat({ layout: "fixed16", bytes: new Uint8Array(rows * 16) });
        case "f32":
          return flat({ layout: "f32", values: new Float32Array(rows) });
        case "f64":
          return flat({ layout: "f64", values: new Float64Array(rows) });
        case "bool":
          return flat({ layout: "bool", values: new Uint8Array(rows) });
        case "i32":
          return flat({ layout: "i32", values: new Int32Array(rows) });
      }
    }

    // Law (`stepBytesForTiers`, `stepBytesFromStore`): the bytes of a row's fixed parts are known
    // from the tiers of its columns, at the highest moment of the append: a column that widens holds
    // its old chunks beside its new ones.
    it("knows the bytes of a row that widens columns from its tiers", () => {
      for (let history = 0; history < 250; history++) {
        needReach.beginHistory();
        const types = Array.from({ length: 1 + under(6) }, () =>
          pick([INT, BIG, BIG, DECIMAL, DECIMAL, ANYNUM, DATE, { kind: "interval" } as const]),
        );
        const ledger = new Ledger();
        const store = new ColumnStore(types, ledger, { chunkRows: pick([16, 64, 2048]) });
        const other = new ColumnStore(types, new Ledger(), { chunkRows: 64 });
        const from = types.map((_, c) => (random() < 0.15 ? -1 : c));
        // Rows are appended to room that is there: the step counts chunks that widen, not new ones.
        for (let step = 0; step < 4; step++) {
          const rows = pick([1, 5]);
          const batch = types.map((type) => column(type, rows));
          other.reset(true);
          other.append(batch, null, 0, rows);
          const tiers = Uint8Array.from(types, (_, c) => other.tier(c));
          if (tiers.includes(TIER_WIDE)) break;
          const before = ledger.held;
          const old = types.map((_, c) => store.tier(c));
          const bound = store.stepBytesFromStore(other, from);
          expect(store.stepBytesForTiers(tiers, from)).toBe(bound);
          ledger.peak = before;
          store.appendFrom(other, from, [under(rows)], 0, 1);
          expect(
            ledger.peak - before,
            `history ${String(history)} step ${String(step)} ${types.map((t) => t.kind).join()}`,
          ).toBeLessThanOrEqual(bound);
          if (old.filter((tier, c) => store.tier(c) > tier).length > 1 && step > 0)
            needReach.reach("two columns widened within their step");
        }
        store.close();
        other.close();
        expect(ledger.held).toBe(0);
      }
    });

    it("is never more than its need, and never uncounted", () => {
      for (let history = 0; history < 250; history++) {
        needReach.beginHistory();
        const types = Array.from({ length: 1 + under(6) }, () =>
          random() < 0.35 ? pick([DECIMAL, ANYNUM]) : pick(TYPES),
        );
        const options = pick<ColumnStoreOptions>([
          {},
          { fitWidth: true },
          { targetBytes: 1 << 20 },
          { targetBytes: 65_536, varlenBytes: 4096, chunkRows: 64 },
          { chunkRows: 16 },
          { chunkRows: 256, varlenBytes: 512 },
          // Arenas that do not reach the target by doubling, as in a merge of many text columns.
          { targetBytes: 1 << 20, varlenBytes: 2520 },
          { targetBytes: 65_536, varlenBytes: 1927, chunkRows: 64 },
        ]);
        const ledger = new Ledger();
        const store = new ColumnStore(types, ledger, options);
        const other = new ColumnStore(types, new Ledger(), { chunkRows: 64 });
        const expected: Cell[][] = types.map(() => []);
        const tiers = () => types.map((_, c) => store.tier(c));
        const label = (step: number) =>
          `history ${String(history)} step ${String(step)} ${types.map((t) => t.kind).join()} ${JSON.stringify(options)}`;
        for (let step = 0; step < 14; step++) {
          const rows = pick([1, 3, 40]);
          const batch = types.map((type) => column(type, rows));
          const viaStore = random() < 0.5;
          if (viaStore) other.append(batch, null, 0, rows);
          const id = under(viaStore ? other.rows : rows);
          // An operator leaves a column it never reads out of the row: its slot is not written.
          const from = types.map((_, c) => (viaStore && random() < 0.1 ? -1 : c));
          const need = viaStore
            ? store.appendFromNeed(other, from, id)
            : store.appendNeed(batch, id);
          const before = ledger.held;
          const old = { tiers: tiers(), rows: store.rows, chunks: store.chunkCount };
          const exact = random() < 0.5;
          ledger.peak = before;
          ledger.refused = 0;
          if (exact) ledger.limit = before + need;
          const took = viaStore
            ? store.appendFrom(other, from, [id], 0, 1)
            : store.append(batch, [id], 0, 1);
          ledger.limit = Infinity;
          // Law (`#growTo`): an arena the target can hold is never larger than the target, whatever
          // size it started from. A caller asks for `need` bytes at once, so a larger arena is a
          // row refused beside a cap that has room for it.
          if (took === 1 && options.targetBytes !== undefined && store.rows > 0)
            types.forEach((type, c) => {
              if (layoutOf(type) !== "varlen") return;
              const data = store.chunk(c, store.chunkCount - 1).data;
              if (data.layout !== "varlen") return;
              const used = data.offsets[((store.rows - 1) & store.chunkMask) + 1] ?? 0;
              const target = options.targetBytes ?? 0;
              if (used > target) return;
              expect(data.bytes.length, `past the target: ${label(step)}`).toBeLessThanOrEqual(
                target,
              );
              if (used * 2 > target && data.bytes.length > used)
                needReach.reach("arena over half of its target");
            });
          expect(ledger.peak - before, `more than its need: ${label(step)}`).toBeLessThanOrEqual(
            need,
          );
          expect(ledger.refused, `refused with its need granted: ${label(step)}`).toBe(0);
          // Only a full output chunk may turn the row away, and it holds rows already.
          if (options.targetBytes === undefined || old.rows === 0)
            expect(took, `not taken: ${label(step)}`).toBe(1);
          if (took === 1)
            types.forEach((type, c) => {
              const value = !readable(type)
                ? null
                : !viaStore
                  ? valueAt(defined(batch[c]), id)
                  : from[c] === -1
                    ? UNWRITTEN
                    : valueAt(other.chunk(c, id >>> other.chunkShift), id & other.chunkMask);
              expected[c]?.push(value);
            });
          const now = tiers();
          if (took === 1) {
            const wide = now.map(
              (tier, c) => layoutOf(defined(types[c])) === "decimal" && tier === TIER_WIDE,
            );
            const row = expected.map((values) => values.at(-1));
            if (exact)
              needReach.reach(
                viaStore
                  ? "row from another store with exactly its need"
                  : "row from vectors with exactly its need",
              );
            if (store.chunkCount > old.chunks) needReach.reach("new chunk");
            if (wide.some((w, c) => w && row[c] !== null)) needReach.reach("wide decimal row");
            if (wide.some((w, c) => w && row[c] === null))
              needReach.reach("NULL row in a wide column");
            if (old.rows > 0 && wide.some((w, c) => w && old.tiers[c] !== TIER_WIDE))
              needReach.reach("existing rows became wide");
            if (old.rows > 0 && now.filter((tier, c) => tier > (old.tiers[c] ?? 0)).length > 1)
              needReach.reach("two columns changed representation in one row");
          }
          check(label(step));
          // Many rows under a limit: only whole rows go in, all of them counted.
          if (random() < 0.25 && options.targetBytes === undefined) {
            ledger.limit = ledger.held + under(pick([3000, 200_000]));
            ledger.refused = 0;
            const some = store.append(batch, null, 0, rows);
            ledger.limit = Infinity;
            if (some > 0 && some < rows) needReach.reach("many rows refused partway");
            if (some < rows && old.rows > 0 && now.every((tier, c) => tier === store.tier(c)))
              if (
                now.some(
                  (tier, c) => tier === TIER_WIDE && layoutOf(defined(types[c])) === "decimal",
                )
              )
                needReach.reach("rows refused beside a wide column");
            types.forEach((type, c) => {
              for (let i = 0; i < some; i++)
                expected[c]?.push(readable(type) ? valueAt(defined(batch[c]), i) : null);
            });
            check(label(step));
          }
          const held = ledger.held;
          const { integers } = heldBytes(store, types);
          if (random() < 0.15) {
            store.reset(random() < 0.5);
            for (const values of expected) values.length = 0;
          } else if (random() < 0.1 && store.rows > 0) {
            const keep = under(store.rows);
            store.truncate(keep);
            for (const values of expected) values.length = keep;
          }
          const dropped = integers - heldBytes(store, types).integers;
          expect(held - ledger.held, `given back: ${label(step)}`).toBeGreaterThanOrEqual(dropped);
          if (dropped > 0) needReach.reach("wide values given back");
          check(label(step));
        }
        store.close();
        other.close();
        expect(ledger.held, "bytes left after close").toBe(0);

        function check(what: string): void {
          expect(store.retainedBytes, `counted bytes: ${what}`).toBe(ledger.held);
          expect(heldBytes(store, types).total, `uncounted bytes: ${what}`).toBeLessThanOrEqual(
            ledger.held,
          );
          types.forEach((type, c) => {
            if (!readable(type)) return;
            const cells = expected[c] ?? [];
            const values: Cell[] = [];
            for (let k = 0; k < store.chunkCount; k++) {
              const chunk = store.chunk(c, k);
              for (let i = 0; i < chunk.length; i++)
                values.push(cells[values.length] === UNWRITTEN ? UNWRITTEN : valueAt(chunk, i));
            }
            if (values.length !== cells.length || values.some((value, i) => cells[i] !== value))
              expect(values, `values: ${what}`).toEqual(cells);
          });
        }
      }
    });
  });

/** Types whose values the fixtures can read back; the rest carry only their size here. */
function readable(type: PhysicalType | undefined): boolean {
  const layout = type === undefined ? null : layoutOf(type);
  return layout === "decimal" || layout === "int64" || layout === "varlen";
}
