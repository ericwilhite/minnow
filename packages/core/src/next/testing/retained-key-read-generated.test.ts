/**
 * Generated key reads over one table's memtable chunks and stored groups (#82 review, P3): how
 * many keys, where they lie (one chunk, two chunks, either side of a chunk boundary, a stored
 * group, missing), how many sources read the table (one IN list, or a UNION ALL of one source a
 * key), and whether the memtable publishes between the read's sizing and its execution.
 *
 * Laws (access/snapshot.ts "Borrow", write/view.ts `prepareRead` and `readRecipeBytes`):
 * - the read returns exactly the model's rows;
 * - a row's chunk is retained up front only when the table's one source selects rows of one
 *   memtable chunk: then a publication during the read lends that chunk, and otherwise lends
 *   nothing (a retained chunk read by another source, or one that does not cover every selected
 *   row, would be read uncovered: #82 review, P1);
 * - a recipe for a row builds at most its own segment's wrapper, and a stored key's builds none
 *   (#82 review, P1: 512 wrappers). Since round 5 the wrappers are the view's, built one at a
 *   time as reads use them (write/view.ts `segmentAt`), and a recipe charges what main charged for
 *   its retention: the lead's ruling on #82 round 4 (no read may need a higher cap than on main;
 *   build only the wrappers a read uses), which replaced round 3's "charged before built" check;
 * - once the query ends nothing stays lent, and the owner's close leaves nothing charged.
 */
import fc from "fast-check";
import { expect, it } from "vitest";
import { createReach, RETAINED_KEY_READ_REACH } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import { QueryRuntime } from "../exec/run.js";
import { MEMORY_CHUNK_ROWS } from "../write/columns.js";
import { TableSnapshotImpl } from "../write/view.js";
import { OBJECT_OVERHEAD_BYTES } from "../memory-values.js";
import { oracleRows } from "./differential-adapter.js";
import { StorageCore } from "./storage-core.js";

/** Memtable rows, after the stored prefix when there is one: three chunks, the last partial. */
const RESIDENT = 5000;
const STORED = 1000;

const value = (id: number): string | null =>
  id % 7 === 0 ? null : id % 97 === 5 ? "ß".repeat(4096) : String(id);

type Spread = "oneChunk" | "twoChunks" | "boundary" | "stored" | "mixed" | "missing";
interface Case {
  readonly stored: boolean;
  readonly spread: Spread;
  readonly keys: number;
  readonly form: "in" | "union";
  readonly publish: boolean;
  readonly pick: readonly number[];
}

const caseArb: fc.Arbitrary<Case> = fc
  .record({
    stored: fc.boolean(),
    spread: fc.constantFrom<Spread>(
      "oneChunk",
      "twoChunks",
      "boundary",
      "stored",
      "mixed",
      "missing",
    ),
    keys: fc.integer({ min: 1, max: 4 }),
    form: fc.constantFrom<"in" | "union">("in", "union"),
    publish: fc.boolean(),
    pick: fc.array(fc.nat({ max: 1 << 20 }), { minLength: 8, maxLength: 8 }),
  })
  .map((c) => (c.spread === "stored" || c.spread === "mixed" ? { ...c, stored: true } : c));

/** The ids a case reads: resident ids are `base + position`, chunk c = positions c·2048 … */
function keysOf(c: Case): number[] {
  const base = c.stored ? STORED + 1 : 1;
  const chunks = Math.ceil(RESIDENT / MEMORY_CHUNK_ROWS);
  const pick = (k: number) => c.pick[k % c.pick.length] ?? 0;
  const inChunk = (chunk: number, k: number) => {
    const size = Math.min(MEMORY_CHUNK_ROWS, RESIDENT - chunk * MEMORY_CHUNK_ROWS);
    return base + chunk * MEMORY_CHUNK_ROWS + (pick(k) % size);
  };
  const chunk = pick(7) % chunks;
  const ids: number[] = [];
  for (let k = 0; k < c.keys; k++)
    switch (c.spread) {
      case "oneChunk":
        ids.push(inChunk(chunk, k));
        break;
      case "twoChunks":
        ids.push(inChunk(k === 0 ? chunk : (chunk + 1) % chunks, k));
        break;
      case "boundary": {
        // Either side of the boundary after `chunk` (or before the last chunk).
        const edge = base + Math.min(chunk + 1, chunks - 1) * MEMORY_CHUNK_ROWS;
        ids.push(k % 2 === 0 ? edge - 1 : edge);
        break;
      }
      case "stored":
        ids.push(1 + (pick(k) % STORED));
        break;
      case "mixed":
        ids.push(k === 0 ? 1 + (pick(k) % STORED) : inChunk(chunk, k));
        break;
      case "missing":
        ids.push(k === 0 ? base + RESIDENT + 1 + (pick(k) % 100) : inChunk(chunk, k));
        break;
    }
  return ids;
}

/** Whether the table's one source selects rows of one memtable chunk only. */
function retains(c: Case, ids: readonly number[]): boolean {
  const base = c.stored ? STORED + 1 : 1;
  const present = [...new Set(ids)].filter((id) => id >= base && id < base + RESIDENT);
  const storedKeys = ids.some((id) => id < base);
  if (present.length === 0 || storedKeys) return false;
  if (c.form === "union" && ids.length > 1) return false;
  const chunks = new Set(present.map((id) => Math.floor((id - base) / MEMORY_CHUNK_ROWS)));
  return chunks.size === 1;
}

async function runCase(c: Case, reach: ReturnType<typeof createReach>): Promise<void> {
  const core = await new StorageCore(8192).open();
  const proto = TableSnapshotImpl.prototype;
  /* eslint-disable @typescript-eslint/unbound-method -- restored below */
  const prepare = proto.prepareRead;
  /* eslint-enable @typescript-eslint/unbound-method */
  /* eslint-disable @typescript-eslint/unbound-method -- restored below */
  const build = proto.buildSegments;
  const segmentAt = proto.segmentAt;
  /* eslint-enable @typescript-eslint/unbound-method */
  let budget: { readonly allocated?: number } | null = null;
  const wrappers = { built: 0, prepaid: 0, largest: 0 };
  try {
    await core.execute("CREATE TABLE t(id INT PRIMARY KEY, v TEXT)");
    if (c.stored) {
      await core.writeBatch(
        "insertBatch",
        "t",
        Array.from({ length: STORED }, (_, i) => ({ id: i + 1, v: value(i + 1) })),
      );
      await core.harness.path.recycleLog();
      await core.harness.path.quiesce();
    }
    const base = c.stored ? STORED + 1 : 1;
    for (let from = 0; from < RESIDENT; from += 1000)
      await core.writeBatch(
        "insertBatch",
        "t",
        Array.from({ length: 1000 }, (_, i) => ({
          id: base + from + i,
          v: value(base + from + i),
        })),
      );
    const ids = keysOf(c);
    const sql =
      c.form === "in"
        ? `SELECT id, v FROM t WHERE id IN (${ids.join(", ")})`
        : ids.map((id) => `SELECT id, v FROM t WHERE id = ${String(id)}`).join(" UNION ALL ");
    // The wrappers each point recipe's prepare call builds, one at a time or as a list (#82 round
    // 3 review, P3: the largest single list hid two builds of one wrapper each).
    let call: { start: number; built: number; prepaid: number } | null = null;
    const funds: number[] = [];
    const seen = new WeakSet();
    proto.segmentAt = function (this: TableSnapshotImpl, index: number) {
      const segment = segmentAt.call(this, index);
      if (segment !== undefined && !seen.has(segment)) {
        seen.add(segment);
        if (budget !== null && call !== null) call.built++;
      }
      return segment;
    };
    proto.buildSegments = function (this: TableSnapshotImpl) {
      const list = build.call(this);
      if (budget !== null && call !== null) call.built += list.length;
      return list;
    };
    proto.prepareRead = function (this: TableSnapshotImpl, options) {
      budget =
        options?.locator === undefined ? null : (options.budget as { readonly allocated?: number });
      call = budget === null ? null : { start: budget.allocated ?? 0, built: 0, prepaid: 0 };
      try {
        const recipe = prepare.call(this, options);
        // A funded point recipe charges at least the governor's object floor and its measured
        // state per column (#82 round 5 review, P3: a 1 B charge passed every check here).
        if (recipe !== null && call !== null) {
          const funded = (budget?.allocated ?? 0) - call.start;
          expect(funded, "a point recipe's charge").toBeGreaterThanOrEqual(
            OBJECT_OVERHEAD_BYTES + 8 * this.columns.length,
          );
          funds.push(funded);
        }
        return recipe;
      } finally {
        if (call !== null) {
          wrappers.built += call.built;
          wrappers.prepaid += call.prepaid;
          wrappers.largest = Math.max(wrappers.largest, call.built);
        }
        budget = null;
        call = null;
      }
    };
    let lent = -1;
    if (c.publish)
      QueryRuntime.afterReservation = async () => {
        QueryRuntime.afterReservation = null;
        await core.harness.path.recycleLog();
        await core.harness.path.quiesce();
        lent = core.harness.path.stats().borrowedChunkBytes;
      };
    const result = await core.execute(sql);
    if (result.kind !== "rows" || !("batches" in result)) throw new TypeError("rows expected");
    const byId = (a: Record<string, unknown>, b: Record<string, unknown>) =>
      Number(a.id) - Number(b.id);
    const end = c.stored ? STORED + RESIDENT : RESIDENT;
    const exists = (id: number) => id >= 1 && id <= end;
    const expected = (c.form === "in" ? [...new Set(ids)] : ids)
      .filter(exists)
      .map((id) => ({ id, v: value(id) }))
      .sort(byId);
    expect(oracleRows(result).sort(byId), "the model's rows").toEqual(expected);
    const retained = retains(c, ids);
    if (c.publish) {
      reach.reach("published during the read");
      expect(lent > 0, `lent ${String(lent)}: retained ${String(retained)}`).toBe(retained);
      if (lent > 0) reach.reach("lent while read");
    }
    if (retained) reach.reach("one chunk retained");
    if (c.form === "union" && ids.length > 1) reach.reach("several sources");
    if (c.spread === "twoChunks" || c.spread === "boundary") reach.reach("several chunks");
    if (c.spread === "stored" || c.spread === "mixed") reach.reach("stored key");
    if (c.spread === "missing") reach.reach("missing key");
    // A point recipe builds its own memtable's wrapper, never the table's list (#82 round 2
    // review: 2,049 wrappers beside 2,048 stored groups refused a read main served).
    expect(wrappers.largest, "wrappers one point recipe's prepare call built").toBeLessThanOrEqual(
      1,
    );
    if (funds.length > 0) reach.reach("wrappers prepaid");
    if (c.spread === "stored" && c.form === "in")
      expect(wrappers.built, "a stored key builds none").toBe(0);
    expect(core.harness.path.stats().borrowedChunkBytes, "nothing stays lent").toBe(0);
  } finally {
    QueryRuntime.afterReservation = null;
    proto.buildSegments = build;
    proto.segmentAt = segmentAt;
    proto.prepareRead = prepare;
    await core.close();
  }
  expect(core.harness.governor.usedBytes, "nothing charged after close").toBe(0);
}

for (const seed of seedsFor("next-retained-key-read", [0x8201, 0x8202]))
  it(`retains a key read's chunk only when it covers the read (seed ${String(seed)})`, async () => {
    const reach = createReach("retained key read", RETAINED_KEY_READ_REACH);
    await fc.assert(
      fc.asyncProperty(caseArb, async (c) => {
        reach.beginHistory();
        await runCase(c, reach);
      }),
      {
        seed,
        numRuns: 24,
        endOnFailure: true,
        examples: [
          // The review's pairs: two keys sharing a noninitial chunk, and either side of a boundary.
          [
            {
              stored: false,
              spread: "oneChunk",
              keys: 2,
              form: "in",
              publish: true,
              pick: [1, 3, 0, 0, 0, 0, 0, 1],
            },
          ],
          [
            {
              stored: false,
              spread: "boundary",
              keys: 2,
              form: "in",
              publish: true,
              pick: [0, 0, 0, 0, 0, 0, 0, 0],
            },
          ],
          [
            {
              stored: false,
              spread: "oneChunk",
              keys: 2,
              form: "union",
              publish: true,
              pick: [0, 4, 0, 0, 0, 0, 0, 0],
            },
          ],
          [
            {
              stored: true,
              spread: "stored",
              keys: 1,
              form: "in",
              publish: false,
              pick: [7, 0, 0, 0, 0, 0, 0, 0],
            },
          ],
        ],
      },
    );
    reach.assertReached();
  }, 900_000);
