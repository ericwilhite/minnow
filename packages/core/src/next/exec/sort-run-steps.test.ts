/**
 * A sorted run written with almost no memory left.
 *
 * Law: PostgreSQL's ORDER BY, whatever a sort must write to disk. A sort is admitted for one step
 * at a time and may hold one progress loan (memory/governor.ts rule 5), so a page of a run must
 * give its step back before the next page asks for one; a statement never ends because it asked for
 * a second.
 *
 * Generated: rows of about 1 KB sorted by their text, in some histories with rows of 8 to 128 KB
 * among them, and the room other statements leave the sort. The steps that matter exist only in
 * bands a few kilobytes wide (the key buffers fill the sort's fixed room, a page's growth just fits
 * what is left, and nothing fits after it), so each history sweeps the room in small steps.
 *
 * Limits: the sort operator alone, one key mode (byte-order text), no LIMIT.
 */
import { afterAll, afterEach, beforeEach, expect, it, vi } from "vitest";
import { createReach, SORT_RUN_STEP_REACH } from "../../testing/reach.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import { Governor } from "../memory/governor.js";
import { MemorySpillService } from "../spill/memory-spill.js";
import { ArraySource, batchesOf, CollectSink, INT, TEXT, type Row } from "./join-fixtures.js";
import { drive } from "./pipeline.js";
import { SortOperator, sortMinimumBytes } from "./sort.js";
import { SpillIo } from "./spill-pool.js";

vi.setConfig({ testTimeout: 120_000 });

const reach = createReach("sorted runs under pressure", SORT_RUN_STEP_REACH);
afterAll(() => {
  reach.assertReached();
});

const KB = 1024;
const types = [INT, TEXT];

/** The last loan of each sort that a page was written on. */
let carried = new WeakMap<SpillIo, number>();
/** Pages written on a loan that had carried one already. */
let shared = 0;

beforeEach(() => {
  carried = new WeakMap();
  shared = 0;
  // eslint-disable-next-line @typescript-eslint/unbound-method -- forwarded with its receiver
  const { flush } = SpillIo.prototype;
  vi.spyOn(SpillIo.prototype, "flush").mockImplementation(async function (this: SpillIo, ...args) {
    if (args[0].rows > 0) {
      if (this.pool.owes) reach.reach("page written inside a step");
      if (this.pool.owes && args[0].rows > 1) reach.reach("page of several rows inside a step");
    }
    // Rule 5: a loan is one step's. One that already carried a page must be back by now.
    const { loans } = this.pool;
    if (this.pool.loaned && args[0].rows > 0) {
      if (carried.get(this) === loans) shared++;
      carried.set(this, loans);
    }
    await flush.apply(this, args);
    if (this.pool.loans > loans) {
      reach.reach("page written on a loan");
      carried.set(this, this.pool.loans);
    }
  });
});
afterEach(() => {
  vi.restoreAllMocks();
});

/** Sorts `rows` by their text with `room` bytes free above the sort's minimum. */
async function sorted(rows: readonly Row[], room: number): Promise<Row[]> {
  const governor = new Governor(64 * KB * KB);
  const grant = await governor.admit({
    label: "sort",
    minimumBytes: sortMinimumBytes(types),
    spillable: true,
  });
  const free = governor.capBytes - governor.reserveBytes - governor.usedBytes;
  const others = await governor.admit({
    label: "other statements",
    minimumBytes: free - room,
    spillable: false,
  });
  const sink = new CollectSink();
  const keys = [{ column: 1, direction: "asc", nulls: "last", collation: null }] as const;
  const sort = new SortOperator(
    { types, keys, limit: null, offset: 0, withTies: false },
    { grant, spill: new MemorySpillService(), queryId: 1 },
    sink,
  );
  await drive(new ArraySource(batchesOf(types, rows)), sort);
  await sort.closed;
  if (sort.profile.runs > 1) reach.reach("several runs merged");
  others.close();
  grant.close();
  expect(governor.usedBytes).toBe(0);
  return sink.rows;
}

it.each(seedsFor("sort-run-steps", [407, 420, 421, 431, 443, 467]))(
  "sorts whatever room is left (seed %i)",
  async (seed) => {
    reach.beginHistory();
    const random = mulberry32(seed);
    const pick = (n: number) => Math.floor(random() * n);
    const width = 880 + pick(110);
    // Every other history has wide rows among the others: some fit a page of 64 KB, some do not.
    const wide = seed % 2 === 1;
    const every = 40 + pick(80);
    const rows: Row[] = Array.from({ length: 1_600 }, (_, id) => {
      const length = wide && id % every === 7 ? (8 + pick(120)) * KB : width + pick(90);
      return [id, `${String(pick(1e9)).padStart(9, "0")}-${String(id)}${"w".repeat(length)}`];
    });
    if (wide) reach.reach("very wide rows among the others");
    const wanted = [...rows]
      .sort((a, b) => (String(a[1]) < String(b[1]) ? -1 : 1))
      .map(([id]) => id);
    const step = 3 * KB;
    const from = [595, 700, 740][pick(3)] ?? 595;
    for (let room = from * KB + pick(step); room < (from + 60) * KB; room += step) {
      const got = await sorted(rows, room).catch((error: unknown) => {
        throw new Error(`with ${String(room)} bytes of room`, { cause: error });
      });
      expect(got.map(([id]) => id)).toEqual(wanted);
      expect(shared, "pages on another page's loan").toBe(0);
      for (const [id, text] of got) if (rows[Number(id)]?.[1] !== text) expect(text).toBe(id);
    }
  },
);
