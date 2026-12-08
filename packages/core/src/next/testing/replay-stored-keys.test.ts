/**
 * A replayed key its live key delta already holds (REPLAY_EXISTING_KEY_RECHARGE, #123 review
 * P2-2): two indexes over one text column, 256 rows of 8,188-byte values filling each key arena to
 * 256 bytes short of 2 MiB, then the first value committed again. Its step adds an entry to each
 * delta's existing key (`KeyDelta.add`), and grows no key arena; its text chunk's arena doubles
 * (4 MiB used). Its exact charge priced a new key in each, both key arenas doubled: 8,439,876 B
 * for 4,194,304 used, 1,393,900 B past the step law.
 *
 * Law: the memory page (docs/engine/memory.mdx "Opening after a crash"): a step is charged what
 * it stores, sized exactly, but for the key batch (up to 1.5 MiB), each index's leaves (its
 * slab of 2,049 leaves, a 512-byte summary, and 16 bytes for each 32 entries) and the fixed
 * arrays' 64 KiB, so its exact charge is at most what it uses plus those; and memtable rule 2: what
 * it uses is within its charge. The lookup that finds the key is the batch replay holds, admitted
 * before it is built (`#holdLookup`), so the allocation oracle finds nothing unadmitted.
 */
import { expect, it } from "vitest";
import { RECOVERY_SCAN_BYTES } from "../format/log-frame.js";
import { Governor, type Grant } from "../memory/governor.js";
import { allocateFlat } from "../vector/vector.js";
import { need } from "../write/bytes.js";
import { REPLAY_ACTIVITY } from "../write/engine.js";
import { orderedSlabBytes } from "../write/ordered-entries.js";
import { LookupBytes, lookupBatchBytes } from "../write/step-charge.js";
import {
  autocommit,
  batch,
  column,
  Harness,
  INT,
  ints,
  powerLossImage,
  tableInput,
  TEXT,
  texts,
} from "../write/test-support.js";
import { watchReplayAllocations } from "./replay-allocations.js";

it("charges a replayed key its live delta holds no key growth", async () => {
  const h = new Harness("strict", "sim", undefined, undefined, {
    merges: { mode: "off" },
    logRecycleBytes: 1 << 30,
  });
  const path = await h.open();
  let table = 0;
  await autocommit(path, async (s) => {
    table =
      (
        await s.changeCatalog({
          kind: "createTable",
          table: tableInput("items", [column("v", TEXT), column("i", INT)], { primaryKey: null }),
        })
      ).id ?? 0;
  });
  const v = need(need(path.catalog.table(table)).columns[0]).id;
  for (const name of ["a", "b"])
    await autocommit(path, async (s) => {
      await s.changeCatalog({
        kind: "createIndex",
        index: { name, tableId: table, columnIds: [v], unique: false, role: "secondary" },
      });
    });
  const value = (k: number) => ("v" + String(k)).padEnd(8188, "x");
  const insert = (ids: number[]) =>
    autocommit(path, (s) => s.table(table).insert(batch(texts(ids.map(value)), ints(ids)), null));
  await insert(Array.from({ length: 256 }, (_, k) => k));
  await insert([0]);
  const fork = new Harness("strict", "sim", undefined, powerLossImage(h.disk), {
    merges: { mode: "off" },
  });
  await h.close();
  const watch = watchReplayAllocations(RECOVERY_SCAN_BYTES);
  try {
    await fork.open();
    watch.opened();
    const slack = 1.5 * 2 ** 20 + 65536 + 2 * (orderedSlabBytes(2049) + 512 + 16 * (2049 + 9));
    const steps = watch.steps.filter((step) => !step.read);
    // The 256 rows' step, then the repeated row's.
    expect(steps.length).toBeGreaterThanOrEqual(2);
    for (const step of steps) {
      expect(step.used, "within its exact charge").toBeLessThanOrEqual(step.exact);
      expect(step.exact, "the step law on crash replay").toBeLessThanOrEqual(step.used + slack);
    }
    // Its text chunk's arena doubles (4 MiB used); neither key arena does.
    const last = need(steps.at(-1));
    expect(last.exact - last.used, "no key arena doubled").toBeLessThan(2 ** 20);
    expect(watch.unadmitted()).toEqual([]);
  } finally {
    watch.stop();
    await fork.close();
  }
}, 120_000);

/** The slack a step's exact charge may take beyond its use (docs/engine/memory.mdx "Opening after a
 * crash"): the key batch (1.5 MiB), the fixed arrays' 64 KiB, and each index's leaves. */
const slackOf = (indexes: number, entries: number) =>
  1.5 * 2 ** 20 +
  65536 +
  indexes * (orderedSlabBytes(2049) + 512 + 16 * (2049 + Math.ceil(entries / 32)));

/** A store with a table `items(v TEXT, i INT)`, no primary key, and an index over each column list
 * of `indexes` (0 is v, 1 is i). */
async function itemsStore(indexes: ReadonlyArray<readonly number[]>) {
  const h = new Harness("strict", "sim", undefined, undefined, {
    merges: { mode: "off" },
    logRecycleBytes: 1 << 30,
  });
  const path = await h.open();
  let table = 0;
  await autocommit(path, async (s) => {
    table =
      (
        await s.changeCatalog({
          kind: "createTable",
          table: tableInput("items", [column("v", TEXT), column("i", INT)], { primaryKey: null }),
        })
      ).id ?? 0;
  });
  const columns = need(path.catalog.table(table)).columns;
  for (const [i, ids] of indexes.entries())
    await autocommit(path, async (s) => {
      await s.changeCatalog({
        kind: "createIndex",
        index: {
          name: `ix${String(i)}`,
          tableId: table,
          columnIds: ids.map((k) => need(columns[k]).id),
          unique: false,
          role: "secondary",
        },
      });
    });
  return {
    h,
    insert: (vs: Array<string | null>, is: Array<number | null>) =>
      autocommit(path, (s) => s.table(table).insert(batch(texts(vs), ints(is)), null)),
  };
}

/** Reopens a power-loss image of `h` under the allocation oracle; `check` sees its steps. */
async function reopen(
  h: Harness,
  check: (steps: ReturnType<typeof watchReplayAllocations>["steps"]) => void,
): Promise<void> {
  const fork = new Harness("strict", "sim", undefined, powerLossImage(h.disk), {
    merges: { mode: "off" },
  });
  await h.close();
  const watch = watchReplayAllocations(RECOVERY_SCAN_BYTES);
  try {
    await fork.open();
    watch.opened();
    check(watch.steps.filter((step) => !step.read));
    expect(watch.unadmitted()).toEqual([]);
  } finally {
    watch.stop();
    await fork.close();
  }
}

/**
 * A NULL tuple is never encoded (#124 review P1-1). An index over (v, i): 256 rows of 8,183-byte
 * text, each key 8,191 bytes, leaving 256 bytes of its 2 MiB key arena; then one commit repeating
 * the first row beside (2 MiB of text, NULL). The tuple has no entry, so the writer takes it at any
 * size; replay encoded it whole before skipping it, growing the key batch past the catalog key
 * limit that sizes it: 10,492,683 B used for 9,967,844 B charged. Alone, (1 MiB, NULL) in an empty
 * table: 3,163,159 used for 2,644,828.
 *
 * Law: memtable rule 2 (write/memtable.ts): what a step allocates is within its charge; the step
 * law above bounds the charge.
 */
it("never encodes an index tuple with a NULL, beside a held key or alone", async () => {
  {
    const { h, insert } = await itemsStore([[0, 1]]);
    const vs = Array.from({ length: 256 }, (_, k) => String(k).padEnd(8183, "x"));
    await insert(
      vs,
      vs.map((_, k) => k),
    );
    await insert([need(vs[0]), "x".repeat(2 ** 21)], [0, null]);
    await reopen(h, (steps) => {
      expect(steps.length).toBeGreaterThanOrEqual(2);
      for (const step of steps) {
        expect(step.used, "within its exact charge").toBeLessThanOrEqual(step.exact);
        expect(step.exact, "the step law").toBeLessThanOrEqual(step.used + slackOf(1, 258));
      }
    });
  }
  {
    const { h, insert } = await itemsStore([[0, 1]]);
    await insert(["x".repeat(2 ** 20)], [null]);
    await reopen(h, (steps) => {
      const last = need(steps.at(-1));
      expect(last.used, "within its exact charge").toBeLessThanOrEqual(last.exact);
    });
  }
}, 120_000);

/** The image of the held-key case: two indexes over v, 256 rows of 8,188-byte values filling
 * each key arena to 256 bytes short of 2 MiB, then the first row again. Replay holds a lookup. */
async function heldImage() {
  const { h, insert } = await itemsStore([[0], [0]]);
  const vs = Array.from({ length: 256 }, (_, k) => String(k).padEnd(8188, "x"));
  await insert(
    vs,
    vs.map((_, k) => k),
  );
  await insert([need(vs[0])], [0]);
  const image = powerLossImage(h.disk);
  await h.close();
  return image;
}

/**
 * Pricing does not depend on credit the row account can give back (#124 review P2-1). Two indexes
 * over v, 256 distinct 8,188-byte values filling each key arena to 256 bytes short of 2 MiB, then
 * the first again. Before each step the row grant's own reclaimer returns its idle credit, as the
 * governor may. The lookup borrowed that credit; refused, the repeated key was priced new in both
 * deltas: charged 8,439,876 B for 4,194,304 used, and at a 19 MiB cap the open was refused. Its
 * lookup batch is now admitted for the whole replay.
 *
 * Law: the step law, on what the step is admitted (`charged`), not only its exact charge; and the
 * open fits at the cap it fits without the reclaim.
 */
it("prices a held key the same after idle row credit is reclaimed", async () => {
  const image = await heldImage();
  for (const reclaim of [false, true]) {
    const fork = new Harness("strict", "sim", undefined, powerLossImage(image), {
      merges: { mode: "off" },
    });
    Object.defineProperty(fork, "governor", { value: new Governor(19 * 2 ** 20) });
    let rows: Grant | undefined;
    const previous = Governor.observeHoldings;
    Governor.observeHoldings = (grant, delta) => {
      previous?.(grant, delta);
      if ((grant as Grant & { label: string }).label === "write path") rows = grant;
    };
    let reclaimed = 0;
    REPLAY_ACTIVITY.step = () => {
      if (!reclaim || rows === undefined) return;
      const free = rows.held - rows.allocated - rows.loaned;
      if (free > 0) reclaimed++;
      (rows as unknown as { reclaim(bytes: number): unknown }).reclaim(free);
    };
    const watch = watchReplayAllocations(RECOVERY_SCAN_BYTES);
    let opened = false;
    try {
      await fork.open();
      opened = true;
      watch.opened();
      if (reclaim) expect(reclaimed, "idle credit was reclaimed").toBeGreaterThan(0);
      const last = need(watch.steps.filter((step) => !step.read).at(-1));
      expect(last.used, "within its charge").toBeLessThanOrEqual(last.charged);
      expect(last.charged, "the step law on what it is admitted").toBeLessThanOrEqual(
        last.used + slackOf(2, 257),
      );
      expect(watch.unadmitted()).toEqual([]);
    } finally {
      REPLAY_ACTIVITY.step = null;
      Governor.observeHoldings = previous;
      watch.stop();
      if (opened) await fork.close();
    }
  }
}, 120_000);

/** Every `LookupBytes` replay allocates from, while `watch` runs, and each allocation. */
async function watchLookups<T>(
  watch: () => Promise<T>,
  allocated?: (bytes: number) => void,
): Promise<{ readonly result: T; readonly lookups: ReadonlySet<LookupBytes> }> {
  const lookups = new Set<LookupBytes>();
  // eslint-disable-next-line @typescript-eslint/unbound-method -- called with its receiver below
  const allocate = LookupBytes.prototype.allocate;
  LookupBytes.prototype.allocate = function (this: LookupBytes, bytes: number) {
    lookups.add(this);
    allocated?.(bytes);
    return allocate.call(this, bytes);
  };
  try {
    return { result: await watch(), lookups };
  } finally {
    LookupBytes.prototype.allocate = allocate;
  }
}

/**
 * Replay gives its lookup batch back when it ends, whether the store opens, the open is cancelled
 * or it is refused (#124 r2 gate P3-2: without the release, 39–49 KB of row credit stayed
 * allocated for the engine's lifetime; released only on success, a cancelled or refused open kept
 * it). Refusals at caps from 13 to 18 MiB: those past the lookup's hold count.
 */
it("gives the lookup batch back on success, cancel and refusal", async () => {
  const image = await heldImage();
  const cases: Array<["opens" | "cancelled" | "refused", number]> = [
    ["opens", 256],
    ["cancelled", 256],
    ...[13, 14, 15, 16, 17, 18].map((cap): ["refused", number] => ["refused", cap]),
  ];
  let refusedHolding = 0;
  for (const [outcome, cap] of cases) {
    const fork = new Harness("strict", "sim", undefined, powerLossImage(image), {
      merges: { mode: "off" },
    });
    if (outcome === "refused")
      Object.defineProperty(fork, "governor", { value: new Governor(cap * 2 ** 20) });
    const stop = new AbortController();
    fork.signal = stop.signal;
    let steps = 0;
    REPLAY_ACTIVITY.step = () => {
      // The first insert step runs after the lookup is held; cancel at the second.
      if (outcome === "cancelled" && ++steps === 2) stop.abort(new Error("cancelled by the test"));
    };
    let failure: unknown = null;
    const { result: opened, lookups } = await watchLookups(async () => {
      try {
        await fork.open();
        return true;
      } catch (error) {
        failure = error;
        return false;
      } finally {
        REPLAY_ACTIVITY.step = null;
      }
    });
    // A refusal before the lookup was held, or a cap the store opens at, shows nothing here.
    if (outcome === "refused" && (opened || lookups.size === 0)) {
      if (opened) await fork.close();
      continue;
    }
    if (outcome === "refused") refusedHolding++;
    expect(opened, `${outcome}: ${String(failure)}`).toBe(outcome === "opens");
    expect(lookups.size, `${outcome}: a lookup was held`).toBeGreaterThan(0);
    for (const lookup of lookups)
      expect([lookup.size, lookup.used], `${outcome}: given back`).toEqual([0, 0]);
    if (opened) await fork.close();
    else expect(fork.governor.usedBytes, `${outcome}: nothing left held`).toBe(0);
  }
  expect(refusedHolding, "a refusal after the lookup was held").toBeGreaterThan(0);
}, 120_000);

/**
 * The lookup batch is built only after its hold is allocated in the row account (memory/governor.ts:
 * every byte is admitted before it exists). The allocation oracle sees the grant's events, not the
 * lookup's, so building the batch first and holding it after passes every other test (#124 r2 gate
 * P3-2). Here the write path's allocations during replay and the lookup's, in order.
 */
it("builds the lookup batch only after its hold is allocated", async () => {
  const image = await heldImage();
  const fork = new Harness("strict", "sim", undefined, powerLossImage(image), {
    merges: { mode: "off" },
  });
  const events: string[] = [];
  const watched = new WeakSet();
  const previous = Governor.observeHoldings;
  Governor.observeHoldings = (grant, delta) => {
    previous?.(grant, delta);
    if ((grant as Grant & { label: string }).label !== "write path" || watched.has(grant)) return;
    watched.add(grant);
    const allocate = grant.allocate.bind(grant);
    grant.allocate = (bytes: number) => {
      const ok = allocate(bytes);
      if (ok && REPLAY_ACTIVITY.replaying > 0) events.push(`grant ${String(bytes)}`);
      return ok;
    };
  };
  try {
    await watchLookups(
      () => fork.open(),
      (bytes) => events.push(`lookup ${String(bytes)}`),
    );
  } finally {
    Governor.observeHoldings = previous;
  }
  await fork.close();
  // Two secondary text indexes: tuple-limited keys of up to 39,342 bytes (`lookupWidth`).
  const first = events.findIndex((event) => event.startsWith("lookup "));
  expect(first, "the lookup batch was built").toBeGreaterThanOrEqual(0);
  expect(events.slice(0, first), "its hold is allocated first").toContain(
    `grant ${String(lookupBatchBytes(39_342))}`,
  );
}, 120_000);

/**
 * A NUMERIC key is priced at its encoded width (#124 review P2-2). An index over (v TEXT, n
 * NUMERIC): 256 keys whose n is 0 fill the key arena to 256 bytes short of 2 MiB; then ("s", 0)
 * again and (251 bytes, 0), a key of exactly 256 bytes. Each NUMERIC component was priced 33
 * bytes, 0's two: the new key 287 bytes, the arena doubled. 4,218,084 B charged for 20,996 used.
 */
it("prices a NUMERIC key at its encoded width", async () => {
  const h = new Harness("strict", "sim", undefined, undefined, {
    merges: { mode: "off" },
    logRecycleBytes: 1 << 30,
  });
  const path = await h.open();
  const numeric = { kind: "decimal", precision: null, scale: null } as const;
  let table = 0;
  await autocommit(path, async (s) => {
    table =
      (
        await s.changeCatalog({
          kind: "createTable",
          table: tableInput("t", [column("v", TEXT), column("n", numeric)], { primaryKey: null }),
        })
      ).id ?? 0;
  });
  await autocommit(path, async (s) => {
    await s.changeCatalog({
      kind: "createIndex",
      index: {
        name: "ix",
        tableId: table,
        columnIds: need(path.catalog.table(table)).columns.map((c) => c.id),
        unique: false,
        role: "secondary",
      },
    });
  });
  // Zeros: a freshly allocated NUMERIC vector.
  const insert = (vs: string[]) =>
    autocommit(path, (s) =>
      s
        .table(table)
        .insert(batch(texts(vs), { ...allocateFlat(numeric, vs.length), length: vs.length }), null),
    );
  // Each (text, 0) key is its text and five bytes; 256 of them leave 256 bytes of 2 MiB.
  const other = 2 ** 21 - 256 - 256 * 5 - 1;
  await insert(
    Array.from({ length: 256 }, (_, k) =>
      k === 0 ? "s" : String(k).padEnd(Math.floor(other / 255) + Number(k <= other % 255), "x"),
    ),
  );
  await insert(["s", "y".repeat(251)]);
  await reopen(h, (steps) => {
    const last = need(steps.at(-1));
    expect(last.used, "within its exact charge").toBeLessThanOrEqual(last.exact);
    expect(last.exact, "the step law").toBeLessThanOrEqual(last.used + slackOf(1, 258));
  });
}, 120_000);

/**
 * A held key at six full key arrays (#124 review P3-3). Replay reaches more deltas than a
 * row-filled memtable holds: indexes created over stored rows backfill a row-empty memtable,
 * which takes a step whatever its bytes (`memtableTakes`). 32,768 stored INTs, six indexes
 * created after the log is recycled, then one stored INT again, before the flush publishes. Its
 * step adds an entry to each of six deltas of 32,768 keys. Priced as a new key in each, every
 * delta's key arrays doubled: 11,382,800 B for 11,125,300 allowed, even with the generic slack.
 */
it("charges a held key beside six backfilled deltas of full key arrays no key growth", async () => {
  let block = false;
  let release: () => void = () => undefined;
  const gate = new Promise<void>((resolve) => {
    release = resolve;
  });
  const h = new Harness("strict", "sim", undefined, undefined, {
    merges: { mode: "off" },
    logRecycleBytes: 1 << 30,
    beforeFlushPublish: () => (block ? gate : Promise.resolve()),
  });
  const path = await h.open();
  let table = 0;
  await autocommit(path, async (s) => {
    table =
      (
        await s.changeCatalog({
          kind: "createTable",
          table: tableInput("t", [column("v", INT)], { primaryKey: null }),
        })
      ).id ?? 0;
  });
  const put = (vs: number[]) =>
    autocommit(path, (s) => s.table(table).insert(batch(ints(vs)), null));
  for (let k = 0; k < 32_768; k += 2048) await put(Array.from({ length: 2048 }, (_, j) => k + j));
  await path.quiesce();
  await path.recycleLog();
  block = true;
  const v = need(need(path.catalog.table(table)).columns[0]).id;
  for (let i = 0; i < 6; i++)
    await autocommit(path, async (s) => {
      await s.changeCatalog({
        kind: "createIndex",
        index: {
          name: `ix${String(i)}`,
          tableId: table,
          columnIds: [v],
          unique: false,
          role: "secondary",
        },
      });
    });
  await put([1]);
  const fork = new Harness("strict", "sim", undefined, powerLossImage(h.disk), {
    merges: { mode: "off" },
  });
  release();
  await h.close();
  const watch = watchReplayAllocations(RECOVERY_SCAN_BYTES);
  try {
    const reopened = await fork.open();
    watch.opened();
    const memtable = reopened.liveMemtable(table, 0).memtable;
    expect(memtable.rowCount).toBe(1);
    expect(Array.from(memtable.deltas.values(), (d) => [d.keyCount, d.entryCount])).toEqual(
      Array.from({ length: 6 }, () => [32_768, 32_769]),
    );
    const last = need(watch.steps.filter((step) => !step.read).at(-1));
    expect(last.used, "within its exact charge").toBeLessThanOrEqual(last.exact);
    expect(last.exact, "the step law").toBeLessThanOrEqual(last.used + slackOf(6, 32_769));
    expect(watch.unadmitted()).toEqual([]);
  } finally {
    watch.stop();
    await fork.close();
  }
}, 120_000);

/**
 * The same in an index backfill (INDEX_BACKFILL_EXISTING_KEY_RECHARGE): 1,280 rows of 8,188-byte
 * values, the first 256 distinct and the rest the first value again, then CREATE INDEX over them
 * in the log. Replay backfills the index a chunk at a time, one per memtable segment (a memtable
 * holds 8 MiB): the first fills the key arena with all 256 keys, the second only repeats the
 * first key. Its exact charge priced that key as new, the key arena doubled: 5,820,376 B for
 * 1,605,592 used, 4,214,784 B past the step law.
 */
it("charges a backfill chunk's keys an earlier chunk stored no key growth", async () => {
  const h = new Harness("strict", "sim", undefined, undefined, {
    merges: { mode: "off" },
    logRecycleBytes: 1 << 30,
  });
  const path = await h.open();
  let table = 0;
  await autocommit(path, async (s) => {
    table =
      (
        await s.changeCatalog({
          kind: "createTable",
          table: tableInput("items", [column("v", TEXT), column("i", INT)], { primaryKey: null }),
        })
      ).id ?? 0;
  });
  const v = need(need(path.catalog.table(table)).columns[0]).id;
  const value = (k: number) => ("v" + String(k)).padEnd(8188, "x");
  const insert = (ids: number[]) =>
    autocommit(path, (s) => s.table(table).insert(batch(texts(ids.map(value)), ints(ids)), null));
  await insert(Array.from({ length: 256 }, (_, k) => k));
  for (let r = 0; r < 8; r++) await insert(Array.from({ length: 128 }, () => 0));
  await autocommit(path, async (s) => {
    await s.changeCatalog({
      kind: "createIndex",
      index: { name: "a", tableId: table, columnIds: [v], unique: false, role: "secondary" },
    });
  });
  const fork = new Harness("strict", "sim", undefined, powerLossImage(h.disk), {
    merges: { mode: "off" },
  });
  await h.close();
  const watch = watchReplayAllocations(RECOVERY_SCAN_BYTES);
  try {
    await fork.open();
    watch.opened();
    const slack = 1.5 * 2 ** 20 + 65536 + orderedSlabBytes(2049) + 512 + 16 * (2049 + 40);
    const steps = watch.steps.filter((step) => !step.read);
    for (const step of steps) {
      expect(step.used, "within its exact charge").toBeLessThanOrEqual(step.exact);
      expect(step.exact, "the step law on crash replay").toBeLessThanOrEqual(step.used + slack);
    }
    // The backfill's last chunk, which only repeats the first key: its key arena does not double.
    // Its charge, not what it uses: the put adds the key at the slot its pricing found (#124 r3)
    // and encodes nothing, so the key batch charged at its most is never built (55,556 B used).
    // A doubled 2 MiB arena alone is charged 4 MiB (5,820,376 B before the fix).
    const last = need(steps.at(-1));
    expect(last.exact, "no key arena doubled").toBeLessThan(2 ** 21);
    expect(watch.unadmitted()).toEqual([]);
  } finally {
    watch.stop();
    await fork.close();
  }
}, 120_000);
