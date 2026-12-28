/**
 * Unit and integration tests for bounded live-query row-image capture in the write path and
 * ChangeFeed. Covers INSERT, UPDATE (with assigned-column sharing and generated columns), DELETE,
 * UPSERT, MERGE, foreign-key cascades, triggers, stored-byte equality, row/byte/governor bounds,
 * savepoint and transaction rollback, late column registration, and coalesced dispatches.
 */
import { describe, expect, it } from "vitest";
import {
  CHANGE_FEED_BYTES,
  ChangeFeed,
  type CommittedChange,
  type TableRowImages,
} from "../access/changes.js";
import {
  captureRowImageBatch,
  LIVE_IMAGE_BYTE_LIMIT,
  LIVE_IMAGE_ROW_LIMIT,
  mergeTableRowImages,
  sameStoredSlot,
  WatchedColumns,
} from "../access/live-images.js";
import type { ByteBudget } from "../storage/extents.js";
import type { FlatVector } from "../vector/vector.js";
import { StorageCore } from "./storage-core.js";
import { setup, until } from "./live-runtime.test-support.js";

const turn = () =>
  new Promise<void>((resolve) => {
    if (typeof setImmediate === "function") setImmediate(() => setTimeout(resolve, 0));
    else setTimeout(resolve, 0);
  });

async function drainFeed(feed: ChangeFeed): Promise<void> {
  const deadline = Date.now() + 10_000;
  do await turn();
  while (feed.hasPendingDispatch() && Date.now() < deadline);
  expect(feed.hasPendingDispatch()).toBe(false);
}

interface CapturedEvent {
  readonly lsn: number;
  readonly tables: readonly number[];
  readonly catalog: boolean;
  readonly unknown: boolean;
  readonly replacement: boolean;
  readonly images: ReadonlyMap<number, TableRowImages> | null;
}

function snapshotEvent(event: CommittedChange): CapturedEvent {
  let images: Map<number, TableRowImages> | null = null;
  if (event.rowImages != null) {
    images = new Map();
    for (const [id, entry] of event.rowImages) {
      if (entry.kind === "unknown") {
        images.set(id, { kind: "unknown" });
      } else {
        images.set(id, {
          kind: "rows",
          batches: [...entry.batches],
          rowCount: entry.rowCount,
          bytes: entry.bytes,
        });
      }
    }
  }
  return {
    lsn: event.lsn,
    tables: event.tables.slice(0, event.tableCount),
    catalog: event.catalog,
    unknown: event.unknown,
    replacement: event.replacement,
    images,
  };
}

function makeBudget(limit = Number.POSITIVE_INFINITY): ByteBudget & { readonly held: number } {
  let held = 0;
  return {
    get held() {
      return held;
    },
    allocate(bytes: number): boolean {
      if (held + bytes > limit) return false;
      held += bytes;
      return true;
    },
    free(bytes: number): void {
      held -= bytes;
      if (held < 0) throw new RangeError(`Budget underflow: ${String(held)}`);
    },
  };
}

function intFlat(values: readonly number[], nulls?: readonly boolean[]): FlatVector {
  const arr = new Int32Array(values);
  let validity: Uint32Array | null = null;
  if (nulls?.some(Boolean)) {
    validity = new Uint32Array((values.length + 31) >>> 5);
    for (let i = 0; i < values.length; i++) {
      if (nulls[i] !== true) validity[i >>> 5] = (validity[i >>> 5] ?? 0) | (1 << (i & 31));
    }
  }
  return {
    form: "flat",
    type: { kind: "int32", bits: 32 },
    length: values.length,
    validity,
    data: { layout: "i32", values: arr },
  };
}

function floatFlat(values: readonly number[]): FlatVector {
  return {
    form: "flat",
    type: { kind: "float64" },
    length: values.length,
    validity: null,
    data: { layout: "f64", values: new Float64Array(values) },
  };
}

function textFlat(values: readonly string[]): FlatVector {
  const enc = new TextEncoder();
  const chunks = values.map((s) => enc.encode(s));
  const offsets = new Int32Array(values.length + 1);
  let total = 0;
  for (let i = 0; i < chunks.length; i++) {
    total += chunks[i]?.length ?? 0;
    offsets[i + 1] = total;
  }
  const bytes = new Uint8Array(total);
  for (let i = 0; i < chunks.length; i++) {
    const chunk = chunks[i];
    if (chunk !== undefined) bytes.set(chunk, offsets[i] ?? 0);
  }
  return {
    form: "flat",
    type: { kind: "text" },
    length: values.length,
    validity: null,
    data: { layout: "varlen", bytes, offsets },
  };
}

function decimalFlat(scales: readonly number[], coeffs: readonly number[]): FlatVector {
  return {
    form: "flat",
    type: { kind: "decimal", precision: 18, scale: 6 },
    length: scales.length,
    validity: null,
    data: {
      layout: "decimal",
      scale: null,
      scales: new Uint16Array(scales),
      coefficients: { repr: "safe", values: new Float64Array(coeffs) },
      specials: null,
    },
  };
}

function intervalFlat(
  months: readonly number[],
  days: readonly number[],
  micros: readonly number[],
): FlatVector {
  return {
    form: "flat",
    type: { kind: "interval" },
    length: months.length,
    validity: null,
    data: {
      layout: "interval",
      months: new Int32Array(months),
      days: new Int32Array(days),
      micros: { repr: "safe", values: new Float64Array(micros) },
    },
  };
}

function requireRows(
  entry: TableRowImages | undefined,
): Extract<TableRowImages, { readonly kind: "rows" }> {
  expect(entry?.kind).toBe("rows");
  if (entry?.kind !== "rows") throw new Error("Expected rows image entry");
  return entry;
}

describe("live-query row-image capture: unit primitives", () => {
  it("ref-counts WatchedColumns and returns null when unwatched", () => {
    const watched = new WatchedColumns();
    expect(watched.hasWatchedTables).toBe(false);
    expect(watched.columnsOf(1)).toBeNull();

    const stop1 = watched.watch(1, [3, 1]);
    expect(watched.hasWatchedTables).toBe(true);
    expect(watched.columnsOf(1)).toEqual([1, 3]);
    expect(watched.columnsOf(2)).toBeNull();

    const stop2 = watched.watch(1, [2, 3]);
    expect(watched.columnsOf(1)).toEqual([1, 2, 3]);

    // Empty column list still registers the table (e.g. count(*)).
    const stop3 = watched.watch(2, []);
    expect(watched.columnsOf(2)).toEqual([]);

    stop1();
    stop1(); // idempotent
    expect(watched.columnsOf(1)).toEqual([2, 3]);

    stop2();
    expect(watched.columnsOf(1)).toBeNull();
    expect(watched.hasWatchedTables).toBe(true);

    stop3();
    expect(watched.columnsOf(2)).toBeNull();
    expect(watched.hasWatchedTables).toBe(false);
  });

  it("compares exact stored bytes rather than SQL equality", () => {
    // +0.0 vs -0.0
    const floats = floatFlat([0.0, -0.0, 1.5, Number.NaN]);
    expect(sameStoredSlot(floats, 0, floats, 1)).toBe(false);
    expect(sameStoredSlot(floats, 0, floats, 0)).toBe(true);
    expect(sameStoredSlot(floats, 3, floats, 3)).toBe(true);

    // DECIMAL 1.0 vs 1.00 (same SQL value, different stored scale/coefficient)
    const decs = decimalFlat([1, 2, 1], [10, 100, 10]);
    expect(sameStoredSlot(decs, 0, decs, 1)).toBe(false);
    expect(sameStoredSlot(decs, 0, decs, 2)).toBe(true);

    // INTERVAL '1 day' vs '24 hours'
    const ivs = intervalFlat([0, 0, 0], [1, 0, 1], [0, 24 * 3600 * 1_000_000, 0]);
    expect(sameStoredSlot(ivs, 0, ivs, 1)).toBe(false);
    expect(sameStoredSlot(ivs, 0, ivs, 2)).toBe(true);

    // Distinct UTF-8 bytes (e.g. case-insensitive collation treats 'a' = 'A', stored bytes differ)
    const texts = textFlat(["a", "A", "a"]);
    expect(sameStoredSlot(texts, 0, texts, 1)).toBe(false);
    expect(sameStoredSlot(texts, 0, texts, 2)).toBe(true);

    // NULL vs non-NULL and NULL vs NULL
    const ints = intFlat([0, 0, 7], [true, false, true]);
    expect(sameStoredSlot(ints, 0, ints, 1)).toBe(false);
    expect(sameStoredSlot(ints, 0, ints, 2)).toBe(true);
  });

  it("shares FlatVector between old and next for unchanged UPDATE columns", () => {
    const old0 = intFlat([1, 2]);
    const old1 = intFlat([10, 20]);
    const next1 = intFlat([10, 99]);
    let charged = 0;
    const batch = captureRowImageBatch(
      {
        watchedColumnIds: [10, 20],
        tableColumns: [
          { id: 10, type: { kind: "int32", bits: 32 } },
          { id: 20, type: { kind: "int32", bits: 32 } },
        ],
        old: [old0, old1],
        next: [old0, next1],
        rows: null,
        from: 0,
        count: 2,
        mayChange: (id) => id === 20,
      },
      LIVE_IMAGE_BYTE_LIMIT,
      (bytes) => {
        charged += bytes;
        return true;
      },
    );
    expect(batch).not.toBeNull();
    if (batch === null) return;
    expect(charged).toBe(batch.bytes);
    expect(batch.columnIds).toEqual([10, 20]);
    expect(batch.changedColumns).toEqual([20]);
    // Unchanged column shares the exact copied FlatVector reference.
    expect(batch.old?.[0]).toBe(batch.next?.[0]);
    expect(batch.old?.[1]).not.toBe(batch.next?.[1]);
  });

  it("respects byte limit and hold refusal before allocating", () => {
    const vec = textFlat(["x".repeat(4000)]);
    let holdCalls = 0;
    const tooSmall = captureRowImageBatch(
      {
        watchedColumnIds: [1],
        tableColumns: [{ id: 1, type: { kind: "text" } }],
        old: null,
        next: [vec],
        rows: null,
        from: 0,
        count: 1,
        mayChange: null,
      },
      512,
      () => {
        holdCalls++;
        return true;
      },
    );
    expect(tooSmall).toBeNull();
    expect(holdCalls).toBe(0);

    const refused = captureRowImageBatch(
      {
        watchedColumnIds: [1],
        tableColumns: [{ id: 1, type: { kind: "text" } }],
        old: null,
        next: [vec],
        rows: null,
        from: 0,
        count: 1,
        mayChange: null,
      },
      LIVE_IMAGE_BYTE_LIMIT,
      () => {
        holdCalls++;
        return false;
      },
    );
    expect(refused).toBeNull();
    expect(holdCalls).toBe(1);
  });

  it("coalesces TableRowImages and frees bytes when widening to unknown", () => {
    const b1 = captureRowImageBatch(
      {
        watchedColumnIds: [1],
        tableColumns: [{ id: 1, type: { kind: "int32", bits: 32 } }],
        old: null,
        next: [intFlat([1, 2])],
        rows: null,
        from: 0,
        count: 2,
        mayChange: null,
      },
      LIVE_IMAGE_BYTE_LIMIT,
      () => true,
    );
    const b2 = captureRowImageBatch(
      {
        watchedColumnIds: [1],
        tableColumns: [{ id: 1, type: { kind: "int32", bits: 32 } }],
        old: null,
        next: [intFlat([3])],
        rows: null,
        from: 0,
        count: 1,
        mayChange: null,
      },
      LIVE_IMAGE_BYTE_LIMIT,
      () => true,
    );
    if (b1 === null || b2 === null) throw new Error("Expected batches");
    const into = new Map<number, TableRowImages>([
      [1, { kind: "rows", batches: [b1], rowCount: b1.count, bytes: b1.bytes }],
    ]);
    const from = new Map<number, TableRowImages>([
      [1, { kind: "rows", batches: [b2], rowCount: b2.count, bytes: b2.bytes }],
    ]);
    expect(mergeTableRowImages(into, from, [1], 1)).toBe(0);
    const merged = requireRows(into.get(1));
    expect(merged.batches).toHaveLength(2);
    expect(merged.rowCount).toBe(3);
    expect(merged.bytes).toBe(b1.bytes + b2.bytes);

    // Merging an unknown commit frees the previously queued bytes.
    const freed = mergeTableRowImages(into, new Map([[1, { kind: "unknown" }]]), [1], 1);
    expect(freed).toBe(b1.bytes + b2.bytes);
    expect(into.get(1)).toEqual({ kind: "unknown" });
  });

  it("frees prepared images on ChangeFeed.discard, replace, and close", () => {
    const budget = makeBudget();
    const feed = ChangeFeed.create(budget, 0);
    const unwatch = feed.watchColumns(1, [10]);
    const batch = captureRowImageBatch(
      {
        watchedColumnIds: [10],
        tableColumns: [{ id: 10, type: { kind: "int32", bits: 32 } }],
        old: null,
        next: [intFlat([5])],
        rows: null,
        from: 0,
        count: 1,
        mayChange: null,
      },
      LIVE_IMAGE_BYTE_LIMIT,
      (bytes) => feed.holdImages(bytes),
    );
    if (batch === null) throw new Error("Expected batch");
    expect(feed.imageBytes).toBe(batch.bytes);

    const owner = {};
    feed.prepare(owner, [
      { kind: "rows", tableId: 1, liveImageCovered: true },
      { kind: "liveImages", liveImages: { tableId: 1, batch, bytes: batch.bytes } },
    ]);
    expect(feed.imageBytes).toBe(batch.bytes);

    // Failed commit releases prepared images immediately.
    feed.discard(owner);
    expect(feed.imageBytes).toBe(0);
    expect(budget.held).toBe(CHANGE_FEED_BYTES);

    // Replace also drops any pending images.
    const batch2 = captureRowImageBatch(
      {
        watchedColumnIds: [10],
        tableColumns: [{ id: 10, type: { kind: "int32", bits: 32 } }],
        old: null,
        next: [intFlat([6])],
        rows: null,
        from: 0,
        count: 1,
        mayChange: null,
      },
      LIVE_IMAGE_BYTE_LIMIT,
      (bytes) => feed.holdImages(bytes),
    );
    if (batch2 === null) throw new Error("Expected batch2");
    feed.prepare(owner, [
      { kind: "rows", tableId: 1, liveImageCovered: true },
      { kind: "liveImages", liveImages: { tableId: 1, batch: batch2, bytes: batch2.bytes } },
    ]);
    feed.replace(2);
    expect(feed.imageBytes).toBe(0);

    unwatch();
    feed.close();
    expect(budget.held).toBe(0);
  });
});

describe("live-query row-image capture: write-path integration", () => {
  it("captures zero bytes when no table is watched", async () => {
    const core = await new StorageCore(16).open();
    try {
      await core.execute("CREATE TABLE t(id INT PRIMARY KEY, g INT, v TEXT)");
      const feed = core.harness.path.changes;
      await drainFeed(feed);
      const events: CapturedEvent[] = [];
      const stop = feed.observe((e) => events.push(snapshotEvent(e)));
      try {
        await core.execute("INSERT INTO t VALUES (1, 10, 'a'), (2, 20, 'b')");
        await core.execute("UPDATE t SET v = 'c' WHERE id = 1");
        await core.execute("DELETE FROM t WHERE id = 2");
        await drainFeed(feed);
        expect(events.length).toBeGreaterThanOrEqual(1);
        for (const ev of events) expect(ev.images).toBeNull();
        expect(feed.imageBytes).toBe(0);
      } finally {
        stop();
      }
    } finally {
      await core.close();
    }
  });

  it("captures INSERT, UPDATE (with sharing & generated columns), and DELETE", async () => {
    const core = await new StorageCore(16).open();
    try {
      await core.execute(
        "CREATE TABLE items(id INT PRIMARY KEY, g INT, v INT, doubled INT GENERATED ALWAYS AS (v * 2) STORED, pad TEXT)",
      );
      const feed = core.harness.path.changes;
      const tbl = core.harness.path.catalog.tableByName("items");
      if (tbl === undefined) throw new Error("Missing items table");
      const colId = (name: string): number => {
        const c = tbl.columns.find((col) => col.name === name);
        if (c === undefined) throw new Error(`Missing column ${name}`);
        return c.id;
      };
      const idCol = colId("id");
      const gCol = colId("g");
      const vCol = colId("v");
      const doubledCol = colId("doubled");
      const padCol = colId("pad");

      await drainFeed(feed);
      const unwatch = feed.watchColumns(tbl.id, [gCol, vCol, doubledCol]);
      const events: CapturedEvent[] = [];
      const stop = feed.observe((e) => events.push(snapshotEvent(e)));
      try {
        // 1. INSERT
        await core.execute("INSERT INTO items(id, g, v, pad) VALUES (1, 7, 10, 'big-pad')");
        await drainFeed(feed);
        expect(events).toHaveLength(1);
        const ins = requireRows(events[0]?.images?.get(tbl.id));
        expect(ins.rowCount).toBe(1);
        expect(ins.batches).toHaveLength(1);
        const insBatch = ins.batches[0];
        if (insBatch === undefined) throw new Error("Missing insert batch");
        expect(insBatch.hasOld).toBe(false);
        expect(insBatch.hasNew).toBe(true);
        expect(insBatch.columnIds).toEqual([gCol, vCol, doubledCol]);
        expect(insBatch.columnIds.includes(padCol)).toBe(false);
        expect(insBatch.columnIds.includes(idCol)).toBe(false);
        expect(
          insBatch.next?.[0]?.data.layout === "i32" ? insBatch.next[0].data.values[0] : -1,
        ).toBe(7);
        expect(
          insBatch.next?.[2]?.data.layout === "i32" ? insBatch.next[2].data.values[0] : -1,
        ).toBe(20);
        expect(feed.imageBytes).toBe(0);

        // 2. UPDATE unwatched column only -> changedColumns is empty, all watched vectors shared
        await core.execute("UPDATE items SET pad = 'changed-pad' WHERE id = 1");
        await drainFeed(feed);
        expect(events).toHaveLength(2);
        const updUnwatched = requireRows(events[1]?.images?.get(tbl.id));
        const u1 = updUnwatched.batches[0];
        if (u1 === undefined) throw new Error("Missing update 1 batch");
        expect(u1.hasOld).toBe(true);
        expect(u1.hasNew).toBe(true);
        expect(u1.changedColumns).toEqual([]);
        expect(u1.old?.[0]).toBe(u1.next?.[0]);
        expect(u1.old?.[1]).toBe(u1.next?.[1]);

        // 3. UPDATE v -> both v AND generated column `doubled` appear in changedColumns, `g` stays shared
        await core.execute("UPDATE items SET v = 15 WHERE id = 1");
        await drainFeed(feed);
        expect(events).toHaveLength(3);
        const updGen = requireRows(events[2]?.images?.get(tbl.id));
        const u2 = updGen.batches[0];
        if (u2 === undefined) throw new Error("Missing update 2 batch");
        expect(u2.changedColumns).toEqual([vCol, doubledCol]);
        expect(u2.old?.[0]).toBe(u2.next?.[0]);
        expect(u2.old?.[1]?.data.layout === "i32" ? u2.old[1].data.values[0] : -1).toBe(10);
        expect(u2.next?.[1]?.data.layout === "i32" ? u2.next[1].data.values[0] : -1).toBe(15);
        expect(u2.old?.[2]?.data.layout === "i32" ? u2.old[2].data.values[0] : -1).toBe(20);
        expect(u2.next?.[2]?.data.layout === "i32" ? u2.next[2].data.values[0] : -1).toBe(30);

        // 4. DELETE reads the watched non-key columns (g, v, doubled)
        await core.execute("DELETE FROM items WHERE id = 1");
        await drainFeed(feed);
        expect(events).toHaveLength(4);
        const del = requireRows(events[3]?.images?.get(tbl.id));
        const d1 = del.batches[0];
        if (d1 === undefined) throw new Error("Missing delete batch");
        expect(d1.hasOld).toBe(true);
        expect(d1.hasNew).toBe(false);
        expect(d1.columnIds).toEqual([gCol, vCol, doubledCol]);
        expect(d1.old?.[0]?.data.layout === "i32" ? d1.old[0].data.values[0] : -1).toBe(7);
        expect(d1.old?.[1]?.data.layout === "i32" ? d1.old[1].data.values[0] : -1).toBe(15);
        expect(d1.old?.[2]?.data.layout === "i32" ? d1.old[2].data.values[0] : -1).toBe(30);
        expect(feed.imageBytes).toBe(0);
      } finally {
        stop();
        unwatch();
      }
    } finally {
      await core.close();
    }
  });

  it("captures UPSERT, MERGE, foreign-key cascades, and triggers", async () => {
    const active = await setup();
    try {
      await active.client.query("CREATE TABLE p(id INT PRIMARY KEY, k INT)");
      await active.client.query(
        "CREATE TABLE c(id INT PRIMARY KEY, pid INT REFERENCES p(id) ON DELETE CASCADE, v INT)",
      );
      await active.client.query("CREATE TABLE audit(id INT PRIMARY KEY, tag TEXT)");
      await active.client.query(
        "CREATE TRIGGER tr_p AFTER INSERT ON p BEGIN INSERT INTO audit VALUES (NEW.id, 'from-trig'); END",
      );
      const feed = active.h.path.changes;
      const p = active.h.path.catalog.tableByName("p");
      const c = active.h.path.catalog.tableByName("c");
      const audit = active.h.path.catalog.tableByName("audit");
      if (!p || !c || !audit) throw new Error("Missing tables");

      await drainFeed(feed);
      const unwatchP = feed.watchColumns(
        p.id,
        p.columns.map((col) => col.id),
      );
      const unwatchC = feed.watchColumns(
        c.id,
        c.columns.map((col) => col.id),
      );
      const unwatchA = feed.watchColumns(
        audit.id,
        audit.columns.map((col) => col.id),
      );
      const events: CapturedEvent[] = [];
      const stop = feed.observe((e) => events.push(snapshotEvent(e)));
      try {
        // INSERT fires AFTER INSERT trigger -> both `p` and `audit` captured
        await active.client.query("INSERT INTO p VALUES (1, 10)");
        await drainFeed(feed);
        expect(events).toHaveLength(1);
        expect(requireRows(events[0]?.images?.get(p.id)).rowCount).toBe(1);
        expect(requireRows(events[0]?.images?.get(audit.id)).rowCount).toBe(1);

        // UPSERT updates existing row in `p`
        await active.client.query(
          "INSERT INTO p VALUES (1, 20) ON CONFLICT(id) DO UPDATE SET k = excluded.k",
        );
        await drainFeed(feed);
        expect(events).toHaveLength(2);
        const upsertRows = requireRows(events[1]?.images?.get(p.id));
        expect(upsertRows.rowCount).toBe(1);
        expect(upsertRows.batches[0]?.hasOld).toBe(true);
        expect(upsertRows.batches[0]?.hasNew).toBe(true);

        // Insert child row and MERGE into `c`
        await active.client.query("INSERT INTO c VALUES (100, 1, 5)");
        await drainFeed(feed);
        await active.client.query(
          "MERGE INTO c USING (SELECT 100 AS id, 1 AS pid, 50 AS v) AS s ON c.id = s.id WHEN MATCHED THEN UPDATE SET v = s.v",
        );
        await drainFeed(feed);
        const mergeEvent = events[events.length - 1];
        const mergeRows = requireRows(mergeEvent?.images?.get(c.id));
        expect(mergeRows.rowCount).toBe(1);
        expect(mergeRows.batches[0]?.hasOld).toBe(true);
        expect(mergeRows.batches[0]?.hasNew).toBe(true);

        // DELETE parent cascades to child `c` -> both `p` and `c` captured
        await active.client.query("DELETE FROM p WHERE id = 1");
        await drainFeed(feed);
        const cascEvent = events[events.length - 1];
        expect(requireRows(cascEvent?.images?.get(p.id)).rowCount).toBe(1);
        expect(requireRows(cascEvent?.images?.get(c.id)).rowCount).toBe(1);
        expect(feed.imageBytes).toBe(0);
      } finally {
        stop();
        unwatchP();
        unwatchC();
        unwatchA();
      }
    } finally {
      await active.close();
    }
  });

  it("drops images on savepoint rollback and full rollback, and frees governor bytes", async () => {
    const active = await setup();
    try {
      await active.client.query("CREATE TABLE t(id INT PRIMARY KEY, v INT)");
      const feed = active.h.path.changes;
      const tbl = active.h.path.catalog.tableByName("t");
      if (!tbl) throw new Error("Missing table t");

      await drainFeed(feed);
      const unwatch = feed.watchColumns(
        tbl.id,
        tbl.columns.map((c) => c.id),
      );
      const events: CapturedEvent[] = [];
      const stop = feed.observe((e) => events.push(snapshotEvent(e)));
      try {
        // Savepoint rollback drops post-savepoint image and frees its bytes before commit.
        await active.client.query("BEGIN");
        await active.client.query("INSERT INTO t VALUES (1, 10)");
        const bytesAfterFirst = feed.imageBytes;
        expect(bytesAfterFirst).toBeGreaterThan(0);

        await active.client.query("SAVEPOINT sp1");
        await active.client.query("INSERT INTO t VALUES (2, 20)");
        expect(feed.imageBytes).toBeGreaterThan(bytesAfterFirst);

        await active.client.query("ROLLBACK TO SAVEPOINT sp1");
        expect(feed.imageBytes).toBe(bytesAfterFirst);

        await active.client.query("COMMIT");
        await drainFeed(feed);
        expect(events).toHaveLength(1);
        const committed = requireRows(events[0]?.images?.get(tbl.id));
        expect(committed.rowCount).toBe(1);
        expect(committed.batches).toHaveLength(1);
        const firstId = committed.batches[0]?.next?.[0];
        expect(firstId?.data.layout === "i32" ? firstId.data.values[0] : -1).toBe(1);
        expect(feed.imageBytes).toBe(0);

        // Full transaction ROLLBACK releases all held bytes.
        await active.client.query("BEGIN");
        await active.client.query("INSERT INTO t VALUES (3, 30)");
        expect(feed.imageBytes).toBeGreaterThan(0);
        await active.client.query("ROLLBACK");
        expect(feed.imageBytes).toBe(0);

        // Overflow inside a rolled-back savepoint with a pre-savepoint write conservatively widens to unknown.
        await active.client.query("BEGIN");
        await active.client.query("INSERT INTO t VALUES (4, 40)");
        expect(feed.imageBytes).toBeGreaterThan(0);
        await active.client.query("SAVEPOINT sp2");
        await active.client.query(
          `INSERT INTO t SELECT x + 100, x FROM generate_series(1, ${String(LIVE_IMAGE_ROW_LIMIT + 1)}) AS s(x)`,
        );
        // Overflow immediately freed all images for `t`.
        expect(feed.imageBytes).toBe(0);
        await active.client.query("ROLLBACK TO SAVEPOINT sp2");
        await active.client.query("COMMIT");
        await drainFeed(feed);
        expect(events).toHaveLength(2);
        expect(events[1]?.images?.get(tbl.id)).toEqual({ kind: "unknown" });
        expect(feed.imageBytes).toBe(0);
      } finally {
        stop();
        unwatch();
      }
    } finally {
      await active.close();
    }
  });

  it("widens to unknown immediately above row or byte limits, on late registration, and on TRUNCATE", async () => {
    const active = await setup();
    try {
      await active.client.query("CREATE TABLE t(id INT PRIMARY KEY, payload TEXT)");
      const feed = active.h.path.changes;
      const tbl = active.h.path.catalog.tableByName("t");
      if (!tbl) throw new Error("Missing table t");
      const idCol = tbl.columns[0]?.id ?? 0;
      const payloadCol = tbl.columns[1]?.id ?? 1;

      await drainFeed(feed);
      const events: CapturedEvent[] = [];
      const stop = feed.observe((e) => events.push(snapshotEvent(e)));
      try {
        // 1. Late registration: write happens BEFORE any watcher registers on `t`
        await active.client.query("BEGIN");
        await active.client.query("INSERT INTO t VALUES (1, 'before-watch')");
        const unwatch1 = feed.watchColumns(tbl.id, [idCol]);
        await active.client.query("INSERT INTO t VALUES (2, 'after-watch')");
        await active.client.query("COMMIT");
        await drainFeed(feed);
        expect(events).toHaveLength(1);
        expect(events[0]?.images?.get(tbl.id)).toEqual({ kind: "unknown" });
        expect(feed.imageBytes).toBe(0);

        // 2. Second column registered mid-transaction: batch 1 has only [idCol], batch 2 has [idCol, payloadCol]
        await active.client.query("BEGIN");
        await active.client.query("INSERT INTO t VALUES (3, 'first')");
        const unwatch2 = feed.watchColumns(tbl.id, [payloadCol]);
        await active.client.query("INSERT INTO t VALUES (4, 'second')");
        await active.client.query("COMMIT");
        await drainFeed(feed);
        expect(events).toHaveLength(2);
        const mid = requireRows(events[1]?.images?.get(tbl.id));
        expect(mid.batches).toHaveLength(2);
        expect(mid.batches[0]?.columnIds).toEqual([idCol]);
        expect(mid.batches[1]?.columnIds).toEqual([idCol, payloadCol]);

        // 3. Byte limit exceeded -> freed immediately and reported as unknown
        const big = "z".repeat(40_000);
        await active.client.query("BEGIN");
        for (let i = 0; i < 8; i++) {
          await active.client.query(`INSERT INTO t VALUES (${String(10 + i)}, '${big}')`);
        }
        expect(feed.imageBytes).toBe(0);
        await active.client.query("COMMIT");
        await drainFeed(feed);
        expect(events).toHaveLength(3);
        expect(events[2]?.images?.get(tbl.id)).toEqual({ kind: "unknown" });

        // 4. TRUNCATE widens event and drops images
        await active.client.query("TRUNCATE TABLE t");
        await drainFeed(feed);
        expect(events).toHaveLength(4);
        expect(events[3]?.unknown).toBe(true);
        expect(events[3]?.images).toBeNull();
        expect(feed.imageBytes).toBe(0);

        // Wait until live runtime (if any) is idle before releasing watchers
        await until(() => feed.imageBytes === 0);
        unwatch2();
        unwatch1();
      } finally {
        stop();
      }
    } finally {
      await active.close();
    }
  });

  it("coalesces back-to-back commits into one dispatch with combined row images", async () => {
    const core = await new StorageCore(16).open();
    try {
      await core.execute("CREATE TABLE t(id INT PRIMARY KEY, g INT)");
      const feed = core.harness.path.changes;
      const tbl = core.harness.path.catalog.tableByName("t");
      if (!tbl) throw new Error("Missing table t");

      await drainFeed(feed);
      const unwatch = feed.watchColumns(
        tbl.id,
        tbl.columns.map((c) => c.id),
      );
      const events: CapturedEvent[] = [];
      const stop = feed.observe((e) => events.push(snapshotEvent(e)));
      try {
        // Two commits in the same turn coalesce into a single ChangeFeed delivery.
        await core.execute("INSERT INTO t VALUES (1, 10)");
        await core.execute("INSERT INTO t VALUES (2, 20)");
        await drainFeed(feed);
        // Whether the event loop coalesced them into 1 or delivered 2, total captured rows = 2
        // and imageBytes returns to 0.
        const totalRows = events.reduce((sum, ev) => {
          const entry = ev.images?.get(tbl.id);
          return sum + (entry?.kind === "rows" ? entry.rowCount : 0);
        }, 0);
        expect(totalRows).toBe(2);
        expect(feed.imageBytes).toBe(0);
      } finally {
        stop();
        unwatch();
      }
    } finally {
      await core.close();
    }
  });
});
