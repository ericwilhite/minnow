/**
 * An index of existing rows that outgrows its build's memory (write/index-build.ts): what the
 * build writes, keeps and gives back, whatever ends it.
 *
 * Law: the write path's contracts. A statement, savepoint or transaction rolled back leaves
 * nothing (access/write-path.ts); a pinned view reads what it was pinned at (access/snapshot.ts);
 * every extent no root reaches is free again (storage/extents.ts); a closed path holds no memory;
 * a unique index refuses two rows with one key, naming the constraint (access/modify.ts).
 *
 * testing/index-build-pglite.test.ts compares the results with PostgreSQL's,
 * testing/index-build-memory.test.ts builds indexes larger than the memory cap, and
 * crash-sweep-index-build.test.ts stops the store at every step.
 */
import { afterEach, describe, expect, it, vi } from "vitest";
import { UniqueViolationError, type Statement } from "../access/modify.js";
import type { Snapshot } from "../access/snapshot.js";
import { encodeKeyBatch, KeyBatch } from "../keys/key-encoding.js";
import type { Grant } from "../memory/governor.js";
import { need } from "./bytes.js";
import { WritePathImpl } from "./engine.js";
import { IndexBuild, IndexFill } from "./index-build.js";
import {
  autocommit,
  batch,
  column,
  Harness,
  INT,
  ints,
  locators,
  rowsOf,
  rules,
  tableInput,
  TEXT,
  texts,
  watchGrants,
} from "./test-support.js";

const FREE = { allocate: () => true, free: () => undefined };
const ROWS = 2_000;
/** A piece of about 60 integer keys: the table's index takes some 30, merged twice. */
const BOUND = 2_048;

afterEach(() => {
  vi.restoreAllMocks();
});

function boundTo(bytes: number): void {
  vi.spyOn(WritePathImpl.prototype, "indexBuildBytes", "get").mockReturnValue(bytes);
}

/** `t (id, v)`, `v` a permutation of the ids, in committed memtables and flushed groups. */
async function setUp(value: (id: number) => number = (id) => (id * 7) % ROWS) {
  boundTo(BOUND);
  const harness = new Harness("strict", "memory", 512);
  const grants = new Set<Grant>();
  watchGrants(harness.governor, (grant) => grants.add(grant));
  const path = await harness.open();
  let t = 0,
    u = 0;
  await autocommit(path, async (s) => {
    const make = (name: string) =>
      s.changeCatalog({
        kind: "createTable",
        table: tableInput(name, [column("id", INT, false), column("v", INT)]),
      });
    t = (await make("t")).id ?? 0;
    u = (await make("u")).id ?? 0;
  });
  for (let from = 0; from < ROWS; from += 250) {
    const ids = Array.from({ length: 250 }, (_, k) => from + k);
    await autocommit(path, (s) => s.table(t).insert(batch(ints(ids), ints(ids.map(value))), null));
  }
  await path.quiesce();
  const held = () => {
    let bytes = 0;
    for (const grant of grants) if (!grantClosed(grant)) bytes += grant.allocated;
    return bytes;
  };
  const extents = () => harness.space.stats.dataBytes - harness.space.stats.freeBytes;
  return { harness, path, t, u, held, extents };
}

function grantClosed(grant: Grant): boolean {
  return (grant as unknown as { closed: boolean }).closed;
}

const createIndex = (path: WritePathImpl, t: number, unique = false, name = "t_v") => ({
  kind: "createIndex" as const,
  index: {
    tableId: t,
    name,
    columnIds: [need(path.catalog.table(t)?.columns[1]).id],
    unique,
    role: "secondary" as const,
  },
});

/** Commits a build whose runs stay out of every root until something flushes the table. */
async function build(path: WritePathImpl, t: number, unique = false): Promise<number> {
  let id = 0;
  await autocommit(path, async (s) => {
    id = (await s.changeCatalog(createIndex(path, t, unique))).id ?? 0;
  });
  return id;
}

/** How many entries each of `values` has in the index, in `view`. */
async function counts(
  view: Snapshot,
  t: number,
  indexId: number,
  values: number[],
): Promise<number[]> {
  const found = new Array<number>(values.length).fill(0);
  for (let from = 0; from < values.length; from += 512) {
    const part = values.slice(from, from + 512);
    const keys = new KeyBatch(FREE);
    encodeKeyBatch(
      "equality",
      [{ vector: ints(part), direction: "asc", nulls: "first" }],
      { length: part.length, selection: null },
      keys,
    );
    const out = { probes: new Int32Array(8192), locators: new Float64Array(8192), count: 0 };
    await view.index(t, indexId).probe(keys, out);
    keys.close();
    for (let k = 0; k < out.count; k++) {
      const at = from + (out.probes[k] ?? 0);
      found[at] = (found[at] ?? 0) + 1;
    }
  }
  return found;
}

/** Every value of a wide range has as many entries as rows. */
async function complete(view: Snapshot, t: number, indexId: number): Promise<void> {
  const values = Array.from({ length: ROWS + 100 }, (_, k) => k);
  const rows = new Map<number, number>();
  for (const [, v] of await rowsOf(view, t)) rows.set(Number(v), (rows.get(Number(v)) ?? 0) + 1);
  expect(await counts(view, t, indexId, values)).toEqual(values.map((v) => rows.get(v) ?? 0));
}

async function read(path: WritePathImpl, t: number, indexId: number): Promise<void> {
  const view = path.pin();
  try {
    await complete(view, t, indexId);
  } finally {
    view.release();
  }
}

const range = (from: number, count: number) => Array.from({ length: count }, (_, k) => from + k);

describe("a build past its bound", () => {
  it("keeps no more than its bound in memory, merges its pieces, and is read before its flush", async () => {
    const { harness, path, t } = await setUp();
    let most = 0,
      pieces = 0;
    // eslint-disable-next-line @typescript-eslint/unbound-method -- forwarded with its receiver
    const { add } = IndexBuild.prototype;
    vi.spyOn(IndexBuild.prototype, "add").mockImplementation(async function (
      this: IndexBuild,
      delta,
    ) {
      pieces++;
      most = Math.max(most, delta.bytes);
      await add.call(this, delta);
      // A query opens fewer runs a level than a merge takes.
      const levels = new Map<number, number>();
      for (const run of this.runs)
        if (run.continues !== true) levels.set(run.level, (levels.get(run.level) ?? 0) + 1);
      for (const runs of levels.values()) expect(runs).toBeLessThan(8);
    });
    const id = await build(path, t);
    expect(pieces).toBeGreaterThan(16);
    expect(most).toBeLessThanOrEqual(BOUND);
    // Its place is a rowless memtable; its runs, the table's oldest, are in no root yet.
    const view = path.state().tables.get(t);
    expect(need(view?.runs.get(id)).length).toBeGreaterThan(0);
    await read(path, t, id);
    await path.quiesce();
    const table = need(path.state().root.tables.find((each) => each.tableId === t));
    const runs = need(table.secondaryIndexes.find((index) => index.indexId === id)).runs;
    // The flush took the build's own runs: it did not write them again.
    expect(runs.map((run) => run.entries.extent)).toEqual(
      need(view?.runs.get(id)).map((run) => run.entries.extent),
    );
    await read(path, t, id);
    await harness.space.audit();
    await read(await harness.reopen(), t, id);
    await harness.close();
    expect(harness.governor.usedBytes).toBe(0);
  });

  it("refuses a repeated key as a build in memory does, however its pieces merged", async () => {
    // Key 7 twice, first near each other, then in the first and the last piece; and a table whose
    // every key is twice in it, at each size around the pieces one merge takes (eight).
    const cases: Array<(id: number) => number> = [
      (id) => (id === 8 ? 7 : id),
      (id) => (id === ROWS - 1 ? 7 : id),
      (id) => id % (ROWS / 2),
    ];
    for (const value of cases) {
      const { harness, path, t, held, extents } = await setUp(value);
      boundTo(1 << 30);
      const small = await build(path, t, true).catch((error: unknown) => error);
      expect(small).toBeInstanceOf(UniqueViolationError);
      const before = [held(), extents()];
      const levels = new Set<string>();
      for (let bound = 1_024; bound < 12_000; bound += 512) {
        boundTo(bound);
        let shape = "";
        // eslint-disable-next-line @typescript-eslint/unbound-method -- forwarded with its receiver
        const { repeatedKey } = IndexBuild.prototype;
        const spy = vi.spyOn(IndexBuild.prototype, "repeatedKey").mockImplementation(function (
          this: IndexBuild,
        ) {
          shape = this.runs.map((run) => run.level).join();
          return repeatedKey.call(this);
        });
        const large = await build(path, t, true).catch((error: unknown) => error);
        spy.mockRestore();
        levels.add(shape);
        expect(large, `bound ${String(bound)}: ${shape}`).toBeInstanceOf(UniqueViolationError);
        const [a, b] = [small as UniqueViolationError, large as UniqueViolationError];
        expect([b.message, b.constraintName, b.columnName, b.tableId]).toEqual([
          a.message,
          a.constraintName,
          a.columnName,
          a.tableId,
        ]);
      }
      if (value(ROWS - 1) !== ROWS - 1) expect(levels.size).toBeGreaterThan(3);
      await path.quiesce();
      expect([held(), extents()]).toEqual(before);
      await harness.close();
      expect(harness.governor.usedBytes).toBe(0);
    }
  });

  it("finds a key repeated in one merged run: exactly the pieces of one merge", async () => {
    const { harness, path, t } = await setUp((id) => id % (ROWS / 2));
    const shapes = new Set<number>();
    for (let bound = 3_000; bound < 14_000; bound += 250) {
      boundTo(bound);
      const { prototype } = IndexBuild;
      // eslint-disable-next-line @typescript-eslint/unbound-method -- forwarded with its receiver
      const { repeatedKey } = prototype;
      const spy = vi.spyOn(prototype, "repeatedKey").mockImplementation(function (
        this: IndexBuild,
      ) {
        shapes.add(this.writers.length);
        return repeatedKey.call(this);
      });
      await expect(build(path, t, true), `bound ${String(bound)}`).rejects.toThrow(
        UniqueViolationError,
      );
      spy.mockRestore();
    }
    // Among them a build whose last piece completed a merge: one run holds every key.
    expect(shapes).toContain(1);
    await harness.close();
  });

  it("gives back its memory and extents, however it ends", async () => {
    const { harness, path, t, held, extents } = await setUp();
    class Stop extends Error {}
    const undone = async () => {
      const tx = await path.begin();
      const s = tx.statement({ rules });
      await s.changeCatalog(createIndex(path, t));
      s.rollback();
      tx.rollback();
    };
    // eslint-disable-next-line @typescript-eslint/unbound-method -- forwarded with its receiver
    const { add } = IndexBuild.prototype;
    /** The store refuses the `call`th write of the build's pieces or of its merges. */
    const refusedWrite = async (what: "piece" | "merge", call: number) => {
      const beginWrite = harness.space.beginWrite.bind(harness.space);
      let left = call;
      const spy = vi.spyOn(harness.space, "beginWrite").mockImplementation((label, options) => {
        const writer = beginWrite(label, options);
        if (!label.startsWith(`index build ${what}`)) return writer;
        const open = writer.open.bind(writer);
        writer.open = (capacity) => {
          const builder = open(capacity);
          const append = builder.append.bind(builder);
          builder.append = (parts) => (left-- === 0 ? Promise.reject(new Stop()) : append(parts));
          return builder;
        };
        return writer;
      });
      await expect(build(path, t)).rejects.toThrow(Stop);
      expect(left).toBe(-1);
      spy.mockRestore();
    };
    const ends: Record<string, () => Promise<void>> = {
      "statement rolled back": undone,
      "savepoint rolled back, transaction committed": async () => {
        const tx = await path.begin();
        const savepoint = tx.savepoint();
        const s = tx.statement({ rules });
        await s.changeCatalog(createIndex(path, t));
        await s.end();
        tx.rollbackTo(savepoint);
        await (
          await tx.commit(null)
        ).durable;
      },
      "transaction rolled back after writes and a second build": async () => {
        const tx = await path.begin();
        for (const work of [
          (s: Statement) => s.changeCatalog(createIndex(path, t)),
          (s: Statement) =>
            s.table(t).insert(batch(ints(range(ROWS, 50)), ints(range(0, 50))), null),
          (s: Statement) => s.changeCatalog(createIndex(path, t, false, "t_v2")),
        ]) {
          const s = tx.statement({ rules });
          await work(s);
          await s.end();
        }
        tx.rollback();
      },
      "a piece fails": async () => {
        let left = 5;
        const spy = vi.spyOn(IndexBuild.prototype, "add").mockImplementation(async function (
          this: IndexBuild,
          delta,
        ) {
          if (left-- === 0) throw new Stop();
          await add.call(this, delta);
        });
        await expect(build(path, t)).rejects.toThrow(Stop);
        spy.mockRestore();
      },
      "a piece's write is refused": () => refusedWrite("piece", 40),
      "a merge's write is refused": () => refusedWrite("merge", 3),
      "cancelled in the middle": async () => {
        const stop = new AbortController();
        let left = 11;
        const spy = vi.spyOn(IndexBuild.prototype, "add").mockImplementation(async function (
          this: IndexBuild,
          delta,
        ) {
          if (left-- === 0) stop.abort(new Stop());
          await add.call(this, delta);
        });
        const tx = await path.begin();
        const s = tx.statement({ rules, signal: stop.signal });
        await expect(Promise.resolve(s.changeCatalog(createIndex(path, t)))).rejects.toThrow(Stop);
        expect(left).toBe(-1);
        s.rollback();
        tx.rollback();
        spy.mockRestore();
      },
      "rolled back while a piece is written": async () => {
        const tx = await path.begin();
        const s = tx.statement({ rules });
        let left = 9;
        const spy = vi.spyOn(IndexBuild.prototype, "add").mockImplementation(async function (
          this: IndexBuild,
          delta,
        ) {
          const written = add.call(this, delta);
          if (left-- === 0) {
            s.rollback();
            tx.rollback();
          }
          await written;
        });
        await expect(Promise.resolve(s.changeCatalog(createIndex(path, t)))).rejects.toThrow();
        spy.mockRestore();
      },
      "dropped in its transaction": async () => {
        const tx = await path.begin();
        const s = tx.statement({ rules });
        const { id } = await s.changeCatalog(createIndex(path, t));
        await s.end();
        const d = tx.statement({ rules });
        await d.changeCatalog({ kind: "dropIndex", indexId: id ?? 0 });
        await d.end();
        await (
          await tx.commit(null)
        ).durable;
      },
    };
    // Each once before the measure: what the first of them flushes and settles is settled.
    for (const end of Object.values(ends)) await end();
    await path.recycleLog();
    await path.quiesce();
    const before = [held(), extents()];
    for (const [name, end] of Object.entries(ends)) {
      await end();
      await path.quiesce();
      await harness.space.audit();
      expect(
        path.catalog.table(t)?.indexes.map((index) => index.name),
        name,
      ).toHaveLength(1);
      // (An earlier root's own share may be freed meanwhile: never more, not always the same.)
      expect(held(), `${name}: memory`).toBeLessThanOrEqual(need(before[0]));
      expect(extents(), `${name}: extents`).toBeLessThanOrEqual(need(before[1]));
    }
    // And the next build is whole.
    await read(path, t, await build(path, t));
    await harness.close();
    expect(harness.governor.usedBytes).toBe(0);
  });

  it("dropped or truncated after its commit, its runs outlive a reader that sees them", async () => {
    for (const change of ["dropIndex", "truncateTable", "dropTable"] as const) {
      const { harness, path, t, u } = await setUp();
      const indexId = await build(path, t);
      // Pinned while the runs are in no root: only the view keeps them.
      const old = path.pin();
      await autocommit(path, (s) =>
        s.changeCatalog(
          change === "dropIndex"
            ? { kind: "dropIndex", indexId }
            : change === "dropTable"
              ? { kind: "dropTable", tableId: t }
              : { kind: "truncateTable", tableId: t },
        ),
      );
      // Freed too early, their extents would hold another table's rows by now.
      for (let round = 0; round < 6; round++) {
        const ids = range(round * 600, 600);
        await autocommit(path, (s) => s.table(u).insert(batch(ints(ids), ints(ids)), null));
        await path.quiesce();
      }
      await complete(old, t, indexId);
      old.release();
      await path.quiesce();
      await harness.space.audit();
      if (change === "truncateTable") await read(path, t, indexId);
      const reopened = await harness.reopen();
      await harness.space.audit();
      if (change === "truncateTable") await read(reopened, t, indexId);
      await harness.close();
      expect(harness.governor.usedBytes).toBe(0);
    }
  });

  it("is under every later write of its own transaction, and of the ones before its flush", async () => {
    const { harness, path, t } = await setUp();
    const tx = await path.begin();
    const s = tx.statement({ rules });
    const id = (await s.changeCatalog(createIndex(path, t))).id ?? 0;
    await s.end();
    const v = need(path.catalog.table(t)?.columns[1]).id;
    // Row ids are positions here: rows 0 to 9 go, 10 to 19 take the keys 0 to 9.
    const d = tx.statement({ rules });
    await d.table(t).delete(batch(locators(range(0, 10), t)), null);
    await d.end();
    const w = tx.statement({ rules });
    await w
      .table(t, { assigned: [v] })
      .update(batch(locators(range(10, 10), t), ints(range(0, 10))), null);
    await w.end();
    const r = tx.statement({ rules });
    await complete(r.view, t, id);
    await r.end();
    await (
      await tx.commit(null)
    ).durable;
    await path.quiesce();
    // The commit's rows after the build do not keep its runs waiting for a full memtable.
    const table = need(path.state().root.tables.find((each) => each.tableId === t));
    expect(table.secondaryIndexes.map((index) => index.indexId)).toContain(id);
    expect(table.flushedThroughLsn).toBe(path.appliedLsn);
    await read(path, t, id);
    await autocommit(path, (x) => x.table(t).delete(batch(locators(range(20, 10), t)), null));
    await read(path, t, id);
    await path.quiesce();
    await read(path, t, id);
    await harness.space.audit();
    await read(await harness.reopen(), t, id);
    await harness.close();
  });

  it("takes the rows its transaction staged, and is gone with them", async () => {
    const { harness, path, t } = await setUp();
    const stages = path.maintenance.stages;
    const large = async (from: number) => {
      const tx = await path.begin();
      const w = tx.statement({ rules });
      for (let at = from; at < from + 4_000; at += 500) {
        const ids = range(at, 500);
        await w.table(t).insert(batch(ints(ids), ints(ids.map((k) => (k * 3) % ROWS))), null);
      }
      await w.end();
      expect(path.maintenance.stages).toBeGreaterThan(stages);
      const s = tx.statement({ rules });
      const id = (await s.changeCatalog(createIndex(path, t))).id ?? 0;
      await s.end();
      const r = tx.statement({ rules });
      await complete(r.view, t, id);
      await r.end();
      return { tx, id };
    };
    (await large(ROWS)).tx.rollback();
    await path.quiesce();
    expect(path.catalog.table(t)?.indexes).toHaveLength(1);
    await harness.space.audit();
    const { tx, id } = await large(ROWS);
    await (
      await tx.commit(null)
    ).durable;
    await read(path, t, id);
    const reopened = await harness.crash();
    await read(reopened, t, id);
    await harness.space.audit();
    await harness.close();
  });

  it("closes, recycles its log and compacts with a build in no root", async () => {
    for (const act of ["close", "recycle", "compact", "abandon"] as const) {
      const { harness, path, t } = await setUp();
      const id = await build(path, t);
      let at = path;
      if (act === "recycle") await path.recycleLog();
      if (act === "compact") await path.compact();
      if (act === "close") at = await harness.reopen();
      if (act === "abandon") at = await harness.crash();
      await read(at, t, id);
      await at.quiesce();
      await harness.space.audit();
      await read(at, t, id);
      await read(await harness.reopen(), t, id);
      await harness.space.audit();
      await harness.close();
      // (A crashed process's memory is not given back here: its successor shares its governor.)
      if (act !== "abandon") expect(harness.governor.usedBytes, act).toBe(0);
    }
  });

  it("closing while it runs ends it, and leaves no memory", async () => {
    const { harness, path, t } = await setUp();
    const closing: Array<Promise<void>> = [];
    // eslint-disable-next-line @typescript-eslint/unbound-method -- forwarded with its receiver
    const { add } = IndexBuild.prototype;
    let left = 9;
    vi.spyOn(IndexBuild.prototype, "add").mockImplementation(async function (
      this: IndexBuild,
      delta,
    ) {
      const written = add.call(this, delta);
      if (left-- === 0) closing.push(harness.close());
      await written;
    });
    await expect(build(path, t)).rejects.toThrow();
    await Promise.all(closing);
    expect(harness.governor.usedBytes).toBe(0);
    vi.restoreAllMocks();
    boundTo(BOUND);
    const again = await harness.open();
    await harness.space.audit();
    expect(again.catalog.table(t)?.indexes).toHaveLength(1);
    await read(again, t, await build(again, t));
    await harness.close();
  });

  it("builds again at open within its bound, and drops what an oversized key made invalid", async () => {
    boundTo(BOUND);
    const harness = new Harness("strict", "memory", 512);
    const path = await harness.open();
    let t = 0;
    await autocommit(path, async (s) => {
      t =
        (
          await s.changeCatalog({
            kind: "createTable",
            table: tableInput("t", [column("id", INT, false), column("v", TEXT)]),
          })
        ).id ?? 0;
    });
    const ids = range(0, 600);
    // Row 400's key is past an index entry's limit: a plain index becomes invalid, and scans serve
    // (docs: "Index key size").
    await autocommit(path, (s) =>
      s
        .table(t)
        .insert(
          batch(
            ints(ids),
            texts(ids.map((id) => (id === 400 ? "x".repeat(20_000) : `key ${String(id)}`))),
          ),
          null,
        ),
    );
    await path.quiesce();
    const used = () => harness.space.stats.dataBytes - harness.space.stats.freeBytes;
    const before = used();
    const id = await build(path, t);
    expect(path.catalog.index(id)?.invalid).toBe(true);
    await path.quiesce();
    expect(used()).toBe(before);
    const reopened = await harness.crash();
    expect(reopened.catalog.index(id)?.invalid).toBe(true);
    await reopened.quiesce();
    await harness.space.audit();
    await harness.close();
  });

  it("replays in pieces no larger than its bound", async () => {
    const { harness, path, t } = await setUp();
    const id = await build(path, t);
    let most = 0,
      pieces = 0;
    // eslint-disable-next-line @typescript-eslint/unbound-method -- forwarded with its receiver
    const { write } = IndexFill.prototype;
    vi.spyOn(IndexFill.prototype, "write").mockImplementation(async function (
      this: IndexFill,
      delta,
    ) {
      pieces++;
      most = Math.max(most, delta.entryCount);
      await write.call(this, delta);
    });
    const reopened = await harness.crash();
    expect(pieces).toBeGreaterThan(8);
    // Half a bound of five-byte keys (the empty delta alone is larger than this test's bound).
    expect(most).toBeLessThanOrEqual(BOUND / 2 / 5);
    await read(reopened, t, id);
    await reopened.quiesce();
    await harness.space.audit();
    await harness.close();
  });
});
