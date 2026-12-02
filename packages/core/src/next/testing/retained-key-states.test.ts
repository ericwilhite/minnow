/**
 * Retaining a key read's row up front touches only keys still in an unpublished memtable, and
 * builds at most the one wrapper it reads; a finished portable traversal's segment goes with its
 * borrow. #82 round 4 review (P2): the one-segment shortcut ran before the locator check, built 16
 * wrappers for a stored key and retained published ones at no charge; a portable export kept every
 * finished segment wrapper to its footer (24 of 24, main 1). Law: write/view.ts `prepareRead` and
 * `readRecipeBytes` (a stored or published key retains nothing, answered before any wrapper is
 * built) and access/snapshot.ts (an export keeps at most one temporary segment as it advances).
 */
// eslint-disable-next-line no-restricted-imports -- Test-only GC access.
import { setFlagsFromString } from "node:v8";
// eslint-disable-next-line no-restricted-imports -- Test-only GC access.
import { runInNewContext } from "node:vm";
import { expect, it } from "vitest";
import type { TableReadRecipeOptions } from "../access/snapshot.js";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import { TableSnapshotImpl } from "../write/view.js";
import { publicOwner } from "./public-owner.test.fixture.js";
import { StorageCore } from "./storage-core.js";
import { Governor } from "../memory/governor.js";
import { oracleRows } from "./differential-adapter.js";
import type { Segment } from "../access/snapshot.js";

for (const state of ["stored", "resident", "published", "multi-chunk"] as const)
  it(`a ${state} key's reads retain only what they read`, async () => {
    const owner = await publicOwner({ capBytes: 64 << 20 });
    const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
    const { path } = owner.core.harness;
    const proto = TableSnapshotImpl.prototype;
    /* eslint-disable @typescript-eslint/unbound-method -- restored in finally */
    const prepare = proto.prepareRead;
    const at = proto.segmentAt;
    const build = proto.buildSegments;
    /* eslint-enable @typescript-eslint/unbound-method */
    const calls: Array<{ locator: number | null; built: number; made: boolean }> = [];
    let current: { built: number } | null = null;
    const seen = new WeakSet();
    try {
      await db.execute("CREATE TABLE t(id INT PRIMARY KEY, v INT)");
      await owner.core.writeBatch(
        "insertBatch",
        "t",
        Array.from({ length: state === "multi-chunk" ? 2049 : 1 }, (_, i) => ({
          id: i,
          v: i + 42,
        })),
      );
      const flush = async () => {
        await path.recycleLog();
        await path.quiesce();
      };
      if (state === "stored") await flush();
      await db.transaction(
        async (tx) => {
          const read = async () => {
            expect((await tx.query("SELECT v FROM t WHERE id = 0")).rows()).toEqual([{ v: 42 }]);
          };
          await read();
          if (state === "published") await flush();
          proto.segmentAt = function (this: TableSnapshotImpl, index: number) {
            const segment = at.call(this, index);
            if (segment !== undefined && !seen.has(segment)) {
              seen.add(segment);
              if (current !== null) current.built++;
            }
            return segment;
          };
          proto.buildSegments = function (this: TableSnapshotImpl) {
            const list = build.call(this);
            if (current !== null) current.built += list.length;
            return list;
          };
          proto.prepareRead = function (this: TableSnapshotImpl, options?: TableReadRecipeOptions) {
            const call = { locator: options?.locator ?? null, built: 0, made: false };
            current = call;
            try {
              const recipe = prepare.call(this, options);
              call.made = recipe !== null;
              return recipe;
            } finally {
              calls.push(call);
              current = null;
            }
          };
          for (let i = 0; i < 16; i++) await read();
        },
        { readOnly: true },
      );
      if (state === "stored" || state === "published")
        expect(calls, `a ${state} key retains nothing and builds nothing`).toEqual([]);
      else {
        expect(calls.length, "a resident key's reads retain it").toBeGreaterThan(0);
        for (const call of calls)
          expect(call.built, "a recipe builds at most the wrapper it reads").toBeLessThanOrEqual(1);
      }
    } finally {
      proto.prepareRead = prepare;
      proto.segmentAt = at;
      proto.buildSegments = build;
      await db.close();
      await owner.close();
    }
    expect(owner.core.harness.governor.usedBytes).toBe(0);
  });

it("a portable traversal keeps no finished segment once it advances", async () => {
  setFlagsFromString("--expose-gc");
  const gc = runInNewContext("gc") as () => void;
  const core = await new StorageCore(8192).open();
  const { path, governor } = core.harness;
  let snapshot: ReturnType<typeof path.pin> | null = null;
  const grant = await governor.admit({ label: "export", minimumBytes: 2 << 20, spillable: false });
  try {
    await core.execute("CREATE TABLE t(id INT PRIMARY KEY, v INT)");
    await core.writeBatch("insertBatch", "t", [{ id: 1, v: 42 }]);
    snapshot = path.pin();
    const def = snapshot.catalog.tableByName("t");
    if (def === undefined) throw new Error("table t is missing");
    const refs: Array<WeakRef<object>> = [];
    const visit = async () => {
      if (snapshot === null) return;
      const table = snapshot.table(def.id, { budget: grant });
      for await (const segment of table.portableSegments()) {
        expect(segment.kind).toBe("memory");
        if (segment.kind === "memory") await segment.portableChunk?.(need(table.columns[0]).id, 0);
        refs.push(new WeakRef(segment));
      }
    };
    for (let i = 0; i < 63; i++) await visit();
    for (let i = 0; i < 3; i++) {
      await new Promise((resolve) => setImmediate(resolve));
      gc();
    }
    expect(
      refs.filter((ref) => ref.deref() !== undefined).length,
      "finished segments alive while the pin lives",
    ).toBeLessThanOrEqual(1);
  } finally {
    snapshot?.release();
    grant.close();
    await core.close();
  }
  expect(governor.usedBytes).toBe(0);
});

function need<T>(value: T | undefined): T {
  if (value === undefined) throw new Error("missing");
  return value;
}

it("a key read builds only the segment wrappers it reads, sizing included", async () => {
  // #82 round 5 review (P2): beside 64 stored groups, a stored key read built 130 wrappers (its
  // sizing passes built every one) and a mixed read 197; main built 260.
  const core = await new StorageCore(2).open();
  const proto = TableSnapshotImpl.prototype;
  const dense = Object.getOwnPropertyDescriptor(proto, "segments");
  /* eslint-disable-next-line @typescript-eslint/unbound-method -- restored in finally */
  const at = proto.segmentAt;
  if (dense === undefined) throw new Error("segments getter missing");
  const wide = "x".repeat(3 << 20);
  let governor = new Governor(96 << 20);
  try {
    await core.execute("CREATE TABLE t(id INT PRIMARY KEY, v TEXT)");
    await core.writeBatch(
      "insertBatch",
      "t",
      Array.from({ length: 128 }, (_, i) => ({ id: 1000 + i, v: "s" })),
    );
    await core.harness.path.recycleLog();
    await core.harness.path.quiesce();
    await core.writeBatch("insertBatch", "t", [{ id: 1, v: wide }]);
    const prepare = core.executor.prepare.bind(core.executor);
    core.executor.prepare = (plan) => {
      const prepared = prepare(plan);
      return { ...prepared, execute: (request) => prepared.execute({ ...request, governor }) };
    };
    for (const cap of [12 << 20, 96 << 20])
      for (const [shape, clause, most] of [
        ["resident", "= 1", 2],
        ["stored", "= 1000", 2],
        ["mixed", "IN (1, 1000)", 8],
      ] as const) {
        const seen = new WeakSet<Segment>();
        let built = 0;
        const note = (segment: Segment | undefined) => {
          if (segment !== undefined && !seen.has(segment)) {
            seen.add(segment);
            built++;
          }
        };
        Object.defineProperty(proto, "segments", {
          ...dense,
          get(this: TableSnapshotImpl) {
            const list = (dense.get as (this: TableSnapshotImpl) => readonly Segment[]).call(this);
            for (const segment of list) note(segment);
            return list;
          },
        });
        proto.segmentAt = function (this: TableSnapshotImpl, index: number) {
          const segment = at.call(this, index);
          note(segment);
          return segment;
        };
        governor = new Governor(cap);
        const result = await core.execute(`SELECT v FROM t WHERE id ${clause}`);
        if (result.kind !== "rows" || !("batches" in result)) throw new TypeError("rows");
        expect(oracleRows(result)).toHaveLength(shape === "mixed" ? 2 : 1);
        expect(built, `${shape} at ${String(cap)}: wrappers built`).toBeLessThanOrEqual(most);
        expect(governor.usedBytes).toBe(0);
      }
  } finally {
    Object.defineProperty(proto, "segments", dense);
    proto.segmentAt = at;
    await core.close();
  }
});

it("a dense segment list indexes none of the wrappers it makes", async () => {
  // #82 round 5 review (P2): building the dense list filled and dropped a map the size of the
  // directory (57 KB at 2,048 groups, uncharged). Wrappers built one at a time are reused; those
  // made for the list are not indexed.
  const core = await new StorageCore(2).open();
  const proto = TableSnapshotImpl.prototype;
  /* eslint-disable-next-line @typescript-eslint/unbound-method -- restored in finally */
  const build = proto.buildSegments;
  /* eslint-disable-next-line @typescript-eslint/unbound-method -- restored in finally */
  const set = Map.prototype.set;
  let inside = false;
  let builds = 0;
  let indexed = 0;
  try {
    await core.execute("CREATE TABLE t(id INT PRIMARY KEY, v INT)");
    await core.writeBatch(
      "insertBatch",
      "t",
      Array.from({ length: 512 }, (_, id) => ({ id, v: id })),
    );
    await core.harness.path.recycleLog();
    await core.harness.path.quiesce();
    proto.buildSegments = function (this: TableSnapshotImpl) {
      inside = true;
      builds++;
      try {
        return build.call(this);
      } finally {
        inside = false;
      }
    };
    Map.prototype.set = function <K, V>(this: Map<K, V>, key: K, value: V) {
      const kind = (value as { kind?: unknown } | null)?.kind;
      if (inside && typeof key === "number" && (kind === "group" || kind === "memtable")) indexed++;
      return set.call(this, key, value) as Map<K, V>;
    };
    // A scan reads segment by segment; an index build and a write's key resolution take the list.
    await core.execute("CREATE INDEX tv ON t(v)");
    await core.execute("UPDATE t SET v = v + 1 WHERE id < 3");
    const rows = async (sql: string) => {
      const result = await core.execute(sql);
      if (result.kind !== "rows" || !("batches" in result)) throw new TypeError("rows");
      return oracleRows(result);
    };
    expect(await rows("SELECT SUM(v) AS s FROM t")).toEqual([{ s: 130819 }]);
    expect(await rows("SELECT id FROM t WHERE v = 3 ORDER BY id")).toEqual([{ id: 2 }, { id: 3 }]);
    expect(builds, "the dense list was built").toBeGreaterThan(0);
    expect(indexed, "wrappers indexed while building the dense list").toBe(0);
  } finally {
    Map.prototype.set = set;
    proto.buildSegments = build;
    await core.close();
  }
});
