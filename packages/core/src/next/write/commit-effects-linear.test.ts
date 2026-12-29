/**
 * Commit encoding reads the undo log a bounded number of times per entry (write/stream-body.ts
 * `effects`). A trigger statement logs one undo entry per root row and then one per body row, so
 * "was this memtable (or table) already emitted?" answered by rescanning earlier entries made a
 * commit quadratic: 42% of a 20,000-row trigger INSERT's CPU. Law: undo reads per entry stay
 * bounded as the log grows, and the committed rows are exactly the transaction's.
 */
import { expect, it, vi } from "vitest";
import { createReach, COMMIT_EFFECTS_LINEAR_REACH } from "../../testing/reach.js";
import type { Undo } from "./transaction.js";
import { MAX_STATEMENTS, PENDING_BASE } from "../access/snapshot.js";
import { decodeBody } from "./body.js";
import { FtsMutations } from "./fts-mutations.js";
import { probe } from "./crash-sweep.test-support.js";
import { MarkTable } from "./mark-table.js";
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
} from "./test-support.js";

/** Undo reads during one commit of about `entries` single-row writes over two tables. */
async function commitReads(entries: number): Promise<{ reads: number; undo: number }> {
  const h = new Harness("strict", "memory");
  let path = await h.open();
  try {
    const ids: number[] = [];
    for (const name of ["a", "b"])
      await autocommit(path, async (s) => {
        const created = await s.changeCatalog({
          kind: "createTable",
          table: tableInput(name, [column("id", INT, false), column("v", INT)]),
        });
        ids.push(created.id ?? -1);
      });
    const [a, b] = ids;
    if (a === undefined || b === undefined) throw new Error("missing tables");
    const half = entries / 4;
    // Rows the measured transaction deletes, committed first.
    for (const t of [a, b])
      await autocommit(path, (s) =>
        s
          .table(t)
          .insert(
            batch(
              ints(Array.from({ length: half }, (_, k) => k)),
              ints(Array.from({ length: half }, (_, k) => k)),
            ),
            null,
          ),
      );
    const located = new Map<number, number[]>();
    for (const t of [a, b])
      located.set(
        t,
        await probe(
          path,
          t,
          path.catalog.table(t)?.primaryKey ?? 0,
          Array.from({ length: half }, (_, k) => k),
        ),
      );
    const tx = await path.begin();
    const statement = tx.statement({ rules });
    // One undo entry per write, in a trigger statement's order: every write of the root table,
    // then every write its AFTER bodies make to the other table. Each body entry is preceded by
    // all the root's entries, which a rescan for "already emitted" walks past.
    for (const t of [a, b]) {
      for (let k = 0; k < half; k++)
        await statement.table(t).delete(batch(locators([located.get(t)?.[k] ?? -1], t)), null);
      for (let k = 0; k < half; k++)
        await statement.table(t).insert(batch(ints([half + k]), ints([k])), null);
    }
    await statement.end();
    const undo = (tx as unknown as { undo: Undo[] }).undo;
    const logged = undo.length;
    let reads = 0;
    Object.defineProperty(tx, "undo", {
      value: new Proxy(undo, {
        get(target, key, receiver) {
          if (typeof key === "string" && /^\d+$/.test(key)) reads++;
          return Reflect.get(target, key, receiver) as unknown;
        },
      }),
    });
    await (
      await tx.commit(null)
    ).durable;
    path = await h.reopen();
    // Exactly the transaction's rows survive: the deleted keys are gone, the inserted ones remain.
    for (const t of [a, b]) {
      const gone = await probe(path, t, path.catalog.table(t)?.primaryKey ?? 0, [0, half - 1]);
      expect(gone.filter((locator) => locator >= 0)).toEqual([]);
      const kept = await probe(path, t, path.catalog.table(t)?.primaryKey ?? 0, [
        half,
        2 * half - 1,
      ]);
      expect(kept.filter((locator) => locator >= 0)).toHaveLength(2);
    }
    return { reads, undo: logged };
  } finally {
    await h.close();
  }
}

it("encodes a commit with undo reads linear in its undo entries", async () => {
  const reach = createReach("commit effects linear", COMMIT_EFFECTS_LINEAR_REACH);
  reach.beginHistory();
  const small = await commitReads(1_000);
  const large = await commitReads(8_000);
  reach.reach("streamed commit");
  reach.reach("root then body inserts");
  reach.reach("root then body deletes");
  if (large.undo >= 8_000) reach.reach("several thousand undo entries");
  const perEntry = (m: { reads: number; undo: number }) => m.reads / m.undo;
  // A constant number of passes (about 37 reads per entry: the commit's own passes and one
  // forward pass per distinct memtable and table); a rescan per entry reads about undo / 2.
  expect(perEntry(small), JSON.stringify(small)).toBeLessThan(64);
  expect(perEntry(large), JSON.stringify(large)).toBeLessThan(64);
  expect(perEntry(large)).toBeLessThan(perEntry(small) * 1.25 + 1);
  reach.assertReached();
}, 300_000);

/**
 * Law: this file's: a commit costs what it changed. The marks of a row group's deleted rows are one
 * hash table, and `restampAllPending` walks all of it: a commit of one deleted row among 1,000
 * deleted before it must leave that walk nothing to do.
 */
it("a commit of one deleted row walks no table of the rows deleted before it", async () => {
  const h = new Harness("strict", "memory");
  const path = await h.open();
  // eslint-disable-next-line @typescript-eslint/unbound-method -- forwarded with its receiver
  const { restampAllPending } = MarkTable.prototype;
  const walked: number[] = [];
  try {
    let t = -1;
    await autocommit(path, async (s) => {
      const created = await s.changeCatalog({
        kind: "createTable",
        table: tableInput("t", [column("id", INT, false)]),
      });
      t = created.id ?? -1;
    });
    const ids = Array.from({ length: 2_000 }, (_, k) => k);
    await autocommit(path, (s) => s.table(t).insert(batch(ints(ids)), null));
    await path.compact();
    const at = await probe(path, t, path.catalog.table(t)?.primaryKey ?? 0, ids);
    const remove = (rows: readonly number[]) =>
      autocommit(path, (s) => s.table(t).delete(batch(locators(rows, t)), null));
    // Two commits: marks of one alone are a bitmap, restamped at once.
    await remove(at.filter((_, k) => k % 4 === 1));
    await remove(at.filter((_, k) => k % 4 === 3));
    vi.spyOn(MarkTable.prototype, "restampAllPending").mockImplementation(function (
      this: MarkTable,
      lsn: number,
    ) {
      if (this.size > 500)
        walked.push(this.collectBetween(PENDING_BASE - 1, PENDING_BASE + MAX_STATEMENTS).length);
      return restampAllPending.call(this, lsn);
    });
    await remove(at.slice(0, 1));
    expect(walked).toEqual([0]);
    // That row is deleted, and no other one with it.
    const snapshot = path.pin();
    const left = (await rowsOf(snapshot, t)).map(([id]) => Number(id)).sort((a, b) => a - b);
    snapshot.release();
    expect(left).toEqual(ids.filter((id) => id % 2 === 0 && id > 0));
  } finally {
    vi.restoreAllMocks();
    await h.close();
  }
});

/**
 * Law: this file's, for a statement: an UPDATE of one row costs the same however many rows the
 * statement updated before it (an upsert updates them one at a time). With a change feed open each
 * one looked for its new row id from the end of the undo log: the updated rows share one entry near
 * its start, below an entry for each row deleted, so an upsert of n rows read n * n / 2 entries.
 */
it("updates rows one at a time with undo reads linear in the rows, a change feed open", async () => {
  const reads = async (rows: number) => {
    const h = new Harness("strict", "memory");
    try {
      const path = await h.open();
      void path.changes;
      let t = -1;
      await autocommit(path, async (s) => {
        const created = await s.changeCatalog({
          kind: "createTable",
          table: tableInput("t", [column("id", INT, false), column("v", INT)]),
        });
        t = created.id ?? -1;
      });
      const def = path.catalog.table(t);
      const v = def?.columns[1]?.id ?? -1;
      const ids = Array.from({ length: rows }, (_, k) => k);
      await autocommit(path, (s) => s.table(t).insert(batch(ints(ids), ints(ids)), null));
      const at = await probe(path, t, def?.primaryKey ?? 0, ids);
      const tx = await path.begin();
      const statement = tx.statement({ rules });
      const undo = (tx as unknown as { undo: Undo[] }).undo;
      let count = 0;
      Object.defineProperty(tx, "undo", {
        value: new Proxy(undo, {
          get(target, key, receiver) {
            if (typeof key === "string" && /^\d+$/.test(key)) count++;
            return Reflect.get(target, key, receiver) as unknown;
          },
        }),
      });
      const writer = statement.table(t, { assigned: [v] });
      for (const from of at) await writer.update(batch(locators([from], t), ints([-1])), null);
      await statement.end();
      const updating = count;
      // One entry holds every new version, and each captured re-key names its own row in it.
      const added = undo.filter((entry) => entry.kind === "rows");
      expect(added.map((entry) => entry.count)).toEqual([rows]);
      const first = (added[0]?.memtable.firstRowId ?? 0) + (added[0]?.before ?? 0);
      const captured = undo
        .filter((entry) => entry.kind === "deletes")
        .flatMap((entry) => entry.liveRekeys ?? [])
        .filter((effect) => effect !== null && typeof effect === "object");
      expect(captured.length).toBeGreaterThan(5);
      expect(captured.map((effect) => effect.toRowId - first)).toEqual(captured.map((_, k) => k));
      tx.rollback();
      return updating / rows;
    } finally {
      await h.close();
    }
  };
  const small = await reads(200);
  const large = await reads(2_000);
  expect(large, JSON.stringify({ small, large })).toBeLessThan(small * 1.25 + 1);
  expect(large).toBeLessThan(64);
});

/**
 * Law: reference-free keyed invalidation is idempotent while pending (write/fts-mutations.ts), and
 * small keyed commits fit in `#commitNow` instead of streaming. Repeated single-row deletes on the
 * same table must skip `FtsMutations.prepare` while an uncovered entry is active, still emit the
 * canonical `ftsMutation` WAL effect, and re-prepare once coverage advances.
 */
it("skips FtsMutations.prepare on repeated small keyed deletes while active", async () => {
  const h = new Harness("strict", "memory");
  const frames: Uint8Array[] = [];
  const open = h.backend.open.bind(h.backend);
  h.backend.open = async (lease) => {
    const session = await open(lease);
    const append = session.appendLog.bind(session);
    session.appendLog = async (bytes) => {
      const length = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength).getUint32(
        16,
        true,
      );
      frames.push(bytes.slice(28, 28 + length));
      return append(bytes);
    };
    return session;
  };
  let path = await h.open();
  const prepareSpy = vi.spyOn(FtsMutations.prototype, "prepare");
  try {
    let t = -1;
    await autocommit(path, async (s) => {
      const created = await s.changeCatalog({
        kind: "createTable",
        table: tableInput("t", [column("id", INT, false)]),
      });
      t = created.id ?? -1;
    });
    const ids = [1, 2, 3, 4, 5, 6, 7, 8];
    await autocommit(path, (s) => s.table(t).insert(batch(ints(ids)), null));
    const at = await probe(path, t, path.catalog.table(t)?.primaryKey ?? 0, ids);
    const removeOne = (loc: number) =>
      autocommit(path, (s) => s.table(t).delete(batch(locators([loc], t)), null));

    frames.length = 0;
    prepareSpy.mockClear();
    await removeOne(at[0] ?? -1);
    expect(prepareSpy).toHaveBeenCalledTimes(1);

    for (let i = 1; i <= 5; i++) await removeOne(at[i] ?? -1);
    expect(prepareSpy).toHaveBeenCalledTimes(1);
    expect(frames).toHaveLength(6);
    for (const frame of frames) {
      const body = decodeBody(frame);
      expect(body.effects.filter((e) => e.kind === "ftsMutation")).toEqual([
        { kind: "ftsMutation", tableId: t, schemaVersion: 1 },
      ]);
    }

    await path.recycleLog();
    await removeOne(at[6] ?? -1);
    expect(prepareSpy).toHaveBeenCalledTimes(2);

    // A keyed delete committed while a recycle checkpoint is in flight must not bypass
    // `FtsMutations.prepare`, so the post-recycle interval retains its own journal entry.
    const tx = await path.begin();
    const stmt = tx.statement({ rules });
    await stmt.table(t).delete(batch(locators([at[7] ?? -1], t)), null);
    await stmt.end();
    const recycle = path.recycleLog();
    const receipt = await tx.commit(null);
    await receipt.durable;
    await recycle;
    expect(prepareSpy).toHaveBeenCalledTimes(3);

    path = await h.reopen();
    const snap = path.pin();
    try {
      expect(await rowsOf(snap, t)).toEqual([]);
    } finally {
      snap.release();
    }
  } finally {
    vi.restoreAllMocks();
    await h.close();
  }
});

it("falls back to FtsMutations.prepare when #metadataWriters > 0 or canAppendSync is false", async () => {
  // 1) Active flush holding #metadataWriters > 0 before pending() runs must prevent FTS bypass.
  {
    const h = new Harness("strict", "sim", 16);
    const path = await h.open();
    const prepareSpy = vi.spyOn(FtsMutations.prototype, "prepare");
    let wakeFlush!: () => void;
    let releaseFlush!: () => void;
    const flushEntered = new Promise<void>((resolve) => {
      wakeFlush = resolve;
    });
    const flushGate = new Promise<void>((resolve) => {
      releaseFlush = resolve;
    });
    const realBeginWrite = h.space.beginWrite.bind(h.space);
    let gated = false;
    const beginWriteSpy = vi.spyOn(h.space, "beginWrite").mockImplementation((label, options) => {
      const writer = realBeginWrite(label, options);
      if (!gated && label.startsWith("flush ")) {
        gated = true;
        const realWrite = writer.write.bind(writer);
        writer.write = async (parts) => {
          wakeFlush();
          await flushGate;
          return realWrite(parts);
        };
      }
      return writer;
    });
    try {
      let t = -1;
      let u = -1;
      await autocommit(path, async (s) => {
        t =
          (
            await s.changeCatalog({
              kind: "createTable",
              table: tableInput("t", [column("id", INT, false)]),
            })
          ).id ?? -1;
        u =
          (
            await s.changeCatalog({
              kind: "createTable",
              table: tableInput("u", [column("id", INT, false), column("body", TEXT)]),
            })
          ).id ?? -1;
      });
      await autocommit(path, (s) => s.table(t).insert(batch(ints([1, 2, 3])), null));
      const at = await probe(path, t, path.catalog.table(t)?.primaryKey ?? 0, [1, 2, 3]);

      prepareSpy.mockClear();
      await autocommit(path, (s) => s.table(t).delete(batch(locators([at[0] ?? -1], t)), null));
      expect(prepareSpy).toHaveBeenCalledTimes(1);

      // Trigger a background flush of table u; it holds #metadataWriters > 0 before pending() runs.
      for (let part = 0; part < 2; part++) {
        await autocommit(path, (s) => {
          const ids = Array.from({ length: 16 }, (_, i) => part * 16 + i + 1);
          return s
            .table(u)
            .insert(batch(ints(ids), texts(ids.map((id) => `u-${String(id)}`))), null);
        });
      }
      await flushEntered;

      const txDel2 = await path.begin();
      const delStmt = txDel2.statement({ rules });
      await delStmt.table(t).delete(batch(locators([at[1] ?? -1], t)), null);
      await delStmt.end();
      const del2 = txDel2.commit(null);
      for (let i = 0; i < 20 && prepareSpy.mock.calls.length < 2; i++)
        await new Promise((resolve) => setTimeout(resolve, 2));
      expect(prepareSpy).toHaveBeenCalledTimes(2);
      releaseFlush();
      const del2Receipt = await del2;
      await del2Receipt.durable;
      await path.quiesce();
    } finally {
      releaseFlush();
      beginWriteSpy.mockRestore();
      prepareSpy.mockRestore();
      await h.close();
    }
  }

  // 2) Full log queue (`canAppendSync === false`) must route a bypassed keyed commit to `#commitFts`.
  {
    const h = new Harness("strict", "memory");
    let holdLog = false;
    let wakeLog!: () => void;
    let releaseLog!: () => void;
    const logHeld = new Promise<void>((resolve) => {
      wakeLog = resolve;
    });
    const logGate = new Promise<void>((resolve) => {
      releaseLog = resolve;
    });
    const open = h.backend.open.bind(h.backend);
    h.backend.open = async (lease) => {
      const session = await open(lease);
      const append = session.appendLog.bind(session);
      session.appendLog = async (bytes) => {
        if (holdLog) {
          holdLog = false;
          wakeLog();
          await logGate;
        }
        return append(bytes);
      };
      return session;
    };
    const path = await h.open();
    const prepareSpy = vi.spyOn(FtsMutations.prototype, "prepare");
    try {
      let t = -1;
      let u = -1;
      await autocommit(path, async (s) => {
        t =
          (
            await s.changeCatalog({
              kind: "createTable",
              table: tableInput("t", [column("id", INT, false)]),
            })
          ).id ?? -1;
        u =
          (
            await s.changeCatalog({
              kind: "createTable",
              table: tableInput("u", [column("id", INT, false), column("body", TEXT)]),
            })
          ).id ?? -1;
      });
      await autocommit(path, (s) => s.table(t).insert(batch(ints([1, 2, 3])), null));
      const at = await probe(path, t, path.catalog.table(t)?.primaryKey ?? 0, [1, 2, 3]);

      prepareSpy.mockClear();
      await autocommit(path, (s) => s.table(t).delete(batch(locators([at[0] ?? -1], t)), null));
      expect(prepareSpy).toHaveBeenCalledTimes(1);

      // Hold `appendLog` on the first commit to table u and queue 15 synchronous 64 KiB commits
      // (~960 KiB in-flight + queued, below `LOG_QUEUE_BYTES` = 1 MiB). Then commit a keyed delete
      // on table t with a 100 KiB row in u (`<= SMALL_COMMIT_BYTES`): `canBypassFts` is true, but
      // `canAppendSync` returns false and must route the commit back through `#commitFts`.
      const chunk = "x".repeat(16_000);
      const receipts: Array<Promise<{ readonly durable: Promise<void> }>> = [];
      holdLog = true;
      for (let k = 0; k < 15; k++) {
        const tx = await path.begin();
        const stmt = tx.statement({ rules });
        await stmt
          .table(u)
          .insert(
            batch(
              ints(Array.from({ length: 4 }, (_, i) => k * 10 + i + 1)),
              texts(Array.from({ length: 4 }, () => chunk)),
            ),
            null,
          );
        await stmt.end();
        const r = tx.commit(null);
        receipts.push(r);
        if (k === 0) await logHeld;
        else await r;
      }

      const txDel2 = await path.begin();
      const delStmt = txDel2.statement({ rules });
      await delStmt.table(t).delete(batch(locators([at[1] ?? -1], t)), null);
      await delStmt.table(u).insert(batch(ints([9999]), texts(["y".repeat(100_000)])), null);
      await delStmt.end();
      const rDel = txDel2.commit(null);
      receipts.push(rDel);

      releaseLog();
      await Promise.all(receipts.map((r) => r.then((done) => done.durable)));
      expect(prepareSpy).toHaveBeenCalledTimes(2);
    } finally {
      releaseLog();
      prepareSpy.mockRestore();
      await h.close();
    }
  }
});
