/**
 * End-to-end tests for live-query skip evaluation in LiveRuntime.
 *
 * Judges behavior strictly by `runtime.skipStats` counters, delivered snapshots, and
 * `runtime.auditTotals()` — never by wall time.
 */
import { describe, expect, it } from "vitest";
import { REKEY_HISTORY_LIMIT } from "../access/changes.js";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import type { LiveStore } from "../owner/live-store.js";
import { setup, until, WITHOUT_FORWARDS } from "./live-runtime.test-support.js";

async function waitQuiet(active: Awaited<ReturnType<typeof setup>>): Promise<void> {
  const live = active.engine.live;
  if (live === undefined) throw new Error("Live runtime missing");
  await until(() => {
    const { dirty, running, waiting } = live.stats;
    return live.seenLsn === live.feed.probe() && dirty === 0 && running === 0 && waiting === 0;
  });
}

function readyRows<R extends object>(store: LiveStore<R>): readonly R[] {
  const snap = store.getSnapshot();
  expect(snap.status).toBe("ready");
  return snap.rows;
}

function activate<R extends object>(store: LiveStore<R>): LiveStore<R> {
  store.subscribe(() => undefined);
  return store;
}

describe("live-query runtime skip", () => {
  it("skips unaffected queries on INSERT, UPDATE by key, and DELETE, and runs affected ones", async () => {
    const active = await setup();
    try {
      const db = new MinnowDatabaseClient(active.client, { ready: Promise.resolve() });
      const live = active.engine.live;
      if (live === undefined) throw new Error("Live runtime missing");
      await db.execute(
        "CREATE TABLE t (id INTEGER PRIMARY KEY, g INTEGER NOT NULL, v INTEGER NOT NULL, pad TEXT NOT NULL)",
      );
      await db.execute(
        "INSERT INTO t VALUES (1, 1, 10, 'p1'), (2, 2, 20, 'p2'), (3, 3, 30, 'p3'), (4, 4, 40, 'p4')",
      );

      const stores = [1, 2, 3, 4].map((g) =>
        activate(
          db.liveQuery<{ id: number; v: number }>(
            `SELECT id, v FROM t WHERE g = ${String(g)} ORDER BY id`,
            [],
            { key: "id" },
          ),
        ),
      );
      try {
        await until(() => stores.every((s) => s.getSnapshot().status === "ready"));
        await waitQuiet(active);
        expect(live.auditTotals().tracked).toEqual(live.auditTotals().scanned);
        live.resetSkipStats();

        // 1. UPDATE by key affecting only g = 2 -> 3 skip, 1 runs
        await db.execute("UPDATE t SET v = 22 WHERE id = 2");
        await waitQuiet(active);
        expect(live.skipStats.skipped).toBe(3);
        expect(live.skipStats.ran).toBe(1);
        expect(readyRows(stores[1] as LiveStore<{ id: number; v: number }>)).toEqual([
          { id: 2, v: 22 },
        ]);

        // 2. UPDATE unread column `pad` on id = 2 -> ALL 4 skip!
        live.resetSkipStats();
        await db.execute("UPDATE t SET pad = 'updated' WHERE id = 2");
        await waitQuiet(active);
        expect(live.skipStats.skipped).toBe(4);
        expect(live.skipStats.ran).toBe(0);

        // 3. UPDATE moving a row from g = 2 to g = 3 -> BOTH old (g=2) and new (g=3) run, 2 skip
        live.resetSkipStats();
        await db.execute("UPDATE t SET g = 3 WHERE id = 2");
        await waitQuiet(active);
        expect(live.skipStats.skipped).toBe(2);
        expect(live.skipStats.ran).toBe(2);
        expect(readyRows(stores[1] as LiveStore<{ id: number; v: number }>)).toEqual([]);
        expect(readyRows(stores[2] as LiveStore<{ id: number; v: number }>)).toEqual([
          { id: 2, v: 22 },
          { id: 3, v: 30 },
        ]);

        // 4. INSERT into g = 1 -> 3 skip, 1 runs
        live.resetSkipStats();
        await db.execute("INSERT INTO t VALUES (5, 1, 50, 'p5')");
        await waitQuiet(active);
        expect(live.skipStats.skipped).toBe(3);
        expect(live.skipStats.ran).toBe(1);
        expect(readyRows(stores[0] as LiveStore<{ id: number; v: number }>)).toEqual([
          { id: 1, v: 10 },
          { id: 5, v: 50 },
        ]);

        // 5. DELETE from g = 4 -> 3 skip, 1 runs
        live.resetSkipStats();
        await db.execute("DELETE FROM t WHERE id = 4");
        await waitQuiet(active);
        expect(live.skipStats.skipped).toBe(3);
        expect(live.skipStats.ran).toBe(1);
        expect(readyRows(stores[3] as LiveStore<{ id: number; v: number }>)).toEqual([]);

        expect(live.auditTotals().tracked).toEqual(live.auditTotals().scanned);
      } finally {
        for (const s of stores) await s.close();
      }
      await until(() => live.stats.subscriptions === 0);
      expect(active.h.path.changes.hasWatchedTables).toBe(false);
      expect(live.auditTotals().tracked).toEqual(live.auditTotals().scanned);
    } finally {
      await active.close();
    }
  });

  it("handles count(*) / empty readColumns: skips UPDATE, runs INSERT and DELETE", async () => {
    const active = await setup();
    try {
      const db = new MinnowDatabaseClient(active.client, { ready: Promise.resolve() });
      const live = active.engine.live;
      if (live === undefined) throw new Error("Live runtime missing");
      await db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, g INTEGER NOT NULL, v INTEGER)");
      await db.execute("INSERT INTO t VALUES (1, 1, 10), (2, 2, 20)");

      const totalCount = activate(db.liveQuery<{ n: number }>("SELECT count(*) AS n FROM t"));
      const filteredCount = activate(
        db.liveQuery<{ n: number }>("SELECT count(*) AS n FROM t WHERE g = 1"),
      );
      try {
        await until(
          () =>
            totalCount.getSnapshot().status === "ready" &&
            filteredCount.getSnapshot().status === "ready",
        );
        await waitQuiet(active);
        live.resetSkipStats();

        // UPDATE of `v`: both count(*) and filtered count(*) skip!
        await db.execute("UPDATE t SET v = 99 WHERE id = 1");
        await waitQuiet(active);
        expect(live.skipStats.skipped).toBe(2);
        expect(live.skipStats.ran).toBe(0);

        // INSERT into g = 2: total count(*) MUST run, filtered count(g=1) skips!
        live.resetSkipStats();
        await db.execute("INSERT INTO t VALUES (3, 2, 30)");
        await waitQuiet(active);
        expect(live.skipStats.skipped).toBe(1);
        expect(live.skipStats.ran).toBe(1);
        expect(Number(readyRows(totalCount)[0]?.n)).toBe(3);
        expect(Number(readyRows(filteredCount)[0]?.n)).toBe(1);

        // DELETE from g = 2: total count(*) MUST run, filtered count(g=1) skips!
        live.resetSkipStats();
        await db.execute("DELETE FROM t WHERE id = 3");
        await waitQuiet(active);
        expect(live.skipStats.skipped).toBe(1);
        expect(live.skipStats.ran).toBe(1);
        expect(Number(readyRows(totalCount)[0]?.n)).toBe(2);
        expect(Number(readyRows(filteredCount)[0]?.n)).toBe(1);

        // INSERT into g = 1: BOTH run!
        live.resetSkipStats();
        await db.execute("INSERT INTO t VALUES (4, 1, 40)");
        await waitQuiet(active);
        expect(live.skipStats.skipped).toBe(0);
        expect(live.skipStats.ran).toBe(2);
        expect(Number(readyRows(totalCount)[0]?.n)).toBe(3);
        expect(Number(readyRows(filteredCount)[0]?.n)).toBe(2);
      } finally {
        await totalCount.close();
        await filteredCount.close();
      }
    } finally {
      await active.close();
    }
  });

  it("advances acknowledgedLsn on skip so skipped queries do not trigger spurious rekey resets", async () => {
    const active = await setup(undefined, undefined, WITHOUT_FORWARDS);
    try {
      const db = new MinnowDatabaseClient(active.client, { ready: Promise.resolve() });
      const live = active.engine.live;
      if (live === undefined) throw new Error("Live runtime missing");
      await db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, g INTEGER NOT NULL, v INTEGER)");
      await db.execute("INSERT INTO t VALUES (1, 1, 10), (2, 2, 20)");

      const watched = activate(
        db.liveQuery<{ id: number; v: number }>("SELECT id, v FROM t WHERE g = 1 ORDER BY id", [], {
          key: "id",
          table: "t",
        }),
      );
      try {
        await until(() => watched.getSnapshot().status === "ready");
        await waitQuiet(active);
        live.resetSkipStats();

        // Exceed REKEY_HISTORY_LIMIT with rekeys strictly in g = 2 (skipped by g = 1 query).
        let nextId = 100;
        let curId = 2;
        for (let i = 0; i < REKEY_HISTORY_LIMIT + 5; i++) {
          const target = nextId++;
          await db.execute(`UPDATE t SET id = ${String(target)} WHERE id = ${String(curId)}`);
          curId = target;
        }
        await waitQuiet(active);
        expect(live.skipStats.skipped).toBeGreaterThan(0);
        expect(live.skipStats.ran).toBe(0);

        // Now update g = 1: because acknowledgedLsn moved on every skip, this update is a patch, NOT a reset!
        await db.execute("UPDATE t SET v = 11 WHERE id = 1");
        await waitQuiet(active);
        const snap = watched.getSnapshot();
        expect(snap.status).toBe("ready");
        if (snap.status === "ready") {
          expect(snap.reset).toBe(false);
          expect(snap.rows).toEqual([{ id: 1, v: 11 }]);
        }
      } finally {
        await watched.close();
      }
    } finally {
      await active.close();
    }
  });

  it("disables the gate while a table keeps key forwards, then restores skipping after expiry", async () => {
    let now = 1_000;
    const active = await setup(undefined, undefined, {
      now: () => now,
      retentionMs: 1_000,
    });
    try {
      const db = new MinnowDatabaseClient(active.client, { ready: Promise.resolve() });
      const live = active.engine.live;
      if (live === undefined) throw new Error("Live runtime missing");
      await db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER NOT NULL)");
      await db.execute("CREATE TABLE other (id INTEGER PRIMARY KEY, v INTEGER NOT NULL)");
      await db.execute("INSERT INTO t VALUES (1, 10), (2, 20)");
      await db.execute("INSERT INTO other VALUES (1, 10), (2, 20)");

      const detail = activate(
        db.liveQuery<{ id: number; v: number }>("SELECT id, v FROM t WHERE id = 1", [], {
          key: "id",
          table: "t",
        }),
      );
      const otherDetail = activate(
        db.liveQuery<{ id: number; v: number }>("SELECT id, v FROM other WHERE id = 1", [], {
          key: "id",
          table: "other",
        }),
      );
      try {
        await until(
          () =>
            detail.getSnapshot().status === "ready" && otherDetail.getSnapshot().status === "ready",
        );
        await waitQuiet(active);
        expect(readyRows(detail)).toEqual([{ id: 1, v: 10 }]);

        // Move key 1 -> 100: forwardsOf clears the gate and re-runs `detail` (now showing id = 100).
        live.resetSkipStats();
        await db.execute("UPDATE t SET id = 100 WHERE id = 1");
        await waitQuiet(active);
        expect(live.skipStats.ran).toBe(1);
        expect(readyRows(detail)).toEqual([{ id: 100, v: 10 }]);

        // While `t` keeps a forward, `detail` has no gate (so expiry cannot be missed on a write to
        // another row), while `other` (which has no forwards) keeps full skip speed.
        live.resetSkipStats();
        await db.execute("UPDATE t SET v = 25 WHERE id = 2");
        await waitQuiet(active);
        expect(live.skipStats.skipped).toBe(0);
        expect(live.skipStats.ran).toBe(1);

        live.resetSkipStats();
        await db.execute("UPDATE other SET v = 25 WHERE id = 2");
        await waitQuiet(active);
        expect(live.skipStats.skipped).toBe(1);
        expect(live.skipStats.ran).toBe(0);

        // Updating row 100 under its new key reaches `detail`.
        live.resetSkipStats();
        await db.execute("UPDATE t SET v = 15 WHERE id = 100");
        await waitQuiet(active);
        expect(live.skipStats.ran).toBe(1);
        expect(readyRows(detail)).toEqual([{ id: 100, v: 15 }]);

        // Expire the forward and compact it away: the next write to another row of `t` runs
        // `detail` once (observing the empty result) and restores its gate for subsequent commits.
        now += 5_000;
        await active.h.path.compact();
        live.resetSkipStats();
        await db.execute("UPDATE t SET v = 26 WHERE id = 2");
        await waitQuiet(active);
        expect(live.skipStats.ran).toBe(1);
        expect(readyRows(detail)).toEqual([]);

        live.resetSkipStats();
        await db.execute("UPDATE t SET v = 27 WHERE id = 2");
        await waitQuiet(active);
        expect(live.skipStats.skipped).toBe(1);
        expect(live.skipStats.ran).toBe(0);
      } finally {
        await otherDetail.close();
        await detail.close();
      }
    } finally {
      await active.close();
    }
  });

  it("never skips on stored-byte differences (-0.0 vs +0.0, 1.0 vs 1.00) or filter errors", async () => {
    const active = await setup();
    try {
      const db = new MinnowDatabaseClient(active.client, { ready: Promise.resolve() });
      const live = active.engine.live;
      if (live === undefined) throw new Error("Live runtime missing");
      await db.execute(
        "CREATE TABLE nums (id INTEGER PRIMARY KEY, f DOUBLE PRECISION, d NUMERIC, x INTEGER)",
      );
      await db.execute("INSERT INTO nums VALUES (1, 0.0, 1.0, 2)");

      const floatQ = activate(
        db.liveQuery<{ id: number; f: number }>("SELECT id, f FROM nums WHERE id = 1"),
      );
      const decQ = activate(
        db.liveQuery<{ id: number; d: string }>("SELECT id, d FROM nums WHERE id = 1"),
      );
      const errQ = activate(db.liveQuery<{ id: number }>("SELECT id FROM nums WHERE 10 / x > 1"));
      try {
        await until(
          () =>
            floatQ.getSnapshot().status === "ready" &&
            decQ.getSnapshot().status === "ready" &&
            errQ.getSnapshot().status === "ready",
        );
        await waitQuiet(active);

        // +0.0 -> -0.0 (via IEEE-754 parameter): floatQ MUST run (decQ and errQ skip)
        live.resetSkipStats();
        await db.execute("UPDATE nums SET f = $1 WHERE id = 1", [-0.0]);
        await waitQuiet(active);
        expect(live.skipStats.ran).toBe(1);
        expect(live.skipStats.skipped).toBe(2);
        expect(Object.is(readyRows(floatQ)[0]?.f, -0.0)).toBe(true);

        // 1.0 -> 1.00: decQ MUST run (floatQ and errQ skip)
        live.resetSkipStats();
        await db.execute("UPDATE nums SET d = 1.00 WHERE id = 1");
        await waitQuiet(active);
        expect(live.skipStats.ran).toBe(1);
        expect(live.skipStats.skipped).toBe(2);
        expect(readyRows(decQ)[0]?.d).toBe("1.00");

        // x = 0 triggers division by zero in errQ's filter -> errQ MUST run and report error!
        live.resetSkipStats();
        await db.execute("UPDATE nums SET x = 0 WHERE id = 1");
        await waitQuiet(active);
        expect(live.skipStats.ran).toBe(1);
        expect(live.skipStats.skipped).toBe(2);
        expect(errQ.getSnapshot().status).toBe("error");
      } finally {
        await floatQ.close();
        await decQ.close();
        await errQ.close();
      }
    } finally {
      await active.close();
    }
  });
});
