/**
 * End-to-end tests for live-query skip evaluation in LiveRuntime.
 *
 * Judges behavior strictly by `runtime.skipStats` counters, delivered snapshots, and
 * `runtime.auditTotals()` — never by wall time.
 */
import { describe, expect, it, vi } from "vitest";
import { REKEY_HISTORY_LIMIT } from "../access/changes.js";
import { LIVE_HELD_MS } from "../live/constants.js";
import { ProtocolClient } from "../owner/client.js";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import type { LiveStore } from "../owner/live-store.js";
import { setup, until, WITHOUT_FORWARDS } from "./live-runtime.test-support.js";
import { publicOwner } from "./public-owner.test.fixture.js";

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

  it("disables the gate only for queries whose own named key has a forward, then restores skipping after expiry", async () => {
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
      await db.execute("INSERT INTO t VALUES (1, 10), (2, 20), (3, 30)");

      const detail = activate(
        db.liveQuery<{ id: number; v: number }>("SELECT id, v FROM t WHERE id = 1", [], {
          key: "id",
          table: "t",
        }),
      );
      const sibling = activate(
        db.liveQuery<{ id: number; v: number }>("SELECT id, v FROM t WHERE id = 3", [], {
          key: "id",
          table: "t",
        }),
      );
      try {
        await until(
          () => detail.getSnapshot().status === "ready" && sibling.getSnapshot().status === "ready",
        );
        await waitQuiet(active);
        expect(readyRows(detail)).toEqual([{ id: 1, v: 10 }]);
        expect(readyRows(sibling)).toEqual([{ id: 3, v: 30 }]);

        // Move key 1 -> 100: forwardsOf clears gates and runs both on the rekey commit.
        // `detail` resolves 1 -> 100 (gate off); `sibling` names 3 (no forward -> gate stays on).
        live.resetSkipStats();
        await db.execute("UPDATE t SET id = 100 WHERE id = 1");
        await waitQuiet(active);
        expect(live.skipStats.ran).toBe(2);
        expect(readyRows(detail)).toEqual([{ id: 100, v: 10 }]);

        // Update unrelated row id = 2 on the SAME table `t`:
        // `detail` (own key 1 has a forward) runs; `sibling` (own key 3 has no forward) SKIPS!
        live.resetSkipStats();
        await db.execute("UPDATE t SET v = 25 WHERE id = 2");
        await waitQuiet(active);
        expect(live.skipStats.skipped).toBe(1);
        expect(live.skipStats.ran).toBe(1);

        // Updating row 100 under its new key reaches `detail` while `sibling` still SKIPS!
        live.resetSkipStats();
        await db.execute("UPDATE t SET v = 15 WHERE id = 100");
        await waitQuiet(active);
        expect(live.skipStats.skipped).toBe(1);
        expect(live.skipStats.ran).toBe(1);
        expect(readyRows(detail)).toEqual([{ id: 100, v: 15 }]);

        // Expire the forward and compact it away: the next write to another row of `t` runs
        // `detail` once (observing empty) and restores its gate for subsequent commits.
        now += 5_000;
        await active.h.path.compact();
        live.resetSkipStats();
        await db.execute("UPDATE t SET v = 26 WHERE id = 2");
        await waitQuiet(active);
        expect(live.skipStats.skipped).toBe(1);
        expect(live.skipStats.ran).toBe(1);
        expect(readyRows(detail)).toEqual([]);

        live.resetSkipStats();
        await db.execute("UPDATE t SET v = 27 WHERE id = 2");
        await waitQuiet(active);
        expect(live.skipStats.skipped).toBe(2);
        expect(live.skipStats.ran).toBe(0);
      } finally {
        await sibling.close();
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

  it("never skips a query waiting for memory on a single unrelated commit and recovers when memory returns", async () => {
    const MIB = 1 << 20;
    const owner = await publicOwner({
      capBytes: 80 * MIB,
      keyForwarding: WITHOUT_FORWARDS,
    });
    const { governor } = owner.core.harness;
    const live = owner.engine.live;
    if (live === undefined) throw new Error("Live runtime missing");
    const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
    const waitIdle = async () => {
      await until(() => {
        const { dirty, running, waiting } = live.stats;
        return live.seenLsn === live.feed.probe() && dirty === 0 && running === 0 && waiting === 0;
      });
    };
    let releaseHold: (() => void) | null = null;
    try {
      await db.execute(
        "CREATE TABLE t (id INTEGER PRIMARY KEY, g INTEGER NOT NULL, v INTEGER NOT NULL, pad TEXT NOT NULL)",
      );
      for (let from = 1; from <= 6000; from += 500) {
        await db.execute(
          `INSERT INTO t SELECT i, 1, 0, rpad('v' || i, 2400, 'x') FROM generate_series(${String(from)}, ${String(Math.min(6000, from + 499))}) g(i)`,
        );
      }
      await db.execute("INSERT INTO t VALUES (99999, 2, 0, 'unrelated')");
      await owner.core.harness.path.compact();

      const q = activate(
        db.liveQuery<{ id: number; v: number; pad: string }>(
          "SELECT id, v, pad FROM t WHERE g = 1 ORDER BY id",
          [],
          { key: "id", table: "t" },
        ),
      );
      try {
        await until(() => q.getSnapshot().status === "ready");
        await waitIdle();

        // Baseline: while current, an unrelated row update skips.
        live.resetSkipStats();
        await db.execute("UPDATE t SET v = 1 WHERE id = 99999");
        await waitIdle();
        expect(live.skipStats.skipped).toBe(1);
        expect(live.skipStats.ran).toBe(0);

        // Hold 54 MiB of the 70 MiB usable cap (open cursor): at most 16 MiB total / ~13.5 MiB
        // free, enough for one-row writes (~10.4 MiB) while strictly below q's ~15 MiB result + plan.
        const holdBytes = 54 * MIB;
        const grant = await governor.admit({
          label: "an open cursor",
          minimumBytes: holdBytes,
          spillable: false,
        });
        const parked = governor.waitForCaller(() => ({ grants: [grant] }));
        releaseHold = () => {
          parked();
          grant.close();
        };

        // Write 1: changes q's rows (and rekeys id 1 -> 100001) while memory is held.
        await db.execute("UPDATE t SET id = 100001, v = 42 WHERE id = 1");
        await until(
          () =>
            live.seenLsn === live.feed.probe() && live.stats.short > 0 && live.stats.running === 0,
        );
        // q still holds its pre-write rows (id 1 with v = 0).
        expect(q.getSnapshot().rows[0]?.id).toBe(1);
        expect(q.getSnapshot().rows[0]?.v).toBe(0);

        // Write 2: EXACTLY ONE commit that does not concern q while it waits for memory.
        live.resetSkipStats();
        await db.execute("UPDATE t SET v = 7 WHERE id = 99999");
        await until(() => live.seenLsn === live.feed.probe() && live.stats.running === 0);
        expect(live.skipStats.skipped).toBe(0);
        expect(live.skipStats.ran).toBeGreaterThanOrEqual(1);

        // Release the held memory with NO further writes: q must recover and keep the rekey.
        releaseHold();
        releaseHold = null;
        await until(() => {
          const snap = q.getSnapshot();
          return (
            snap.status === "ready" &&
            snap.rows.some((r) => r.id === 100001 && r.v === 42) &&
            live.stats.running === 0 &&
            live.stats.dirty === 0 &&
            live.stats.waiting === 0
          );
        });
        const recovered = q.getSnapshot();
        expect(recovered.status).toBe("ready");
        if (recovered.status === "ready") {
          expect(recovered.rows).toHaveLength(6000);
          expect(recovered.rows.at(-1)?.id).toBe(100001);
          expect(recovered.rows.at(-1)?.v).toBe(42);
          expect(recovered.changes).toContainEqual(
            expect.objectContaining({ type: "rekey", from: 1, key: 100001 }),
          );
        }

        // Once current again, an unrelated commit skips normally, and the result at rest matches
        // a fresh read.
        live.resetSkipStats();
        await db.execute("UPDATE t SET v = 8 WHERE id = 99999");
        await waitIdle();
        expect(live.skipStats.skipped).toBe(1);
        expect(live.skipStats.ran).toBe(0);
        const fresh = (
          await db.query<{ id: number; v: number; pad: string }>(
            "SELECT id, v, pad FROM t WHERE g = 1 ORDER BY id",
          )
        ).rows();
        expect(readyRows(q)).toEqual(fresh);
      } finally {
        await q.close();
      }
    } finally {
      releaseHold?.();
      await db.close();
      await owner.close();
    }
  });

  it("never skips a query resting as too large and does not end its rest on an unrelated commit", async () => {
    const real = performance.now.bind(performance);
    let ahead = 0;
    const clock = vi.spyOn(performance, "now").mockImplementation(() => real() + ahead);
    const active = await setup(32 << 20);
    try {
      const db = new MinnowDatabaseClient(active.client, { ready: Promise.resolve() });
      const live = active.engine.live;
      if (live === undefined) throw new Error("Live runtime missing");
      await db.execute(
        "CREATE TABLE t (id INTEGER PRIMARY KEY, g INTEGER NOT NULL, pad TEXT NOT NULL)",
      );
      await db.execute(
        "INSERT INTO t SELECT i, 1, repeat('x', 20000) FROM generate_series(1, 50) g(i)",
      );
      await db.execute("INSERT INTO t VALUES (9999, 2, 'p2')");

      const q = activate(
        db.liveQuery<{ id: number; pad: string }>("SELECT id, pad FROM t WHERE g = 1 ORDER BY id"),
      );
      try {
        await until(() => q.getSnapshot().status === "ready");
        await waitQuiet(active);

        // Grow past the live share (~7 MiB on 32 MiB cap) in ONE commit so q enters `entry.over`
        // and rests with `dirty = false` until `restsUntil`.
        await db.execute("BEGIN");
        for (let from = 51; from <= 450; from += 100) {
          await db.execute(
            `INSERT INTO t SELECT i, 1, repeat('x', 20000) FROM generate_series(${String(from)}, ${String(Math.min(450, from + 99))}) g(i)`,
          );
        }
        await db.execute("COMMIT");
        await until(
          () =>
            live.seenLsn === live.feed.probe() &&
            live.stats.short > 0 &&
            live.stats.running === 0 &&
            q.getSnapshot().status === "error",
        );
        const runsBefore = live.stats.runs;

        // One unrelated commit while resting: must not skip AND must not wake before `restsUntil`.
        live.resetSkipStats();
        await db.execute("UPDATE t SET pad = 'unrelated' WHERE id = 9999");
        await until(() => live.seenLsn === live.feed.probe());
        expect(live.skipStats.skipped).toBe(0);
        expect(live.skipStats.ran).toBeGreaterThanOrEqual(1);
        expect(live.stats.runs).toBe(runsBefore);

        // Shrink back so q fits again, advance past the rest window, and verify recovery matches
        // a fresh read.
        await db.execute("DELETE FROM t WHERE id > 50 AND g = 1");
        ahead += 65_000;
        await until(() => q.getSnapshot().status === "ready");
        await waitQuiet(active);
        const fresh = (
          await db.query<{ id: number; pad: string }>(
            "SELECT id, pad FROM t WHERE g = 1 ORDER BY id",
          )
        ).rows();
        expect(readyRows(q)).toEqual(fresh);
      } finally {
        await q.close();
      }
    } finally {
      await active.close();
      clock.mockRestore();
    }
  });

  it("skips unrelated commits while a result is unacknowledged without moving watermarks, while delivering real changes", async () => {
    const real = performance.now.bind(performance);
    let ahead = 0;
    const clock = vi.spyOn(performance, "now").mockImplementation(() => real() + ahead);
    const owner = await publicOwner({
      capBytes: 32 << 20,
      keyForwarding: WITHOUT_FORWARDS,
    });
    const live = owner.engine.live;
    if (live === undefined) throw new Error("Live runtime missing");

    const client = new ProtocolClient({ liveMemoryBytes: 1 << 30 });
    const page = new MessageChannel();
    const server = new MessageChannel();
    const heldOut: unknown[] = [];
    let holdAcks = false;
    server.port1.onmessage = ({ data }: MessageEvent<unknown>) => {
      page.port1.postMessage(data);
    };
    page.port1.onmessage = ({ data }: MessageEvent<unknown>) => {
      if (holdAcks && (data as { readonly t?: string }).t === "liveAck") heldOut.push(data);
      else server.port1.postMessage(data);
    };
    owner.server.accept(server.port2);
    await client.connect(page.port2);
    const tabDb = new MinnowDatabaseClient(client, { ready: Promise.resolve() });
    const writerDb = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
    try {
      await writerDb.execute(
        "CREATE TABLE t (id INTEGER PRIMARY KEY, g INTEGER NOT NULL, v INTEGER NOT NULL)",
      );
      await writerDb.execute("INSERT INTO t VALUES (1, 1, 10), (2, 2, 20)");

      const q = activate(
        tabDb.liveQuery<{ id: number; v: number }>(
          "SELECT id, v FROM t WHERE g = 1 ORDER BY id",
          [],
          { key: "id", table: "t" },
        ),
      );
      try {
        await until(
          () =>
            q.getSnapshot().status === "ready" &&
            live.stats.waiting === 0 &&
            live.stats.running === 0,
        );

        // Phase 1: unrelated commit while result is unacknowledged (even after `#takeBack`) skips
        // without triggering a rerun or advancing `version`/`sentLsn`/`acknowledgedLsn`.
        holdAcks = true;
        await writerDb.execute("UPDATE t SET v = 11 WHERE id = 1");
        const write1Lsn = live.feed.probe();
        await until(() => live.stats.waiting === 1 && heldOut.length > 0);
        const runsAfterWrite1 = live.stats.runs;
        ahead += LIVE_HELD_MS + 500;
        await new Promise((resolve) => setTimeout(resolve, 1_100));

        live.resetSkipStats();
        await writerDb.execute("UPDATE t SET v = 22 WHERE id = 2");
        await until(() => live.seenLsn === live.feed.probe());
        expect(live.skipStats.skipped).toBe(1);
        expect(live.skipStats.ran).toBe(0);

        holdAcks = false;
        for (const msg of heldOut.splice(0)) server.port1.postMessage(msg);
        await until(
          () =>
            live.stats.waiting === 0 &&
            live.stats.running === 0 &&
            live.stats.dirty === 0 &&
            q.getSnapshot().rows[0]?.v === 11,
        );
        expect(live.stats.runs).toBe(runsAfterWrite1);
        const phase1 = q.getSnapshot();
        expect(phase1.status).toBe("ready");
        if (phase1.status === "ready") expect(phase1.version).toBe(write1Lsn);

        // Phase 2: while a newer result is unacknowledged, an unrelated commit skips without moving
        // watermarks, and a subsequent real change (with rekey) still dirties q and reaches the page
        // with its rekey intact after the page acknowledges.
        holdAcks = true;
        await writerDb.execute("UPDATE t SET v = 12 WHERE id = 1");
        await until(() => live.stats.waiting === 1 && heldOut.length > 0);

        live.resetSkipStats();
        await writerDb.execute("UPDATE t SET v = 23 WHERE id = 2");
        await until(() => live.seenLsn === live.feed.probe());
        expect(live.skipStats.skipped).toBe(1);
        expect(live.skipStats.ran).toBe(0);

        live.resetSkipStats();
        await writerDb.execute("UPDATE t SET id = 101, v = 13 WHERE id = 1");
        await until(() => live.seenLsn === live.feed.probe());
        expect(live.skipStats.skipped).toBe(0);
        expect(live.skipStats.ran).toBe(1);

        holdAcks = false;
        for (const msg of heldOut.splice(0)) server.port1.postMessage(msg);
        await until(
          () =>
            live.stats.waiting === 0 &&
            live.stats.running === 0 &&
            live.stats.dirty === 0 &&
            q.getSnapshot().rows[0]?.id === 101 &&
            q.getSnapshot().rows[0]?.v === 13,
        );
        const snap = q.getSnapshot();
        expect(snap.status).toBe("ready");
        if (snap.status === "ready") {
          expect(snap.rows).toEqual([{ id: 101, v: 13 }]);
          expect(snap.changes).toContainEqual(
            expect.objectContaining({ type: "rekey", from: 1, key: 101 }),
          );
        }

        // Current again: subsequent unrelated commit skips cleanly.
        live.resetSkipStats();
        await writerDb.execute("UPDATE t SET v = 24 WHERE id = 2");
        await until(() => live.seenLsn === live.feed.probe() && live.stats.running === 0);
        expect(live.skipStats.skipped).toBe(1);
        expect(live.skipStats.ran).toBe(0);
      } finally {
        await q.close();
      }
    } finally {
      await tabDb.close();
      await writerDb.close();
      client.close();
      for (const p of [page.port1, page.port2, server.port1, server.port2]) p.close();
      await owner.close();
      clock.mockRestore();
    }
  });

  it("skips unrelated commits during an active run while still dirtying on matching commits", async () => {
    const owner = await publicOwner({ capBytes: 32 << 20 });
    const live = owner.engine.live;
    if (live === undefined) throw new Error("Live runtime missing");
    const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });

    let pauseNextRun = false;
    let enteredRun: (() => void) | null = null;
    const gateCtrl: { release: (() => void) | null } = { release: null };
    const releaseGate = () => {
      const fn = gateCtrl.release;
      gateCtrl.release = null;
      fn?.();
    };
    const openSession = owner.engine.openSession.bind(owner.engine);
    const spy = vi.spyOn(owner.engine, "openSession").mockImplementation((...args) => {
      const session = openSession(...args);
      if (args[0] !== "live") return session;
      const run = session.run.bind(session);
      vi.spyOn(session, "run").mockImplementation((...input) => {
        const exec = run(...input);
        if (!pauseNextRun) return exec;
        pauseNextRun = false;
        const gate = new Promise<void>((resolve) => {
          gateCtrl.release = resolve;
        });
        const next = exec.results.next.bind(exec.results);
        let first = true;
        vi.spyOn(exec.results, "next").mockImplementation(async () => {
          if (first) {
            first = false;
            enteredRun?.();
            await gate;
          }
          return next();
        });
        return exec;
      });
      return session;
    });

    try {
      await db.execute(
        "CREATE TABLE t (id INTEGER PRIMARY KEY, g INTEGER NOT NULL, v INTEGER NOT NULL)",
      );
      await db.execute("INSERT INTO t VALUES (1, 1, 10), (2, 2, 20)");

      const q = activate(
        db.liveQuery<{ id: number; v: number }>("SELECT id, v FROM t WHERE g = 1 ORDER BY id"),
      );
      try {
        await until(
          () =>
            q.getSnapshot().status === "ready" &&
            live.stats.running === 0 &&
            live.stats.waiting === 0,
        );

        // 1. Unrelated commits during Run 1 must all skip and must NOT trigger a follow-up run.
        let run1Entered = false;
        enteredRun = () => {
          run1Entered = true;
        };
        pauseNextRun = true;
        await db.execute("UPDATE t SET v = 11 WHERE id = 1");
        await until(() => run1Entered);
        const runsDuring1 = live.stats.runs;

        live.resetSkipStats();
        for (const v of [21, 22, 23]) {
          await db.execute("UPDATE t SET v = $1 WHERE id = 2", [v]);
          // The feed may tell of several commits at once: then they count as one.
          await until(() => live.seenLsn === live.feed.probe());
        }
        expect(live.skipStats.skipped).toBe(3);
        expect(live.skipStats.ran).toBe(0);

        releaseGate();
        await until(
          () =>
            live.stats.running === 0 &&
            live.stats.dirty === 0 &&
            live.stats.waiting === 0 &&
            q.getSnapshot().rows[0]?.v === 11,
        );
        expect(live.stats.runs).toBe(runsDuring1);
        const fresh1 = (
          await db.query<{ id: number; v: number }>("SELECT id, v FROM t WHERE g = 1 ORDER BY id")
        ).rows();
        expect(readyRows(q)).toEqual(fresh1);

        // 2. A matching commit during Run 2 MUST dirty q so a follow-up run delivers the new row.
        let run2Entered = false;
        enteredRun = () => {
          run2Entered = true;
        };
        pauseNextRun = true;
        await db.execute("UPDATE t SET v = 12 WHERE id = 1");
        await until(() => run2Entered);

        live.resetSkipStats();
        await db.execute("UPDATE t SET v = 13 WHERE id = 1");
        await until(() => live.seenLsn === live.feed.probe());
        expect(live.skipStats.skipped).toBe(0);
        expect(live.skipStats.ran).toBe(1);

        releaseGate();
        await until(
          () =>
            live.stats.running === 0 &&
            live.stats.dirty === 0 &&
            live.stats.waiting === 0 &&
            q.getSnapshot().rows[0]?.v === 13,
        );
        const fresh2 = (
          await db.query<{ id: number; v: number }>("SELECT id, v FROM t WHERE g = 1 ORDER BY id")
        ).rows();
        expect(readyRows(q)).toEqual(fresh2);
        expect(readyRows(q)).toEqual([{ id: 1, v: 13 }]);
      } finally {
        releaseGate();
        await q.close();
      }
    } finally {
      spy.mockRestore();
      await db.close();
      await owner.close();
    }
  });

  it("never reinstalls a cleared key-forward gate from an in-flight run (gateVoid)", async () => {
    const owner = await publicOwner({
      capBytes: 32 << 20,
      keyForwarding: { now: () => 1_800_000_000_000, retentionMs: 10 * 86_400_000 },
    });
    const live = owner.engine.live;
    if (live === undefined) throw new Error("Live runtime missing");
    const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });

    let pauseNextRun = false;
    let enteredRun: (() => void) | null = null;
    const gateCtrl: { release: (() => void) | null } = { release: null };
    const releaseGate = () => {
      const fn = gateCtrl.release;
      gateCtrl.release = null;
      fn?.();
    };
    const openSession = owner.engine.openSession.bind(owner.engine);
    const spy = vi.spyOn(owner.engine, "openSession").mockImplementation((...args) => {
      const session = openSession(...args);
      if (args[0] !== "live") return session;
      const run = session.run.bind(session);
      vi.spyOn(session, "run").mockImplementation((...input) => {
        const exec = run(...input);
        if (!pauseNextRun) return exec;
        pauseNextRun = false;
        const gate = new Promise<void>((resolve) => {
          gateCtrl.release = resolve;
        });
        const next = exec.results.next.bind(exec.results);
        let first = true;
        vi.spyOn(exec.results, "next").mockImplementation(async () => {
          if (first) {
            first = false;
            enteredRun?.();
            await gate;
          }
          return next();
        });
        return exec;
      });
      return session;
    });

    try {
      await db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER NOT NULL)");
      await db.execute("INSERT INTO t VALUES (1, 10), (2, 20)");

      const q = activate(
        db.liveQuery<{ id: number; v: number }>("SELECT id, v FROM t WHERE id = 1"),
      );
      try {
        await until(
          () =>
            q.getSnapshot().status === "ready" &&
            live.stats.running === 0 &&
            live.stats.waiting === 0,
        );
        expect(readyRows(q)).toEqual([{ id: 1, v: 10 }]);

        // Start Run 1 (its planned gate still names key 1) and pause it mid-flight.
        let run1Entered = false;
        enteredRun = () => {
          run1Entered = true;
        };
        pauseNextRun = true;
        await db.execute("UPDATE t SET v = 11 WHERE id = 1");
        await until(() => run1Entered);

        // While Run 1 is in flight, rekey 1 -> 10: clears gate and sets gateVoid = true.
        await db.execute("UPDATE t SET id = 10 WHERE id = 1");
        await until(() => live.seenLsn === live.feed.probe());

        // Arm a pause on Run 2, then let Run 1 finish. Run 1 MUST NOT reinstall its stale `id = 1`
        // gate; Run 2 starts with the forward 1 -> 10.
        let run2Entered = false;
        enteredRun = () => {
          run2Entered = true;
        };
        pauseNextRun = true;
        releaseGate();
        await until(() => run2Entered);

        // While Run 2 is in flight, update the row under its NEW key 10: must NOT be skipped by
        // Run 1's stale `id = 1` gate!
        live.resetSkipStats();
        await db.execute("UPDATE t SET v = 99 WHERE id = 10");
        await until(() => live.seenLsn === live.feed.probe());
        expect(live.skipStats.skipped).toBe(0);
        expect(live.skipStats.ran).toBe(1);

        // Release Run 2: a follow-up run must deliver the updated row `{ id: 10, v: 99 }`.
        releaseGate();
        await until(
          () =>
            live.stats.running === 0 &&
            live.stats.dirty === 0 &&
            live.stats.waiting === 0 &&
            q.getSnapshot().rows[0]?.id === 10 &&
            q.getSnapshot().rows[0]?.v === 99,
        );
        expect(readyRows(q)).toEqual([{ id: 10, v: 99 }]);
      } finally {
        releaseGate();
        await q.close();
      }
    } finally {
      spy.mockRestore();
      await db.close();
      await owner.close();
    }
  });
});
