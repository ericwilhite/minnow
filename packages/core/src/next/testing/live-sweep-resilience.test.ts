/**
 * Regression suite for FTS workspace sizing, ChangeFeed poll-vs-dispatch isolation,
 * eviction-resilient live deduplication, plan caching, and headroom-aware sweep concurrency.
 */
import { describe, expect, it, vi } from "vitest";
import { LiveRuntime } from "../live/runtime.js";
import { ChangeFeed } from "../access/changes.js";
import type { EvictableCache } from "../memory/governor.js";
import { FTS_WORKSPACE_BYTES, ftsWorkspaceBytes } from "../exec/fts-value.js";
import { setup, until, publicationTurn } from "./live-runtime.test-support.js";

describe("FTS workspace sizing and live-sweep resilience", () => {
  it("keeps FTS workspace sizing bounded and proportional to input bytes", () => {
    expect(ftsWorkspaceBytes(0)).toBe(32 * 1024);
    expect(ftsWorkspaceBytes(30)).toBeLessThan(64 * 1024);
    expect(FTS_WORKSPACE_BYTES).toBeLessThanOrEqual(1024 * 1024);
    expect(ftsWorkspaceBytes(16384)).toBe(FTS_WORKSPACE_BYTES);
    expect(ftsWorkspaceBytes(1_000_000)).toBe(FTS_WORKSPACE_BYTES);
  });

  it("runs 30 concurrent live queries (26 SQL + 4 FTS) under 128 MiB cap with zero errors on init and writes", async () => {
    const active = await setup(128 << 20);
    const { client, h } = active;
    const handles: Array<ReturnType<typeof client.subscribeLive>> = [];
    const errors: string[] = [];
    const deliveries: number[] = [];
    const latestRows: Array<ReadonlyArray<readonly unknown[]> | null> = [];
    try {
      await client.query("CREATE TABLE t_a (id INTEGER PRIMARY KEY, name TEXT, score INTEGER)");
      await client.query("CREATE TABLE t_b (id INTEGER PRIMARY KEY, title TEXT, body TEXT)");
      await client.query("CREATE TABLE t_c (id INTEGER PRIMARY KEY, tag TEXT, val INTEGER)");
      for (let i = 0; i < 20; i++) {
        await client.query(
          `INSERT INTO t_a VALUES (${String(i)}, 'item ${String(i)} alpha', ${String(i * 10)})`,
        );
        await client.query(
          `INSERT INTO t_b VALUES (${String(i)}, 'doc ${String(i)} quick brown fox', 'body text ${String(i)} hello world')`,
        );
        await client.query(
          `INSERT INTO t_c VALUES (${String(i)}, 'tag_${String(i)}', ${String(i)})`,
        );
      }
      for (let i = 0; i < 26; i++) {
        const tbl = i % 3 === 0 ? "t_a" : i % 3 === 1 ? "t_b" : "t_c";
        const idx = i;
        deliveries.push(0);
        latestRows.push(null);
        handles.push(
          client.subscribeLive(`SELECT * FROM ${tbl} ORDER BY id LIMIT 10`, [], {
            onResult(result) {
              deliveries[idx] = (deliveries[idx] ?? 0) + 1;
              latestRows[idx] = result.rows();
            },
            onError(error) {
              errors.push(`sql#${String(idx)}: ${error.message}`);
            },
          }),
        );
      }
      for (let i = 0; i < 4; i++) {
        const idx = 26 + i;
        deliveries.push(0);
        latestRows.push(null);
        const term = i % 2 === 0 ? "quick" : "hello";
        handles.push(
          client.subscribeLive(
            `SELECT id, BM25(title, body) AGAINST '${term}' AS r FROM t_b WHERE MATCH(title, body) AGAINST '${term}' ORDER BY r DESC, id LIMIT 10`,
            [],
            {
              onResult(result) {
                deliveries[idx] = (deliveries[idx] ?? 0) + 1;
                latestRows[idx] = result.rows();
              },
              onError(error) {
                errors.push(`fts#${String(idx)}: ${error.message}`);
              },
            },
          ),
        );
      }
      await until(() => {
        const stats = active.engine.live?.stats;
        return (
          stats?.subscriptions === 30 &&
          stats.dirty === 0 &&
          stats.running === 0 &&
          stats.waiting === 0 &&
          deliveries.every((count) => count >= 1)
        );
      });
      expect(errors).toEqual([]);
      expect(h.governor.peakBytes).toBeLessThan(110 << 20);

      // Write to t_b so both SQL and FTS subscriptions re-sweep under concurrent load.
      await client.query("INSERT INTO t_b VALUES (99, 'quick fresh document', 'hello fresh body')");
      await publicationTurn();
      await until(() => {
        const runtime = active.engine.live;
        return (
          runtime !== undefined &&
          runtime.seenLsn === runtime.feed.probe() &&
          runtime.stats.dirty === 0 &&
          runtime.stats.running === 0 &&
          runtime.stats.waiting === 0
        );
      });
      expect(errors).toEqual([]);
      for (let i = 26; i < 30; i++) {
        expect(deliveries[i]).toBeGreaterThanOrEqual(2);
        expect(latestRows[i]?.length).toBe(10);
      }
    } finally {
      for (const handle of handles) handle.close();
      await active.close();
    }
    expect(h.governor.usedBytes).toBe(0);
  }, 60_000);

  it("delivers zero spurious notifications on unrelated tables across 50 concurrent writes even with 1ms poll", async () => {
    const active = await setup(128 << 20);
    const { client, h, engine } = active;
    // Construct a dedicated LiveRuntime with aggressive 1ms polling to expose any ChangeFeed race.
    const runtime = new LiveRuntime(engine, h.governor, h.path.changes, { pollIntervalMs: 1 });
    const handles: Array<ReturnType<LiveRuntime["subscribe"]>> = [];
    const counts = { a: 0, b: 0, c: 0 };
    const errors: string[] = [];
    try {
      await client.query("CREATE TABLE t_a (id INTEGER PRIMARY KEY, v INTEGER)");
      await client.query("CREATE TABLE t_b (id INTEGER PRIMARY KEY, v INTEGER)");
      await client.query("CREATE TABLE t_c (id INTEGER PRIMARY KEY, v INTEGER)");
      await client.query("INSERT INTO t_a VALUES (0, 0)");
      await client.query("INSERT INTO t_b VALUES (0, 10)");
      await client.query("INSERT INTO t_c VALUES (0, 20)");

      const subscribe = (sql: string, key: keyof typeof counts) => {
        const hdl = runtime.subscribe(
          sql,
          [],
          (delivery) => {
            counts[key]++;
            hdl.ack(delivery.version, true);
          },
          (err, version) => {
            errors.push(`${key}: ${err.message}`);
            hdl.ack(version, true);
          },
          () => undefined,
        );
        handles.push(hdl);
      };
      subscribe("SELECT * FROM t_a ORDER BY id", "a");
      subscribe("SELECT * FROM t_b ORDER BY id", "b");
      subscribe("SELECT * FROM t_c ORDER BY id", "c");

      await until(
        () =>
          runtime.seenLsn === runtime.feed.probe() &&
          runtime.stats.dirty === 0 &&
          runtime.stats.running === 0 &&
          runtime.stats.waiting === 0 &&
          counts.a >= 1 &&
          counts.b >= 1 &&
          counts.c >= 1,
      );
      const beforeB = counts.b;
      const beforeC = counts.c;

      await Promise.all(
        Array.from({ length: 50 }, (_, k) =>
          client.query(`INSERT INTO t_a VALUES (${String(k + 1)}, ${String(k * 2)})`),
        ),
      );
      await publicationTurn();
      await until(
        () =>
          runtime.seenLsn === runtime.feed.probe() &&
          runtime.stats.dirty === 0 &&
          runtime.stats.running === 0 &&
          runtime.stats.waiting === 0,
      );
      // Let several 1ms poll ticks pass to confirm no late spurious invalidation.
      await new Promise((resolve) => setTimeout(resolve, 20));
      expect(errors).toEqual([]);
      expect(counts.a).toBeGreaterThan(1);
      expect(counts.b).toBe(beforeB);
      expect(counts.c).toBe(beforeC);
    } finally {
      for (const hdl of handles) hdl.close();
      await runtime.close();
      await active.close();
    }
    expect(h.governor.usedBytes).toBe(0);
  }, 60_000);

  it("reports ChangeFeed.hasPendingDispatch accurately and still recovers unnotified probe gaps", async () => {
    let used = 0;
    const budget = {
      allocate(bytes: number) {
        used += bytes;
        return true;
      },
      free(bytes: number) {
        used -= bytes;
      },
    };
    const feed = ChangeFeed.create(budget, 0);
    const seen: number[] = [];
    const stop = feed.observe((event) => {
      seen.push(event.lsn);
    });
    try {
      expect(feed.hasPendingDispatch()).toBe(false);
      // Install without notify(): poll must be allowed to recover this gap immediately.
      feed.install("owner-1", 1);
      expect(feed.probe()).toBe(1);
      expect(feed.hasPendingDispatch()).toBe(false);

      // Install + notify(): dispatch is queued so poll defers global invalidation.
      feed.install("owner-2", 2);
      feed.notify();
      expect(feed.hasPendingDispatch()).toBe(true);
      await publicationTurn();
      expect(feed.hasPendingDispatch()).toBe(false);
      expect(seen).toEqual([2]);
    } finally {
      stop();
      feed.close();
    }
    expect(used).toBe(0);
  });

  it("preserves deduplication after governor cache eviction and caches plans across data-only commits", async () => {
    let registeredCache: EvictableCache | undefined;
    let planCalls = 0;
    const active = await setup(64 << 20, (engine, governor) => {
      const register = governor.registerCache.bind(governor);
      const spy = vi.spyOn(governor, "registerCache").mockImplementationOnce((options) => {
        registeredCache = options;
        return register(options);
      });
      void engine.live;
      spy.mockRestore();

      const open = engine.openSession.bind(engine);
      engine.openSession = (...args) => {
        const session = open(...args);
        if (args[0] === "live") {
          const plan = session.plan.bind(session);
          session.plan = (sql) => {
            planCalls++;
            return plan(sql);
          };
        }
        return session;
      };
    });
    const { client, engine, h } = active;
    const runtime = engine.live;
    if (!runtime) throw new Error("Missing live runtime");
    let deliveries = 0;
    let lastVersion = 0;
    let handle: ReturnType<LiveRuntime["subscribe"]> | undefined;
    try {
      await client.query("CREATE TABLE items (id INTEGER PRIMARY KEY, v INTEGER)");
      await client.query("INSERT INTO items VALUES (1, 10)");
      handle = runtime.subscribe(
        "SELECT id, v FROM items WHERE v < 100 ORDER BY id",
        [],
        (delivery) => {
          deliveries++;
          lastVersion = delivery.version;
          handle?.ack(delivery.version, true);
        },
        (error) => {
          throw new Error(error.message);
        },
        () => undefined,
      );
      await until(
        () =>
          deliveries === 1 &&
          runtime.stats.dirty === 0 &&
          runtime.stats.running === 0 &&
          runtime.stats.waiting === 0,
      );
      const plansAfterInit = planCalls;
      expect(plansAfterInit).toBe(1);

      // Force governor eviction of the retained result baseline.
      expect(registeredCache).toBeDefined();
      const evicted = registeredCache?.evict(Number.MAX_SAFE_INTEGER) ?? 0;
      expect(evicted).toBeGreaterThan(0);

      // Write a row that does NOT change the query output (v = 200 filtered out).
      await client.query("INSERT INTO items VALUES (2, 200)");
      await publicationTurn();
      await until(
        () =>
          runtime.seenLsn === runtime.feed.probe() &&
          runtime.stats.dirty === 0 &&
          runtime.stats.running === 0 &&
          runtime.stats.waiting === 0,
      );
      // Fingerprint dedup suppressed the spurious notification, and plan was reused without replanning.
      expect(deliveries).toBe(1);
      expect(planCalls).toBe(plansAfterInit);

      // Write a row that DOES change the query output -> must deliver immediately.
      await client.query("INSERT INTO items VALUES (3, 50)");
      await publicationTurn();
      await until(
        () =>
          runtime.seenLsn === runtime.feed.probe() &&
          runtime.stats.dirty === 0 &&
          runtime.stats.running === 0 &&
          runtime.stats.waiting === 0,
      );
      expect(deliveries).toBe(2);
      expect(lastVersion).toBeGreaterThan(1);
      // Still reused cached plan because catalogVersion did not change.
      expect(planCalls).toBe(plansAfterInit);

      // DDL changes catalogVersion -> must replan cleanly.
      await client.query("ALTER TABLE items ADD COLUMN extra INTEGER DEFAULT 0");
      await publicationTurn();
      await until(
        () =>
          runtime.seenLsn === runtime.feed.probe() &&
          runtime.stats.dirty === 0 &&
          runtime.stats.running === 0 &&
          runtime.stats.waiting === 0,
      );
      expect(planCalls).toBeGreaterThan(plansAfterInit);
    } finally {
      handle?.close();
      await active.close();
    }
    expect(h.governor.usedBytes).toBe(0);
  }, 60_000);
});
