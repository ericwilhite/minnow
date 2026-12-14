/**
 * Regression suite for FTS workspace sizing, ChangeFeed poll-vs-dispatch isolation,
 * eviction-resilient live deduplication, plan caching, and headroom-aware sweep concurrency.
 */
import { describe, expect, it, vi } from "vitest";
import { LiveRuntime } from "../live/runtime.js";
import { ChangeFeed } from "../access/changes.js";
import type { EvictableCache } from "../memory/governor.js";
import { Governor } from "../memory/governor.js";
import { FTS_WORKSPACE_BYTES, ftsWorkspaceBytes } from "../exec/fts-value.js";
import { tokenize } from "../full-text.js";
import { createLowerer } from "../lower/create.js";
import { chunkReads } from "../exec/scan.js";
import { composeEngine } from "../owner/compose.js";
import { ProtocolClient } from "../owner/client.js";
import { OwnerServer } from "../owner/server.js";
import { MemorySpillService } from "../spill/memory-spill.js";
import { Harness } from "../write/test-support.js";
import { setup, until, publicationTurn } from "./live-runtime.test-support.js";

describe("FTS workspace sizing and live-sweep resilience", () => {
  it("keeps FTS workspace sizing bounded and proportional to input bytes while covering worst-case Unicode NFKC", () => {
    expect(ftsWorkspaceBytes(0)).toBe(32 * 1024);
    expect(ftsWorkspaceBytes(30)).toBeLessThan(64 * 1024);
    // Worst-case U+FDFA expands 18x in UTF-16 (36 B/char) across NFKC + lowercase + regex match.
    const worstCaseNfkcBytes = "\uFDFA".repeat(16384).normalize("NFKC").length * 2;
    expect(worstCaseNfkcBytes).toBe(589_824);
    expect(FTS_WORKSPACE_BYTES).toBeGreaterThan(worstCaseNfkcBytes * 3);
    expect(FTS_WORKSPACE_BYTES).toBeLessThanOrEqual(3 << 20);
    expect(ftsWorkspaceBytes(16384)).toBe(FTS_WORKSPACE_BYTES);
    expect(ftsWorkspaceBytes(1_000_000)).toBe(FTS_WORKSPACE_BYTES);
  });

  it("covers worst-case CJK compatibility expansion (U+3316) for both UTF-8 columns and UTF-16 query params across lengths", async () => {
    const encoder = new TextEncoder();
    for (const count of [1, 10, 100, 682, 1000, 4096, 16384]) {
      for (const ch of ["\u3316", "\uFDFA"]) {
        const text = ch.repeat(count);
        const nfkcBytes = text.normalize("NFKC").length * 2;
        const tokens = tokenize(text);
        const required = text.length * 2 + nfkcBytes * 3 + tokens.length * 128;
        // Must cover BOTH UTF-16 query parameter length and UTF-8 column byte length.
        expect(ftsWorkspaceBytes(text.length)).toBeGreaterThan(required);
        expect(ftsWorkspaceBytes(encoder.encode(text).length)).toBeGreaterThan(required);
      }
    }
    const active = await setup(64 << 20);
    const { client, h } = active;
    try {
      await client.query("CREATE TABLE cjk_docs (id INTEGER PRIMARY KEY, body TEXT)");
      const doc = "\u3316".repeat(682);
      await client.query("INSERT INTO cjk_docs VALUES ($1, $2)", [1, doc]);
      const result = await client.query("SELECT id FROM cjk_docs WHERE MATCH(body) AGAINST $1", [
        "\u3316".repeat(5),
      ]);
      expect(result.rows().length).toBe(1);
      await expect(
        client.query("SELECT id FROM cjk_docs WHERE MATCH(body) AGAINST $1", [
          "\u3316".repeat(682),
        ]),
      ).rejects.toThrow("Full-text queries support at most 32 terms");
    } finally {
      await active.close();
    }
    expect(h.governor.usedBytes).toBe(0);
  }, 60_000);

  it("executes FTS over worst-case NFKC expansion (16384 x U+FDFA) without memory leak", async () => {
    const active = await setup(64 << 20);
    const { client, h } = active;
    try {
      await client.query("CREATE TABLE nfkc_docs (id INTEGER PRIMARY KEY, body TEXT)");
      const worst = "\uFDFA".repeat(16384);
      await client.query("INSERT INTO nfkc_docs VALUES ($1, $2)", [1, worst]);
      const result = await client.query(
        "SELECT id, BM25(body) AGAINST 'صلى' AS r FROM nfkc_docs WHERE MATCH(body) AGAINST 'صلى'",
      );
      expect(result.rows().length).toBe(1);
    } finally {
      await active.close();
    }
    expect(h.governor.usedBytes).toBe(0);
  }, 60_000);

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

  it("preserves deduplication after governor cache eviction without aliases on NaN", async () => {
    let registeredCache: EvictableCache | undefined;
    const active = await setup(64 << 20, (engine, governor) => {
      const register = governor.registerCache.bind(governor);
      const spy = vi.spyOn(governor, "registerCache").mockImplementationOnce((options) => {
        registeredCache = options;
        return register(options);
      });
      void engine.live;
      spy.mockRestore();
    });
    const { client, engine, h } = active;
    const runtime = engine.live;
    if (!runtime) throw new Error("Missing live runtime");
    let deliveries = 0;
    let lastVersion = 0;
    let handle: ReturnType<LiveRuntime["subscribe"]> | undefined;
    let nanDeliveries = 0;
    let nanHandle: ReturnType<LiveRuntime["subscribe"]> | undefined;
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
      // Fingerprint dedup suppressed the spurious notification even with retained baseline evicted.
      expect(deliveries).toBe(1);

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

      // NaN must not alias with finite float 1.060738863e-314 after baseline eviction.
      await client.query("CREATE TABLE floats (id INTEGER PRIMARY KEY, x DOUBLE PRECISION)");
      await client.query("INSERT INTO floats VALUES (1, $1)", [Number.NaN]);
      nanHandle = runtime.subscribe(
        "SELECT x FROM floats WHERE id = 1",
        [],
        (delivery) => {
          nanDeliveries++;
          nanHandle?.ack(delivery.version, true);
        },
        (error) => {
          throw new Error(error.message);
        },
        () => undefined,
      );
      await until(
        () =>
          nanDeliveries === 1 &&
          runtime.stats.dirty === 0 &&
          runtime.stats.running === 0 &&
          runtime.stats.waiting === 0,
      );
      registeredCache?.evict(Number.MAX_SAFE_INTEGER);
      await client.query("UPDATE floats SET x = $1 WHERE id = 1", [1.060738863e-314]);
      await publicationTurn();
      await until(
        () =>
          runtime.seenLsn === runtime.feed.probe() &&
          runtime.stats.dirty === 0 &&
          runtime.stats.running === 0 &&
          runtime.stats.waiting === 0,
      );
      expect(nanDeliveries).toBe(2);
    } finally {
      handle?.close();
      nanHandle?.close();
      await active.close();
    }
    expect(h.governor.usedBytes).toBe(0);
  }, 60_000);

  it("honors planCacheBytes: 0 without retaining unbudgeted plans on live entries", async () => {
    const h = new Harness("strict", "memory");
    Object.defineProperty(h, "governor", { value: new Governor(64 << 20) });
    await h.open();
    let registeredCache: EvictableCache | undefined;
    const register = h.governor.registerCache.bind(h.governor);
    const engine = composeEngine({
      planner: createLowerer(),
      writePath: h.path,
      governor: h.governor,
      spill: new MemorySpillService(),
      reads: chunkReads,
      planCacheBytes: 0,
    });
    const spy = vi.spyOn(h.governor, "registerCache").mockImplementationOnce((options) => {
      registeredCache = options;
      return register(options);
    });
    const runtime = engine.live;
    spy.mockRestore();
    if (!runtime) throw new Error("Missing live runtime");

    let planCalls = 0;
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

    const server = new OwnerServer(engine, { ownerId: "live-nocache", epoch: 1, build: "test" });
    const client = new ProtocolClient();
    const { port1, port2 } = new MessageChannel();
    server.accept(port1);
    await client.connect(port2);

    let handle: ReturnType<LiveRuntime["subscribe"]> | undefined;
    let deliveries = 0;
    try {
      await client.query("CREATE TABLE wide (id INTEGER PRIMARY KEY, v INTEGER)");
      await client.query("INSERT INTO wide VALUES (1, 10)");
      // Warm table page cache before measuring retained live subscription bytes.
      await client.query("SELECT * FROM wide");
      const beforeSubBytes = h.governor.usedBytes;
      const exprs = Array.from({ length: 100 }, (_, i) => `v + ${String(i)} AS c${String(i)}`).join(
        ", ",
      );
      handle = runtime.subscribe(
        `SELECT id, ${exprs} FROM wide ORDER BY id`,
        [],
        (delivery) => {
          deliveries++;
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
      expect(planCalls).toBe(1);

      // Evict retained baseline frames; Entry must not hold an unbudgeted strong plan reference.
      registeredCache?.evict(Number.MAX_SAFE_INTEGER);
      const retainedDelta = h.governor.usedBytes - beforeSubBytes;
      // With planCacheBytes: 0 and baseline evicted, only tiny subscription/catalog metadata remains.
      expect(retainedDelta).toBeLessThan(16 * 1024);

      // Subsequent write must go through session.plan (respecting planCacheBytes: 0 & stats drift).
      await client.query("INSERT INTO wide VALUES (2, 20)");
      await publicationTurn();
      await until(
        () =>
          runtime.seenLsn === runtime.feed.probe() &&
          runtime.stats.dirty === 0 &&
          runtime.stats.running === 0 &&
          runtime.stats.waiting === 0,
      );
      expect(deliveries).toBe(2);
      expect(planCalls).toBeGreaterThanOrEqual(2);
    } finally {
      handle?.close();
      client.close();
      const stop = server.quiesce("closing");
      await stop.drained;
      stop.finish();
      port1.close();
      port2.close();
      await engine.close();
      await h.close();
    }
    expect(h.governor.usedBytes).toBe(0);
  }, 60_000);

  it("does not deadlock a sweep when a waiting subscription closes right at wakeup handoff", async () => {
    const active = await setup(64 << 20);
    const { client, engine, h } = active;
    const runtime = engine.live;
    if (!runtime) throw new Error("Missing live runtime");

    let handle1: ReturnType<LiveRuntime["subscribe"]> | undefined;
    let handle2: ReturnType<LiveRuntime["subscribe"]> | undefined;
    let handle3: ReturnType<LiveRuntime["subscribe"]> | undefined;
    let pressure: Awaited<ReturnType<typeof h.governor.admit>> | undefined;
    const delivered = { s1: 0, s2: 0, s3: 0 };
    const errors: string[] = [];
    let closedSub2AtHandoff = false;

    try {
      await client.query("CREATE TABLE gate_t (id INTEGER PRIMARY KEY, v INTEGER)");
      await client.query("INSERT INTO gate_t VALUES (1, 10)");

      // Occupy 48 MiB of the 64 MiB cap so remaining headroom (~9.6 MiB) is below the 30%
      // headroom floor (~17.3 MiB), forcing only 1 active worker while subs 2 & 3 queue in waiters.
      pressure = await h.governor.admit({
        label: "test-pressure",
        minimumBytes: 48 << 20,
        spillable: false,
      });

      // Hook worker 1's session.close() (invoked synchronously right before gate.release(token)
      // in #execute's finally block) to queue a microtask that closes handle2 AFTER wakeWaiters()
      // pops handle2 from waiters and BEFORE handle2's awaited acquire() continuation runs.
      const open = engine.openSession.bind(engine);
      let closeCount = 0;
      engine.openSession = (...args) => {
        const session = open(...args);
        if (args[0] === "live") {
          const origClose = session.close.bind(session);
          session.close = () => {
            const myIndex = ++closeCount;
            if (myIndex === 1 && !closedSub2AtHandoff) {
              closedSub2AtHandoff = true;
              queueMicrotask(() => {
                handle2?.close();
              });
            }
            origClose();
          };
        }
        return session;
      };

      const sub = (sql: string, key: keyof typeof delivered) =>
        runtime.subscribe(
          sql,
          [],
          (delivery) => {
            delivered[key]++;
            const hdl = key === "s1" ? handle1 : key === "s2" ? handle2 : handle3;
            hdl?.ack(delivery.version, true);
          },
          (error, version) => {
            errors.push(`${key}: ${error.message}`);
            const hdl = key === "s1" ? handle1 : key === "s2" ? handle2 : handle3;
            hdl?.ack(version, true);
          },
          () => undefined,
        );

      handle1 = sub("SELECT id, v FROM gate_t WHERE id = 1", "s1");
      handle2 = sub("SELECT id, v + 1 AS v FROM gate_t WHERE id = 1", "s2");
      handle3 = sub("SELECT id, v + 2 AS v FROM gate_t WHERE id = 1", "s3");

      // Sweep must complete cleanly without deadlocking on sub 3!
      await until(
        () =>
          delivered.s1 === 1 &&
          delivered.s3 === 1 &&
          runtime.stats.dirty === 0 &&
          runtime.stats.running === 0 &&
          runtime.stats.waiting === 0,
      );
      expect(closedSub2AtHandoff).toBe(true);
      expect(errors).toEqual([]);
      expect(delivered.s1).toBe(1);
      expect(delivered.s2).toBe(0);
      expect(delivered.s3).toBe(1);
    } finally {
      handle1?.close();
      handle2?.close();
      handle3?.close();
      pressure?.close();
      await active.close();
    }
    expect(h.governor.usedBytes).toBe(0);
  }, 30_000);
});
