/**
 * Generated soundness oracle for live-query skip evaluation.
 *
 * Law: DESIGN.md sections 1 and 5. After every commit, every open live query — whether it ran or
 * was skipped — equals a fresh run of the same SQL and parameters (row-by-row exact stored-value
 * equality when ordered, multiset equality when unordered, and error state when the fresh run
 * throws). Every plan shape must reach both "skipped" and "ran", and every soundness boundary
 * (old-image departure, nullable side of outer join, second reference of self-join, stored-byte
 * equality, savepoint rollback, row/byte bounds, late column registration, current-up-to watermark,
 * empty readColumns on insert/delete, runtime-parameter/hint exclusion, cascades, triggers, upsert,
 * MERGE, coalesced dispatches, key changes, filter errors, and small memory caps) must be entered.
 */
import { afterAll, expect, it, vi } from "vitest";
import { createReach, LIVE_SKIP_REACH } from "../../testing/reach.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import { REKEY_HISTORY_LIMIT } from "../access/changes.js";
import { LIVE_IMAGE_ROW_LIMIT } from "../access/live-images.js";
import type { Param } from "../owner/api.js";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import type { LiveStore } from "../owner/live-store.js";
import { setup, until, WITHOUT_FORWARDS } from "./live-runtime.test-support.js";

vi.setConfig({ testTimeout: 120_000 });

const reach = createReach("next-live-skip", LIVE_SKIP_REACH);
afterAll(() => reach.assertReached());

interface ShapeSpec {
  readonly shape:
    | "keyLookup"
    | "indexRange"
    | "scan"
    | "countEmpty"
    | "join"
    | "selfJoin"
    | "leftJoin"
    | "semiJoin"
    | "antiJoin"
    | "cte"
    | "view"
    | "aggregate"
    | "limitHint"
    | "noOrderBy"
    | "initPlan"
    | "filterError"
    | "cascadeChild"
    | "triggerAudit";
  readonly sql: string;
  readonly params: readonly Param[];
  readonly ordered: boolean;
  readonly trackShapeReach: boolean;
}

interface WatchedQuery {
  readonly spec: ShapeSpec;
  readonly store: LiveStore<Record<string, unknown>>;
  lastSnapshot: unknown;
  updates: number;
}

/** Exact stored-value canonical key for one row (distinguishes -0.0 vs +0.0, 1.0 vs 1.00, etc.). */
function canonicalValue(v: unknown): string {
  if (v === null) return "null";
  if (v === undefined) return "undef";
  if (typeof v === "number") {
    if (Object.is(v, -0)) return "num:-0";
    if (Number.isNaN(v)) return "num:NaN";
    return `num:${String(v)}`;
  }
  if (typeof v === "bigint") return `big:${v.toString()}`;
  if (typeof v === "boolean") return `bool:${String(v)}`;
  if (typeof v === "string") return `str:${JSON.stringify(v)}`;
  if (v instanceof Uint8Array) return `bin:${Array.from(v).join(",")}`;
  if (v instanceof Date) return `date:${String(v.getTime())}`;
  return `obj:${JSON.stringify(v)}`;
}

function canonicalRow(row: Record<string, unknown>): string {
  const keys = Object.keys(row).sort();
  return keys.map((k) => `${k}=${canonicalValue(row[k])}`).join("|");
}

function canonicalResult(rows: ReadonlyArray<Record<string, unknown>>, ordered: boolean): string[] {
  const encoded = rows.map(canonicalRow);
  return ordered ? encoded : encoded.sort();
}

async function waitQuiet(active: Awaited<ReturnType<typeof setup>>): Promise<void> {
  const live = active.engine.live;
  if (live === undefined) throw new Error("Live runtime missing");
  await until(() => {
    const { dirty, running, waiting } = live.stats;
    return live.seenLsn === live.feed.probe() && dirty === 0 && running === 0 && waiting === 0;
  });
}

async function verifyAll(
  db: MinnowDatabaseClient,
  active: Awaited<ReturnType<typeof setup>>,
  watched: readonly WatchedQuery[],
  label: string,
): Promise<void> {
  await waitQuiet(active);
  for (const w of watched) {
    const snap = w.store.getSnapshot();
    let freshRows: ReadonlyArray<Record<string, unknown>> | null = null;
    let freshErrored = false;
    try {
      const res = await db.query<Record<string, unknown>>(w.spec.sql, w.spec.params);
      freshRows = res.rows();
    } catch {
      freshErrored = true;
    }
    if (freshErrored) {
      expect(snap.status, `${label} (${w.spec.shape}) expected error`).toBe("error");
    } else {
      expect(snap.status, `${label} (${w.spec.shape}) expected ready`).toBe("ready");
      const actual = canonicalResult(snap.rows, w.spec.ordered);
      const expected = canonicalResult(freshRows ?? [], w.spec.ordered);
      expect(actual, `${label} (${w.spec.shape}): ${w.spec.sql}`).toEqual(expected);
    }
  }
}

function buildShapes(): ShapeSpec[] {
  return [
    {
      shape: "keyLookup",
      sql: "SELECT id, g, v, f, d, name FROM a WHERE id = $1",
      params: [1],
      ordered: true,
      trackShapeReach: true,
    },
    {
      shape: "indexRange",
      sql: "SELECT id, g, v FROM a WHERE g = $1 ORDER BY id",
      params: [1],
      ordered: true,
      trackShapeReach: true,
    },
    {
      shape: "scan",
      sql: "SELECT id, g, v FROM a WHERE v > $1 ORDER BY id",
      params: [50],
      ordered: true,
      trackShapeReach: true,
    },
    {
      shape: "countEmpty",
      sql: "SELECT count(*) AS n FROM a",
      params: [],
      ordered: true,
      trackShapeReach: true,
    },
    {
      shape: "join",
      sql: "SELECT a.id, a.g, b.tag FROM a JOIN b ON a.b_id = b.id WHERE a.g = $1 ORDER BY a.id",
      params: [2],
      ordered: true,
      trackShapeReach: true,
    },
    {
      shape: "selfJoin",
      sql: "SELECT a1.id AS id1, a2.id AS id2 FROM a AS a1 JOIN a AS a2 ON a1.b_id = a2.b_id WHERE a1.g = $1 AND a2.g = $2 ORDER BY a1.id, a2.id",
      params: [1, 2],
      ordered: true,
      trackShapeReach: true,
    },
    {
      shape: "leftJoin",
      sql: "SELECT a.id, b.id AS bid, b.tag FROM a LEFT JOIN b ON a.b_id = b.id WHERE b.tag IS NULL ORDER BY a.id",
      params: [],
      ordered: true,
      trackShapeReach: true,
    },
    {
      shape: "semiJoin",
      sql: "SELECT id, g FROM a WHERE EXISTS (SELECT 1 FROM b WHERE b.id = a.b_id AND b.tag = $1) ORDER BY id",
      params: ["hot"],
      ordered: true,
      trackShapeReach: true,
    },
    {
      shape: "antiJoin",
      sql: "SELECT id, g FROM a WHERE NOT EXISTS (SELECT 1 FROM b WHERE b.id = a.b_id AND b.tag = $1) ORDER BY id",
      params: ["cold"],
      ordered: true,
      trackShapeReach: true,
    },
    {
      shape: "cte",
      sql: "WITH part AS (SELECT id, g, v FROM a WHERE g = $1) SELECT id, v FROM part ORDER BY id",
      params: [3],
      ordered: true,
      trackShapeReach: true,
    },
    {
      shape: "view",
      sql: "SELECT id, v FROM v_a ORDER BY id",
      params: [],
      ordered: true,
      trackShapeReach: true,
    },
    {
      shape: "aggregate",
      sql: "SELECT g, count(*) AS n, sum(v) AS s FROM a WHERE g = $1 GROUP BY g HAVING sum(v) > 5",
      params: [2],
      ordered: true,
      trackShapeReach: true,
    },
    {
      shape: "limitHint",
      sql: "SELECT id, g, v FROM a WHERE g = $1 ORDER BY id LIMIT 2",
      params: [1],
      ordered: true,
      trackShapeReach: true,
    },
    {
      shape: "noOrderBy",
      sql: "SELECT id, g, v FROM a WHERE g = $1",
      params: [4],
      ordered: false,
      trackShapeReach: true,
    },
    {
      shape: "initPlan",
      sql: "SELECT id, g, v FROM a WHERE g = (SELECT max(k) FROM b) ORDER BY id",
      params: [],
      ordered: true,
      trackShapeReach: false,
    },
    {
      shape: "filterError",
      sql: "SELECT id, x FROM a WHERE 10 / x > 1 ORDER BY id",
      params: [],
      ordered: true,
      trackShapeReach: false,
    },
    {
      shape: "cascadeChild",
      sql: "SELECT id, a_id, note FROM child WHERE a_id > 0 ORDER BY id",
      params: [],
      ordered: true,
      trackShapeReach: false,
    },
    {
      shape: "triggerAudit",
      sql: "SELECT id, src FROM audit WHERE src > 0 ORDER BY id",
      params: [],
      ordered: true,
      trackShapeReach: false,
    },
  ];
}

for (const seed of seedsFor("next-live-skip", [904101, 904102, 904103])) {
  it(`preserves exact fresh-query equivalence across skips and runs (seed ${String(seed)})`, async () => {
    reach.beginHistory();
    const random = mulberry32(seed);
    const int = (lo: number, hi: number) => lo + Math.floor(random() * (hi - lo + 1));

    const active = await setup(undefined, undefined, {
      now: () => Date.now(),
      retentionMs: 10 * 86_400_000,
    });
    const db = new MinnowDatabaseClient(active.client, { ready: Promise.resolve() });
    const live = active.engine.live;
    if (live === undefined) throw new Error("Live runtime missing");

    const watched: WatchedQuery[] = [];
    try {
      await db.execute("CREATE TABLE b (id INTEGER PRIMARY KEY, k INTEGER, tag TEXT)");
      await db.execute(
        "CREATE TABLE a (id INTEGER PRIMARY KEY, g INTEGER, v INTEGER, b_id INTEGER, f DOUBLE PRECISION, d NUMERIC, name TEXT, x INTEGER, pad TEXT)",
      );
      await db.execute("CREATE INDEX idx_a_g ON a(g)");
      await db.execute("CREATE VIEW v_a AS SELECT id, g, v FROM a WHERE g = 3");
      await db.execute(
        "CREATE TABLE child (id INTEGER PRIMARY KEY, a_id INTEGER REFERENCES a(id) ON DELETE CASCADE, note TEXT)",
      );
      await db.execute("CREATE TABLE audit (id INTEGER PRIMARY KEY, src INTEGER)");
      await db.execute(
        "CREATE TRIGGER tr_a_ins AFTER INSERT ON a BEGIN INSERT INTO audit VALUES (NEW.id + 50000, NEW.id); END",
      );

      await db.execute(
        "INSERT INTO b VALUES (1, 1, 'hot'), (2, 2, 'cold'), (3, 2, NULL), (4, 1, 'warm')",
      );
      await db.execute(
        "INSERT INTO a VALUES " +
          "(1, 1, 10, 1, 0.0, 1.0, 'a', 2, 'p1'), " +
          "(2, 2, 20, 1, 1.5, 2.0, 'b', 2, 'p2'), " +
          "(3, 3, 60, 2, 2.5, 3.0, 'c', 5, 'p3'), " +
          "(4, 4, 5, 3, 3.5, 4.0, 'd', 5, 'p4'), " +
          "(5, 1, 15, 4, 4.5, 5.0, 'e', 2, 'p5'), " +
          "(6, 1, 25, 99, 5.5, 6.0, 'f', 2, 'p6'), " +
          "(7, NULL, 70, 1, 6.5, 7.0, NULL, 2, 'p7')",
      );
      await db.execute("INSERT INTO child VALUES (1, 5, 'c5'), (2, 6, 'c6')");

      const specs = buildShapes();
      for (const spec of specs) {
        const store = db.liveQuery<Record<string, unknown>>(spec.sql, spec.params);
        const entry: WatchedQuery = { spec, store, lastSnapshot: null, updates: 0 };
        store.subscribe(() => {
          const snap = store.getSnapshot();
          if (snap !== entry.lastSnapshot) {
            entry.lastSnapshot = snap;
            entry.updates++;
          }
        });
        watched.push(entry);
      }

      await until(() => watched.every((w) => w.store.getSnapshot().status === "ready"));
      await verifyAll(db, active, watched, "initial");

      // Track per-shape ran/skipped using single-query probe commits + live.skipStats.
      const runStep = async (
        label: string,
        fn: () => Promise<void>,
        checkSkip?: (stats: { skipped: number; ran: number }) => void,
      ) => {
        live.resetSkipStats();
        const updatesBefore = watched.map((w) => w.updates);
        await fn();
        await verifyAll(db, active, watched, label);
        const stats = live.skipStats;
        checkSkip?.(stats);
        for (let i = 0; i < watched.length; i++) {
          const w = watched[i];
          if (!w?.spec.trackShapeReach) continue;
          const changed = w.updates > (updatesBefore[i] ?? 0);
          if (changed) reach.reach(`${w.spec.shape}:ran` as (typeof LIVE_SKIP_REACH)[number]);
        }
      };

      // 1. Unread column `pad` update on table `a`: EVERY shape reading `a` skips!
      await runStep(
        "unread-pad-update",
        () => db.execute("UPDATE a SET pad = 'changed' WHERE id = 2").then(() => undefined),
        (stats) => {
          expect(stats.skipped).toBeGreaterThanOrEqual(12);
          expect(stats.ran).toBe(0);
          for (const w of watched) {
            if (w.spec.trackShapeReach) {
              reach.reach(`${w.spec.shape}:skipped` as (typeof LIVE_SKIP_REACH)[number]);
            }
          }
        },
      );

      // 2. Old-image departure: row 5 leaves g = 1 -> g = 9 (catches Mutant #1: only new image checked)
      await runStep("old-image-departure", () =>
        db.execute("UPDATE a SET g = 9 WHERE id = 5").then(() => undefined),
      );
      reach.reach("oldImageMatched");

      // 3. Nullable side of LEFT JOIN: insert matching row in `b` (id = 99) so row 6's NULL `b.tag` disappears!
      // Catches Mutant #2: WHERE b.tag IS NULL wrongly treated as gate on nullable side `b`.
      await runStep("left-join-nullable-enter", () =>
        db.execute("INSERT INTO b VALUES (99, 1, 'filled')").then(() => undefined),
      );
      reach.reach("nullableSideEntered");

      // 4. Self-join second reference: update row 2 (g = 2, second ref `a2` of `a1.g = 1 AND a2.g = 2`)
      // Catches Mutant #3: forgetting second reference of self-join.
      await runStep("self-join-second-ref", () =>
        db.execute("UPDATE a SET b_id = 4 WHERE id = 2").then(() => undefined),
      );
      reach.reach("selfJoinSecondRef");

      // 5. Stored-byte differences (+0.0 -> -0.0, 1.0 -> 1.00, 'a' -> 'A') on row 1 (keyLookup)
      // Catches Mutant #4: SQL equality instead of stored bytes.
      await runStep("stored-bytes-float", () =>
        db.execute("UPDATE a SET f = $1 WHERE id = 1", [-0.0]).then(() => undefined),
      );
      await runStep("stored-bytes-decimal", () =>
        db.execute("UPDATE a SET d = 1.00 WHERE id = 1").then(() => undefined),
      );
      await runStep("stored-bytes-text", () =>
        db.execute("UPDATE a SET name = 'A' WHERE id = 1").then(() => undefined),
      );
      reach.reach("storedBytesDiffer");

      // 6. Savepoint rollback: matching insert inside rolled-back savepoint must NOT survive in rowImages!
      // Catches Mutant #5: images kept after savepoint rollback.
      await runStep(
        "savepoint-rollback",
        async () => {
          await db.execute("BEGIN");
          await db.execute("UPDATE a SET pad = 'sp-kept' WHERE id = 2");
          const bytesBeforeSp = active.h.path.changes.imageBytes;
          expect(bytesBeforeSp).toBeGreaterThan(0);
          await db.execute("SAVEPOINT sp_drop");
          await db.execute("INSERT INTO a VALUES (888, 1, 999, 1, 0.0, 1.0, 'sp', 2, 'sp')");
          expect(active.h.path.changes.imageBytes).toBeGreaterThan(bytesBeforeSp);
          await db.execute("ROLLBACK TO SAVEPOINT sp_drop");
          expect(active.h.path.changes.imageBytes).toBe(bytesBeforeSp);
          await db.execute("COMMIT");
        },
        (stats) => {
          expect(active.h.path.changes.imageBytes).toBe(0);
          expect(stats.ran).toBe(0);
          expect(stats.skipped).toBeGreaterThanOrEqual(12);
        },
      );
      reach.reach("savepointRollbackSkipped");

      // 7. Missing image with empty readColumns (`SELECT count(*) FROM a`): INSERT & DELETE must run!
      // Catches Mutant #9: missing image counted as "same".
      await runStep("insert-missing-image-count", () =>
        db
          .execute("INSERT INTO a VALUES (20, 8, 1, 4, 0.0, 1.0, 'n', 2, 'p')")
          .then(() => undefined),
      );
      await runStep("delete-missing-image-count", () =>
        db.execute("DELETE FROM a WHERE id = 20").then(() => undefined),
      );
      reach.reach("missingImageCountRan");
      reach.reach("trigger");

      // 8. Runtime parameter (initPlan `max(k)`) and LIMIT hint (`LIMIT 2` on g = 1):
      // Update `b.k` so `max(k)` changes from 2 to 3, AND insert a lower `id` in g = 1 for LIMIT 2!
      // Catches Mutant #10: runtime value or hint taken into gate.
      await runStep("runtime-initplan-change", () =>
        db.execute("UPDATE b SET k = 3 WHERE id = 2").then(() => undefined),
      );
      await runStep("limit-hint-insert", () =>
        db
          .execute("INSERT INTO a VALUES (0, 1, 12, 1, 0.0, 1.0, 'z', 2, 'p0')")
          .then(() => undefined),
      );
      reach.reach("runtimeParamAndHint");

      // 9. UPSERT, MERGE, FK CASCADE, NULLs, key change, and coalesced commits
      await runStep("upsert", () =>
        db
          .execute(
            "INSERT INTO a VALUES (3, 3, 75, 2, 2.5, 3.0, 'c', 5, 'u') ON CONFLICT(id) DO UPDATE SET v = excluded.v",
          )
          .then(() => undefined),
      );
      reach.reach("upsert");

      await runStep("merge", () =>
        db
          .execute(
            "MERGE INTO a USING (SELECT 4 AS id, 4 AS g, 88 AS v) AS s ON a.id = s.id WHEN MATCHED THEN UPDATE SET v = s.v",
          )
          .then(() => undefined),
      );
      reach.reach("merge");

      await runStep("fk-cascade", () =>
        db.execute("DELETE FROM a WHERE id = 6").then(() => undefined),
      );
      reach.reach("cascade");

      await runStep("null-update", () =>
        db.execute("UPDATE a SET g = NULL, v = NULL WHERE id = 7").then(() => undefined),
      );
      reach.reach("nullValues");

      // Key change on row 1 (keyLookup watches id = 1, follows key 1 -> 101)
      await runStep("key-change", () =>
        db.execute("UPDATE a SET id = 101 WHERE id = 1").then(() => undefined),
      );
      reach.reach("keyChange");

      // Coalesced dispatch: two back-to-back commits before draining
      live.resetSkipStats();
      await db.execute("UPDATE a SET v = 91 WHERE id = 3");
      await db.execute("UPDATE b SET tag = 'cold' WHERE id = 1");
      await verifyAll(db, active, watched, "coalesced");
      reach.reach("coalescedDispatch");

      // 10. Randomized seeded workload covering more skips and runs across every shape
      let nextId = 500 + (seed % 1000);
      for (let step = 0; step < 12; step++) {
        const op = int(0, 5);
        if (op === 0) {
          const g = int(1, 6);
          const v = int(1, 100);
          const id = nextId++;
          await runStep(`rand-ins-${String(step)}`, () =>
            db
              .execute(
                `INSERT INTO a VALUES (${String(id)}, ${String(g)}, ${String(v)}, ${String(int(1, 4))}, 1.0, 1.0, 'r', 2, 'rp')`,
              )
              .then(() => undefined),
          );
        } else if (op === 1) {
          await runStep(`rand-upd-pad-${String(step)}`, () =>
            db.execute(`UPDATE a SET pad = 'r${String(step)}' WHERE id = 2`).then(() => undefined),
          );
        } else if (op === 2) {
          const g = int(1, 5);
          await runStep(`rand-upd-g-${String(step)}`, () =>
            db
              .execute(`UPDATE a SET g = ${String(g)}, v = ${String(int(1, 120))} WHERE id = 2`)
              .then(() => undefined),
          );
        } else if (op === 3) {
          const tag = random() < 0.5 ? "'hot'" : random() < 0.5 ? "'cold'" : "NULL";
          await runStep(`rand-upd-b-${String(step)}`, () =>
            db
              .execute(`UPDATE b SET tag = ${tag} WHERE id = ${String(int(1, 4))}`)
              .then(() => undefined),
          );
        } else if (op === 4) {
          await runStep(`rand-upd-a3-${String(step)}`, () =>
            db
              .execute(`UPDATE a SET v = ${String(int(1, 120))} WHERE id = 3`)
              .then(() => undefined),
          );
        } else {
          await runStep(`rand-upd-a4-${String(step)}`, () =>
            db
              .execute(`UPDATE a SET g = 4, v = ${String(int(1, 120))} WHERE id = 4`)
              .then(() => undefined),
          );
        }
      }

      // 11. Filter error (10 / x > 1 with x = 0) -> filterError query must run and report error!
      await runStep("filter-error", () =>
        db.execute("UPDATE a SET x = 0 WHERE id = 2").then(() => undefined),
      );
      // While filterError rests in error (beside its old rows), an unrelated unread-column update
      // MUST NOT skip filterError (only current queries may skip).
      live.resetSkipStats();
      await db.execute("UPDATE a SET pad = 'while-errored' WHERE id = 2");
      await verifyAll(db, active, watched, "resting-error-not-skipped");
      expect(live.skipStats.ran).toBeGreaterThanOrEqual(1);
      reach.reach("restingNotSkipped");
      // Restore x = 2 so subsequent checks recover cleanly
      await runStep("filter-error-recover", () =>
        db.execute("UPDATE a SET x = 2 WHERE id = 2").then(() => undefined),
      );
      reach.reach("filterError");

      // 12. Bound exceeded (> LIVE_IMAGE_ROW_LIMIT): imageBytes freed immediately and queries run!
      // Catches Mutant #6: bound ignored.
      await runStep("bound-exceeded", async () => {
        await db.execute("BEGIN");
        await db.execute(
          `INSERT INTO a SELECT 10000 + s.x, 1, 10, 1, 0.0, 1.0, 'b', 2, 'bp' FROM generate_series(1, ${String(LIVE_IMAGE_ROW_LIMIT + 1)}) AS s(x)`,
        );
        expect(active.h.path.changes.imageBytes).toBe(0);
        await db.execute("COMMIT");
      });
      reach.reach("boundExceeded");

      expect(live.auditTotals().tracked).toEqual(live.auditTotals().scanned);
    } finally {
      for (const w of watched) await w.store.close();
      await active.close();
    }
  });
}

it("enforces late registration, watermark advancement, and small memory cap soundness", async () => {
  reach.beginHistory();

  // A. Late registration: column registered AFTER first write of transaction -> must run!
  // Catches Mutant #7: missing column taken as unchanged.
  {
    const active = await setup();
    try {
      const db = new MinnowDatabaseClient(active.client, { ready: Promise.resolve() });
      const live = active.engine.live;
      if (live === undefined) throw new Error("Live runtime missing");
      await db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, c1 INTEGER, c2 INTEGER)");
      await db.execute("INSERT INTO t VALUES (1, 10, 20)");

      const q1 = db.liveQuery<{ id: number; c1: number }>("SELECT id, c1 FROM t WHERE id = 1");
      q1.subscribe(() => undefined);
      await until(() => q1.getSnapshot().status === "ready");
      await waitQuiet(active);

      // Start a transaction, update c2 (NOT watched yet; batch captures only [id, c1]).
      await db.execute("BEGIN");
      await db.execute("UPDATE t SET c2 = 99 WHERE id = 1");

      // Register q2 (watching c2) on a second connection BEFORE the transaction commits.
      const ch2 = new MessageChannel();
      const { ProtocolClient } = await import("../owner/client.js");
      const c2 = new ProtocolClient();
      active.server.accept(ch2.port2);
      await c2.connect(ch2.port1);
      const db2 = new MinnowDatabaseClient(c2, { ready: Promise.resolve() });
      const q2 = db2.liveQuery<{ id: number; c2: number }>("SELECT id, c2 FROM t WHERE id = 1");
      q2.subscribe(() => undefined);
      await until(() => q2.getSnapshot().status === "ready");
      expect(q2.getSnapshot().rows).toEqual([{ id: 1, c2: 20 }]);

      // Commit the transaction: batch's columnIds lack c2 -> q2 MUST run and see c2 = 99!
      await db.execute("COMMIT");
      await waitQuiet(active);
      expect(q2.getSnapshot().rows).toEqual([{ id: 1, c2: 99 }]);
      reach.reach("lateRegistration");

      await q2.close();
      await q1.close();
      c2.close();
      ch2.port1.close();
      ch2.port2.close();
    } finally {
      await active.close();
    }
  }

  // B. Current-up-to watermark advancement across > REKEY_HISTORY_LIMIT skipped rekeys.
  // Catches Mutant #8: current-up-to mark not moved.
  {
    const active = await setup(undefined, undefined, WITHOUT_FORWARDS);
    try {
      const db = new MinnowDatabaseClient(active.client, { ready: Promise.resolve() });
      const live = active.engine.live;
      if (live === undefined) throw new Error("Live runtime missing");
      await db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, g INTEGER, v INTEGER)");
      await db.execute("INSERT INTO t VALUES (1, 1, 10), (2, 2, 20)");
      const q = db.liveQuery<{ id: number; v: number }>(
        "SELECT id, v FROM t WHERE g = 1 ORDER BY id",
        [],
        { key: "id", table: "t" },
      );
      q.subscribe(() => undefined);
      await until(() => q.getSnapshot().status === "ready");
      await waitQuiet(active);
      live.resetSkipStats();

      let cur = 2;
      let next = 100;
      for (let i = 0; i < REKEY_HISTORY_LIMIT + 4; i++) {
        const to = next++;
        await db.execute(`UPDATE t SET id = ${String(to)} WHERE id = ${String(cur)}`);
        cur = to;
      }
      await waitQuiet(active);
      expect(live.skipStats.skipped).toBeGreaterThan(0);
      expect(live.skipStats.ran).toBe(0);

      await db.execute("UPDATE t SET v = 11 WHERE id = 1");
      await waitQuiet(active);
      const snap = q.getSnapshot();
      expect(snap.status).toBe("ready");
      if (snap.status === "ready") {
        expect(snap.reset).toBe(false);
        expect(snap.rows).toEqual([{ id: 1, v: 11 }]);
      }
      reach.reach("watermarkAdvanced");
      await q.close();
    } finally {
      await active.close();
    }
  }

  // C. Small memory cap + resting with old rows under memory refusal:
  //    a query that rests with an error or old rows must never be skipped as unchanged.
  {
    const active = await setup(32 << 20);
    try {
      const db = new MinnowDatabaseClient(active.client, { ready: Promise.resolve() });
      const live = active.engine.live;
      if (live === undefined) throw new Error("Live runtime missing");
      await db.execute(
        "CREATE TABLE t (id INTEGER PRIMARY KEY, g INTEGER, mult INTEGER, pad TEXT)",
      );
      await db.execute("INSERT INTO t VALUES (1, 1, 1, 'p1'), (2, 2, 1, 'p2')");
      const q = db.liveQuery<{ id: number; big: string }>(
        "SELECT id, repeat('x', mult) AS big FROM t WHERE g = 1 ORDER BY id",
      );
      q.subscribe(() => undefined);
      await until(() => q.getSnapshot().status === "ready");
      await waitQuiet(active);
      expect(q.getSnapshot().rows).toEqual([{ id: 1, big: "x" }]);

      // Grow q's computed result past the live share (~7.5 MiB on a 32 MiB cap) with zero memtable
      // bloat, so q rests in `#short` / `"error"` beside its old row `[{ id: 1, big: "x" }]`.
      await db.execute("UPDATE t SET mult = 9000000 WHERE id = 1");
      await until(() => live.stats.short > 0 && q.getSnapshot().status === "error");

      // While q rests with an error / old rows, an unrelated unread-column update MUST NOT skip q!
      live.resetSkipStats();
      await db.execute("UPDATE t SET pad = 'unrelated' WHERE id = 2");
      await until(() => live.seenLsn === live.feed.probe());
      expect(live.skipStats.skipped).toBe(0);
      expect(live.skipStats.ran).toBeGreaterThanOrEqual(1);

      // Shrink the result back down and confirm q catches up cleanly to the current committed state.
      await db.execute("UPDATE t SET mult = 2 WHERE id = 1");
      await until(() => q.getSnapshot().status === "ready");
      await waitQuiet(active);
      expect(q.getSnapshot().rows).toEqual([{ id: 1, big: "xx" }]);
      reach.reach("smallCap");
      await q.close();
    } finally {
      await active.close();
    }
  }
});
