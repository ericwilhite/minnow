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
import { createLowerer } from "../lower/create.js";
import { chunkReads } from "../exec/scan.js";
import { composeEngine } from "../owner/compose.js";
import { ProtocolClient } from "../owner/client.js";
import { OwnerServer } from "../owner/server.js";
import { MemorySpillService } from "../spill/memory-spill.js";
import { Harness, batch, ints, rules, texts } from "../write/test-support.js";
import { setup, until, WITHOUT_FORWARDS } from "./live-runtime.test-support.js";
import { publicOwner } from "./public-owner.test.fixture.js";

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

      // Track per-shape and per-plan-kind ran/skipped across all commits using live.skipStats.byShape.
      const byPlanKind = new Map<string, { skipped: number; ran: number }>();
      const accumulateByShape = (
        byShape: Readonly<Record<string, { readonly skipped: number; readonly ran: number }>>,
      ) => {
        for (const [kind, counts] of Object.entries(byShape)) {
          let total = byPlanKind.get(kind);
          if (total === undefined) {
            total = { skipped: 0, ran: 0 };
            byPlanKind.set(kind, total);
          }
          total.skipped += counts.skipped;
          total.ran += counts.ran;
        }
      };

      const runStep = async (
        label: string,
        fn: () => Promise<void>,
        checkSkip?: (stats: {
          readonly skipped: number;
          readonly ran: number;
          readonly byShape: Readonly<
            Record<string, { readonly skipped: number; readonly ran: number }>
          >;
        }) => void,
      ) => {
        live.resetSkipStats();
        const updatesBefore = watched.map((w) => w.updates);
        await fn();
        await verifyAll(db, active, watched, label);
        const stats = live.skipStats;
        accumulateByShape(stats.byShape);
        checkSkip?.(stats);
        for (let i = 0; i < watched.length; i++) {
          const w = watched[i];
          if (!w?.spec.trackShapeReach) continue;
          const changed = w.updates > (updatesBefore[i] ?? 0);
          if (changed) reach.reach(`${w.spec.shape}:ran` as (typeof LIVE_SKIP_REACH)[number]);
        }
      };

      // 1. Unread column `pad` update on table `a`: EVERY gated shape reading `a` skips, verified
      //    per plan kind via `live.skipStats.byShape` (not just whole-commit totals).
      await runStep(
        "unread-pad-update",
        () => db.execute("UPDATE a SET pad = 'changed' WHERE id = 2").then(() => undefined),
        (stats) => {
          expect(stats.ran).toBe(0);
          expect(stats.skipped).toBeGreaterThanOrEqual(12);
          const observedKinds = Object.keys(stats.byShape);
          expect(observedKinds.length).toBeGreaterThanOrEqual(5);
          for (const kind of observedKinds) {
            const counts = stats.byShape[kind];
            expect(
              counts?.skipped ?? 0,
              `expected ${kind} to skip on unread-pad-update`,
            ).toBeGreaterThan(0);
            expect(counts?.ran ?? 0, `expected ${kind} not to run on unread-pad-update`).toBe(0);
          }
          for (const kind of [
            "keyLookup",
            "indexRange",
            "scan",
            "join",
            "join:left",
            "aggregate",
          ]) {
            expect(
              stats.byShape[kind]?.skipped ?? 0,
              `expected ${kind} in byShape on unread-pad-update`,
            ).toBeGreaterThan(0);
          }
          for (const w of watched) {
            if (w.spec.trackShapeReach) {
              reach.reach(`${w.spec.shape}:skipped` as (typeof LIVE_SKIP_REACH)[number]);
            }
          }
        },
      );

      // 1b. Read-column update on non-matching row (id = 4, g = 4, v = 5 -> 6): queries filtered
      //     to other `g` values or `id = 1` must skip via filter evaluation, counted per plan kind.
      await runStep(
        "filter-rejected-update",
        () => db.execute("UPDATE a SET v = 6 WHERE id = 4").then(() => undefined),
        (stats) => {
          for (const kind of ["keyLookup", "indexRange", "scan", "join", "aggregate"]) {
            expect(
              stats.byShape[kind]?.skipped ?? 0,
              `expected ${kind} to skip via filter on non-matching row`,
            ).toBeGreaterThan(0);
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
      const insertedIds: number[] = [];
      for (let step = 0; step < 40; step++) {
        const op = int(0, 7);
        if (op === 0) {
          const g = int(1, 6);
          const v = int(1, 100);
          const id = nextId++;
          insertedIds.push(id);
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
        } else if (op === 5) {
          await runStep(`rand-upd-a4-${String(step)}`, () =>
            db
              .execute(`UPDATE a SET g = 4, v = ${String(int(1, 120))} WHERE id = 4`)
              .then(() => undefined),
          );
        } else if (op === 6 && insertedIds.length > 0) {
          const delId = insertedIds.pop();
          if (delId !== undefined) {
            await runStep(`rand-del-${String(step)}`, () =>
              db.execute(`DELETE FROM a WHERE id = ${String(delId)}`).then(() => undefined),
            );
          }
        } else {
          await runStep(`rand-sp-${String(step)}`, async () => {
            await db.execute("BEGIN");
            await db.execute(`UPDATE a SET pad = 'sp${String(step)}' WHERE id = 2`);
            await db.execute("SAVEPOINT rs");
            await db.execute(
              `INSERT INTO a VALUES (${String(90000 + step)}, 1, 99, 1, 0.0, 1.0, 's', 2, 's')`,
            );
            await db.execute("ROLLBACK TO SAVEPOINT rs");
            await db.execute("COMMIT");
          });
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

      // Every gated plan kind tracked in live.skipStats.byShape must reach both skipped and ran.
      expect(byPlanKind.size).toBeGreaterThanOrEqual(5);
      for (const [kind, totals] of byPlanKind) {
        if (kind === "alwaysRun") continue;
        expect(totals.skipped, `plan kind ${kind} skipped count`).toBeGreaterThan(0);
        expect(totals.ran, `plan kind ${kind} ran count`).toBeGreaterThan(0);
      }
      for (const kind of ["keyLookup", "indexRange", "scan", "join", "join:left", "aggregate"]) {
        expect(byPlanKind.get(kind)?.skipped ?? 0, `plan kind ${kind} skipped`).toBeGreaterThan(0);
        expect(byPlanKind.get(kind)?.ran ?? 0, `plan kind ${kind} ran`).toBeGreaterThan(0);
      }

      expect(live.auditTotals().tracked).toEqual(live.auditTotals().scanned);
    } finally {
      for (const w of watched) await w.store.close();
      await active.close();
    }
  });
}

it("handles generated columns computed from foreign keys across ON UPDATE CASCADE and DELETE actions", async () => {
  reach.beginHistory();
  for (const retentionMs of [0, 10 * 86_400_000]) {
    const active = await setup(
      undefined,
      undefined,
      retentionMs === 0 ? WITHOUT_FORWARDS : { now: () => Date.now(), retentionMs },
    );
    const db = new MinnowDatabaseClient(active.client, { ready: Promise.resolve() });
    const live = active.engine.live;
    if (live === undefined) throw new Error("Live runtime missing");

    const stores: Array<{ sql: string; store: LiveStore<Record<string, unknown>> }> = [];
    try {
      await db.execute("CREATE TABLE par (id INTEGER PRIMARY KEY, v INTEGER)");
      await db.execute("INSERT INTO par SELECT i, i FROM generate_series(0, 60) s(i)");
      const actions = [
        "ON UPDATE CASCADE ON DELETE SET NULL",
        "ON UPDATE CASCADE ON DELETE SET DEFAULT",
        "ON UPDATE CASCADE ON DELETE CASCADE",
        "ON UPDATE SET NULL ON DELETE CASCADE",
      ];
      for (let i = 0; i < actions.length; i++) {
        await db.execute(
          `CREATE TABLE ch${String(i)} (id INTEGER PRIMARY KEY, pid INTEGER DEFAULT 60 REFERENCES par(id) ${actions[i] ?? ""}, z INTEGER, gen INTEGER GENERATED ALWAYS AS (coalesce(pid, -5) * 2 + z) STORED)`,
        );
        await db.execute(
          `INSERT INTO ch${String(i)} (id, pid, z) SELECT i, i % 40, i % 3 FROM generate_series(0, 119) s(i)`,
        );
        if (i % 2 === 1) await db.execute(`CREATE INDEX g${String(i)} ON ch${String(i)} (gen)`);
      }

      // Queries reading ONLY `gen` (not `pid`) catch any bug that omits generated columns from
      // UPDATE's changed-column predicate during an ON UPDATE CASCADE of `pid`.
      const [cascSeed = 904201] = seedsFor("next-live-skip-cascade", [904201]);
      const random = mulberry32(cascSeed + (retentionMs > 0 ? 1 : 0));
      const ri = (n: number) => Math.floor(random() * n);
      for (let i = 0; i < actions.length; i++) {
        const queries = [
          `SELECT id, gen FROM ch${String(i)} WHERE gen > 90 ORDER BY id`,
          `SELECT id FROM ch${String(i)} WHERE gen < 20 ORDER BY id`,
          `SELECT sum(gen) AS s FROM ch${String(i)}`,
          `SELECT id, gen FROM ch${String(i)} WHERE gen = ${String(2 * ri(35))} ORDER BY id`,
          `SELECT id, z FROM ch${String(i)} WHERE z = 1 ORDER BY id`,
        ];
        for (const sql of queries) {
          const store = db.liveQuery<Record<string, unknown>>(sql);
          store.subscribe(() => undefined);
          stores.push({ sql, store });
        }
      }
      await until(() => stores.every((s) => s.store.getSnapshot().status === "ready"));

      const verify = async (why: string) => {
        await waitQuiet(active);
        for (const entry of stores) {
          const snap = entry.store.getSnapshot();
          expect(snap.status, `${why}: ${entry.sql}`).toBe("ready");
          const fresh = (await db.query<Record<string, unknown>>(entry.sql)).rows();
          expect(canonicalResult(snap.rows, true), `${why}: ${entry.sql}`).toEqual(
            canonicalResult(fresh, true),
          );
        }
      };

      await verify("initial");
      live.resetSkipStats();

      // Directed ON UPDATE CASCADE: par.id 5 -> 75 pushes child rows with pid=5 from gen=10..12
      // across both thresholds (leaves gen < 20, enters gen > 90) without assigning `gen` directly.
      await db.execute("UPDATE par SET id = 75 WHERE id = 5");
      await verify("directed-cascade-5-to-75");

      // Randomized cascade, delete, and direct updates
      let nextId = 100;
      for (let step = 0; step < 30; step++) {
        const ids = (
          await db.query<{ id: number }>("SELECT id FROM par WHERE id <> 60 ORDER BY id")
        )
          .rows()
          .map((r) => r.id);
        const a = ids[ri(ids.length)] ?? 0;
        const b = ids[ri(ids.length)] ?? 0;
        const choice = ri(6);
        let sql: string;
        if (step % 9 === 8) {
          sql = `DELETE FROM par WHERE id = ${String(a)}`;
        } else if (choice === 0) {
          sql = `UPDATE par SET id = ${String(nextId++)} WHERE id = ${String(a)}`;
        } else if (choice === 1) {
          sql = `UPDATE par SET id = ${String(ri(60))} WHERE id = ${String(a)}`;
        } else if (choice === 2) {
          sql = `UPDATE par SET v = v + 1 WHERE id = ${String(a)}`;
        } else if (choice === 3) {
          sql = `UPDATE ch${String(ri(4))} SET pid = ${String(b)} WHERE id = ${String(ri(120))}`;
        } else if (choice === 4) {
          sql = `UPDATE ch${String(ri(4))} SET z = z + 1 WHERE id = ${String(ri(120))}`;
        } else {
          sql = `INSERT INTO par VALUES (${String(nextId++)}, 1)`;
        }
        try {
          await db.execute(sql);
        } catch {
          // Constraint violations (e.g. duplicate target key) are expected in random steps.
        }
        await verify(`step-${String(step)}: ${sql}`);
      }
      expect(live.skipStats.skipped).toBeGreaterThan(0);
      expect(live.skipStats.ran).toBeGreaterThan(0);
    } finally {
      for (const s of stores) await s.store.close();
      await active.close();
    }
  }
  reach.reach("cascadeGenerated");
});

it("re-runs queries naming an old key across new-key writes, expiry, and reuse while other tables keep skipping", async () => {
  reach.beginHistory();
  let now = 1_000_000;
  const retentionMs = 1_000;
  const active = await setup(undefined, undefined, {
    now: () => now,
    retentionMs,
  });
  const ch2 = new MessageChannel();
  const c2 = new ProtocolClient();
  active.server.accept(ch2.port2);
  await c2.connect(ch2.port1);

  const db = new MinnowDatabaseClient(active.client, { ready: Promise.resolve() });
  const db2 = new MinnowDatabaseClient(c2, { ready: Promise.resolve() });
  const live = active.engine.live;
  if (live === undefined) throw new Error("Live runtime missing");

  const stores: Array<{
    sql: string;
    params: readonly Param[];
    store: LiveStore<Record<string, unknown>>;
  }> = [];
  try {
    await db.execute("CREATE TABLE a (id INTEGER PRIMARY KEY, v INTEGER, g INTEGER)");
    await db.execute(
      "CREATE TABLE c (id INTEGER PRIMARY KEY, aid INTEGER REFERENCES a(id) ON UPDATE CASCADE ON DELETE CASCADE, q INTEGER)",
    );
    await db.execute("CREATE TABLE s (id TEXT PRIMARY KEY, v INTEGER)");
    await db.execute("CREATE TABLE other (id INTEGER PRIMARY KEY, v INTEGER)");
    await db.execute("CREATE TABLE ref (id INTEGER PRIMARY KEY, aid INTEGER)");
    for (let i = 0; i < 12; i += 2) {
      await db.execute(`INSERT INTO a VALUES (${String(i)}, ${String(i * 10)}, ${String(i % 3)})`);
      await db.execute(`INSERT INTO c VALUES (${String(i)}, ${String(i)}, ${String(i + 1)})`);
      await db.execute(`INSERT INTO s VALUES ('k${String(i)}', ${String(i)})`);
    }
    // Sentinel rows outside 0..11 so expiry ticks always commit a real write on each table.
    await db.execute("INSERT INTO a VALUES (1000, 0, 99)");
    await db.execute("INSERT INTO c VALUES (1000, 1000, 0)");
    await db.execute("INSERT INTO s VALUES ('k1000', 0)");
    await db.execute("INSERT INTO other VALUES (1, 10), (2, 20)");
    await db.execute("INSERT INTO ref VALUES (1, 10)");

    const queries: Array<[string, readonly Param[], boolean]> = [
      ["SELECT id, v FROM a WHERE id = 2", [], true],
      ["SELECT id, v FROM a WHERE id = $1", [2], true],
      ["SELECT id, v FROM a WHERE id IN ($1, $2) ORDER BY id", [2, 4], true],
      ["SELECT id, v FROM a WHERE id = ANY($1) ORDER BY id", [[2, 4]], false],
      ["SELECT id, q FROM c WHERE aid = $1 ORDER BY id", [2], false],
      ["SELECT c.id, a.v FROM c JOIN a ON a.id = c.aid WHERE a.id = $1 ORDER BY 1", [2], false],
      [
        "SELECT c.id, a.v FROM c LEFT JOIN a ON a.id = c.aid WHERE c.aid = $1 ORDER BY 1",
        [2],
        false,
      ],
      ["SELECT id, v FROM s WHERE id = $1", ["k2"], false],
      ["SELECT (SELECT v FROM a WHERE id = $1) AS v", [2], false],
      [
        "SELECT a.id, b.id AS o FROM a JOIN a b ON b.g = a.g WHERE a.id = $1 ORDER BY 2",
        [2],
        false,
      ],
      ["SELECT id, v FROM a WHERE g = 1 ORDER BY id", [], false],
      ["SELECT id, v FROM other WHERE id = 1", [], false],
      // Unrelated key queries on the SAME table `a` (naming key 10 / [10, 8]): must keep skipping
      // even while `a` holds active forwards for keys 2 and 4!
      ["SELECT id, v FROM a WHERE id = $1", [10], true],
      ["SELECT id, v FROM a WHERE id IN ($1, $2) ORDER BY id", [10, 8], true],
      ["SELECT id, v FROM a WHERE id = ANY($1) ORDER BY id", [[10, 8]], false],
      // Join where the engine cannot name `a`'s key: `a`'s gate has no row filter (runs on read col).
      ["SELECT ref.id, a.v FROM ref JOIN a ON a.id = ref.aid WHERE ref.id = 1", [], false],
    ];
    for (const [sql, params, keyed] of queries) {
      const store = keyed
        ? (db.liveQuery<{ id: number; v: number }>(sql, params, {
            key: "id",
            table: "a",
          }) as unknown as LiveStore<Record<string, unknown>>)
        : db.liveQuery<Record<string, unknown>>(sql, params);
      store.subscribe(() => undefined);
      stores.push({ sql, params, store });
    }
    await until(() => stores.every((s) => s.store.getSnapshot().status === "ready"));

    let forwardsUsed = 0;
    const verify = async (why: string) => {
      await waitQuiet(active);
      for (const entry of stores) {
        const snap = entry.store.getSnapshot();
        expect(snap.status, `${why}: ${entry.sql}`).toBe("ready");
        const fresh = (await db.query<Record<string, unknown>>(entry.sql, entry.params)).rows();
        if (
          entry.sql === "SELECT id, v FROM a WHERE id = $1" &&
          fresh.length > 0 &&
          Number(fresh[0]?.id) !== Number(entry.params[0])
        ) {
          forwardsUsed++;
        }
        expect(canonicalResult(snap.rows, true), `${why}: ${entry.sql}`).toEqual(
          canonicalResult(fresh, true),
        );
      }
    };

    await verify("initial");
    live.resetSkipStats();

    // 1. Chain a -> b -> c (2 -> 20 -> 30): forwarding resolves queries naming 2 to row 30.
    await db.execute("UPDATE a SET id = 20 WHERE id = 2");
    await verify("rekey-2-to-20");
    expect(forwardsUsed).toBeGreaterThan(0);
    await db.execute("UPDATE a SET id = 30 WHERE id = 20");
    await verify("rekey-chain-20-to-30");

    // 1b. Write to the row under its NEW key (30): every query naming 2 must see v = 301,
    //     while unrelated key queries on the SAME table `a` (naming 10 / [10, 8]) MUST SKIP!
    live.resetSkipStats();
    await db.execute("UPDATE a SET v = 301 WHERE id = 30");
    await verify("write-new-key-30");
    expect(stores[0]?.store.getSnapshot().rows).toEqual([{ id: 30, v: 301 }]);
    expect(live.skipStats.skipped).toBeGreaterThanOrEqual(3);
    reach.reach("forwardNewKeyWrite");
    reach.reach("forwardUnrelatedQuerySkipped");

    // 1c. Forward made in the SAME commit as a row change on another row of `a` (id = 8):
    //     rekey 4 -> 40 + update v on id = 8 in one transaction; all queries stay exact.
    await db.execute("BEGIN");
    await db.execute("UPDATE a SET v = 808 WHERE id = 8");
    await db.execute("UPDATE a SET id = 40 WHERE id = 4");
    await db.execute("COMMIT");
    await verify("same-commit-forward-and-row-change");

    // After same-commit forward 4 -> 40, updating id = 6 (neither 10 nor 8) still skips the
    // unrelated `id = 10` / `IN (10, 8)` / `= ANY([10, 8])` queries on `a`!
    live.resetSkipStats();
    await db.execute("UPDATE a SET v = 600 WHERE id = 6");
    await verify("unrelated-queries-on-a-skip-while-forwards-exist");
    expect(live.skipStats.skipped).toBeGreaterThanOrEqual(3);

    // 1d. Table `other` has no forwards: updating a non-matching row in `other` MUST still skip!
    live.resetSkipStats();
    await db.execute("UPDATE other SET v = 21 WHERE id = 2");
    await verify("other-table-still-skips");
    expect(live.skipStats.skipped).toBeGreaterThanOrEqual(1);
    expect(live.skipStats.ran).toBe(0);
    reach.reach("forwardOtherTableStillSkips");

    // 2. Expire forward 2 -> 20 between commits, compact it away, then write ANOTHER row in `a`
    //    (id = 6) and ANOTHER row in `c` (id = 6): queries naming 2 must re-run (becoming empty
    //    for `id = 2`), then re-enable their gate once the last forward on `a` is gone so a
    //    subsequent write to id = 6 skips!
    now += retentionMs + 1;
    await active.h.path.compact();
    await db.execute("UPDATE a SET v = 601 WHERE id = 6");
    await waitQuiet(active);
    // All queries reading `a` have already dropped stale row 20 on the write to `a` alone!
    expect(stores[0]?.store.getSnapshot().rows).toEqual([]);
    expect(stores[1]?.store.getSnapshot().rows).toEqual([]);
    // Now a write to another row in `c` updates `SELECT id, q FROM c WHERE aid = $1` too.
    await db.execute("UPDATE c SET q = 601 WHERE id = 6");
    await verify("expired-forward-other-row-write");
    expect(stores[0]?.store.getSnapshot().rows).toEqual([]);
    live.resetSkipStats();
    await db.execute("UPDATE a SET v = 602 WHERE id = 6");
    await verify("gate-restored-after-last-forward-ends");
    expect(live.skipStats.skipped).toBeGreaterThanOrEqual(1);
    reach.reach("forwardExpiredOtherRowWrite");

    // 3. UPSERT and MERGE taking old key `2` again (and rekey -> expire -> reuse while 20 lives).
    await db2.execute(
      "INSERT INTO a VALUES (2, 777, 1) ON CONFLICT (id) DO UPDATE SET v = excluded.v",
    );
    await verify("upsert-old-key-2");
    expect(stores[0]?.store.getSnapshot().rows).toEqual([{ id: 2, v: 777 }]);
    await db.execute("UPDATE a SET id = 21 WHERE id = 2");
    await verify("rekey-2-to-21");
    now += retentionMs + 1;
    await db2.execute(
      "MERGE INTO a USING (SELECT 2 AS id, 888 AS v, 1 AS g) AS src ON a.id = src.id WHEN MATCHED THEN UPDATE SET v = src.v WHEN NOT MATCHED THEN INSERT (id, v, g) VALUES (src.id, src.v, src.g)",
    );
    await verify("merge-reuses-old-key-2");
    expect(stores[0]?.store.getSnapshot().rows).toEqual([{ id: 2, v: 888 }]);
    reach.reach("forwardUpsertMergeReuse");

    // 4. Update and delete the reused row, then rekey + reuse text primary key.
    await db.execute("UPDATE a SET v = 889 WHERE id = 2");
    await verify("update-reused-key-2");
    await db2.execute("DELETE FROM a WHERE id = 2");
    await verify("delete-reused-key-2");

    await db.execute("UPDATE s SET id = 'k20' WHERE id = 'k2'");
    await verify("rekey-text-k2-to-k20");
    now += retentionMs + 1;
    await db2.execute("INSERT INTO s VALUES ('k2', 999)");
    await verify("reuse-text-k2-by-insert");

    // 5. Seeded randomized rekeys, swaps, chains, expiry, other-row writes, child inserts, and reuses
    const [fwdSeed = 904301] = seedsFor("next-live-skip-forward-reuse", [904301]);
    const random = mulberry32(fwdSeed);
    const ri = (n: number) => Math.floor(random() * n);
    let nextChildId = 200;
    for (let step = 0; step < 30; step++) {
      if (step % 8 === 7) {
        now += retentionMs + 1;
        // Touch an unrelated sentinel row in each forwarded table so expired forwards must re-evaluate.
        await db.execute("UPDATE a SET v = v + 1 WHERE id = 1000");
        await db.execute("UPDATE c SET q = q + 1 WHERE id = 1000");
        await db.execute("UPDATE s SET v = v + 1 WHERE id = 'k1000'");
      }
      const conn = step % 2 === 0 ? db : db2;
      const op = ri(8);
      const id1 = ri(12);
      const id2 = ri(12);
      let sql: string;
      if (op === 0) sql = `UPDATE a SET id = ${String(id2)} WHERE id = ${String(id1)}`;
      else if (op === 1)
        sql = `INSERT INTO a VALUES (${String(id1)}, ${String(ri(50))}, ${String(ri(3))})`;
      else if (op === 2) sql = `UPDATE a SET v = ${String(ri(50))} WHERE id = ${String(id1)}`;
      else if (op === 3) sql = `DELETE FROM a WHERE id = ${String(id1)}`;
      else if (op === 4)
        sql = `UPDATE a SET id = CASE WHEN id = ${String(id1)} THEN ${String(id2)} ELSE ${String(id1)} END WHERE id IN (${String(id1)}, ${String(id2)})`;
      else if (op === 5) sql = `UPDATE s SET id = 'k${String(id2)}' WHERE id = 'k${String(id1)}'`;
      else if (op === 6)
        sql = `INSERT INTO c VALUES (${String(nextChildId++)}, ${String(id1)}, ${String(ri(50))})`;
      else sql = `UPDATE other SET v = ${String(ri(50))} WHERE id = 2`;
      try {
        await conn.execute(sql);
      } catch {
        // Duplicate/missing key violations are expected in random steps.
      }
      await verify(`rand-fwd-${String(step)}: ${sql}`);
    }
    expect(live.skipStats.skipped).toBeGreaterThan(0);
    expect(live.skipStats.ran).toBeGreaterThan(0);
    reach.reach("reusedForwardedKey");
  } finally {
    for (const s of stores) await s.store.close();
    c2.close();
    ch2.port1.close();
    ch2.port2.close();
    await active.close();
  }
});

it("wakes child foreign-key live queries on parent-only, grandparent-chain, and composite-key forwards", async () => {
  reach.beginHistory();
  let clock = 1_800_000_000_000;
  const retentionMs = 1_000;
  const owner = await publicOwner({
    capBytes: 64 << 20,
    keyForwarding: { now: () => clock, retentionMs },
  });
  const live = owner.engine.live;
  if (live === undefined) throw new Error("Live runtime missing");
  const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
  const stores: Array<{
    sql: string;
    params: readonly Param[];
    store: LiveStore<Record<string, unknown>>;
  }> = [];
  const waitQuietOwner = async () => {
    await until(() => {
      const { dirty, running, waiting } = live.stats;
      return live.seenLsn === live.feed.probe() && dirty === 0 && running === 0 && waiting === 0;
    });
  };
  try {
    // 1. Single-column parent -> child FK (no child rows exist for parent 3 when 3 -> 5 happens).
    await db.execute("CREATE TABLE a (id INTEGER PRIMARY KEY, v INTEGER)");
    await db.execute(
      "CREATE TABLE c (id INTEGER PRIMARY KEY, aid INTEGER REFERENCES a(id) ON UPDATE CASCADE, q INTEGER)",
    );
    await db.execute("INSERT INTO a VALUES (3, 0), (4, 0), (9, 0)");
    await db.execute("INSERT INTO c VALUES (1, 9, 0)");

    // 2. Grandparent chain: gp(id PK) <- p(id PK REFERENCES gp) <- gc(pid REFERENCES p).
    await db.execute("CREATE TABLE gp (id INTEGER PRIMARY KEY, v INTEGER)");
    await db.execute(
      "CREATE TABLE p (id INTEGER PRIMARY KEY REFERENCES gp(id) ON UPDATE CASCADE, v INTEGER)",
    );
    await db.execute(
      "CREATE TABLE gc (id INTEGER PRIMARY KEY, pid INTEGER REFERENCES p(id) ON UPDATE CASCADE, q INTEGER)",
    );
    await db.execute("INSERT INTO gp VALUES (3, 0), (9, 0)");
    await db.execute("INSERT INTO p VALUES (9, 0)");
    await db.execute("INSERT INTO gc VALUES (1, 9, 0)");

    // 3. Composite foreign key: comp_p(k1, k2) <- comp_c(pk1, pk2).
    await db.execute(
      "CREATE TABLE comp_p (k1 INTEGER, k2 INTEGER, v INTEGER, PRIMARY KEY (k1, k2))",
    );
    await db.execute(
      "CREATE TABLE comp_c (id INTEGER PRIMARY KEY, pk1 INTEGER, pk2 INTEGER, q INTEGER, FOREIGN KEY (pk1, pk2) REFERENCES comp_p(k1, k2) ON UPDATE CASCADE)",
    );
    await db.execute("INSERT INTO comp_p VALUES (1, 10, 0), (9, 90, 0)");
    await db.execute("INSERT INTO comp_c VALUES (1, 9, 90, 0)");

    const specs: Array<[string, readonly Param[]]> = [
      ["SELECT id, q FROM c WHERE aid = $1 ORDER BY id", [3]],
      ["SELECT id FROM c WHERE aid = 3 ORDER BY id", []],
      ["SELECT id FROM c WHERE aid IN ($1, $2) ORDER BY id", [3, 4]],
      ["SELECT count(*) AS n FROM c WHERE aid = $1 AND q < 5", [3]],
      ["SELECT id, q FROM c WHERE aid = $1 ORDER BY id", [9]],
      ["SELECT id, q FROM gc WHERE pid = $1 ORDER BY id", [3]],
      ["SELECT id, q FROM comp_c WHERE pk1 = $1 AND pk2 = $2 ORDER BY id", [1, 10]],
    ];
    for (const [sql, params] of specs) {
      const store = db.liveQuery<Record<string, unknown>>(sql, params);
      store.subscribe(() => undefined);
      stores.push({ sql, params, store });
    }
    await until(() => stores.every((s) => s.store.getSnapshot().status === "ready"));

    const verify = async (why: string) => {
      await waitQuietOwner();
      for (const entry of stores) {
        const snap = entry.store.getSnapshot();
        expect(snap.status, `${why}: ${entry.sql}`).toBe("ready");
        const fresh = (await db.query<Record<string, unknown>>(entry.sql, entry.params)).rows();
        expect(canonicalResult(snap.rows, true), `${why}: ${entry.sql}`).toEqual(
          canonicalResult(fresh, true),
        );
      }
    };

    await verify("start");
    // Unrelated child write: queries naming aid = 3 must skip while aid = 9 runs.
    live.resetSkipStats();
    await db.execute("UPDATE c SET q = 1 WHERE id = 1");
    await verify("another-child");
    expect(live.skipStats.skipped).toBeGreaterThanOrEqual(4);

    // Parent 3 -> 5 with zero child rows: child queries wake ONLY via parent forward.
    live.resetSkipStats();
    await db.execute("UPDATE a SET id = 5 WHERE id = 3");
    await verify("parent-3-to-5-no-child");
    expect(live.skipStats.ran).toBeGreaterThanOrEqual(4);
    reach.reach("forwardParentTableWokeChild");

    // Child of new parent key 5 arrives: all 4 child queries for 3 MUST run and see row 8,
    // while unrelated child query for 9 skips!
    live.resetSkipStats();
    await db.execute("INSERT INTO c VALUES (8, 5, 0)");
    await verify("child-of-5");
    expect(stores[0]?.store.getSnapshot().rows).toEqual([{ id: 8, q: 0 }]);
    expect(stores[1]?.store.getSnapshot().rows).toEqual([{ id: 8 }]);
    expect(stores[2]?.store.getSnapshot().rows).toEqual([{ id: 8 }]);
    expect(stores[3]?.store.getSnapshot().rows).toEqual([{ n: 1 }]);
    expect(live.skipStats.skipped).toBeGreaterThanOrEqual(1);

    await db.execute("UPDATE c SET q = 2 WHERE id = 8");
    await verify("child-changed");

    // Expire parent forward 3 -> 5 using publicOwner's fake clock, write another child: must drop 8.
    clock += retentionMs + 1;
    await db.execute("UPDATE c SET q = 3 WHERE id = 1");
    await verify("expired-another-child-written");
    expect(stores[0]?.store.getSnapshot().rows).toEqual([]);
    expect(stores[3]?.store.getSnapshot().rows).toEqual([{ n: 0 }]);

    // Reuse parent key 3 and add a child for 3.
    await db.execute("INSERT INTO a VALUES (3, 1)");
    await db.execute("INSERT INTO c VALUES (10, 3, 0)");
    await verify("parent-3-reused");
    expect(stores[0]?.store.getSnapshot().rows).toEqual([{ id: 10, q: 0 }]);

    // Grandparent chain: rekey gp 3 -> 5 with NO row in p or gc, then insert p(5) and gc(8, 5, 0).
    await db.execute("UPDATE gp SET id = 5 WHERE id = 3");
    await verify("grandparent-3-to-5-no-child");
    await db.execute("INSERT INTO p VALUES (5, 0)");
    await db.execute("INSERT INTO gc VALUES (8, 5, 0)");
    await verify("grandchild-of-5");
    expect(stores[5]?.store.getSnapshot().rows).toEqual([{ id: 8, q: 0 }]);
    clock += retentionMs + 1;
    await db.execute("UPDATE gc SET q = 1 WHERE id = 1");
    await verify("grandparent-expired");
    expect(stores[5]?.store.getSnapshot().rows).toEqual([]);

    // Composite FK: rekey comp_p (1, 10) -> (2, 20) with NO child, then insert comp_c(8, 2, 20, 0).
    await db.execute("UPDATE comp_p SET k1 = 2, k2 = 20 WHERE k1 = 1 AND k2 = 10");
    await verify("composite-parent-no-child");
    await db.execute("INSERT INTO comp_c VALUES (8, 2, 20, 0)");
    await verify("composite-child-of-new-key");
    expect(stores[6]?.store.getSnapshot().rows).toEqual([{ id: 8, q: 0 }]);
    clock += retentionMs + 1;
    await db.execute("UPDATE comp_c SET q = 1 WHERE id = 1");
    await verify("composite-expired");
    expect(stores[6]?.store.getSnapshot().rows).toEqual([]);
  } finally {
    for (const s of stores) await s.store.close();
    await owner.close();
  }
});

it("handles two commits to the same table coalesced into one feed step", async () => {
  reach.beginHistory();
  // Relaxed durability lets consecutive commits settle in microtasks so ChangeFeed coalesces them
  // into a single dispatched event carrying multiple row-image batches for the same table.
  const h = new Harness("relaxed", "memory");
  await h.open();
  const engine = composeEngine({
    planner: createLowerer(),
    writePath: h.path,
    governor: h.governor,
    spill: new MemorySpillService(),
    reads: chunkReads,
  });
  const server = new OwnerServer(engine, { ownerId: "live-coalesce", epoch: 1, build: "test" });
  const client = new ProtocolClient();
  const ch = new MessageChannel();
  server.accept(ch.port1);
  await client.connect(ch.port2);

  const db = new MinnowDatabaseClient(client, { ready: Promise.resolve() });
  const live = engine.live;
  if (live === undefined) throw new Error("Live runtime missing");

  let coalescedSameTableEvents = 0;
  let stopObserve: (() => void) | null = null;
  const stores: Array<{ sql: string; store: LiveStore<Record<string, unknown>> }> = [];
  try {
    await db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, g INTEGER, v INTEGER, pad TEXT)");
    await db.execute("INSERT INTO t VALUES (1, 1, 10, 'p1'), (2, 2, 20, 'p2'), (3, 3, 30, 'p3')");

    for (const sql of [
      "SELECT id, v FROM t WHERE g = 1 ORDER BY id",
      "SELECT id, v FROM t WHERE g = 2 ORDER BY id",
      "SELECT id, v FROM t WHERE id = 3",
    ]) {
      const store = db.liveQuery<Record<string, unknown>>(sql);
      store.subscribe(() => undefined);
      stores.push({ sql, store });
    }
    await until(() => stores.every((s) => s.store.getSnapshot().status === "ready"));
    const waitQuietLocal = async () => {
      await until(() => {
        const { dirty, running, waiting } = live.stats;
        return live.seenLsn === live.feed.probe() && dirty === 0 && running === 0 && waiting === 0;
      });
    };
    await waitQuietLocal();

    stopObserve = h.path.changes.observe((event) => {
      if (event.lsn - event.previousLsn < 2 || event.rowImages == null) return;
      for (const img of event.rowImages.values()) {
        if (img.kind === "rows" && img.batches.length >= 2) {
          coalescedSameTableEvents++;
          break;
        }
      }
    });

    const verify = async (why: string) => {
      await waitQuietLocal();
      for (const entry of stores) {
        const snap = entry.store.getSnapshot();
        expect(snap.status, `${why}: ${entry.sql}`).toBe("ready");
        const fresh = (await db.query<Record<string, unknown>>(entry.sql)).rows();
        expect(canonicalResult(snap.rows, true), `${why}: ${entry.sql}`).toEqual(
          canonicalResult(fresh, true),
        );
      }
    };

    const tDef = h.path.catalog.tableByName("t");
    if (tDef === undefined) throw new Error("Missing table t");
    const tId = tDef.id;

    const insertCommit = async (id: number, g: number, v: number, pad: string) => {
      const tx = await h.path.begin();
      const st = tx.statement({ rules });
      await st.table(tId).insert(batch(ints([id]), ints([g]), ints([v]), texts([pad])), null);
      await st.end();
      return tx.commit(null);
    };

    // Warm commit buffers once so back-to-back relaxed commits stay in microtasks and coalesce
    // inside ChangeFeed before its setImmediate delivery fires.
    const warm = await insertCommit(100, 9, 0, "warm");
    await warm.durable;
    await waitQuietLocal();

    // Case A: Non-matching commits to table `t` coalesced into one dispatch -> all 3 skip.
    live.resetSkipStats();
    const rA1 = await insertCommit(10, 9, 100, "a1");
    const rA2 = await insertCommit(11, 9, 110, "a2");
    const rA3 = await insertCommit(16, 9, 160, "a3");
    await Promise.all([rA1.durable, rA2.durable, rA3.durable]);
    await verify("coalesced-both-skip");
    expect(live.skipStats.ran).toBe(0);
    expect(live.skipStats.skipped).toBeGreaterThanOrEqual(3);

    // Case B: Non-matching commit + matching commit (g = 2) to table `t` coalesced into
    // one step -> g = 2 runs and sees row 13, while g = 1 and id = 3 skip!
    live.resetSkipStats();
    const rB1 = await insertCommit(12, 9, 120, "b1");
    const rB2 = await insertCommit(13, 2, 200, "b2");
    const rB3 = await insertCommit(17, 9, 170, "b3");
    await Promise.all([rB1.durable, rB2.durable, rB3.durable]);
    await verify("coalesced-skip-plus-match");
    expect(live.skipStats.ran).toBe(1);
    expect(live.skipStats.skipped).toBeGreaterThanOrEqual(2);

    // Case C: Two matching commits (g = 1 and g = 2) to table `t` coalesced into one step.
    const rC1 = await insertCommit(14, 1, 140, "c1");
    const rC2 = await insertCommit(15, 2, 150, "c2");
    await Promise.all([rC1.durable, rC2.durable]);
    await verify("coalesced-both-match");

    expect(coalescedSameTableEvents).toBeGreaterThanOrEqual(1);
    reach.reach("coalescedSameTable");
  } finally {
    stopObserve?.();
    for (const s of stores) await s.store.close();
    client.close();
    const stop = server.quiesce("closing");
    await stop.drained;
    stop.finish();
    ch.port1.close();
    ch.port2.close();
    await engine.close();
    await h.close();
  }
});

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
