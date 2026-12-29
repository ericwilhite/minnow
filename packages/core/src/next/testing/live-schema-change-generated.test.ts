/**
 * Live queries that take most of the live share, while tables and indexes are made and dropped.
 *
 * Law (site docs, live queries: a live query shows the rows of the newest commit, or says why it
 * cannot): when all is quiet, each shows what the same ordinary query returns, or an error that a
 * fresh live query gives too. A schema change makes every query plan again: that is no change of
 * its rows, and must not cost it the room it had.
 */
import { afterAll, expect, it, vi } from "vitest";
import { until as pollUntil } from "../async.test-support.js";
import { createReach } from "../../testing/reach.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import { publicOwner } from "./public-owner.test.fixture.js";

vi.setConfig({ testTimeout: 180_000 });

const CHANGES = [
  "another table made",
  "a column added",
  "an index made",
  "its table dropped and made again",
] as const;
const reach = createReach("live queries beside schema changes", [
  ...CHANGES,
  "schema change beside a result larger than half of the share",
  "several of them at once",
  "a result too large before the change, and small after it",
  "rows of many short columns",
]);
afterAll(() => reach.assertReached());

const CAP = 40 << 20;
/** The live share, about. */
const SHARE = (CAP * 7) / 8 / 4;
/** Rows of this many text columns this wide, and what one takes in a result, about. */
const SHAPES = [
  { columns: 75, width: 7, bytes: 2_350, many: true },
  { columns: 3, width: 700, bytes: 2_150, many: false },
] as const;

type Rows = ReadonlyArray<Readonly<Record<string, unknown>>>;
/** Whatever the order of the names: rows that stay the same keep theirs. */
const sameRows = (shown: Rows, rows: Rows | null) =>
  shown.length === rows?.length &&
  shown.every((row, at) => {
    const other = rows[at] ?? {},
      names = Object.keys(row);
    return (
      names.length === Object.keys(other).length &&
      names.every((name) => name in other && row[name] === other[name])
    );
  });

for (const seed of seedsFor(
  "next-live-schema-change",
  Array.from({ length: 12 }, (_, at) => 0xdd100 + at),
))
  it(`they follow their tables (seed ${String(seed)})`, async () => {
    reach.beginHistory();
    const random = mulberry32(seed);
    const int = (n: number) => Math.floor(random() * n);
    const { columns, width, bytes, many } = SHAPES[seed % 2] ?? SHAPES[0];
    if (many) reach.reach("rows of many short columns");
    const owner = await publicOwner({ capBytes: CAP });
    const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
    const live = owner.engine.live ?? expect.unreachable("no live runtime");
    const names = Array.from({ length: columns }, (_, at) => `c${String(at)}`);
    const insert = async (from: number, to: number) => {
      for (let at = from; at <= to; at += 500)
        await db.execute(
          `INSERT INTO t (id, ${names.join(", ")})
           SELECT i, ${names.map((_, n) => `rpad('v' || (i * ${String(n + 1)}), ${String(width)}, 'x')`).join(", ")}
           FROM generate_series(${String(at)}, ${String(Math.min(to, at + 499))}) g(i)`,
        );
    };
    const create = () =>
      db.execute(
        `CREATE TABLE t (id INTEGER PRIMARY KEY, extra INTEGER, ${names.map((name) => `${name} TEXT`).join(", ")})`,
      );
    // Most of the share, or well beyond it.
    const tooLarge = Math.floor(seed / 2) % 2 === 1;
    const most = Math.floor((SHARE / bytes) * (tooLarge ? 2.2 : 0.88 + 0.07 * random()));
    let rows = most;
    try {
      await create();
      await insert(1, rows);
      const count = 1 + int(3);
      const stores = Array.from({ length: count }, (_, at) => {
        // Two large ones have the room in turn.
        const limit = at === 0 || (at === 1 && !many) ? most - 10 * at : 40 * at;
        const sql = `SELECT * FROM t WHERE extra IS NULL ORDER BY id LIMIT ${String(limit)}`;
        const store = db.liveQuery(sql, []);
        store.subscribe(() => undefined);
        return { sql, store };
      });
      if (count > 1 && !many) reach.reach("several of them at once");
      const quiet = () => {
        const { dirty, running, waiting } = live.stats;
        return dirty + running + waiting === 0 && live.seenLsn === live.feed.probe();
      };
      const codeOf = (store: (typeof stores)[number]["store"]) => {
        const now = store.getSnapshot();
        return now.status === "error" ? (now.error as { code?: unknown }).code : null;
      };
      const holds = async (after: string) => {
        const codes = [];
        for (const { sql, store } of stores) {
          const rows = await db.query(sql).then(
            (result) => result.rows(),
            () => null,
          );
          const right = () => {
            const { status, rows: shown } = store.getSnapshot();
            return status === "ready" && sameRows(shown, rows);
          };
          const wrong = () => {
            const now = store.getSnapshot();
            const said = now.status === "error" ? `: ${String(now.error)}` : "";
            return `${now.status} with ${String(now.rows.length)} rows after ${after}${said}`;
          };
          await pollUntil(
            () => right() || (quiet() && store.getSnapshot().status === "error"),
            25_000,
            10,
          ).catch(() => expect.unreachable(wrong()));
          if (!right()) {
            const fresh = db.liveQuery(sql, []);
            fresh.subscribe(() => undefined);
            await pollUntil(() => fresh.getSnapshot().status !== "loading", 25_000, 10);
            const code = codeOf(fresh);
            await fresh.close();
            // It may be on its way out of an error that was right before.
            await pollUntil(
              () => right() || (code !== null && codeOf(store) === code),
              25_000,
              10,
            ).catch(() => expect.unreachable(`${wrong()}, and a fresh one ${String(code)}`));
          }
          codes.push(codeOf(store));
        }
        return codes[0];
      };
      await holds("the first run");
      for (let step = 0; step < 3; step++) {
        const change = CHANGES[(seed + step) % CHANGES.length] ?? CHANGES[0];
        const share = (rows * bytes) / SHARE;
        if (change === "another table made")
          await db.execute(`CREATE TABLE u${String(step)} (a INTEGER)`);
        else if (change === "a column added")
          await db.execute(`ALTER TABLE t ADD COLUMN z${String(step)} INTEGER`);
        else if (change === "an index made")
          await db.execute(`CREATE INDEX i${String(step)} ON t (c${String(step)})`);
        else {
          await db.execute("DROP TABLE t");
          if (random() < 0.5) await pollUntil(quiet, 25_000, 5);
          await create();
          await insert(1, rows);
        }
        reach.reach(change);
        if (share > 0.5 && share < 1)
          reach.reach("schema change beside a result larger than half of the share");
        // Whether or not it has run again since.
        if (random() < 0.5) await holds(change);
        if (step === 0 && !tooLarge) {
          await db.execute("UPDATE t SET c1 = 'other' WHERE id % 100 = 1");
        } else {
          rows = Math.floor(rows * (tooLarge ? 0.05 + 0.3 * random() : 0.9));
          await db.execute("DELETE FROM t WHERE id > $1", [rows]);
          if (tooLarge && step === 0)
            reach.reach("a result too large before the change, and small after it");
        }
        await holds(`${change} and a write`);
      }
      for (const { store } of stores) await store.close();
    } finally {
      await owner.close();
    }
    expect(owner.core.harness.governor.usedBytes).toBe(0);
  });
