/**
 * Live queries follow every committed change their statement can read.
 *
 * Law: extensions/live-queries.mdx. When any tab commits a change to a table a query reads, its
 * subscribers get the new result; keyed stores keep the object of a row that did not change, and
 * their `patch` rebuilds the rows from the previous snapshot. So after each commit, every live
 * result equals the same statement run afresh, whatever way the statement reads the table and
 * whatever way the commit reached it: a trigger body, a cascade, a rekey, a schema change.
 *
 * And they hear of nothing else (the same page, "When a result does not change"): after a commit or
 * a `refresh()` that leaves a result as it was, the store has the same snapshot and told nobody.
 */
import { afterAll, expect, it, vi } from "vitest";
import { createReach } from "../../testing/reach.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import { sameLiveValue } from "../live/rows.js";
import { ProtocolClient } from "../owner/client.js";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import type { LiveStore } from "../owner/live-store.js";
import { publicOwner } from "./public-owner.test.fixture.js";

vi.setConfig({ testTimeout: 120_000 });

/** Every keyed shape has `id`; the other columns are only compared. */
interface LiveRow {
  readonly id: number;
}

/** `$1` is always the text 'open'. */
const SHAPES: Readonly<Record<string, string>> = {
  "key lookup": "SELECT id, status, total FROM o WHERE id = 5",
  "key set": "SELECT id, total FROM o WHERE id IN (1, 2, 3) ORDER BY id",
  "parameter filter": "SELECT id, cust, total FROM o WHERE status = $1 ORDER BY id",
  "top rows": "SELECT id, total FROM o ORDER BY total DESC, id LIMIT 4",
  "offset window": "SELECT id, total FROM o ORDER BY total, id LIMIT 3 OFFSET 2",
  aggregate: "SELECT count(*) AS n, sum(total) AS s, avg(total) AS a, max(total) AS m FROM o",
  having: "SELECT cust, sum(total) AS s FROM o GROUP BY cust HAVING sum(total) > 20 ORDER BY cust",
  join: "SELECT o.id, c.name, o.total FROM o JOIN c ON c.id = o.cust ORDER BY o.id",
  "left join": "SELECT o.id, c.name FROM o LEFT JOIN c ON c.id = o.cust ORDER BY o.id",
  // The later of two columns with one name gives the value of the row's field.
  "two columns of one name": `SELECT o.id, o.status AS label, c.name || ' of the customers' AS label
    FROM o LEFT JOIN c ON c.id = o.cust ORDER BY o.id`,
  "grouped join":
    "SELECT c.name, count(*) AS n FROM o JOIN c ON c.id = o.cust GROUP BY c.name ORDER BY c.name",
  distinct: "SELECT DISTINCT status FROM o ORDER BY status",
  "IN subquery":
    "SELECT id FROM o WHERE cust IN (SELECT id FROM c WHERE tier = 'gold') ORDER BY id",
  "NOT EXISTS":
    "SELECT id FROM c WHERE NOT EXISTS (SELECT 1 FROM o WHERE o.cust = c.id) ORDER BY id",
  "scalar subquery":
    "SELECT id, (SELECT count(*) FROM g WHERE g.oid = o.id) AS n FROM o ORDER BY id",
  "table named only in a subquery": "SELECT (SELECT max(w) FROM g) AS w",
  CTE: "WITH big AS (SELECT * FROM o WHERE total > 10) SELECT id, total FROM big ORDER BY id",
  "set operation": "SELECT id FROM o UNION SELECT id FROM c ORDER BY id",
  "window function":
    "SELECT id, row_number() OVER (ORDER BY total DESC, id) AS rn FROM o ORDER BY id",
  star: "SELECT * FROM o ORDER BY id",
  view: "SELECT * FROM chosen ORDER BY id",
  "view over a view": "SELECT count(*) AS n, sum(total) AS s FROM chosen_gold",
  "cascaded child": "SELECT id, oid, w FROM g ORDER BY id",
  "table a trigger writes":
    "SELECT oid, count(*) AS n, sum(w) AS s FROM audit GROUP BY oid ORDER BY oid",
};

/** Changes to nothing a live statement reads, so no subscriber may hear of them. */
const SILENT = ["rolled back", "unrelated table", "compact"] as const;
const LOUD = [
  "insert",
  "batch insert",
  "upsert",
  "update by key",
  "update by predicate",
  "update of a column few select",
  "update to the same values",
  "batch update",
  "delete by key",
  "delete by predicate",
  "rekey with cascade",
  "delete a referenced parent",
  "truncate",
  "several statements in one transaction",
  "savepoint rolled back, rest committed",
  "view replaced",
  "column added",
  "column dropped",
  "reindex",
] as const;
const reach = createReach("live queries generated", [
  ...SILENT,
  ...LOUD,
  "row kept by a patch",
  "row moved by a patch",
  "commit from the other tab",
  "own decoder",
  "patched row with two columns of one name",
  "result kept by a commit to its table",
  "result kept by a refresh",
]);
/** They commit more than once, so a result can change and change back. */
const SEVERAL_COMMITS: readonly string[] = ["delete a referenced parent", "column dropped"];
afterAll(() => reach.assertReached());

/** Another tab on the owner. */
async function tab(owner: Awaited<ReturnType<typeof publicOwner>>) {
  const client = new ProtocolClient();
  const channel = new MessageChannel();
  owner.server.accept(channel.port2);
  await client.connect(channel.port1);
  return new MinnowDatabaseClient(client, { ready: Promise.resolve() });
}

interface Watched {
  readonly name: string;
  readonly sql: string;
  readonly params: readonly string[];
  readonly store: LiveStore<LiveRow>;
  /** The keyed rows rebuilt from patches alone. */
  replica: readonly LiveRow[];
  notified: number;
}

const settled = async (check: () => void) => vi.waitFor(check, { timeout: 15_000, interval: 2 });

for (const seed of seedsFor("next-live-queries-generated", [0x11fe01, 0x11fe02, 0x11fe03])) {
  it(`every live result equals a fresh read after every commit (seed ${String(seed)})`, async () => {
    reach.beginHistory();
    const random = mulberry32(seed);
    const int = (n: number) => Math.floor(random() * n);
    const owner = await publicOwner();
    const tabs = [await tab(owner), await tab(owner)] as const;
    const [db] = tabs;
    const watched: Watched[] = [];
    try {
      for (const sql of [
        "CREATE TABLE c (id INTEGER PRIMARY KEY, name TEXT NOT NULL, tier TEXT)",
        `CREATE TABLE o (id INTEGER PRIMARY KEY, status TEXT NOT NULL, total INTEGER NOT NULL, note TEXT,
          cust INTEGER REFERENCES c (id) ON DELETE SET NULL ON UPDATE CASCADE)`,
        `CREATE TABLE g (id INTEGER PRIMARY KEY, w INTEGER NOT NULL,
          oid INTEGER REFERENCES o (id) ON DELETE CASCADE ON UPDATE CASCADE)`,
        "CREATE TABLE audit (oid INTEGER, w INTEGER)",
        "CREATE TABLE unrelated (id INTEGER)",
        "CREATE INDEX o_total ON o (total)",
        `CREATE TRIGGER log AFTER INSERT ON o
          BEGIN INSERT INTO audit VALUES (NEW.id, NEW.total); END`,
        "CREATE VIEW chosen AS SELECT id, total, cust FROM o WHERE total > 5",
        `CREATE VIEW chosen_gold AS
          SELECT h.id, h.total FROM chosen h JOIN c ON c.id = h.cust WHERE c.tier = 'gold'`,
        `INSERT INTO c SELECT i, 'c' || i, CASE i % 2 WHEN 0 THEN 'gold' END
          FROM generate_series(1, 5) i`,
        `INSERT INTO o SELECT i, CASE i % 2 WHEN 0 THEN 'open' ELSE 'paid' END, i * 7 % 30, 'a', i % 5 + 1
          FROM generate_series(1, 12) i`,
        "INSERT INTO g SELECT i, i, i % 12 + 1 FROM generate_series(1, 12) i",
      ])
        await db.execute(sql);

      for (const [name, sql] of Object.entries(SHAPES)) {
        const params = sql.includes("$1") ? ["open"] : [];
        const keyed = /^SELECT (?:o\.)?(?:id\b|\* FROM (?:o|chosen)\b)/u.test(sql);
        const decodes = random() < 0.3;
        if (decodes) reach.reach("own decoder");
        const store: LiveStore<LiveRow> = db.liveQuery<LiveRow>(sql, params, {
          ...(keyed ? { key: "id" as const } : {}),
          ...(decodes ? { decode: (result) => result.rows() } : {}),
        });
        const one: Watched = { name, sql, params, store, replica: [], notified: 0 };
        store.subscribe(() => {
          const now = store.getSnapshot();
          if (now.status !== "ready") return;
          one.notified++;
          if (!keyed) return;
          const { patch } = now;
          if (patch === undefined) throw new Error("A keyed snapshot has a patch");
          if (patch.type === "reset") one.replica = patch.rows;
          else {
            const before = one.replica;
            const next: LiveRow[] = [];
            for (const [at, from] of patch.retained.entries()) {
              const kept = before[from];
              if (kept !== undefined) {
                next[at] = kept;
                reach.reach(from === at ? "row kept by a patch" : "row moved by a patch");
              }
            }
            for (const { index, row } of patch.changedRows) next[index] = row;
            if (name === "two columns of one name" && patch.changedRows.length > 0 && !decodes)
              reach.reach("patched row with two columns of one name");
            one.replica = next;
          }
          // The same objects, not only equal rows: a kept row is the row a list already shows.
          expect(one.replica.length, name).toBe(now.rows.length);
          expect(
            now.rows.every((row, at) => row === one.replica[at]),
            name,
          ).toBe(true);
        });
        watched.push(one);
      }
      const current = async (after: string) => {
        for (const one of watched) {
          const read = await db.query<LiveRow>(one.sql, one.params);
          const fresh = read.rows();
          await settled(() => {
            expect(one.store.getSnapshot(), `${one.name} after ${after}`).toMatchObject({
              status: "ready",
              rows: fresh,
            });
            expect(one.store.getSnapshot().rows).toHaveLength(fresh.length);
            expect(one.store.getSnapshot().result?.tuples()).toEqual(read.tuples());
          });
        }
      };
      /** Every commit so far has been read by the live runtime and acknowledged by the page. */
      const quiet = async () =>
        settled(() => {
          const live = owner.engine.live;
          expect(live?.seenLsn).toBe(live?.feed.probe());
          expect(live?.stats).toMatchObject({ dirty: 0, running: 0, waiting: 0 });
        });
      await current("subscribing");

      let nextId = 100;
      let flag = false;
      const anyOrder = async () => {
        const ids = (await db.query<{ id: number }>("SELECT id FROM o")).rows();
        return ids[int(ids.length)]?.id ?? 0;
      };
      const row = () => ({
        id: nextId++,
        status: ["open", "paid", "void"][int(3)] ?? "open",
        total: int(30),
        cust: null,
      });
      const change = async (kind: (typeof LOUD | typeof SILENT)[number], by: typeof db) => {
        const id = String(await anyOrder());
        const n = String(int(30));
        switch (kind) {
          case "insert":
            return by.execute(
              `INSERT INTO o (id, status, total) VALUES (${String(nextId++)}, 'open', ${n})`,
            );
          case "batch insert":
            return by.insert("o", [row(), row(), row()]);
          case "upsert":
            return by.execute(
              `INSERT INTO o (id, status, total) VALUES (${id}, 'paid', ${n}), (${String(nextId++)}, 'void', ${n})
               ON CONFLICT (id) DO UPDATE SET status = excluded.status, total = excluded.total`,
            );
          case "update by key":
            return by.execute(`UPDATE o SET total = ${n} WHERE id = ${id}`);
          case "update by predicate":
            return by.execute("UPDATE o SET total = total + 3 WHERE status = 'open'");
          case "update of a column few select":
            return by.execute(`UPDATE o SET note = note || '${n}' WHERE id % 3 = ${id} % 3`);
          case "update to the same values":
            return by.execute("UPDATE o SET total = total, status = status WHERE id % 2 = 0");
          case "batch update":
            return by.update("o", [{ id: Number(id), status: "open", total: int(30) }]);
          case "delete by key":
            return by.execute(`DELETE FROM o WHERE id = ${id}`);
          case "delete by predicate":
            return by.execute(`DELETE FROM o WHERE status = 'void' AND total < ${n}`);
          case "rekey with cascade":
            return by.execute(`UPDATE o SET id = ${String(nextId++)} WHERE id = ${id}`);
          case "delete a referenced parent":
            await by.execute(`INSERT INTO c VALUES (${String(nextId++)}, 'new', 'gold')`);
            return by.execute(
              `DELETE FROM c WHERE id = (SELECT min(cust) FROM o WHERE cust IS NOT NULL)`,
            );
          case "truncate":
            return by.execute("TRUNCATE audit");
          case "several statements in one transaction":
            return by.transaction(async (tx) => {
              await tx.execute(`UPDATE o SET total = 29 WHERE id = ${id}`);
              await tx.insert("g", [{ id: nextId++, w: int(9), oid: Number(id) }]);
              await tx.execute(`UPDATE c SET tier = 'gold', name = 'n${n}' WHERE id % 2 = 1`);
            });
          case "savepoint rolled back, rest committed":
            return by.transaction(async (tx) => {
              await tx.execute(`UPDATE o SET status = 'open' WHERE id = ${id}`);
              await tx.execute("SAVEPOINT s");
              await tx.execute("DELETE FROM o");
              await tx.execute("ROLLBACK TO SAVEPOINT s");
            });
          case "view replaced":
            return by.execute(
              `CREATE OR REPLACE VIEW chosen AS SELECT id, total, cust FROM o WHERE total > ${n}`,
            );
          case "column added":
            if (flag) return;
            flag = true;
            return by.execute("ALTER TABLE o ADD COLUMN flag INTEGER DEFAULT 7");
          case "column dropped":
            if (!flag) await by.execute("ALTER TABLE o ADD COLUMN flag INTEGER DEFAULT 7");
            flag = false;
            return by.execute("ALTER TABLE o DROP COLUMN flag");
          case "rolled back":
            return by
              .transaction(async (tx) => {
                await tx.execute("DELETE FROM o");
                await tx.execute("UPDATE c SET name = 'gone'");
                throw new RangeError("undo");
              })
              .catch((error: unknown) => {
                expect(error).toBeInstanceOf(RangeError);
              });
          case "unrelated table":
            return by.execute(`INSERT INTO unrelated VALUES (${n})`);
          case "compact":
            return by.compact();
          case "reindex":
            return by.reindex("o");
        }
      };
      // Every kind once in a random order, then a random mix.
      const kinds: Array<(typeof LOUD | typeof SILENT)[number]> = [...LOUD, ...SILENT]
        .map((kind) => ({ kind, at: random() }))
        .sort((a, b) => a.at - b.at)
        .map(({ kind }) => kind);
      for (let step = 0; step < 16; step++) kinds.push(LOUD[int(LOUD.length)] ?? "insert");
      for (const kind of kinds) {
        const other = random() < 0.5;
        const silent = (SILENT as readonly string[]).includes(kind);
        await quiet();
        const before = watched.map((one) => ({
          notified: one.notified,
          snapshot: one.store.getSnapshot(),
        }));
        const unheard = (after: string, all: boolean) => {
          for (const [at, one] of watched.entries()) {
            const then = before[at];
            const now = one.store.getSnapshot();
            // The whole result: `snapshot.result` also has the value that a later
            // column of the same name hides from the row.
            const kept =
              sameLiveValue(now.rows, then?.snapshot.rows) &&
              sameLiveValue(now.result?.tuples(), then?.snapshot.result?.tuples());
            if (all) expect(kept, `${one.name} after ${after}`).toBe(true);
            if (!kept) continue;
            expect(now, `${one.name} after ${after}`).toBe(then?.snapshot);
            expect(one.notified, `${one.name} after ${after}`).toBe(then?.notified);
            if (!all) reach.reach("result kept by a commit to its table");
          }
        };
        await change(kind, tabs[other ? 1 : 0]);
        reach.reach(kind);
        if (other) reach.reach("commit from the other tab");
        await current(kind);
        await quiet();
        if (!SEVERAL_COMMITS.includes(kind)) unheard(kind, silent);
        if (random() < 0.8) continue;
        const shown = watched.map((one) => ({
          notified: one.notified,
          snapshot: one.store.getSnapshot(),
        }));
        await Promise.all(watched.map((one) => one.store.refresh()));
        for (const [at, one] of watched.entries()) {
          expect(one.store.getSnapshot(), `${one.name} after refresh`).toBe(shown[at]?.snapshot);
          expect(one.notified, `${one.name} after refresh`).toBe(shown[at]?.notified);
        }
        reach.reach("result kept by a refresh");
      }
    } finally {
      await Promise.all(watched.map((one) => one.store.close()));
      for (const one of tabs) await one.close();
      await owner.close();
    }
  });
}
