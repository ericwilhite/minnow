/**
 * Seventeen to twenty different statements at once, over and over, at 22 and 32 MB.
 *
 * Law (next/README.md, "Holder priority"): every statement ends, with its answer or with 53200, and
 * a refused one changed nothing. When they have all ended an idle writer keeps nothing that only
 * a flush returns: no frozen memtable and no pending index build (write/engine.ts
 * `#publishableEntries`: a flush is found whenever one exists).
 *
 * testing/mixed-load-pressure.test.ts keeps one load of four sessions. This one mixes every kind of
 * statement, and each case has transactions that replace indexes twice: the review of 2026-12-23
 * found that rows of such tables were never flushed, and that a plain query then hung.
 */
import { afterAll, expect, it, vi } from "vitest";
import { createReach, MIXED_CROWD_REACH } from "../../testing/reach.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import { ProtocolClient } from "../owner/client.js";
import { publicOwner } from "./public-owner.test.fixture.js";

vi.setConfig({ testTimeout: 240_000 });

const SUITE = "mixed crowd pressure";
const reach = createReach(SUITE, MIXED_CROWD_REACH);
const ROWS = 6_000;
/** Loads of a case, each with statements of its own. A later write can free what one leaves. */
const LOADS = 4;
/** How long a load starts new statements for. */
const LOAD_MS = 1_000;
/** The longest a flush is held up by slow storage. */
const SLOW_FLUSH_MS = 1_000;
const NOTHING_ENDS_MS = 45_000;
const pause = (ms: number) => new Promise<void>((resolve) => setTimeout(resolve, ms));
/** Thrown inside a transaction to roll it back. */
class RolledBack extends Error {}

/** Refusals for memory without SQLSTATE 53200 yet, as in testing/mixed-load-pressure.test.ts. */
const UNTYPED_REFUSALS: Readonly<Record<string, string>> = {
  "group by key": "HashHeadroomError",
  "group by two": "HashHeadroomError",
  check: "ParseBudgetError",
};

const WIDE =
  "SELECT g, CASE WHEN g % 9 = 0 THEN NULL ELSE md5(g::text) || repeat('y', g % 700) END, g % 100";

type Row = Record<string, unknown>;

function databaseOf(client: ProtocolClient): MinnowDatabaseClient {
  return new MinnowDatabaseClient(client, {
    ready: Promise.resolve(),
    status: () => "ready",
    subscribeStatus: () => () => undefined,
    close: () => Promise.resolve(),
  });
}

/** The rows the statements must leave. */
function rowModel() {
  return {
    /** `n` of every row of `t`. */
    rows: new Map(Array.from({ length: ROWS }, (_, k) => [k + 1, (k + 1) % 100])),
    /** How often every row of `d` and `u` was updated. */
    small: { d: 0, u: 0 },
    /** The first id of `t` not used yet. */
    next: ROWS + 1,
  };
}
type Model = ReturnType<typeof rowModel>;
type Step = keyof ReturnType<typeof crowd>;

/** The statements of one session, made from the case's random numbers. */
function crowd(db: MinnowDatabaseClient, model: Model, random: () => number) {
  const { rows, small } = model;
  const anyId = () => 1 + Math.floor(random() * ROWS);
  const query = (sql: string) => async () => {
    await db.query(sql);
  };
  /**
   * Drops each table's index and creates it again, twice: in one transaction or in two, with the
   * rows changed before a replacement or not. A build with no later row is one only the flush of
   * another table can publish.
   */
  const replaceTwice = (tables: ReadonlyArray<"d" | "u">) => async () => {
    const twice = async (times: number) => {
      const changes = Array.from({ length: times }, () => random() < 0.3);
      await db.transaction(async (tx) => {
        for (const change of changes)
          for (const table of tables) {
            await tx.execute(`DROP INDEX ${table}_k`);
            if (change) await tx.execute(`UPDATE ${table} SET n = n + 1`);
            await tx.execute(`CREATE INDEX ${table}_k ON ${table} (k, n)`);
          }
      });
      for (const table of tables) small[table] += changes.filter(Boolean).length;
    };
    if (random() < 0.5) {
      await twice(2);
      reach.reach("indexes replaced twice in one transaction");
    } else {
      await twice(1);
      await twice(1);
      reach.reach("indexes replaced in two transactions");
    }
  };
  const steps = {
    update: async () => {
      const id = anyId();
      await db.execute("UPDATE t SET n = n + 1 WHERE id = $1", [id]);
      const n = rows.get(id);
      if (n !== undefined) rows.set(id, n + 1);
    },
    delete: async () => {
      const id = anyId();
      await db.execute("DELETE FROM t WHERE id = $1", [id]);
      rows.delete(id);
    },
    "update many": async () => {
      await db.execute("UPDATE t SET k = k || 'z' WHERE id % 40 = $1", [anyId() % 40]);
    },
    "replace d and u": replaceTwice(["d", "u"]),
    "update small": async () => {
      const table = random() < 0.5 ? "d" : "u";
      await db.execute(`UPDATE ${table} SET n = n + 1`);
      small[table]++;
    },
    "replace d": replaceTwice(["d"]),
    "replace u": replaceTwice(["u"]),
    "replace t": async () => {
      await db.transaction(async (tx) => {
        await tx.execute("DROP INDEX t_n");
        await tx.execute("CREATE INDEX t_n ON t (n, k)");
      });
      reach.reach("an index of the large table replaced");
    },
    // Many rows staged and gone again: deleted in the same transaction, or rolled back.
    transaction: async () => {
      const from = model.next,
        undo = random() < 0.5;
      model.next += 2_100;
      const work = db.transaction(async (tx) => {
        for (let k = 0; k < 3; k++)
          await tx.execute(
            `INSERT INTO t ${WIDE} FROM generate_series(${String(from + k * 700)}, ${String(from + k * 700 + 699)}) s(g)`,
          );
        await tx.query("SELECT n, count(*) FROM t GROUP BY n");
        if (undo) throw new RolledBack();
        await tx.execute("DELETE FROM t WHERE id >= $1 AND id < $2", [from, from + 2_100]);
      });
      await work.catch((error: unknown) => {
        if (!(error instanceof RolledBack)) throw error;
      });
      reach.reach(undo ? "a large transaction rolled back" : "a large transaction committed");
    },
    "group by key": query("SELECT k, count(*) AS c FROM t GROUP BY k ORDER BY k DESC"),
    "group by two": query("SELECT n, k, count(*) AS c FROM t GROUP BY n, k ORDER BY 1, 2"),
    "group by number": query("SELECT n, count(*), sum(id) FROM t GROUP BY n"),
    percentile: query(
      "SELECT n, percentile_cont(0.5) WITHIN GROUP (ORDER BY id) FROM t GROUP BY n",
    ),
    join: query("SELECT a.k FROM t a JOIN t b ON a.k = b.k ORDER BY a.n, a.k"),
    star: query("SELECT d.k, count(*) FROM t JOIN d ON t.n = d.id GROUP BY d.k"),
    sort: query("SELECT id, k FROM t ORDER BY k DESC, id"),
    cursor: async () => {
      let read = 0;
      for await (const row of db.cursor("SELECT id, k, n FROM t ORDER BY k, id")) {
        void row;
        if (++read % 500 === 0) await pause(5);
        if (read === 3_000) break;
      }
    },
    "open cursor": async () => {
      for await (const row of db.cursor(
        "SELECT a.id, b.k FROM t a JOIN t b ON a.id = b.id ORDER BY b.k",
      )) {
        void row;
        await pause(700);
        break;
      }
      reach.reach("a cursor held its memory while others waited");
    },
    "live query": async () => {
      const live = db.liveQuery("SELECT n, count(*) AS c FROM t GROUP BY n");
      const stop = live.subscribe(() => undefined);
      await pause(300);
      stop();
      await live.close();
    },
    check: async () => {
      expect((await db.checkIntegrity()).issues).toEqual([]);
    },
    reindex: async () => {
      await db.reindex("t", random() < 0.5 ? "t_k" : "t_n");
      reach.reach("a reindex finished");
    },
    compact: async () => {
      await db.compact();
      reach.reach("a compaction finished");
    },
  };
  return steps;
}

const seeds = seedsFor(SUITE, [1, 2, 3]);
it.each([22, 32].flatMap((cap) => seeds.map((seed) => [cap, seed] as const)))(
  "every statement ends, and the idle writer keeps nothing, at %i MB (seed %i)",
  async (cap, seed) => {
    reach.beginHistory();
    const random = mulberry32(seed * 977 + cap);
    let loading = false;
    const owner = await publicOwner({
      capBytes: cap * 1024 * 1024,
      memtableRows: 512,
      tuning: {
        // Slow storage: several replacements commit while one flush is under way.
        beforeFlushPublish: async () => {
          if (loading && random() < 0.5) await pause(random() * SLOW_FLUSH_MS);
        },
      },
    });
    const db = databaseOf(owner.client);
    const { path, governor } = owner.core.harness;
    await db.execute("CREATE TABLE t (id INT PRIMARY KEY, k TEXT, n INT)");
    await db.execute(`INSERT INTO t ${WIDE} FROM generate_series(1, ${String(ROWS)}) s(g)`);
    await db.execute("CREATE INDEX t_k ON t (k)");
    await db.execute("CREATE INDEX t_n ON t (n, k)");
    for (const table of ["d", "u"]) {
      await db.execute(`CREATE TABLE ${table} (id INT PRIMARY KEY, k TEXT, n INT)`);
      await db.execute(
        `INSERT INTO ${table} SELECT g, '${table}' || g, 0 FROM generate_series(1, 100) s(g)`,
      );
      await db.execute(`CREATE INDEX ${table}_k ON ${table} (k, n)`);
    }
    await path.quiesce();

    const model = rowModel();
    const names = Object.keys(crowd(db, model, random)) as Step[];
    const pick = () => names[Math.floor(random() * names.length)] ?? "update";
    const mix = () => {
      const sessions: Step[] = ["replace d and u", "replace d", "replace u", "update small"];
      const count = 17 + Math.floor(random() * 4);
      while (sessions.length < count) sessions.push(pick());
      return sessions;
    };

    const running = new Map<number, string>();
    let ended = 0,
      over = false;
    /**
     * Each session is a client of its own, as in a tab of its own. On one client a write that waits
     * for a transaction also holds back every request 256 or more after it (owner/sequence.ts,
     * "Window"), the transaction's own next statement too, and then both wait until the
     * transaction's idle timeout. That is not a matter of memory, so it is not tested here.
     */
    const clients: ProtocolClient[] = [];
    const connect = async () => {
      const { port1, port2 } = new MessageChannel();
      owner.server.accept(port2);
      const client = new ProtocolClient();
      clients.push(client);
      await client.connect(port1);
      return databaseOf(client);
    };
    const loop = async (name: Step, session: number) => {
      const steps = crowd(await connect(), model, random);
      const until = Date.now() + LOAD_MS;
      while (Date.now() < until && !over) {
        running.set(session, name);
        try {
          await steps[name]();
        } catch (error) {
          const { name: kind, sqlState } = error as Error & { sqlState?: string };
          if (sqlState !== "53200" && kind !== UNTYPED_REFUSALS[name])
            throw new Error(`${name} failed`, { cause: error });
          reach.reach("a statement refused for memory");
        } finally {
          running.delete(session);
          ended++;
        }
        await pause(1);
      }
    };
    let fail: (error: Error) => void = () => undefined;
    const failed = new Promise<never>((_, reject) => {
      fail = reject;
    });
    failed.catch(() => undefined);
    let seen = -1;
    const watch = setInterval(() => {
      if (ended === seen)
        fail(
          new Error(
            `Nothing ended for ${String(NOTHING_ENDS_MS)} ms. Running: ${[...running.values()].join(", ")}. ` +
              `${String(path.stats().frozenMemtables)} frozen memtables, ` +
              `${String(path.pendingIndexBuilds)} pending index builds, ` +
              `${String(governor.usedBytes)} bytes used`,
          ),
        );
      seen = ended;
    }, NOTHING_ENDS_MS);
    let finished = false;
    const checkNothingLeft = async (sessions: readonly Step[]) => {
      await path.quiesce();
      for (let round = 0; round < 4 && (await path.reclaimIdleForRetry()); round++);
      expect(path.failure).toBeNull();
      const { frozenMemtables } = path.stats();
      expect(
        { frozenMemtables, pendingIndexBuilds: path.pendingIndexBuilds },
        `after ${sessions.join(", ")}`,
      ).toEqual({ frozenMemtables: 0, pendingIndexBuilds: 0 });
    };
    const checkRows = async () => {
      const read = async (sql: string) => (await db.query(sql)).rows() as readonly Row[];
      expect((await read("SELECT id, n FROM t ORDER BY id")).map((row) => [row.id, row.n])).toEqual(
        [...model.rows].sort(([a], [b]) => a - b),
      );
      for (const table of ["d", "u"] as const)
        expect(await read(`SELECT n, count(*)::int AS c FROM ${table} GROUP BY n`), table).toEqual([
          { n: model.small[table], c: 100 },
        ]);
      expect(await db.checkIntegrity()).toMatchObject({ ok: true });
    };
    try {
      for (let load = 0; load < LOADS; load++) {
        const sessions = mix();
        loading = true;
        await Promise.race([Promise.all(sessions.map(loop)), failed]);
        loading = false;
        running.set(-1, "the checks after a load");
        await Promise.race([checkNothingLeft(sessions), failed]);
        running.delete(-1);
        for (const client of clients.splice(0)) client.close();
      }
      running.set(-1, "the checks after the loads");
      await Promise.race([checkRows(), failed]);
      finished = true;
    } finally {
      over = true;
      clearInterval(watch);
      for (const client of clients) client.close();
      // A stuck owner cannot close; the failure above is the report.
      if (finished) await owner.close();
      else void owner.close().catch(() => undefined);
    }
  },
);

afterAll(() => {
  reach.assertReached();
});
