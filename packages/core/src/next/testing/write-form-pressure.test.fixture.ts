/**
 * One write statement of each form, at caps from 22 to 64 MB, with tables narrow and wide (larger
 * than the cap), with a parked cursor or none, beside no other connection, one or two, on the
 * memory store and on IndexedDB.
 *
 * Law (memory/README.md, the memory guide): a statement finishes, or is refused with 53200 and
 * gives everything back. Nothing waits for memory that only it can free. A wait is told from slow
 * work by what moves, not by a time limit: while requests wait in the governor's queue, either the
 * governor or the task clock moves, or nobody can. A statement can also wait for something that is
 * no request, such as a borrowed row store: with no request there, the wait must be longer.
 *
 * Each seed runs every form, a few on each of its databases. The databases are split across
 * write-form-pressure-1..6.test.ts, so parallel runners can share them. Each file records what it
 * reached (testing/reach-union.ts), and write-form-pressure.reach.test.ts asserts the union. The
 * reported cases are in write-form-pressure.test.ts.
 */
import { expect, it, vi } from "vitest";
import type { Reach, WRITE_FORM_PRESSURE_REACH } from "../../testing/reach.js";
import { committedSeeds, mulberry32, seedsFor } from "../../testing/seeds.js";
import type { MinnowDatabaseClient } from "../owner/database-client.js";
import { MinnowDatabaseClient as DatabaseClient } from "../owner/database-client.js";
import { createIndexedDbBackend } from "../storage/indexeddb.js";
import { SimDisk, SimLocks } from "../storage/sim-disk.js";
import { simIndexedDb } from "../storage/sim-idb.js";
import { Harness } from "../write/test-support.js";
import { ProtocolClient } from "../owner/client.js";
import { publicOwner } from "./public-owner.test.fixture.js";
import { orStuck as untilStill } from "./still-watch.test.fixture.js";
import { StorageCore } from "./storage-core.js";

vi.setConfig({ testTimeout: 600_000 });

const SUITE = "write form pressure";
/** The committed seeds, how many databases each has with how many forms, and how
 * many files share them. */
const SEEDS = [2, 3, 5, 28, 32, 81_017];
const DATABASES = 4;
const FORMS_EACH = 6;
const PARTS = 6;
/** The suite's reach, as this file's part records it. */
let reach: Reach<(typeof WRITE_FORM_PRESSURE_REACH)[number]> | null = null;
const MIB = 1024 * 1024;
/** A wide row's stored bytes, about. */
const WIDE_BYTES = 1_100;

interface Row {
  v: number;
  g: number;
  u: number;
}
interface Model {
  t: Map<number, Row>;
  /** Rows of `c`: id to parent. */
  c: Map<number, number>;
  /** Rows of `aud`: how many, and the sum of `n`. */
  audited: { rows: number; sum: number };
}

interface Form {
  /** Statements before it, on an idle database. */
  readonly setup?: readonly string[];
  /** One statement, or several in one transaction. */
  readonly run: (model: Model) => string | readonly string[];
  readonly apply: (model: Model) => void;
  readonly returns?: (model: Model) => number;
  /** How many times over it changes the rows of `t`, cascades counted; once unless given. */
  readonly changes?: number;
  /** The SQLSTATE it ends with when the memory suffices; it changes nothing then. */
  readonly fails?: string;
}

const maxOf = (values: Iterable<number>) => {
  let most = 0;
  for (const value of values) most = Math.max(most, value);
  return most;
};
const each = (model: Model, change: (row: Row, id: number) => void) => {
  for (const [id, row] of model.t) change(row, id);
};
const audit = (model: Model, id: number) => {
  model.audited.rows++;
  model.audited.sum += id;
};
const remove = (model: Model, which: (id: number) => boolean) => {
  for (const id of [...model.t.keys()]) if (which(id)) model.t.delete(id);
  for (const [id, parent] of model.c) if (!model.t.has(parent)) model.c.delete(id);
};
const increment = (model: Model) => {
  each(model, (row) => {
    row.v++;
  });
};
const offsets = (model: Model) => ({
  id: maxOf(model.t.keys()),
  u: maxOf([...model.t.values()].map((row) => row.u)),
});
const copy = (model: Model) => {
  const by = offsets(model);
  return `INSERT INTO t SELECT id + ${String(by.id)}, v, g, u + ${String(by.u)}, pad FROM t`;
};
const copied = (model: Model, which: (id: number) => boolean = () => true) => {
  const by = offsets(model);
  for (const [id, row] of [...model.t])
    if (which(id)) model.t.set(id + by.id, { ...row, u: row.u + by.u });
};
/** Half the keys exist already. */
const shift = (model: Model) => Math.ceil(offsets(model).id / 2);

const FORMS = {
  update: { run: () => "UPDATE t SET v = v + 1", apply: increment },
  "update from group by": {
    run: () =>
      "UPDATE t SET v = s.c FROM (SELECT g, count(*)::int AS c FROM t GROUP BY g) s WHERE s.g = t.g",
    apply: (model) => {
      const counts = new Map<number, number>();
      each(model, (row) => counts.set(row.g, (counts.get(row.g) ?? 0) + 1));
      each(model, (row) => {
        row.v = counts.get(row.g) ?? 0;
      });
    },
  },
  "update from join": {
    run: () => "UPDATE t SET v = b.v FROM t b JOIN t d ON d.id = b.id WHERE b.id = t.id + 1",
    apply: (model) => {
      const before = new Map([...model.t].map(([id, row]) => [id, row.v]));
      each(model, (row, id) => {
        row.v = before.get(id + 1) ?? row.v;
      });
    },
  },
  "update returning": {
    run: () => "UPDATE t SET v = v + 1 RETURNING id, v",
    apply: increment,
    returns: (model) => model.t.size,
  },
  "insert select": {
    run: copy,
    apply: (model) => {
      copied(model);
    },
  },
  "upsert of every row": {
    run: () =>
      "INSERT INTO t SELECT id, v, g, u, pad FROM t ON CONFLICT (id) DO UPDATE SET v = excluded.v + 1",
    apply: increment,
  },
  "upsert of half": {
    run: (model) =>
      `INSERT INTO t SELECT id + ${String(shift(model))}, v, g, u + ${String(offsets(model).u)}, pad ` +
      "FROM t ON CONFLICT (id) DO UPDATE SET v = excluded.v + 1",
    apply: (model) => {
      const by = shift(model),
        { u } = offsets(model);
      for (const [id, row] of [...model.t].map(([key, value]) => [key, { ...value }] as const)) {
        const at = model.t.get(id + by);
        if (at === undefined) model.t.set(id + by, { ...row, u: row.u + u });
        else at.v = row.v + 1;
      }
    },
  },
  delete: {
    run: () => "DELETE FROM t WHERE id % 7 <> 0",
    apply: (model) => {
      remove(model, (id) => id % 7 !== 0);
    },
  },
  "delete using": {
    run: () =>
      "DELETE FROM t USING (SELECT g, count(*) AS c FROM t GROUP BY g) s WHERE s.g = t.g AND s.g % 5 <> 0",
    apply: (model) => {
      remove(model, (id) => (model.t.get(id)?.g ?? 0) % 5 !== 0);
    },
  },
  "delete cascade": {
    changes: 2,
    setup: ["INSERT INTO c SELECT id, id FROM t"],
    run: () => "DELETE FROM t WHERE id % 2 = 0",
    apply: (model) => {
      remove(model, (id) => id % 2 === 0);
    },
  },
  "key update cascade": {
    changes: 2,
    setup: ["INSERT INTO c SELECT id, id FROM t"],
    run: (model) => `UPDATE t SET id = id + ${String(offsets(model).id)}`,
    apply: (model) => {
      const by = offsets(model).id;
      model.t = new Map([...model.t].map(([id, row]) => [id + by, row]));
      for (const [id, parent] of model.c) model.c.set(id, parent + by);
    },
  },
  "update trigger": {
    setup: [
      "CREATE TRIGGER fired AFTER UPDATE ON t FOR EACH ROW BEGIN INSERT INTO aud VALUES (NEW.id); END",
    ],
    run: () => "UPDATE t SET v = v + 1",
    apply: (model) => {
      increment(model);
      each(model, (_, id) => {
        audit(model, id);
      });
    },
  },
  "insert trigger": {
    setup: [
      "CREATE TRIGGER fired AFTER INSERT ON c FOR EACH ROW BEGIN INSERT INTO aud VALUES (NEW.id); END",
    ],
    run: () => "INSERT INTO c SELECT id, id FROM t",
    apply: (model) => {
      each(model, (_, id) => {
        model.c.set(id, id);
        audit(model, id);
      });
    },
  },
  "delete trigger": {
    setup: [
      "CREATE TRIGGER fired AFTER DELETE ON t FOR EACH ROW BEGIN INSERT INTO aud VALUES (OLD.id); END",
    ],
    run: () => "DELETE FROM t",
    apply: (model) => {
      each(model, (_, id) => {
        audit(model, id);
      });
      remove(model, () => true);
    },
  },
  "after changes in its transaction": {
    run: (model) => [
      "UPDATE t SET v = v + 1 WHERE id <= 4000",
      `${copy(model)} WHERE id <= 4000`,
      "UPDATE t SET v = v + 1",
    ],
    apply: (model) => {
      each(model, (row, id) => {
        if (id <= 4_000) row.v++;
      });
      copied(model, (id) => id <= 4_000);
      increment(model);
    },
  },
  "twice in a transaction": {
    changes: 2,
    run: () => ["UPDATE t SET v = v + 1", "UPDATE t SET v = v + 1"],
    apply: (model) => {
      increment(model);
      increment(model);
    },
  },
  "keys moved by one": {
    // Without the child table: its actions would run row by row (a key leaves twice).
    setup: ["DROP TABLE c", "CREATE TABLE c (id INT PRIMARY KEY, p INT)"],
    run: () => "UPDATE t SET id = id + 1",
    apply: (model) => {
      model.t = new Map([...model.t].map(([id, row]) => [id + 1, row]));
    },
  },
  "unique key broken by the last row": {
    run: (model) =>
      `UPDATE t SET u = CASE WHEN id = ${String(offsets(model).id)} THEN 2 ELSE u END, v = v + 1`,
    apply: () => undefined,
    fails: "23505",
  },
  "after an index in its transaction": {
    changes: 3,
    run: (model) => ["CREATE INDEX t_v ON t (v)", copy(model), "UPDATE t SET v = v + 1"],
    apply: (model) => {
      copied(model);
      increment(model);
    },
  },
  "create table as": {
    run: () => "CREATE TABLE made AS SELECT id, v, pad FROM t",
    apply: () => undefined,
  },
} satisfies Record<string, Form>;
export type FormName = keyof typeof FORMS;
const NAMES = Object.keys(FORMS) as FormName[];

/** Fills fresh tables with `rows` rows, a few thousand at a time. */
async function fill(db: MinnowDatabaseClient, rows: number, wide: boolean): Promise<Model> {
  await db.execute("DROP TRIGGER IF EXISTS fired");
  for (const table of ["made", "c", "aud", "t"]) await db.execute(`DROP TABLE IF EXISTS ${table}`);
  await db.execute("CREATE TABLE t (id INT PRIMARY KEY, v INT NOT NULL, g INT, u INT, pad TEXT)");
  await db.execute("CREATE UNIQUE INDEX t_u ON t (u)");
  await db.execute("CREATE INDEX t_g ON t (g, v)");
  await db.execute("CREATE TABLE aud (n INT)");
  await db.execute(
    "CREATE TABLE c (id INT PRIMARY KEY, p INT REFERENCES t(id) ON DELETE CASCADE ON UPDATE CASCADE)",
  );
  await db.execute("CREATE INDEX c_p ON c (p)");
  const pad = wide ? `repeat(md5(i::text), ${String(Math.ceil(WIDE_BYTES / 32))})` : "md5(i::text)";
  const step = wide ? 1_000 : 5_000;
  for (let from = 1; from <= rows; from += step)
    await db.execute(
      `INSERT INTO t SELECT i, i % 101, (i * 7919) % 997, i * 2, ${pad} ` +
        `FROM generate_series(${String(from)}, ${String(Math.min(rows, from + step - 1))}) s(i)`,
    );
  return {
    t: new Map(
      Array.from({ length: rows }, (_, k) => [
        k + 1,
        { v: (k + 1) % 101, g: ((k + 1) * 7919) % 997, u: 2 * (k + 1) },
      ]),
    ),
    c: new Map(),
    audited: { rows: 0, sum: 0 },
  };
}

/** What the tables must hold, as `contents` reads it. */
function expected(model: Model) {
  const sums = { id: 0, v: 0, u: 0, mixed: 0 };
  each(model, (row, id) => {
    sums.id += id;
    sums.v += row.v;
    sums.u += row.u;
    sums.mixed += (id % 1009) * row.v;
  });
  let children = 0;
  for (const [id, parent] of model.c) children += id + 3 * parent;
  return [
    [model.t.size, sums.id, sums.v, sums.u, sums.mixed],
    [model.c.size, children],
    [model.audited.rows, model.audited.sum],
  ];
}

async function contents(db: MinnowDatabaseClient) {
  const read = async (sql: string) =>
    Object.values((await db.query(sql)).rows()[0] ?? {}).map(Number);
  return [
    await read(
      "SELECT count(*) AS n, coalesce(sum(id), 0) AS a, coalesce(sum(v), 0) AS b, " +
        "coalesce(sum(u), 0) AS c, coalesce(sum((id % 1009) * v), 0) AS d FROM t",
    ),
    await read("SELECT count(*) AS n, coalesce(sum(id + 3 * p), 0) AS a FROM c"),
    await read("SELECT count(*) AS n, coalesce(sum(n), 0) AS a FROM aud"),
  ];
}

interface Refusal extends Error {
  readonly sqlState?: string;
}
interface Shape {
  readonly rows: number;
  readonly wide: boolean;
  readonly cursor: boolean;
  /** Other connections, each with a few statements of its own meanwhile; none unless given. */
  readonly others?: number;
}
type Store = "memory" | "IndexedDB";

/** What another connection runs beside the statement, over and over. */
const BESIDE = [
  "SELECT g, count(*) AS c, sum(v) AS s FROM t GROUP BY g ORDER BY c, g LIMIT 5",
  "UPDATE side SET n = n + 1",
  "SELECT id, v FROM t ORDER BY v, id LIMIT 10",
  "SELECT n FROM side WHERE id = 17",
];
/** Statements each of them runs. They end, so that a statement left waiting is seen to be stuck. */
const BESIDE_STATEMENTS = 8;
const SIDE_ROWS = 100;

function storageOf(store: Store): StorageCore {
  const harness = new Harness("strict", "memory");
  if (store === "IndexedDB")
    Object.defineProperty(harness, "backend", {
      value: createIndexedDbBackend({
        database: () => simIndexedDb(new SimDisk()),
        name: SUITE,
        locks: new SimLocks(),
      }),
    });
  return new StorageCore(undefined, undefined, harness);
}

/** One database at `cap` MB. */
export async function database(cap: number, store: Store = "memory") {
  const owner = await publicOwner({ capBytes: cap * MIB, core: storageOf(store) });
  const db = new DatabaseClient(owner.client, { ready: Promise.resolve() });
  await db.execute("CREATE TABLE side (id INT PRIMARY KEY, n INT NOT NULL)");
  await db.execute(
    `INSERT INTO side SELECT i, 0 FROM generate_series(1, ${String(SIDE_ROWS)}) s(i)`,
  );
  let sideUpdates = 0;
  const connections: MinnowDatabaseClient[] = [];
  const connection = async (at: number): Promise<MinnowDatabaseClient> => {
    const { port1, port2 } = new MessageChannel();
    owner.server.accept(port2);
    const client = new ProtocolClient();
    await client.connect(port1);
    return (connections[at] = new DatabaseClient(client, { ready: Promise.resolve() }));
  };
  const { path, governor } = owner.core.harness;
  let isStuck = false;

  const orStuck = <T>(what: string, work: Promise<T>): Promise<T> =>
    untilStill(governor, what, work, () => {
      isStuck = true;
    });

  /** Another connection's statements beside `label`: each finishes, or is refused with 53200. */
  const beside = async (at: number, label: string) => {
    const other = connections[at] ?? (await connection(at));
    for (let k = 0; k < BESIDE_STATEMENTS; k++) {
      const sql = BESIDE[(at + k) % BESIDE.length] ?? "";
      try {
        await orStuck(`${sql} beside ${label}`, other.execute(sql));
        if (sql.startsWith("UPDATE")) sideUpdates++;
        reach?.reach("another connection's statement finished");
      } catch (error) {
        if ((error as Refusal).sqlState !== "53200")
          throw new Error(`${sql} beside ${label} failed`, { cause: error });
      }
    }
  };

  return {
    db,
    /**
     * Runs one form on fresh tables of `rows` rows and checks every law but whether it had to
     * finish: the error it was refused with (53200, nothing changed), or null (every row right).
     */
    async run(name: FormName, { rows, wide, cursor, others = 0 }: Shape): Promise<Refusal | null> {
      const form: Form = FORMS[name];
      const label =
        `${name} on ${store} at ${String(cap)} MB, ${String(rows)}${wide ? " wide" : ""} rows, ` +
        `${cursor ? "a cursor parked" : "no cursor"}, ${String(others)} other connections`;
      const model = await orStuck(`filling for ${label}`, fill(db, rows, wide));
      for (const sql of form.setup ?? []) await orStuck(`setup of ${label}`, db.execute(sql));
      if (form.setup?.some((sql) => sql.startsWith("INSERT INTO c")) === true)
        each(model, (_, id) => model.c.set(id, id));
      const parked = cursor
        ? db.cursor("SELECT * FROM t", [], { frameRows: 100 })[Symbol.asyncIterator]()
        : null;
      await parked?.next();

      const run = form.run(model);
      const running = Promise.all(Array.from({ length: others }, (_, at) => beside(at, label)));
      running.catch(() => undefined);
      let refused: Refusal | null = null,
        failed: string | undefined;
      try {
        if (typeof run === "string") {
          const result = await orStuck(label, db.execute(run));
          if (form.returns !== undefined)
            expect(result.rows(), label).toHaveLength(form.returns(model));
        } else
          await orStuck(
            label,
            db.transaction(async (tx) => {
              for (const sql of run) await tx.execute(sql);
            }),
          );
      } catch (error) {
        const { sqlState } = error as Refusal;
        if (sqlState === "53200") refused = error as Refusal;
        else if (sqlState !== form.fails) throw new Error(`${label} failed`, { cause: error });
        else failed = sqlState;
      }
      if (refused === null) expect(failed, label).toBe(form.fails);
      if (refused === null) form.apply(model);
      await running;
      await parked?.return?.();
      await orStuck(`the writer after ${label}`, path.quiesce());
      expect(
        {
          failure: path.failure,
          waiting: governor.queueLengths,
          rows: await contents(db),
          side: (await db.query("SELECT DISTINCT n FROM side")).rows(),
        },
        `${label}: ${refused === null ? "finished" : `refused (${refused.message})`}`,
      ).toEqual({
        failure: null,
        waiting: { loans: 0, reads: 0, holders: 0, session: 0, admissions: 0 },
        rows: expected(model),
        side: [{ n: sideUpdates }],
      });
      // Everything went back: only the idle writer and lifetime holdings hold memory.
      const lent = path.writerHoldings();
      await vi.waitFor(() => {
        expect(governor.otherWorkHeldBytes({ grants: [], lent }), label).toBe(0);
      });
      return refused;
    },
    async close() {
      // A stuck owner cannot close; the failure is the report.
      if (isStuck) void owner.close().catch(() => undefined);
      else await owner.close();
    },
  };
}

/** Part `part` of the suite: its share of every seed's databases, recorded in `recorded`. */
export function writeFormPart(part: number, recorded: NonNullable<typeof reach>): void {
  reach = recorded;
  const committed = committedSeeds(SUITE, SEEDS);
  let mine = 0;
  for (const seed of seedsFor(SUITE, SEEDS))
    for (let at = 0; at < DATABASES; at++) {
      // A seed that is not a committed one (a soak's) is split as the first one is.
      const unit = Math.max(0, committed.indexOf(seed)) * DATABASES + at;
      if (unit % PARTS !== part - 1) continue;
      mine++;
      it(`every write statement finishes or is refused (seed ${String(seed)}, database ${String(at + 1)})`, () =>
        writeForms(seed, at, recorded));
    }
  // One seed under `MINNOW_SEED` has fewer databases than there are files.
  if (mine === 0)
    it.skip(`part ${String(part)} has no database under MINNOW_SEED`, () => undefined);
}

/** Runs the forms of one database of `seed`. */
async function writeForms(
  seed: number,
  mine: number,
  recorded: NonNullable<typeof reach>,
): Promise<void> {
  recorded.beginHistory();
  const random = mulberry32(seed * 6_151);
  const below = (n: number) => Math.floor(random() * n);
  // Draws of their own: they leave the shapes of the committed seeds as they were.
  const company = mulberry32(seed * 6_151 + 1);
  const order = [...NAMES];
  for (let k = order.length - 1; k > 0; k--) {
    const at = below(k + 1);
    [order[k], order[at]] = [order[at] ?? "update", order[k] ?? "update"];
  }
  for (let from = 0, at = 0; from < order.length; from += FORMS_EACH, at++) {
    const cap = 22 + below(43);
    const store: Store = company() < 0.4 ? "IndexedDB" : "memory";
    const shapes = order.slice(from, from + FORMS_EACH).map((name) => {
      const wide = cap <= 40 && random() < 0.3;
      const cursor = random() < 0.4;
      const rows = wide
        ? Math.ceil((1.1 * cap * MIB) / WIDE_BYTES)
        : cursor && name.endsWith(" trigger")
          ? // Trigger bodies may run row by row beside a cursor, about a millisecond each.
            10_000
          : ([20_000, 40_000, 60_000][below(3)] ?? 20_000);
      return { name, rows, wide, cursor, others: Math.floor(company() * 3) };
    });
    // Drawn all the same: what a database runs never depends on which file runs the others.
    if (at !== mine) continue;
    const opened = await database(cap, store);
    try {
      for (const { name, ...shape } of shapes) {
        const form: Form = FORMS[name];
        const { rows, wide, cursor, others } = shape;
        const refused = await opened.run(name, shape);
        if (refused !== null) {
          // Alone, with the memory its rows need, it must finish: up to about 100 bytes for each
          // changed row and index, until the transaction ends.
          if (cap >= 48 && !cursor && others === 0 && rows * (form.changes ?? 1) <= 40_000)
            throw new Error(`${name} over ${String(rows)} rows was refused at ${String(cap)} MB`, {
              cause: refused,
            });
          recorded.reach("refused with 53200");
          continue;
        }
        recorded.reach(`finished: ${name}`);
        if (wide) recorded.reach("finished on a table larger than the cap");
        if (cursor) recorded.reach("finished beside a parked cursor");
        if (cap < 32) recorded.reach("finished below 32 MB");
        recorded.reach(`finished on ${store}`);
        if (others === 1) recorded.reach("finished beside another connection");
        if (others === 2) recorded.reach("finished beside two other connections");
      }
      expect(await opened.db.checkIntegrity()).toMatchObject({ ok: true });
    } finally {
      await opened.close();
    }
  }
}
