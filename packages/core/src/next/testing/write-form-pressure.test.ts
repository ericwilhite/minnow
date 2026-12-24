/**
 * One write statement of each form on an otherwise idle database, at caps from 22 to 64 MB, with
 * tables narrow and wide (larger than the cap), and with a parked cursor or none.
 *
 * Law (memory/README.md, the memory guide): a statement finishes, or is refused with 53200 and
 * gives everything back. Nothing waits for memory that only it can free. A wait is told from slow
 * work by what moves, not by a time limit: while requests wait in the governor's queue, either the
 * governor or the task clock moves, or nobody can.
 */
import { afterAll, expect, it, vi } from "vitest";
import { createReach, WRITE_FORM_PRESSURE_REACH } from "../../testing/reach.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import type { MinnowDatabaseClient } from "../owner/database-client.js";
import { MinnowDatabaseClient as DatabaseClient } from "../owner/database-client.js";
import { triggerBatchWork } from "../owner/trigger-batches.js";
import { taskClock } from "../task.js";
import { QUIET_TICK_MS, QUIET_TICKS } from "../write/quiet-wait.js";
import { publicOwner } from "./public-owner.test.fixture.js";

vi.setConfig({ testTimeout: 600_000 });

const SUITE = "write form pressure";
const reach = createReach(SUITE, WRITE_FORM_PRESSURE_REACH);
const MIB = 1024 * 1024;
/** A wide row's stored bytes, about. */
const WIDE_BYTES = 1_100;
/** Timer turns in a row without any movement after which nobody can move: many times what the
 * engine's own watch of a quiet wait takes (write/quiet-wait.ts), on the same event loop. */
const STILL_TURNS = 10 * QUIET_TICKS;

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
  "create table as": {
    run: () => "CREATE TABLE made AS SELECT id, v, pad FROM t",
    apply: () => undefined,
  },
} satisfies Record<string, Form>;
type FormName = keyof typeof FORMS;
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
}

/** One database at `cap` MB. */
async function database(cap: number) {
  const owner = await publicOwner({ capBytes: cap * MIB });
  const db = new DatabaseClient(owner.client, { ready: Promise.resolve() });
  const { path, governor } = owner.core.harness;
  let isStuck = false;

  /** Rejects once requests wait and nothing has moved for `STILL_TURNS` timer turns. */
  const orStuck = async <T>(what: string, work: Promise<T>): Promise<T> => {
    let seen = -1,
      still = 0,
      timer: ReturnType<typeof setInterval> | undefined;
    const stuck = new Promise<never>((_, reject) => {
      timer = setInterval(() => {
        const now = governor.progressStamp + taskClock.epoch;
        const waiting = Object.values(governor.queueLengths).some((length) => length > 0);
        still = waiting && now === seen ? still + 1 : 0;
        seen = now;
        if (still < STILL_TURNS) return;
        isStuck = true;
        reject(
          new Error(
            `${what}: nobody can move. ${JSON.stringify(governor.queueLengths)} wait, ` +
              `${String(governor.usedBytes)} of ${String(governor.capBytes)} bytes used`,
          ),
        );
      }, QUIET_TICK_MS);
    });
    try {
      return await Promise.race([work, stuck]);
    } finally {
      clearInterval(timer);
    }
  };

  return {
    db,
    /**
     * Runs one form on fresh tables of `rows` rows and checks every law but whether it had to
     * finish: the error it was refused with (53200, nothing changed), or null (every row right).
     */
    async run(name: FormName, { rows, wide, cursor }: Shape): Promise<Refusal | null> {
      const form: Form = FORMS[name];
      const label = `${name} at ${String(cap)} MB, ${String(rows)}${wide ? " wide" : ""} rows${cursor ? ", a cursor parked" : ""}`;
      const model = await orStuck(`filling for ${label}`, fill(db, rows, wide));
      for (const sql of form.setup ?? []) await orStuck(`setup of ${label}`, db.execute(sql));
      if (form.setup?.some((sql) => sql.startsWith("INSERT INTO c")) === true)
        each(model, (_, id) => model.c.set(id, id));
      const parked = cursor
        ? db.cursor("SELECT * FROM t", [], { frameRows: 100 })[Symbol.asyncIterator]()
        : null;
      await parked?.next();

      const run = form.run(model);
      let refused: Refusal | null = null;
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
        refused = error as Refusal;
        if (refused.sqlState !== "53200") throw new Error(`${label} failed`, { cause: error });
      }
      if (refused === null) form.apply(model);
      await parked?.return?.();
      await orStuck(`the writer after ${label}`, path.quiesce());
      expect(
        { failure: path.failure, waiting: governor.queueLengths, rows: await contents(db) },
        `${label}: ${refused === null ? "finished" : `refused (${refused.message})`}`,
      ).toEqual({
        failure: null,
        waiting: { loans: 0, reads: 0, holders: 0, session: 0, admissions: 0 },
        rows: expected(model),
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

const seeds = seedsFor(SUITE, [2, 3, 5, 32]);
it.each(seeds)("every write statement finishes or is refused (seed %i)", async (seed) => {
  reach.beginHistory();
  const random = mulberry32(seed * 6_151);
  const below = (n: number) => Math.floor(random() * n);
  const order = [...NAMES];
  for (let k = order.length - 1; k > 0; k--) {
    const at = below(k + 1);
    [order[k], order[at]] = [order[at] ?? "update", order[k] ?? "update"];
  }
  // Each seed runs every form, a few on each of its databases.
  for (let from = 0; from < order.length; from += 6) {
    const cap = 22 + below(43);
    const opened = await database(cap);
    try {
      for (const name of order.slice(from, from + 6)) {
        const form: Form = FORMS[name];
        const wide = cap <= 40 && random() < 0.3;
        const cursor = random() < 0.4;
        const rows = wide
          ? Math.ceil((1.1 * cap * MIB) / WIDE_BYTES)
          : cursor && name.endsWith(" trigger")
            ? // Trigger bodies may run row by row beside a cursor, about a millisecond each.
              10_000
            : ([20_000, 40_000, 60_000][below(3)] ?? 20_000);
        const refused = await opened.run(name, { rows, wide, cursor });
        if (refused !== null) {
          // Alone, with the memory its rows need, it must finish: up to about 100 bytes for each
          // changed row and index, until the transaction ends.
          if (cap >= 48 && !cursor && rows * (form.changes ?? 1) <= 40_000)
            throw new Error(`${name} over ${String(rows)} rows was refused at ${String(cap)} MB`, {
              cause: refused,
            });
          reach.reach("refused with 53200");
          continue;
        }
        reach.reach(`finished: ${name}`);
        if (wide) reach.reach("finished on a table larger than the cap");
        if (cursor) reach.reach("finished beside a parked cursor");
        if (cap < 32) reach.reach("finished below 32 MB");
      }
      expect(await opened.db.checkIntegrity()).toMatchObject({ ok: true });
    } finally {
      await opened.close();
    }
  }
});

/** Statements that waited forever at 32 MB, or ran their trigger bodies row by row, and their rows. */
const REPORTED = [
  ["update from group by", 60_000],
  ["update trigger", 60_000],
  ["insert trigger", 60_000],
  ["delete trigger", 50_000],
  ["delete cascade", 60_000],
] as const satisfies ReadonlyArray<readonly [FormName, number]>;

it("finishes the reported statements at 32 MB, their trigger bodies in batches", async () => {
  const opened = await database(32);
  try {
    for (const [name, rows] of REPORTED) {
      Object.assign(triggerBatchWork, { statements: 0, fallbacks: 0 });
      expect(await opened.run(name, { rows, wide: false, cursor: false }), name).toBeNull();
      if (name.endsWith(" trigger")) expect(triggerBatchWork.statements, name).toBeGreaterThan(0);
      expect(triggerBatchWork.fallbacks, name).toBe(0);
    }
  } finally {
    await opened.close();
  }
});

// A trigger body's row step waited for a merge to let go of its snapshot, and the merge for memory
// the statement kept.
it("refuses a large trigger statement beside a merge", async () => {
  const opened = await database(22);
  try {
    const shape = { rows: 60_000, wide: false, cursor: false };
    expect(await opened.run("update trigger", shape)).toMatchObject({ sqlState: "53200" });
  } finally {
    await opened.close();
  }
});

afterAll(() => {
  reach.assertReached();
});
