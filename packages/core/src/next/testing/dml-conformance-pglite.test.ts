/**
 * Generated INSERT, UPDATE, DELETE, upsert and MERGE statements, transactions and batch writes
 * through the public API and in PostgreSQL. After every step both must have the same rows, the
 * same rows written by AFTER triggers, the same affected-row count, RETURNING rows and names, and
 * the same SQLSTATE for a refused statement.
 *
 * `accounts` has a UNIQUE column beside its key and column defaults, so the script reaches the
 * upsert arbiters PostgreSQL infers beyond the primary key (ON CONFLICT on a UNIQUE column, DO
 * NOTHING without a target over every unique constraint), the INSERT target alias, the row-value
 * and DEFAULT forms of SET, VALUES shorter than the table, and numbers assigned to TEXT.
 *
 * Amounts are quarters, so sums in doubles are exact.
 */
import { PGlite } from "@electric-sql/pglite";
import { describe, expect, it } from "vitest";
import { createReach, DML_CONFORMANCE_STATES } from "../../testing/reach.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import { MinnowDatabase } from "../owner/database.js";
import { MemoryBackend } from "../storage/memory-store.js";
import { heavyTestTimeout } from "./heavy-test-timeout.js";

type Param = string | number | null;
interface Statement {
  readonly sql: string;
  readonly params?: readonly Param[];
}
type Step =
  | ({ readonly kind: "statement"; readonly reach: string } & Statement)
  /** Statements in one transaction, which ends at the first refused one. */
  | { readonly kind: "transaction"; readonly statements: readonly Statement[] }
  /** One transaction of batch writes; `refused` adds a row whose key exists, so nothing stays. */
  | {
      readonly kind: "batches";
      readonly updates: ReadonlyArray<{ id: number; amount: number }>;
      readonly inserted: Item;
      readonly deletes: readonly number[];
      readonly refused: boolean;
    };

interface Item {
  readonly id: number;
  readonly region: string | null;
  readonly amount: number;
  readonly active: boolean;
  readonly label: string;
}

const REGIONS = ["west", "east", "north", "south"],
  LABELS = ["alpha", "bravo", "charlie", "delta", "echo"],
  EMAILS = ["ada@x", "bob@x", "cy@x", "di@x", "ed@x", "flo@x"];

const TABLES = [
  "CREATE TABLE items (id INTEGER PRIMARY KEY, region TEXT, amount DOUBLE PRECISION, active BOOLEAN, label TEXT)",
  "CREATE TABLE audit (action TEXT, item_id INTEGER, amount DOUBLE PRECISION)",
  "CREATE TABLE accounts (id INTEGER PRIMARY KEY, email TEXT UNIQUE, balance DOUBLE PRECISION NOT NULL DEFAULT 0, tier TEXT NOT NULL DEFAULT 'basic', note TEXT)",
];
const TRIGGERS = [
  ["INSERT", "NEW"],
  ["UPDATE", "NEW"],
  ["DELETE", "OLD"],
].map(([event = "", row = ""]) => {
  const name = `items_${event.toLowerCase()}`,
    body = `INSERT INTO audit (action, item_id, amount) VALUES ('${event}', ${row}.id, ${row}.amount);`;
  return {
    minnow: `CREATE TRIGGER ${name} AFTER ${event} ON items BEGIN ${body} END`,
    postgres: `CREATE FUNCTION ${name}() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN ${body} RETURN NULL; END $$; CREATE TRIGGER ${name} AFTER ${event} ON items FOR EACH ROW EXECUTE FUNCTION ${name}()`,
  };
});
const STATE = [
  "SELECT id, region, amount, active, label FROM items ORDER BY id",
  "SELECT id, email, balance, tier, note FROM accounts ORDER BY id",
  "SELECT action, item_id, amount FROM audit ORDER BY action, item_id, amount",
];

/** The script of one seed. */
function script(seed: number): Step[] {
  const random = mulberry32(seed),
    int = (below: number) => Math.floor(random() * below),
    pick = <T>(values: readonly T[]): T => {
      const value = values[int(values.length)];
      if (value === undefined) throw new Error("Nothing to pick from");
      return value;
    },
    quarter = () => int(400) / 4;
  let nextId = 1,
    nextAccount = 1;
  const existing = () => 1 + int(Math.max(1, nextId - 1)),
    item = (id = nextId++): Item => ({
      id,
      region: random() < 0.15 ? null : pick(REGIONS),
      amount: quarter(),
      active: random() < 0.5,
      label: pick(LABELS),
    }),
    values = ({ id, region, amount, active, label }: Item) =>
      `(${String(id)}, ${region === null ? "NULL" : `'${region}'`}, ${String(amount)}, ${String(active)}, '${label}')`,
    insert = "INSERT INTO items (id, region, amount, active, label) VALUES",
    /** An account id, sometimes one that is taken. */
    account = (taken: number) =>
      random() < taken && nextAccount > 1 ? 1 + int(nextAccount - 1) : nextAccount++,
    statement = (reach: string, sql: string, ...params: Param[]): Step => ({
      kind: "statement",
      reach,
      sql,
      params,
    });

  const templates: ReadonlyArray<() => Step> = [
    () =>
      statement(
        "insert",
        `${insert} ${Array.from({ length: 1 + int(3) }, () => values(item())).join(", ")}`,
      ),
    () => {
      const row = item();
      return statement(
        "untyped constants",
        `INSERT INTO items (id, region, amount, active, label) VALUES ('${String(row.id)}', $1, '${String(row.amount)}', 't', $2)`,
        row.region,
        row.label,
      );
    },
    () =>
      statement(
        "untyped constants",
        `UPDATE items SET amount = '${String(quarter())}' WHERE id = ${String(existing())}`,
      ),
    () =>
      statement(
        "DO NOTHING",
        `${insert} ${values(item(existing()))}, ${values(item())} ON CONFLICT (id) DO NOTHING`,
      ),
    () =>
      statement(
        "DO UPDATE",
        `${insert} ${values(item(existing()))} ON CONFLICT (id) DO UPDATE SET amount = EXCLUDED.amount, label = EXCLUDED.label`,
      ),
    () =>
      statement(
        "DO UPDATE",
        `${insert} ${values(item(existing()))} ON CONFLICT (id) DO UPDATE SET region = EXCLUDED.region, amount = EXCLUDED.amount, active = EXCLUDED.active, label = EXCLUDED.label`,
      ),
    () => statement("insert", `${insert} ${values(item())}, ${values(item(existing()))}`),
    () =>
      statement(
        "UPDATE FROM",
        `UPDATE items SET amount = s.amount + ${String(int(40) / 4)}, label = s.label || '!' FROM (SELECT id, amount, label FROM items WHERE id <= ${String(existing())}) s WHERE s.id = items.id`,
      ),
    () =>
      statement(
        "DELETE USING",
        `DELETE FROM items USING (SELECT id FROM items WHERE id = ${String(existing())}) gone WHERE gone.id = items.id`,
      ),
    () =>
      statement(
        "UPDATE",
        `UPDATE items SET amount = amount + $1 WHERE region = $2`,
        quarter() - 50,
        pick(REGIONS),
      ),
    () =>
      statement(
        "UPDATE RETURNING",
        `UPDATE items SET label = RTRIM(label, '+') WHERE id >= $1 AND id < $2 RETURNING id, label`,
        1 + int(nextId),
        nextId + 5,
      ),
    () =>
      statement(
        "row comparison",
        `DELETE FROM items WHERE (region, active) IN (($1, TRUE), ($2, FALSE)) AND amount < $3 RETURNING id`,
        pick(REGIONS),
        pick(REGIONS),
        quarter(),
      ),
    () =>
      statement(
        "row comparison",
        `UPDATE items SET amount = amount + $1 WHERE (amount, id) > ($2, $3) RETURNING id, amount`,
        quarter() / 4,
        quarter(),
        int(nextId),
      ),
    () => {
      const known = String(existing()),
        fresh = String(nextId + 50_000 + int(1_000)),
        amount = String(quarter()),
        label = pick(LABELS),
        using =
          random() < 0.5
            ? `(SELECT ${known} AS id, ${amount} AS amount UNION ALL SELECT ${fresh}, ${amount}) s`
            : `(VALUES (${known}, ${amount}), (${fresh}, ${amount})) AS s(id, amount)`;
      return statement(
        "MERGE",
        `MERGE INTO items t USING ${using} ON t.id = s.id WHEN MATCHED THEN UPDATE SET amount = s.amount, label = '${label}' WHEN NOT MATCHED THEN INSERT (id, region, amount, active, label) VALUES (s.id, 'west', s.amount, TRUE, '${label}')`,
      );
    },
    () => {
      const low = 1 + int(nextId);
      return statement(
        "UPDATE RETURNING",
        `UPDATE items SET label = label || '+', active = NOT active WHERE id >= $1 AND id < $2 RETURNING id, label, active`,
        low,
        low + 1 + int(20),
      );
    },
    () =>
      statement(
        "UPDATE",
        `UPDATE items SET amount = amount - $1 WHERE id % $2 = 0 AND amount > $3`,
        quarter() / 2,
        3 + int(5),
        quarter(),
      ),
    () => statement("no row", `UPDATE items SET label = label WHERE id = -1 RETURNING label, id`),
    () =>
      statement(
        "DELETE RETURNING",
        `DELETE FROM items WHERE id % $1 = $2 AND amount < $3 RETURNING id, amount`,
        7 + int(6),
        int(7),
        quarter(),
      ),
    () => {
      const base = nextId + 100_000;
      nextId = base + nextId;
      return statement(
        "INSERT SELECT",
        `INSERT INTO items (id, region, amount, active, label) SELECT id + ${String(base)}, region, amount, active, label FROM items WHERE id % 9 = ${String(int(9))} AND id < ${String(base)}`,
      );
    },
    ...[false, true].map((refused) => (): Step => ({
      kind: "batches",
      updates: [existing(), existing()].map((id) => ({ id, amount: quarter() })),
      inserted: item(),
      // The second key names no row: nothing is deleted for it and no trigger fires.
      deletes: [existing(), 8_000_001 + int(1000)],
      refused,
    })),
    // The only conflict is the email: the ids are new, and no email is proposed twice.
    () => {
      const emails = [...EMAILS]
          .map((email) => [random(), email] as const)
          .sort(([a], [b]) => a - b)
          .slice(0, 1 + int(2)),
        rows = emails.map(
          ([, email]) => `(${String(nextAccount++)}, '${email}', ${String(quarter())})`,
        );
      return statement(
        "UNIQUE arbiter",
        `INSERT INTO accounts AS a (id, email, balance) VALUES ${rows.join(", ")} ON CONFLICT (email) DO UPDATE SET balance = a.balance + EXCLUDED.balance, note = 'merged' WHERE a.balance < $1 RETURNING id, email, balance, note`,
        quarter() + 25,
      );
    },
    // A proposal that meets a stored key, a stored email or an earlier proposal is skipped.
    () => {
      const rows = Array.from(
        { length: 3 },
        () =>
          `(${String(account(0.4))}, ${random() < 0.15 ? "NULL" : `'${pick(EMAILS)}'`}, ${String(quarter())})`,
      );
      return statement(
        "no arbiter",
        `INSERT INTO accounts (id, email, balance) VALUES ${rows.join(", ")} ON CONFLICT DO NOTHING RETURNING id, email`,
      );
    },
    // With the email as the arbiter, a taken id is still an error.
    () =>
      statement(
        "UNIQUE arbiter",
        `INSERT INTO accounts (id, email, balance) VALUES ($1, $2, $3) ON CONFLICT (email) DO NOTHING`,
        account(0.3),
        pick(EMAILS),
        quarter(),
      ),
    () =>
      statement(
        "row-value SET",
        `UPDATE accounts SET (balance, note) = (balance + $1, id * 3) WHERE id % $2 = $3 RETURNING id, balance, note`,
        quarter() - 50,
        2 + int(3),
        int(2),
      ),
    () =>
      statement(
        "SET DEFAULT",
        random() < 0.5
          ? `UPDATE accounts SET tier = DEFAULT, note = NULL WHERE id % ${String(2 + int(3))} = 0`
          : `UPDATE accounts SET tier = '${pick(["gold", "silver"])}' WHERE id % ${String(2 + int(3))} = 1`,
      ),
    () => {
      const id = nextAccount++;
      return random() < 0.5
        ? statement("short VALUES", `INSERT INTO accounts VALUES ($1, $2)`, id, `u${String(id)}@x`)
        : statement(
            "number as TEXT",
            `INSERT INTO accounts (id, email, note) VALUES ($1, $2, ${String(id * 7)})`,
            id,
            `u${String(id)}@x`,
          );
    },
    // The later statements see the rows the transaction wrote and the ones it deleted.
    () => {
      const email = pick(EMAILS),
        first = nextAccount,
        upsert = `INSERT INTO accounts (id, email, balance) VALUES ($1, $2, 1) ON CONFLICT (email) DO UPDATE SET balance = accounts.balance + 1 RETURNING id, balance`,
        propose = `INSERT INTO accounts (id, email) VALUES ($1, $2) ON CONFLICT DO NOTHING RETURNING id`;
      nextAccount += 3;
      return {
        kind: "transaction",
        statements: [
          { sql: `DELETE FROM accounts WHERE email = $1`, params: [email] },
          { sql: upsert, params: [first, email] },
          { sql: upsert, params: [first + 1, email] },
          { sql: propose, params: [first + 2, email] },
          { sql: `UPDATE accounts SET email = NULL WHERE id = $1`, params: [first] },
          { sql: propose, params: [first + 2, email] },
        ],
      };
    },
  ];
  return [
    ...Array.from({ length: 8 }, () => templates[0]?.()),
    ...Array.from({ length: 6 }, () => templates.map((template) => template())).flat(),
  ].filter((step) => step !== undefined);
}

interface Runner {
  run(statement: Statement): Promise<{
    rows: Array<Record<string, unknown>>;
    names: string[];
    count: number;
  }>;
}

const byMinnow = (db: Pick<MinnowDatabase, "execute">): Runner => ({
  async run({ sql, params = [] }) {
    const result = await db.execute(sql, params);
    return {
      rows: result.rows(),
      names: result.columns.map(({ name }) => name),
      count: result.affectedRows ?? 0,
    };
  },
});
const byPostgres = (pg: Pick<PGlite, "query">): Runner => ({
  async run({ sql, params = [] }) {
    const result = await pg.query<Record<string, unknown>>(sql, [...params]);
    return {
      rows: result.rows,
      names: result.fields.map(({ name }) => name),
      count: result.affectedRows ?? 0,
    };
  },
});

/** What a statement did, as one comparable text. The order of RETURNING rows is not promised. */
async function outcome(runner: Runner, statement: Statement): Promise<string> {
  try {
    const { rows, names, count } = await runner.run(statement),
      lines = rows.map((row) => JSON.stringify(names.map((name) => row[name])));
    if (!statement.sql.startsWith("SELECT")) lines.sort();
    return `${String(count)} ${names.join("|")} ${lines.join(" ")}`;
  } catch (error) {
    const { sqlState, code } = error as { sqlState?: string; code?: string };
    const state = sqlState ?? code;
    if (state === undefined) throw error;
    return `refused ${state}`;
  }
}

async function databases(): Promise<{
  db: MinnowDatabase;
  pg: PGlite;
  readonly close: () => Promise<void>;
}> {
  const db = await MinnowDatabase.open({ backend: new MemoryBackend() }),
    pg = await PGlite.create();
  await pg.exec("SET TIME ZONE 'UTC'");
  return {
    db,
    pg,
    close: async () => {
      await db.close();
      await pg.close();
    },
  };
}

describe("generated DML against PostgreSQL", () => {
  it.each(seedsFor("dml-conformance", [0xd1ffe4]))(
    "seed %i",
    async (seed) => {
      const { db, pg, close } = await databases(),
        minnow = byMinnow(db),
        postgres = byPostgres(pg),
        reach = createReach<string>("dml-conformance", DML_CONFORMANCE_STATES),
        steps = script(seed);
      reach.beginHistory();
      const same = async (statement: Statement, a = minnow, b = postgres): Promise<string> => {
        const got = await outcome(a, statement),
          wanted = await outcome(b, statement);
        expect(got, `${statement.sql} :: ${JSON.stringify(statement.params ?? [])}`).toBe(wanted);
        return got;
      };
      try {
        for (const sql of TABLES) {
          await db.execute(sql);
          await pg.exec(sql);
        }
        for (const trigger of TRIGGERS) {
          await db.execute(trigger.minnow);
          await pg.exec(trigger.postgres);
        }
        for (const [at, step] of steps.entries()) {
          if (step.kind === "statement") {
            const result = await same(step);
            reach.reach(result.startsWith("refused") ? "refused statement" : step.reach);
          } else if (step.kind === "transaction") {
            await db.execute("BEGIN");
            await pg.exec("BEGIN");
            let refused = false;
            for (const statement of step.statements) {
              refused = (await same(statement)).startsWith("refused");
              if (refused) break;
            }
            await db.execute(refused ? "ROLLBACK" : "COMMIT");
            await pg.exec(refused ? "ROLLBACK" : "COMMIT");
            reach.reach("transaction");
          } else {
            const { updates, inserted, deletes, refused } = step,
              rows = [...new Map(updates.map((row) => [row.id, row])).values()],
              taken = refused
                ? (await db.query<{ id: number }>("SELECT id FROM items LIMIT 1")).rows()[0]?.id
                : undefined;
            const batches = db.transaction(async (tx) => {
              await tx.update("items", rows);
              await tx.insert("items", [{ ...inserted }]);
              if (taken !== undefined) await tx.insert("items", [{ ...inserted, id: taken }]);
              await tx.delete(
                "items",
                deletes.map((id) => ({ id })),
              );
            });
            if (taken !== undefined) {
              await expect(batches).rejects.toMatchObject({ sqlState: "23505" });
              reach.reach("refused batches");
            } else {
              await batches;
              await pg.transaction(async (tx) => {
                const { id, region, amount, active, label } = inserted;
                for (const row of rows)
                  await tx.query("UPDATE items SET amount = $1 WHERE id = $2", [
                    row.amount,
                    row.id,
                  ]);
                await tx.query("INSERT INTO items VALUES ($1, $2, $3, $4, $5)", [
                  id,
                  region,
                  amount,
                  active,
                  label,
                ]);
                await tx.query("DELETE FROM items WHERE id = ANY($1)", [deletes]);
              });
              reach.reach("batches");
            }
          }
          for (const sql of STATE)
            expect(await outcome(minnow, { sql }), `${sql} after step ${String(at)}`).toBe(
              await outcome(postgres, { sql }),
            );
        }
        reach.assertReached();
      } finally {
        await close();
      }
    },
    heavyTestTimeout(60_000),
  );
});

/** Forms the script does not reach. Every statement must do the same in both. */
const SCENARIOS: Readonly<Record<string, readonly string[]>> = {
  "a conflict target names its constraint in any column order": [
    "CREATE TABLE pairs (a INTEGER, b INTEGER, v TEXT, PRIMARY KEY (a, b))",
    "CREATE TABLE codes (id INTEGER PRIMARY KEY, x INTEGER, y TEXT, v INTEGER, UNIQUE (x, y))",
    "INSERT INTO pairs VALUES (1, 1, 'x'), (1, 2, 'y')",
    "INSERT INTO codes VALUES (1, 1, 'a', 0), (2, 1, 'b', 0)",
    "INSERT INTO pairs VALUES (1, 1, 'z') ON CONFLICT (b, a) DO UPDATE SET v = EXCLUDED.v RETURNING a, b, v",
    "INSERT INTO pairs VALUES (1, 2, 'q'), (2, 1, 'r') ON CONFLICT (b, a) DO NOTHING RETURNING a, b",
    "INSERT INTO codes VALUES (3, 1, 'a', 5) ON CONFLICT (y, x) DO UPDATE SET v = EXCLUDED.v RETURNING id, v",
    "INSERT INTO codes VALUES (4, 1, 'c', 6), (5, 2, 'a', 7) ON CONFLICT (y, x) DO UPDATE SET v = codes.v + 100",
    "INSERT INTO codes VALUES (6, NULL, 'a', 8) ON CONFLICT (x, y) DO NOTHING",
    "INSERT INTO codes VALUES (7, 1, 'b', 9) ON CONFLICT (x) DO NOTHING",
    "INSERT INTO codes VALUES (8, 1, 'b', 9) ON CONFLICT (v) DO NOTHING",
    // The proposals' own keys decide nothing for rows that update.
    "INSERT INTO codes VALUES (9, 1, 'a', 1), (9, 1, 'b', 2) ON CONFLICT (x, y) DO UPDATE SET v = EXCLUDED.v",
    "INSERT INTO codes VALUES (20, 5, 'q', 1), (20, 6, 'q', 2) ON CONFLICT (x, y) DO UPDATE SET v = 0",
    "SELECT a, b, v FROM pairs ORDER BY a, b",
    "SELECT id, x, y, v FROM codes ORDER BY id",
  ],
  "DO NOTHING without a target checks every unique constraint": [
    "CREATE TABLE people (id INTEGER PRIMARY KEY, email TEXT UNIQUE, x INTEGER, y INTEGER, UNIQUE (x, y))",
    "INSERT INTO people VALUES (1, 'a', 1, 1)",
    "INSERT INTO people VALUES (2, 'a', 2, 2), (3, 'b', 1, 1), (1, 'c', 3, 3), (4, 'd', 4, 4) ON CONFLICT DO NOTHING RETURNING id",
    "INSERT INTO people VALUES (5, 'e', NULL, 1), (6, 'f', NULL, 1), (7, 'e', 7, 7) ON CONFLICT DO NOTHING RETURNING id",
    "SELECT id, email, x, y FROM people ORDER BY id",
  ],
  "the INSERT alias stands in conflict expressions and RETURNING": [
    "CREATE TABLE stock (sku TEXT PRIMARY KEY, qty INTEGER NOT NULL)",
    "INSERT INTO stock VALUES ('a', 1)",
    "INSERT INTO stock AS s VALUES ('a', 5), ('b', 2) ON CONFLICT (sku) DO UPDATE SET qty = s.qty + EXCLUDED.qty WHERE s.qty < 10 RETURNING sku, qty * 2 AS doubled",
    "INSERT INTO stock AS s VALUES ('c', 3) RETURNING s.sku, s.qty",
    "INSERT INTO stock AS s VALUES ('d', 4) RETURNING s.*",
    "SELECT sku, qty FROM stock ORDER BY sku",
  ],
  "a renamed column keeps its rows, index, uniqueness and key": [
    "CREATE TABLE things (id INTEGER PRIMARY KEY, a INTEGER, b TEXT UNIQUE)",
    "CREATE INDEX things_a ON things (a)",
    "INSERT INTO things VALUES (1, 10, 'x'), (2, 20, 'y')",
    "ALTER TABLE things RENAME COLUMN a TO amount",
    "SELECT id, amount FROM things WHERE amount = 20 ORDER BY id",
    "SELECT a FROM things ORDER BY id",
    "INSERT INTO things (id, amount, b) VALUES (3, 30, 'x')",
    "UPDATE things SET amount = amount + 1 WHERE amount > 15 RETURNING id, amount",
    "ALTER TABLE things RENAME b TO label",
    "ALTER TABLE things RENAME COLUMN id TO thing_id",
    "INSERT INTO things VALUES (2, 0, 'z') ON CONFLICT (thing_id) DO UPDATE SET label = EXCLUDED.label",
    "ALTER TABLE things RENAME COLUMN missing TO other",
    "ALTER TABLE things RENAME COLUMN amount TO label",
    "ALTER TABLE things ADD COLUMN IF NOT EXISTS amount INTEGER",
    "ALTER TABLE things ADD COLUMN IF NOT EXISTS note TEXT DEFAULT 'n'",
    "SELECT thing_id, amount, label, note FROM things ORDER BY thing_id",
  ],
  "UPDATE takes row-value and DEFAULT assignments": [
    "CREATE TABLE tasks (id INTEGER PRIMARY KEY, state TEXT NOT NULL DEFAULT 'open', owner TEXT, n INTEGER DEFAULT 7)",
    "INSERT INTO tasks (id, state, owner, n) VALUES (1, 'done', 'ann', 1), (2, 'done', 'bo', 2)",
    "UPDATE tasks SET (owner, n) = (owner || '!', n + 10) WHERE id = 1 RETURNING id, owner, n",
    "UPDATE tasks SET (owner, n) = ROW('cy', 3) WHERE id = 2",
    "UPDATE tasks SET (owner, n) = ROW('x') WHERE id = 2",
    "UPDATE tasks SET state = DEFAULT, n = DEFAULT WHERE id = 2 RETURNING state, n",
    "UPDATE tasks SET owner = DEFAULT WHERE id = 1",
    "SELECT id, state, owner, n FROM tasks ORDER BY id",
  ],
  "a write stores datetime text and date quotients": [
    "CREATE TABLE stamps (id INTEGER PRIMARY KEY, at TIMESTAMPTZ, day DATE, until DATE, span INTERVAL, note TEXT DEFAULT CAST(TIMESTAMP '2026-05-06 07:08:09.5' AS TEXT), weeks INTEGER GENERATED ALWAYS AS ((until - day) / 7) STORED)",
    "INSERT INTO stamps (id, at, day, until, span) VALUES (1, '2026-01-02 03:04:05.25+00', '2026-01-01', '2026-02-15', '1 day 02:00:00') RETURNING id, note, weeks",
    "INSERT INTO stamps (id, at, day, until, note) SELECT 2, at + INTERVAL '1 hour', day, until + 30, CAST(at AS TEXT) || ' / ' || CAST(day + INTERVAL '1 day' AS TEXT) || ' / ' || span FROM stamps WHERE id = 1 RETURNING id, note, weeks",
    "UPDATE stamps SET note = CONCAT(day, ' ', until - day, ' ', (until - day) / 7, ' ', span, ' ', at) WHERE id = 1 RETURNING note, weeks",
    "UPDATE stamps SET until = until + 7, span = '-3 days 4 hours' WHERE id = 2 RETURNING weeks, CAST(span AS TEXT) AS span",
    "UPDATE stamps SET note = CAST(TO_JSON(at) AS TEXT) WHERE id = 2 RETURNING note",
    "INSERT INTO stamps (id, day, until) VALUES (3, '2026-03-01', '2026-01-01') RETURNING note, weeks",
    "SELECT id, CAST(at AS TEXT) AS at, CAST(day AS TEXT) AS day, CAST(until AS TEXT) AS until, CAST(span AS TEXT) AS span, note, weeks, (until - day) / 7 AS computed FROM stamps ORDER BY id",
  ],
};

describe("DML and DDL forms against PostgreSQL", () => {
  it.each(Object.entries(SCENARIOS))(
    "%s",
    async (_name, statements) => {
      const { db, pg, close } = await databases(),
        minnow = byMinnow(db),
        postgres = byPostgres(pg);
      try {
        for (const sql of statements)
          expect(await outcome(minnow, { sql }), sql).toBe(await outcome(postgres, { sql }));
      } finally {
        await close();
      }
    },
    heavyTestTimeout(30_000),
  );
});
