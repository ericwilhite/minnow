/**
 * Differential DML conformance harness — the mutation counterpart to sql-conformance.test.ts.
 * A seeded generator produces a script of INSERT / UPDATE / DELETE / upsert statements and
 * atomic write scopes; every step applies to MinnowDatabase and to two independent oracles,
 * SQLite (node:sqlite) and PGlite (real PostgreSQL), with equivalent AFTER triggers installed
 * on all three engines. After every step the full table state, the trigger-written audit
 * trail, statement outcomes (success or rejection), and affected-row counts must agree.
 *
 * The triggers are the one dialect split: PostgreSQL has no bare `CREATE TRIGGER … BEGIN … END`
 * form, so the SQLite-flavored fixture triggers are translated into plpgsql trigger functions
 * with the same body. Both spellings write the same audit rows, and the audit table is diffed
 * like any other. MERGE (a PairStep) runs verbatim on Minnow and PGlite but is spelled as
 * UPDATE + INSERT for SQLite; a PairStep compares outcomes and resulting state only, since the
 * spellings report their affected rows differently.
 *
 * The script sticks to the shared semantic surface: quarter-valued amounts keep arithmetic
 * exact, unique keys collide deliberately to exercise conflict paths, and failed statements
 * must leave every engine untouched (per-statement atomicity on all sides).
 *
 * A second table, `accounts`, carries a secondary UNIQUE column and column defaults, so the
 * script also reaches the upsert arbiters PostgreSQL infers beyond the primary key (ON CONFLICT
 * on a UNIQUE column, a targetless DO NOTHING over every unique constraint), the INSERT target
 * alias, the row-value and DEFAULT forms of UPDATE SET, positional VALUES shorter than the
 * table, and numbers assigned to TEXT. A TxStep runs several of those statements inside one
 * BEGIN … COMMIT, so an upsert has to see rows the same transaction staged.
 */
import { DatabaseSync } from "node:sqlite";
import { describe, expect, it } from "vitest";
import { MemoryBlockStore } from "../storage/index.js";
import { mulberry32, seedsFor } from "../testing/seeds.js";
import { positionalToNumbered } from "../testing/oracle.js";
import { MinnowDatabase } from "./database.js";
import { type QueryValue } from "./query.js";

function pick<T>(rng: () => number, values: readonly T[]): T {
  const value = values[Math.floor(rng() * values.length)];
  if (value === undefined) throw new Error("empty pick pool");
  return value;
}

const REGIONS = ["west", "east", "north", "south"] as const;
const LABELS = ["alpha", "bravo", "charlie", "delta", "echo"] as const;

/** A quarter-valued amount in [0, 100): sums and differences stay exact in doubles. */
function quarter(rng: () => number): number {
  return Math.floor(rng() * 400) / 4;
}

const TRIGGERS = [
  "CREATE TRIGGER items_ins AFTER INSERT ON items BEGIN " +
    "INSERT INTO audit (action, item_id, amount) VALUES ('ins', NEW.id, NEW.amount); END",
  // Minnow trigger bodies take bare NEW/OLD references or constants, not expressions over
  // them, so the update audit records the post-image rather than the delta.
  "CREATE TRIGGER items_upd AFTER UPDATE ON items BEGIN " +
    "INSERT INTO audit (action, item_id, amount) VALUES ('upd', NEW.id, NEW.amount); END",
  "CREATE TRIGGER items_del AFTER DELETE ON items BEGIN " +
    "INSERT INTO audit (action, item_id, amount) VALUES ('del', OLD.id, OLD.amount); END",
];

/**
 * Shared by all three engines verbatim. `email` is the secondary UNIQUE arbiter; `tier` and
 * `balance` carry defaults for `SET … = DEFAULT` and short positional VALUES; `note` is TEXT, so
 * a number written to it must arrive as its text form.
 */
const ACCOUNTS_DDL =
  "CREATE TABLE accounts (id INTEGER PRIMARY KEY, email TEXT UNIQUE, " +
  "balance DOUBLE PRECISION NOT NULL DEFAULT 0, tier TEXT NOT NULL DEFAULT 'basic', note TEXT)";
const EMAILS = ["ada@x", "bob@x", "cy@x", "di@x", "ed@x", "flo@x"] as const;
const TABLE_STATES = [
  `SELECT id, region, amount, active, label FROM items ORDER BY id`,
  `SELECT id, email, balance, tier, note FROM accounts ORDER BY id`,
];

async function minnowFixture(): Promise<MinnowDatabase> {
  // autoCompact stays on (the shipped default) so this harness exercises write scopes with
  // background compaction publishing underneath them, which is how it caught the spurious
  // version conflict that write() now rebases over.
  const database = new MinnowDatabase(new MemoryBlockStore(), { rowsPerBlock: 16 });
  await database.createTable({
    name: "items",
    uniqueKey: "id",
    columns: [
      { name: "id", type: "number" },
      { name: "region", type: "string", nullable: true },
      { name: "amount", type: "number" },
      { name: "active", type: "boolean" },
      { name: "label", type: "string" },
    ],
  });
  await database.createTable({
    name: "audit",
    columns: [
      { name: "action", type: "string" },
      { name: "item_id", type: "number", nullable: true },
      { name: "amount", type: "number", nullable: true },
    ],
  });
  for (const trigger of TRIGGERS) await database.execute(trigger);
  await database.execute(ACCOUNTS_DDL);
  return database;
}

function sqliteFixture(): DatabaseSync {
  const database = new DatabaseSync(":memory:");
  database.exec(
    `CREATE TABLE items ("id" INTEGER PRIMARY KEY, "region" TEXT, "amount" REAL, "active" INTEGER, "label" TEXT)`,
  );
  database.exec(`CREATE TABLE audit ("action" TEXT, "item_id" REAL, "amount" REAL)`);
  for (const trigger of TRIGGERS) database.exec(trigger);
  database.exec(ACCOUNTS_DDL);
  return database;
}

/**
 * TRIGGERS, translated: PostgreSQL spells a row trigger as a plpgsql function plus a
 * `FOR EACH ROW EXECUTE FUNCTION` declaration, but the body — one audit INSERT reading NEW/OLD
 * — is the same, so the audit trail stays comparable across all three engines.
 */
const PGLITE_TRIGGERS = [
  `CREATE FUNCTION items_ins_audit() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN ` +
    `INSERT INTO audit (action, item_id, amount) VALUES ('ins', NEW.id, NEW.amount); RETURN NULL; END $$`,
  `CREATE TRIGGER items_ins AFTER INSERT ON items FOR EACH ROW EXECUTE FUNCTION items_ins_audit()`,
  `CREATE FUNCTION items_upd_audit() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN ` +
    `INSERT INTO audit (action, item_id, amount) VALUES ('upd', NEW.id, NEW.amount); RETURN NULL; END $$`,
  `CREATE TRIGGER items_upd AFTER UPDATE ON items FOR EACH ROW EXECUTE FUNCTION items_upd_audit()`,
  `CREATE FUNCTION items_del_audit() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN ` +
    `INSERT INTO audit (action, item_id, amount) VALUES ('del', OLD.id, OLD.amount); RETURN NULL; END $$`,
  `CREATE TRIGGER items_del AFTER DELETE ON items FOR EACH ROW EXECUTE FUNCTION items_del_audit()`,
];

interface PgliteOracle {
  run(
    sql: string,
    params?: QueryValue[],
  ): Promise<{ rows: Array<Record<string, unknown>>; columns: string[]; count: number }>;
  exec(sql: string): Promise<void>;
  close(): Promise<void>;
}

async function pgliteFixture(): Promise<PgliteOracle> {
  const oracle = await pgliteOracle();
  await oracle.exec(
    `CREATE TABLE items ("id" INTEGER PRIMARY KEY, "region" TEXT, "amount" DOUBLE PRECISION, "active" BOOLEAN, "label" TEXT)`,
  );
  await oracle.exec(
    `CREATE TABLE audit ("action" TEXT, "item_id" DOUBLE PRECISION, "amount" DOUBLE PRECISION)`,
  );
  for (const statement of PGLITE_TRIGGERS) await oracle.exec(statement);
  await oracle.exec(ACCOUNTS_DDL);
  return oracle;
}

/** An empty PostgreSQL database behind the oracle interface. */
async function pgliteOracle(): Promise<PgliteOracle> {
  const { PGlite } = await import("@electric-sql/pglite");
  const database = await PGlite.create();
  // int8 and numeric arrive as numbers so counts and numeric math compare directly; the
  // fixtures have no datetime columns, so no timestamp parser is needed.
  const parsers = {
    20: (value: string) => Number(value),
    1700: (value: string) => Number(value),
  };
  return {
    run: async (sql, params) => {
      const result = await database.query(positionalToNumbered(sql), (params ?? []) as unknown[], {
        parsers,
      });
      return {
        rows: result.rows as Array<Record<string, unknown>>,
        columns: result.fields.map(({ name }) => name),
        count: result.affectedRows ?? 0,
      };
    },
    exec: async (sql) => {
      await database.exec(sql);
    },
    close: () => database.close(),
  };
}

// --- Script steps -------------------------------------------------------------------------------

/** One SQL statement applied verbatim to both engines. */
interface SqlStep {
  kind: "sql";
  sql: string;
  params?: QueryValue[];
}

/** One atomic write scope: batch ops on Minnow, the equivalent statements in one SQLite tx. */
interface ScopeStep {
  kind: "scope";
  /** Updates applied by key, then inserted rows, then deletions by key — one commit. */
  updates: Array<{ id: number; amount: number }>;
  inserts: Array<{ id: number; region: string | null; amount: number; label: string }>;
  deletes: number[];
  /** When set, the scope also stages an update to this missing key and must abort whole. */
  poisonKey?: number;
  /**
   * Keys that do not exist, mixed into the scope's delete batch. Deleting them removes
   * nothing and must fire no trigger — the batch API is the only way to reach this path.
   */
  absentDeletes?: number[];
}

/**
 * One logical change spelled differently for each engine — MERGE against the statements SQLite
 * has. Only the resulting state and audit trail are compared, since the two spellings report
 * their affected rows differently.
 */
interface PairStep {
  kind: "pair";
  minnow: SqlStep | { sql: string; params?: QueryValue[] };
  sqlite: Array<{ sql: string; params?: QueryValue[] }>;
}

/**
 * Several statements inside one BEGIN … COMMIT on every engine. PostgreSQL aborts a transaction
 * at its first failed statement where Minnow and SQLite only undo that statement, so the first
 * failure anywhere ends the step: its outcome is compared, and every engine rolls back.
 */
interface TxStep {
  kind: "tx";
  statements: SqlStep[];
}

type Step = SqlStep | ScopeStep | PairStep | TxStep;

interface ScriptState {
  nextId: number;
  nextAccountId: number;
  rng: () => number;
}

type StepTemplate = (state: ScriptState) => Step;

function freshRow(state: ScriptState): {
  id: number;
  region: string | null;
  amount: number;
  label: string;
} {
  const { rng } = state;
  const id = state.nextId;
  state.nextId += 1;
  return {
    id,
    region: rng() < 0.15 ? null : pick(rng, REGIONS),
    amount: quarter(rng),
    label: pick(rng, LABELS),
  };
}

function rowValues(row: ReturnType<typeof freshRow>, rng: () => number): string {
  const region = row.region === null ? "NULL" : `'${row.region}'`;
  const active = rng() < 0.5 ? "TRUE" : "FALSE";
  return `(${String(row.id)}, ${region}, ${String(row.amount)}, ${active}, '${row.label}')`;
}

const stepTemplates: StepTemplate[] = [
  // UPDATE … FROM reads a derived source (SQLite 3.33+ has the same form); DELETE … USING is
  // PostgreSQL-only, so SQLite runs the equivalent IN (subquery) delete.
  (state) => {
    const existing = 1 + Math.floor(state.rng() * Math.max(1, state.nextId - 1));
    const bump = Math.floor(state.rng() * 40) / 4;
    return {
      kind: "sql",
      sql:
        `UPDATE items SET amount = s.amount + ${String(bump)}, label = s.label || '!' ` +
        `FROM (SELECT id, amount, label FROM items WHERE id <= ${String(existing)}) s WHERE s.id = items.id`,
    };
  },
  (state) => {
    const existing = 1 + Math.floor(state.rng() * Math.max(1, state.nextId - 1));
    return {
      kind: "pair",
      minnow: {
        sql: `DELETE FROM items USING (SELECT id FROM items WHERE id = ${String(existing)}) gone WHERE gone.id = items.id`,
      },
      sqlite: [
        {
          sql: `DELETE FROM items WHERE id IN (SELECT id FROM items WHERE id = ${String(existing)})`,
        },
      ],
    };
  },
  // Untyped string constants and parameters land in typed columns in the column's type, as
  // PostgreSQL reads an unknown-typed literal by its target: a numeric spelling for a number
  // column, and a string bound to a placeholder the same way.
  (state) => {
    const row = freshRow(state);
    const region = row.region === null ? "NULL" : `'${row.region}'`;
    return {
      kind: "sql",
      sql: `INSERT INTO items (id, region, amount, active, label) VALUES ('${String(row.id)}', ${region}, '${String(row.amount)}', TRUE, '${row.label}')`,
    };
  },
  (state) => {
    const row = freshRow(state);
    return {
      kind: "sql",
      sql: `INSERT INTO items (id, region, amount, active, label) VALUES (?, ?, ?, FALSE, ?)`,
      params: [row.id, row.region, String(row.amount), row.label],
    };
  },
  (state) => {
    const existing = 1 + Math.floor(state.rng() * Math.max(1, state.nextId - 1));
    const amount = Math.floor(state.rng() * 400) / 4;
    return {
      kind: "sql",
      sql: `UPDATE items SET amount = '${String(amount)}' WHERE id = ${String(existing)}`,
    };
  },
  (state) => {
    const existing = 1 + Math.floor(state.rng() * Math.max(1, state.nextId - 1));
    const collide = { ...freshRow(state), id: existing };
    return {
      kind: "sql",
      sql:
        `INSERT INTO items (id, region, amount, active, label) VALUES ${rowValues(collide, state.rng)} ` +
        `ON CONFLICT (id) DO UPDATE SET amount = '${String(collide.amount)}', label = EXCLUDED.label`,
    };
  },
  // Plain multi-row insert with fresh keys.
  (state) => {
    const count = 1 + Math.floor(state.rng() * 3);
    const rows = Array.from({ length: count }, () => freshRow(state));
    return {
      kind: "sql",
      sql: `INSERT INTO items (id, region, amount, active, label) VALUES ${rows
        .map((row) => rowValues(row, state.rng))
        .join(", ")}`,
    };
  },
  // Insert colliding with an existing key: DO NOTHING keeps the old row on both engines.
  (state) => {
    const existing = 1 + Math.floor(state.rng() * Math.max(1, state.nextId - 1));
    const fresh = freshRow(state);
    const collide = { ...freshRow(state), id: existing };
    return {
      kind: "sql",
      sql:
        `INSERT INTO items (id, region, amount, active, label) VALUES ` +
        `${rowValues(collide, state.rng)}, ${rowValues(fresh, state.rng)} ` +
        `ON CONFLICT (id) DO NOTHING`,
    };
  },
  // Upsert: DO UPDATE overwrites a subset of non-key columns from EXCLUDED.
  (state) => {
    const existing = 1 + Math.floor(state.rng() * Math.max(1, state.nextId - 1));
    const collide = { ...freshRow(state), id: existing };
    return {
      kind: "sql",
      sql:
        `INSERT INTO items (id, region, amount, active, label) VALUES ${rowValues(collide, state.rng)} ` +
        `ON CONFLICT (id) DO UPDATE SET amount = EXCLUDED.amount, label = EXCLUDED.label`,
    };
  },
  // The same upsert listing every non-key column. Minnow routes this shape differently from
  // the subset form, so trigger firing must stay identical across the two.
  (state) => {
    const existing = 1 + Math.floor(state.rng() * Math.max(1, state.nextId - 1));
    const collide = { ...freshRow(state), id: existing };
    return {
      kind: "sql",
      sql:
        `INSERT INTO items (id, region, amount, active, label) VALUES ${rowValues(collide, state.rng)} ` +
        `ON CONFLICT (id) DO UPDATE SET region = EXCLUDED.region, amount = EXCLUDED.amount, ` +
        `active = EXCLUDED.active, label = EXCLUDED.label`,
    };
  },
  // Arithmetic update over a region predicate.
  (state) => ({
    kind: "sql",
    sql: `UPDATE items SET amount = amount + ? WHERE region = ?`,
    params: [quarter(state.rng) - 50, pick(state.rng, REGIONS)],
  }),
  // PostgreSQL predicates on the write path: a row comparison chooses the rows to update, and
  // the standard string functions build the new value. Both engines have to agree on which
  // rows matched as well as on what they became.
  (state) => ({
    // RTRIM rather than TRIM(TRAILING …): SQLite has no side keyword, and the point here is
    // the write path, which the read harness's TRIM cases already cover for the syntax.
    kind: "sql",
    sql: `UPDATE items SET label = RTRIM(label, '+') WHERE id >= ? AND id < ? RETURNING id, label`,
    params: [1 + Math.floor(state.rng() * state.nextId), state.nextId + 5],
  }),
  (state) => ({
    kind: "sql",
    sql: `DELETE FROM items WHERE (region, active) IN ((?, TRUE), (?, FALSE)) AND amount < ? RETURNING id`,
    params: [pick(state.rng, REGIONS), pick(state.rng, REGIONS), quarter(state.rng)],
  }),
  (state) => ({
    kind: "sql",
    sql: `UPDATE items SET amount = amount + ? WHERE (amount, id) > (?, ?) RETURNING id, amount`,
    params: [quarter(state.rng) / 4, quarter(state.rng), Math.floor(state.rng() * state.nextId)],
  }),
  // F312: the same rows a MERGE touches, written as the statements SQLite has. The two engines
  // have to agree on which rows matched, what they became, and which triggers fired — MERGE is
  // only worth having if it is exactly the sum of those parts.
  (state) => {
    const existing = 1 + Math.floor(state.rng() * Math.max(1, state.nextId - 1));
    const fresh = state.nextId + 50_000 + Math.floor(state.rng() * 1_000);
    const amount = quarter(state.rng);
    const label = pick(state.rng, LABELS);
    const source =
      `SELECT ${String(existing)} AS id, ${String(amount)} AS amount ` +
      `UNION ALL SELECT ${String(fresh)} AS id, ${String(amount)} AS amount`;
    // The same rows as a VALUES list, whose columns only the alias names.
    const using =
      fresh % 2 === 0
        ? `(${source}) s`
        : `(VALUES (${String(existing)}, ${String(amount)}), (${String(fresh)}, ${String(amount)})) AS s(id, amount)`;
    return {
      kind: "pair",
      minnow: {
        sql:
          `MERGE INTO items t USING ${using} ON t.id = s.id ` +
          `WHEN MATCHED THEN UPDATE SET amount = s.amount, label = '${label}' ` +
          `WHEN NOT MATCHED THEN INSERT (id, region, amount, active, label) ` +
          `VALUES (s.id, 'west', s.amount, TRUE, '${label}')`,
      },
      sqlite: [
        {
          sql: `UPDATE items SET amount = ${String(amount)}, label = '${label}' WHERE id IN (${String(existing)}, ${String(fresh)})`,
        },
        {
          sql:
            `INSERT INTO items (id, region, amount, active, label) ` +
            `SELECT s.id, 'west', s.amount, 1, '${label}' FROM (${source}) s ` +
            `WHERE s.id NOT IN (SELECT id FROM items)`,
        },
      ],
    };
  },
  // Update over a key range, RETURNING the affected rows.
  (state) => {
    const low = 1 + Math.floor(state.rng() * state.nextId);
    return {
      kind: "sql",
      sql: `UPDATE items SET label = label || '+', active = ${state.rng() < 0.5 ? "TRUE" : "FALSE"} WHERE id >= ? AND id < ? RETURNING id, label, active`,
      params: [low, low + 1 + Math.floor(state.rng() * 20)],
    };
  },
  // Update through a modulo predicate (touches rows across every block).
  (state) => ({
    kind: "sql",
    sql: `UPDATE items SET amount = amount - ? WHERE id % ? = 0 AND amount > ?`,
    params: [quarter(state.rng) / 2, 3 + Math.floor(state.rng() * 5), quarter(state.rng)],
  }),
  // An empty RETURNING result still has a schema. Row-only comparison cannot see a renamed or
  // reordered projection here, so keep one deterministically empty case in every generated round.
  () => ({
    kind: "sql",
    sql: `UPDATE items SET label = label WHERE id = -1 RETURNING label, id`,
  }),
  // Bounded delete, RETURNING what fell.
  (state) => ({
    kind: "sql",
    sql: `DELETE FROM items WHERE id % ? = ? AND amount < ? RETURNING id, amount`,
    params: [7 + Math.floor(state.rng() * 6), Math.floor(state.rng() * 7), quarter(state.rng)],
  }),
  // INSERT ... SELECT: copy a slice of rows to guaranteed-fresh ids.
  (state) => {
    const base = state.nextId + 100_000;
    const residue = Math.floor(state.rng() * 9);
    const step: SqlStep = {
      kind: "sql",
      sql:
        `INSERT INTO items (id, region, amount, active, label) ` +
        `SELECT id + ${String(base)} AS id, region, amount, active, label FROM items ` +
        `WHERE id % 9 = ${String(residue)} AND id < ${String(base)}`,
    };
    state.nextId = base + state.nextId;
    return step;
  },
  // Atomic write scope: transfer-shaped updates plus an insert and a delete in one commit.
  (state) => {
    const { rng } = state;
    const updates = Array.from({ length: 2 }, () => ({
      id: 1 + Math.floor(rng() * state.nextId),
      amount: quarter(rng),
    }));
    const inserts = [freshRow(state)];
    const deletes = [1 + Math.floor(rng() * state.nextId)];
    return { kind: "scope", updates, inserts, deletes };
  },
  // Poisoned write scope: one staged update targets a missing key, everything must vanish.
  (state) => ({
    kind: "scope",
    updates: [{ id: 1 + Math.floor(state.rng() * state.nextId), amount: quarter(state.rng) }],
    inserts: [freshRow(state)],
    deletes: [],
    poisonKey: 9_999_999,
  }),
  // A delete batch mixing real keys with keys that were never there.
  (state) => ({
    kind: "scope",
    updates: [],
    inserts: [],
    deletes: [1 + Math.floor(state.rng() * state.nextId)],
    absentDeletes: [8_000_001 + Math.floor(state.rng() * 1000), 8_500_001],
  }),
  // --- accounts: arbiters beyond the primary key, and the PostgreSQL write spellings ---------
  // ON CONFLICT (email) arbitrates by the UNIQUE column: a colliding proposal updates the row
  // holding that email, under its own key, through the target alias. Ids stay fresh so the only
  // conflict is the email; one statement never proposes an email twice, where PostgreSQL
  // refuses to touch a row a second time and SQLite applies both.
  (state) => {
    const count = 1 + Math.floor(state.rng() * 2);
    const emails = [...EMAILS].sort(() => state.rng() - 0.5).slice(0, count);
    const rows = emails.map((email) => {
      const id = state.nextAccountId;
      state.nextAccountId += 1;
      return `(${String(id)}, '${email}', ${String(quarter(state.rng))})`;
    });
    return {
      kind: "sql",
      sql:
        `INSERT INTO accounts AS a (id, email, balance) VALUES ${rows.join(", ")} ` +
        `ON CONFLICT (email) DO UPDATE SET balance = a.balance + EXCLUDED.balance, note = 'merged' ` +
        `WHERE a.balance < ? RETURNING id, email, balance, note`,
      params: [quarter(state.rng) + 25],
    };
  },
  // A targetless DO NOTHING skips a proposal that collides on any unique constraint — the key or
  // the email — including a repeat of an earlier proposal in the same VALUES list.
  (state) => {
    const rows = Array.from({ length: 3 }, () => {
      const reuse = state.rng() < 0.4 && state.nextAccountId > 1;
      const id = reuse
        ? 1 + Math.floor(state.rng() * (state.nextAccountId - 1))
        : state.nextAccountId++;
      const email = state.rng() < 0.15 ? "NULL" : `'${pick(state.rng, EMAILS)}'`;
      return `(${String(id)}, ${email}, ${String(quarter(state.rng))})`;
    });
    return {
      kind: "sql",
      sql: `INSERT INTO accounts (id, email, balance) VALUES ${rows.join(", ")} ON CONFLICT DO NOTHING RETURNING id, email`,
    };
  },
  // DO NOTHING targeted at the email: an id collision with a fresh email is still an error.
  (state) => {
    const reuse = state.rng() < 0.3 && state.nextAccountId > 1;
    const id = reuse
      ? 1 + Math.floor(state.rng() * (state.nextAccountId - 1))
      : state.nextAccountId++;
    return {
      kind: "sql",
      sql: `INSERT INTO accounts (id, email, balance) VALUES (?, ?, ?) ON CONFLICT (email) DO NOTHING`,
      params: [id, pick(state.rng, EMAILS), quarter(state.rng)],
    };
  },
  // SET (a, b) = (…): the row-value assignment, reading the pre-update row, with a number
  // written to the TEXT column as its text form.
  (state) => ({
    kind: "sql",
    sql: `UPDATE accounts SET (balance, note) = (balance + ?, id * 3) WHERE id % ? = ? RETURNING id, balance, note`,
    params: [quarter(state.rng) - 50, 2 + Math.floor(state.rng() * 3), Math.floor(state.rng() * 2)],
  }),
  // SET column = DEFAULT, which SQLite spells with the default's value.
  (state) => {
    const modulus = 2 + Math.floor(state.rng() * 3);
    const tier = pick(state.rng, ["gold", "silver"]);
    return state.rng() < 0.5
      ? {
          kind: "pair",
          minnow: {
            sql: `UPDATE accounts SET tier = DEFAULT, note = NULL WHERE id % ${String(modulus)} = 0`,
          },
          sqlite: [
            {
              sql: `UPDATE accounts SET tier = 'basic', note = NULL WHERE id % ${String(modulus)} = 0`,
            },
          ],
        }
      : {
          kind: "sql",
          sql: `UPDATE accounts SET tier = '${tier}' WHERE id % ${String(modulus)} = 1`,
        };
  },
  // Positional VALUES shorter than the table fill its leading columns; the rest take their
  // defaults. SQLite requires the column list for the same row. A number constant written to the
  // TEXT column stores its text form (a constant, because node:sqlite binds every JavaScript
  // number as REAL, which SQLite's TEXT affinity would spell '28.0').
  (state) => {
    const id = state.nextAccountId;
    state.nextAccountId += 1;
    const email = `u${String(id)}@x`;
    return state.rng() < 0.5
      ? {
          kind: "pair",
          minnow: { sql: `INSERT INTO accounts VALUES (?, ?)`, params: [id, email] },
          sqlite: [{ sql: `INSERT INTO accounts (id, email) VALUES (?, ?)`, params: [id, email] }],
        }
      : {
          kind: "sql",
          sql: `INSERT INTO accounts (id, email, note) VALUES (?, ?, ${String(id * 7)})`,
          params: [id, email],
        };
  },
  // One transaction: an upsert and a DO NOTHING have to see the rows the same transaction
  // staged — including one it deleted — not only committed state.
  (state) => {
    const email = pick(state.rng, EMAILS);
    const first = state.nextAccountId;
    state.nextAccountId += 3;
    return {
      kind: "tx",
      statements: [
        { kind: "sql", sql: `DELETE FROM accounts WHERE email = ?`, params: [email] },
        {
          kind: "sql",
          sql: `INSERT INTO accounts (id, email, balance) VALUES (?, ?, 1) ON CONFLICT (email) DO UPDATE SET balance = accounts.balance + 1`,
          params: [first, email],
        },
        {
          kind: "sql",
          sql: `INSERT INTO accounts (id, email, balance) VALUES (?, ?, 2) ON CONFLICT (email) DO UPDATE SET balance = accounts.balance + 10 RETURNING id, balance`,
          params: [first + 1, email],
        },
        {
          kind: "sql",
          sql: `INSERT INTO accounts (id, email) VALUES (?, ?) ON CONFLICT DO NOTHING`,
          params: [first + 2, email],
        },
        {
          kind: "sql",
          sql: `UPDATE accounts SET email = NULL WHERE id = ?`,
          params: [first],
        },
        {
          kind: "sql",
          sql: `INSERT INTO accounts (id, email) VALUES (?, ?) ON CONFLICT DO NOTHING RETURNING id`,
          params: [first + 2, email],
        },
      ],
    };
  },
];

function buildScript(seed: number): Step[] {
  const state: ScriptState = { nextId: 1, nextAccountId: 1, rng: mulberry32(seed) };
  const script: Step[] = [];
  // Seed rows so the first predicates have something to chew on.
  for (let index = 0; index < 8; index += 1) {
    const template = stepTemplates[0];
    if (template) script.push(template(state));
  }
  for (let round = 0; round < 6; round += 1) {
    for (const template of stepTemplates) script.push(template(state));
  }
  return script;
}

// --- Comparison ---------------------------------------------------------------------------------

function normalize(value: unknown): unknown {
  if (value === true) return 1;
  if (value === false) return 0;
  if (value === undefined) return { missingValue: true };
  if (typeof value === "bigint") {
    const numeric = Number(value);
    if (!Number.isSafeInteger(numeric))
      throw new Error("Oracle integer exceeds exact numeric range");
    return numeric;
  }
  if (typeof value === "number") {
    if (Object.is(value, -0)) return 0;
    if (!Number.isFinite(value)) return { nonFiniteNumber: String(value) };
    // This corpus uses exact quarter-valued arithmetic; rounding would hide wrong answers.
    return value;
  }
  return value;
}

/** Renders an unknown thrown value for a failure message. */
function describeError(error: unknown): string {
  return error instanceof Error ? error.message : JSON.stringify(error);
}

function rowKey(row: Record<string, unknown>): string {
  return JSON.stringify(
    Object.keys(row)
      .sort()
      .map((key) => [key, normalize(row[key])]),
  );
}

function keys(rows: ReadonlyArray<Record<string, unknown>>, ordered: boolean): string[] {
  const mapped = rows.map(rowKey);
  return ordered ? mapped : [...mapped].sort();
}

function sameColumns(left: readonly string[], right: readonly string[]): boolean {
  return left.length === right.length && left.every((column, index) => column === right[index]);
}

function diffSummary(label: string, oracle: string, left: string[], right: string[]): string {
  const firstDiff = left.findIndex((key, index) => key !== right[index]);
  const at = firstDiff === -1 ? Math.min(left.length, right.length) : firstDiff;
  return [
    `${label}: ${String(left.length)} vs ${String(right.length)} rows`,
    `  first difference at row ${String(at)}:`,
    `    minnow: ${left[at] ?? "(missing)"}`,
    `    ${oracle}: ${right[at] ?? "(missing)"}`,
  ].join("\n");
}

function sqliteParams(params: QueryValue[] | undefined): Array<string | number | null> {
  return (params ?? []).map((value) => {
    if (value === null) return null;
    if (value === true) return 1;
    if (value === false) return 0;
    if (value instanceof Date) return value.toISOString();
    return value;
  });
}

// --- The harness --------------------------------------------------------------------------------

describe("DML conformance against SQLite and PGlite", () => {
  it("rejects lossy comparisons and ambiguous RETURNING column names", () => {
    for (const value of [
      Number.NaN,
      Number.POSITIVE_INFINITY,
      Number.NEGATIVE_INFINITY,
      undefined,
    ]) {
      expect(rowKey({ amount: value })).not.toBe(rowKey({ amount: null }));
    }
    expect(rowKey({ amount: 1.0000000001 })).not.toBe(rowKey({ amount: 1.0000000002 }));
    expect(() => rowKey({ amount: 9007199254740993n })).toThrow("exact numeric range");
    expect(sameColumns(["a,b", "c"], ["a", "b,c"])).toBe(false);
  });
  it.each(seedsFor("sql-mutation-conformance", [0xd1ffe4]))(
    "agrees on state, triggers, outcomes, and row counts across a seeded mutation script (seed %s)",
    async (seed) => {
      const script = buildScript(seed);
      const minnow = await minnowFixture();
      const sqlite = sqliteFixture();
      const pglite = await pgliteFixture();
      const failures: string[] = [];
      let pgliteCompared = 0;

      const compareState = async (label: string): Promise<void> => {
        for (const stateSql of TABLE_STATES) {
          const minnowState = keys((await minnow.query(stateSql)).rows, true);
          const sqliteState = keys(sqlite.prepare(stateSql).all(), true);
          if (minnowState.join("\n") !== sqliteState.join("\n")) {
            failures.push(`${label}\n${diffSummary(stateSql, "sqlite", minnowState, sqliteState)}`);
          }
          const pgliteState = keys((await pglite.run(stateSql)).rows, true);
          if (minnowState.join("\n") !== pgliteState.join("\n")) {
            failures.push(`${label}\n${diffSummary(stateSql, "pglite", minnowState, pgliteState)}`);
          }
        }
        const auditSql = `SELECT action, item_id, amount FROM audit`;
        const minnowAudit = keys((await minnow.query(auditSql)).rows, false);
        const sqliteAudit = keys(sqlite.prepare(auditSql).all(), false);
        if (minnowAudit.join("\n") !== sqliteAudit.join("\n")) {
          failures.push(
            `${label}\n${diffSummary("audit trail", "sqlite", minnowAudit, sqliteAudit)}`,
          );
        }
        const pgliteAudit = keys((await pglite.run(auditSql)).rows, false);
        if (minnowAudit.join("\n") !== pgliteAudit.join("\n")) {
          failures.push(
            `${label}\n${diffSummary("audit trail", "pglite", minnowAudit, pgliteAudit)}`,
          );
        }
      };

      /** Runs one statement on every engine and compares; true when any engine rejected it. */
      const runSql = async (step: SqlStep, label: string): Promise<boolean> => {
        const returning = step.sql.includes("RETURNING");
        let minnowError: unknown;
        let minnowCount: number | undefined;
        let minnowReturned: string[] | undefined;
        let minnowReturnedColumns: string[] | undefined;
        try {
          const result = await minnow.execute(step.sql, step.params);
          if (result.kind === "insert" || result.kind === "update" || result.kind === "delete") {
            minnowCount = result.rowCount;
            if (returning) {
              minnowReturned = keys(result.returnedRows ?? [], false);
              minnowReturnedColumns = result.returnedColumns ?? [];
            }
          }
        } catch (error) {
          minnowError = error;
        }
        let sqliteError: unknown;
        let sqliteCount: number | undefined;
        let sqliteReturned: string[] | undefined;
        let sqliteReturnedColumns: string[] | undefined;
        try {
          const prepared = sqlite.prepare(step.sql);
          if (returning) {
            const rows = prepared.all(...sqliteParams(step.params));
            sqliteReturned = keys(rows, false);
            sqliteReturnedColumns = prepared.columns().map(({ name }) => name);
            sqliteCount = rows.length;
          } else {
            sqliteCount = Number(prepared.run(...sqliteParams(step.params)).changes);
          }
        } catch (error) {
          sqliteError = error;
        }
        let pgliteError: unknown;
        let pgliteCount: number | undefined;
        let pgliteReturned: string[] | undefined;
        let pgliteReturnedColumns: string[] | undefined;
        try {
          const result = await pglite.run(step.sql, step.params);
          pgliteCount = returning ? result.rows.length : result.count;
          if (returning) {
            pgliteReturned = keys(result.rows, false);
            pgliteReturnedColumns = result.columns;
          }
        } catch (error) {
          pgliteError = error;
        }
        pgliteCompared += 1;
        const compareOracle = (
          oracle: string,
          oracleError: unknown,
          oracleCount: number | undefined,
          oracleReturned: string[] | undefined,
          oracleReturnedColumns: string[] | undefined,
        ): void => {
          if ((minnowError === undefined) !== (oracleError === undefined)) {
            failures.push(
              `${label}\n  outcome diverged: minnow ${
                minnowError === undefined ? "succeeded" : `threw: ${describeError(minnowError)}`
              }; ${oracle} ${
                oracleError === undefined ? "succeeded" : `threw: ${describeError(oracleError)}`
              }`,
            );
            return;
          }
          if (minnowError !== undefined) return; // Both rejected; compareState confirms no damage.
          if (
            minnowCount !== undefined &&
            oracleCount !== undefined &&
            minnowCount !== oracleCount
          ) {
            failures.push(
              `${label}\n  affected rows diverged: minnow ${String(minnowCount)}, ${oracle} ${String(oracleCount)}`,
            );
          }
          if (
            minnowReturned !== undefined &&
            oracleReturned !== undefined &&
            minnowReturned.join("\n") !== oracleReturned.join("\n")
          ) {
            failures.push(
              `${label}\n${diffSummary("RETURNING rows", oracle, minnowReturned, oracleReturned)}`,
            );
          }
          if (
            minnowReturnedColumns !== undefined &&
            oracleReturnedColumns !== undefined &&
            !sameColumns(minnowReturnedColumns, oracleReturnedColumns)
          ) {
            failures.push(
              `${label}\n  RETURNING column order/names diverged:\n` +
                `    minnow: ${minnowReturnedColumns.join(", ")}\n` +
                `    ${oracle}: ${oracleReturnedColumns.join(", ")}`,
            );
          }
        };
        compareOracle("sqlite", sqliteError, sqliteCount, sqliteReturned, sqliteReturnedColumns);
        compareOracle("pglite", pgliteError, pgliteCount, pgliteReturned, pgliteReturnedColumns);
        return minnowError !== undefined || sqliteError !== undefined || pgliteError !== undefined;
      };

      const runTx = async (step: TxStep, label: string): Promise<void> => {
        await minnow.execute("BEGIN");
        sqlite.exec("BEGIN");
        await pglite.exec("BEGIN");
        let failed = false;
        for (const [position, statement] of step.statements.entries()) {
          const statementLabel = `${label} [${String(position)}] ${statement.sql} :: ${JSON.stringify(
            statement.params ?? [],
          )}`;
          if (await runSql(statement, statementLabel)) {
            failed = true;
            break;
          }
        }
        const finish = failed ? "ROLLBACK" : "COMMIT";
        await minnow.execute(finish);
        sqlite.exec(finish);
        await pglite.exec(finish);
      };

      const runPair = async (step: PairStep, label: string): Promise<void> => {
        let minnowError: unknown;
        try {
          await minnow.execute(step.minnow.sql, step.minnow.params);
        } catch (error) {
          minnowError = error;
        }
        let sqliteError: unknown;
        try {
          sqlite.exec("BEGIN");
          for (const statement of step.sqlite) {
            sqlite.prepare(statement.sql).run(...sqliteParams(statement.params));
          }
          sqlite.exec("COMMIT");
        } catch (error) {
          sqlite.exec("ROLLBACK");
          sqliteError = error;
        }
        // PGlite speaks the Minnow spelling (MERGE) directly, so it runs verbatim. Affected-row
        // reporting still differs between MERGE and its UPDATE + INSERT expansion, so a PairStep
        // compares outcomes here and leaves the row-level evidence to compareState.
        let pgliteError: unknown;
        try {
          await pglite.run(step.minnow.sql, step.minnow.params);
        } catch (error) {
          pgliteError = error;
        }
        pgliteCompared += 1;
        for (const [oracle, oracleError] of [
          ["sqlite", sqliteError],
          ["pglite", pgliteError],
        ] as const) {
          if ((minnowError === undefined) !== (oracleError === undefined)) {
            failures.push(
              `${label}\n  outcome diverged: minnow ${
                minnowError === undefined ? "succeeded" : `threw: ${describeError(minnowError)}`
              }; ${oracle} ${
                oracleError === undefined ? "succeeded" : `threw: ${describeError(oracleError)}`
              }`,
            );
          }
        }
      };

      const runScope = async (step: ScopeStep, label: string): Promise<void> => {
        // Resolve staged updates/deletes against current state so both engines see identical ops:
        // Minnow's updateBatch requires existing keys, so filter to rows that exist right now.
        const present = new Set(
          ((await minnow.query(`SELECT id FROM items`)).rows as Array<{ id: number }>).map(
            (row) => row.id,
          ),
        );
        const updates = step.updates.filter((update) => present.has(update.id));
        const deletes = step.deletes.filter(
          (id) => present.has(id) && !updates.some((update) => update.id === id),
        );
        let minnowError: unknown;
        try {
          await minnow.write(async (tx) => {
            for (const update of updates) {
              await tx.updateBatch("items", {
                keys: [update.id],
                changes: { amount: [update.amount] },
              });
            }
            if (step.inserts.length > 0) {
              await tx.insertBatch("items", {
                columns: {
                  id: step.inserts.map((row) => row.id),
                  region: step.inserts.map((row) => row.region),
                  amount: step.inserts.map((row) => row.amount),
                  active: step.inserts.map(() => true),
                  label: step.inserts.map((row) => row.label),
                },
              });
            }
            const deleteKeys = [...deletes, ...(step.absentDeletes ?? [])];
            if (deleteKeys.length > 0) await tx.deleteBatch("items", { keys: deleteKeys });
            if (step.poisonKey !== undefined) {
              await tx.updateBatch("items", { keys: [step.poisonKey], changes: { amount: [0] } });
            }
          });
        } catch (error) {
          minnowError = error;
        }
        if (step.poisonKey !== undefined && minnowError === undefined) {
          failures.push(`${label}\n  poisoned scope was expected to abort but committed`);
          return;
        }
        if (step.poisonKey === undefined && minnowError !== undefined) {
          failures.push(`${label}\n  scope unexpectedly aborted: ${describeError(minnowError)}`);
          return;
        }
        if (minnowError !== undefined) return; // Aborted scope: the oracles apply nothing either.
        sqlite.exec("BEGIN");
        try {
          for (const update of updates) {
            sqlite
              .prepare(`UPDATE items SET amount = ? WHERE id = ?`)
              .run(update.amount, update.id);
          }
          for (const row of step.inserts) {
            sqlite
              .prepare(
                `INSERT INTO items (id, region, amount, active, label) VALUES (?, ?, ?, 1, ?)`,
              )
              .run(row.id, row.region, row.amount, row.label);
          }
          for (const id of deletes) sqlite.prepare(`DELETE FROM items WHERE id = ?`).run(id);
          sqlite.exec("COMMIT");
        } catch (error) {
          sqlite.exec("ROLLBACK");
          failures.push(`${label}\n  sqlite mirror transaction failed: ${describeError(error)}`);
        }
        try {
          await pglite.exec("BEGIN");
          for (const update of updates) {
            await pglite.run(`UPDATE items SET amount = ? WHERE id = ?`, [
              update.amount,
              update.id,
            ]);
          }
          for (const row of step.inserts) {
            await pglite.run(
              `INSERT INTO items (id, region, amount, active, label) VALUES (?, ?, ?, TRUE, ?)`,
              [row.id, row.region, row.amount, row.label],
            );
          }
          for (const id of deletes) await pglite.run(`DELETE FROM items WHERE id = ?`, [id]);
          await pglite.exec("COMMIT");
        } catch (error) {
          await pglite.exec("ROLLBACK");
          failures.push(`${label}\n  pglite mirror transaction failed: ${describeError(error)}`);
        }
        pgliteCompared += 1;
      };

      try {
        for (const [index, step] of script.entries()) {
          const label =
            step.kind === "sql"
              ? `#${String(index)} ${step.sql} :: ${JSON.stringify(step.params ?? [])}`
              : step.kind === "pair"
                ? `#${String(index)} ${step.minnow.sql}`
                : step.kind === "tx"
                  ? `#${String(index)} transaction`
                  : `#${String(index)} write-scope ${JSON.stringify({
                      updates: step.updates,
                      inserts: step.inserts.map((row) => row.id),
                      deletes: step.deletes,
                      poisonKey: step.poisonKey,
                    })}`;
          if (step.kind === "sql") await runSql(step, label);
          else if (step.kind === "pair") await runPair(step, label);
          else if (step.kind === "tx") await runTx(step, label);
          else await runScope(step, label);
          await compareState(label);
          if (failures.length >= 10) break; // Divergence cascades; stop at a useful sample.
        }
      } finally {
        await minnow.close();
        sqlite.close();
        await pglite.close();
      }
      expect(script.length).toBeGreaterThan(60);
      if (failures.length > 0) {
        expect.fail(
          `${String(failures.length)} DML conformance divergences:\n\n` +
            failures.slice(0, 10).join("\n\n"),
        );
      }
      // The PGlite leg is only worth something while it actually runs: every SQL statement, MERGE
      // pair, and committed write scope must have been diffed against PostgreSQL as well. The floor
      // sits after the failure report so a real divergence is read before a coverage shortfall.
      expect(pgliteCompared).toBeGreaterThan(60);
    },
    180_000,
  );
});

// --- Hand-written scenarios ---------------------------------------------------------------------

/**
 * One statement of a scenario. A string runs verbatim everywhere; an object respells it for an
 * oracle that lacks the form, or leaves that oracle out (`null`) — only for a step whose effect
 * the scenario never reads back from that oracle, so the engines' states stay comparable.
 */
type ScenarioStatement = string | { sql: string; sqlite?: string | null; pg?: string | null };

interface Scenario {
  name: string;
  statements: ScenarioStatement[];
}

/**
 * Shapes the generated script cannot reach: composite conflict targets written in another
 * column order, a target that names no constraint, a targetless DO NOTHING over several unique
 * constraints, column renames and the statements that read the new name, ADD COLUMN IF NOT
 * EXISTS, the INSERT alias in RETURNING, and UPDATE's row-value and DEFAULT assignments. Every
 * statement is diffed against SQLite and PostgreSQL for its outcome, affected rows, and returned
 * rows; a SELECT's rows are compared in order, so each one has an ORDER BY.
 */
const SCENARIOS: Scenario[] = [
  {
    name: "a conflict target names its constraint in any column order",
    statements: [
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
      // Under a UNIQUE arbiter the proposals' own keys decide nothing for rows that update.
      "INSERT INTO codes VALUES (9, 1, 'a', 1), (9, 1, 'b', 2) ON CONFLICT (x, y) DO UPDATE SET v = EXCLUDED.v",
      "INSERT INTO codes VALUES (20, 5, 'q', 1), (20, 6, 'q', 2) ON CONFLICT (x, y) DO UPDATE SET v = 0",
      "SELECT a, b, v FROM pairs ORDER BY a, b",
      "SELECT id, x, y, v FROM codes ORDER BY id",
    ],
  },
  {
    name: "a targetless DO NOTHING arbitrates every unique constraint",
    statements: [
      "CREATE TABLE people (id INTEGER PRIMARY KEY, email TEXT UNIQUE, x INTEGER, y INTEGER, UNIQUE (x, y))",
      "INSERT INTO people VALUES (1, 'a', 1, 1)",
      "INSERT INTO people VALUES (2, 'a', 2, 2), (3, 'b', 1, 1), (1, 'c', 3, 3), (4, 'd', 4, 4) ON CONFLICT DO NOTHING RETURNING id",
      "INSERT INTO people VALUES (5, 'e', NULL, 1), (6, 'f', NULL, 1), (7, 'e', 7, 7) ON CONFLICT DO NOTHING RETURNING id",
      "SELECT id, email, x, y FROM people ORDER BY id",
    ],
  },
  {
    name: "the INSERT target alias qualifies conflict expressions and RETURNING",
    statements: [
      "CREATE TABLE stock (sku TEXT PRIMARY KEY, qty INTEGER NOT NULL)",
      "INSERT INTO stock VALUES ('a', 1)",
      "INSERT INTO stock AS s VALUES ('a', 5), ('b', 2) ON CONFLICT (sku) DO UPDATE SET qty = s.qty + EXCLUDED.qty WHERE s.qty < 10 RETURNING sku, qty * 2 AS doubled",
      {
        sql: "INSERT INTO stock AS s VALUES ('c', 3) RETURNING s.sku, s.qty",
        sqlite: "INSERT INTO stock AS s VALUES ('c', 3) RETURNING sku, qty",
      },
      {
        sql: "INSERT INTO stock AS s VALUES ('d', 4) RETURNING s.*",
        sqlite: "INSERT INTO stock AS s VALUES ('d', 4) RETURNING *",
      },
      "SELECT sku, qty FROM stock ORDER BY sku",
    ],
  },
  {
    name: "a renamed column keeps its rows, index, uniqueness, and key",
    statements: [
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
      { sql: "ALTER TABLE things ADD COLUMN IF NOT EXISTS amount INTEGER", sqlite: null },
      {
        sql: "ALTER TABLE things ADD COLUMN IF NOT EXISTS note TEXT DEFAULT 'n'",
        sqlite: "ALTER TABLE things ADD COLUMN note TEXT DEFAULT 'n'",
      },
      "SELECT thing_id, amount, label, note FROM things ORDER BY thing_id",
    ],
  },
  {
    name: "UPDATE takes the row-value and DEFAULT assignments",
    statements: [
      "CREATE TABLE tasks (id INTEGER PRIMARY KEY, state TEXT NOT NULL DEFAULT 'open', owner TEXT, n INTEGER DEFAULT 7)",
      "INSERT INTO tasks (id, state, owner, n) VALUES (1, 'done', 'ann', 1), (2, 'done', 'bo', 2)",
      "UPDATE tasks SET (owner, n) = (owner || '!', n + 10) WHERE id = 1 RETURNING id, owner, n",
      {
        sql: "UPDATE tasks SET (owner, n) = ROW('cy', 3) WHERE id = 2",
        sqlite: "UPDATE tasks SET (owner, n) = ('cy', 3) WHERE id = 2",
      },
      "UPDATE tasks SET (owner, n) = ROW('x') WHERE id = 2",
      {
        sql: "UPDATE tasks SET state = DEFAULT, n = DEFAULT WHERE id = 2 RETURNING state, n",
        sqlite: "UPDATE tasks SET state = 'open', n = 7 WHERE id = 2 RETURNING state, n",
      },
      {
        sql: "UPDATE tasks SET owner = DEFAULT WHERE id = 1",
        sqlite: "UPDATE tasks SET owner = NULL WHERE id = 1",
      },
      "SELECT id, state, owner, n FROM tasks ORDER BY id",
    ],
  },
  {
    // What a write stores when it renders a datetime as text or divides a date difference:
    // a DEFAULT, INSERT … SELECT, UPDATE SET, RETURNING, and a generated column. SQLite has no
    // DATE, INTERVAL, or timestamp text of PostgreSQL's shape, so PostgreSQL alone judges.
    name: "datetime text and date division in written values",
    statements: [
      { sql: "SET TIME ZONE 'UTC'", sqlite: null },
      {
        sql: "CREATE TABLE stamps (id INTEGER PRIMARY KEY, at TIMESTAMPTZ, day DATE, until DATE, span INTERVAL, note TEXT DEFAULT CAST(TIMESTAMP '2026-05-06 07:08:09.5' AS TEXT), weeks INTEGER GENERATED ALWAYS AS ((until - day) / 7) STORED)",
        sqlite: null,
      },
      {
        sql: "INSERT INTO stamps (id, at, day, until, span) VALUES (1, '2026-01-02 03:04:05.25+00', '2026-01-01', '2026-02-15', '1 day 02:00:00') RETURNING id, note, weeks",
        sqlite: null,
      },
      {
        sql: "INSERT INTO stamps (id, at, day, until, note) SELECT 2, at + INTERVAL '1 hour', day, until + 30, CAST(at AS TEXT) || ' / ' || CAST(day + INTERVAL '1 day' AS TEXT) || ' / ' || span FROM stamps WHERE id = 1 RETURNING id, note, weeks",
        sqlite: null,
      },
      {
        sql: "UPDATE stamps SET note = CONCAT(day, ' ', until - day, ' ', (until - day) / 7, ' ', span, ' ', at) WHERE id = 1 RETURNING note, weeks",
        sqlite: null,
      },
      {
        sql: "UPDATE stamps SET until = until + 7, span = '-3 days 4 hours' WHERE id = 2 RETURNING weeks, CAST(span AS TEXT) AS span",
        sqlite: null,
      },
      {
        sql: "UPDATE stamps SET note = CAST(TO_JSON(at) AS TEXT) WHERE id = 2 RETURNING note",
        sqlite: null,
      },
      {
        sql: "INSERT INTO stamps (id, day, until) VALUES (3, '2026-03-01', '2026-01-01') RETURNING note, weeks",
        sqlite: null,
      },
      {
        sql: "SELECT id, CAST(at AS TEXT) AS at, CAST(day AS TEXT) AS day, CAST(until AS TEXT) AS until, CAST(span AS TEXT) AS span, note, weeks, (until - day) / 7 AS computed FROM stamps ORDER BY id",
        sqlite: null,
      },
    ],
  },
];

interface ScenarioEngines {
  minnow: MinnowDatabase;
  sqlite: DatabaseSync;
  pglite: PgliteOracle;
}

/** One statement's observable outcome on one engine, spelled so engines compare as strings. */
async function scenarioOutcome(
  engine: keyof ScenarioEngines,
  sql: string,
  engines: ScenarioEngines,
): Promise<string> {
  const select = /^\s*SELECT\b/i.test(sql);
  const returning = /\bRETURNING\b/i.test(sql);
  const counted = /^\s*(INSERT|UPDATE|DELETE)\b/i.test(sql);
  try {
    if (engine === "minnow") {
      const result = await engines.minnow.execute(sql);
      if (result.kind === "rows") return `rows ${keys(result.result.rows, true).join(" ")}`;
      if (result.kind === "insert" || result.kind === "update" || result.kind === "delete") {
        const returned = returning
          ? ` returned ${keys(result.returnedRows ?? [], false).join(" ")}`
          : "";
        return `count ${String(result.rowCount)}${returned}`;
      }
      return "ok";
    }
    if (engine === "sqlite") {
      const prepared = engines.sqlite.prepare(sql);
      if (select) return `rows ${keys(prepared.all(), true).join(" ")}`;
      if (returning) {
        const rows = prepared.all();
        return `count ${String(rows.length)} returned ${keys(rows, false).join(" ")}`;
      }
      const changes = Number(prepared.run().changes);
      return counted ? `count ${String(changes)}` : "ok";
    }
    const result = await engines.pglite.run(sql);
    if (select) return `rows ${keys(result.rows, true).join(" ")}`;
    if (returning) {
      return `count ${String(result.rows.length)} returned ${keys(result.rows, false).join(" ")}`;
    }
    return counted ? `count ${String(result.count)}` : "ok";
  } catch {
    // Error texts differ between engines; whether the statement was refused has to agree.
    return "error";
  }
}

describe("DML and DDL scenarios against SQLite and PGlite", () => {
  it.each(SCENARIOS.map((scenario) => [scenario.name, scenario] as const))(
    "%s",
    async (_name, scenario) => {
      const engines: ScenarioEngines = {
        minnow: new MinnowDatabase(new MemoryBlockStore(), { rowsPerBlock: 16 }),
        sqlite: new DatabaseSync(":memory:"),
        pglite: await pgliteOracle(),
      };
      engines.sqlite.exec("PRAGMA foreign_keys = ON");
      const failures: string[] = [];
      try {
        for (const statement of scenario.statements) {
          const sql = typeof statement === "string" ? statement : statement.sql;
          const spelled = (oracle: "sqlite" | "pg"): string | null =>
            typeof statement === "string" || statement[oracle] === undefined
              ? sql
              : statement[oracle];
          const minnowOutcome = await scenarioOutcome("minnow", sql, engines);
          for (const [oracle, oracleSql] of [
            ["sqlite", spelled("sqlite")],
            ["pglite", spelled("pg")],
          ] as const) {
            if (oracleSql === null) continue;
            const oracleOutcome = await scenarioOutcome(oracle, oracleSql, engines);
            if (oracleOutcome !== minnowOutcome) {
              failures.push(
                `${sql}\n    minnow: ${minnowOutcome}\n    ${oracle}: ${oracleOutcome}`,
              );
            }
          }
        }
      } finally {
        await engines.minnow.close();
        engines.sqlite.close();
        await engines.pglite.close();
      }
      if (failures.length > 0) expect.fail(failures.join("\n\n"));
    },
    60_000,
  );
});
