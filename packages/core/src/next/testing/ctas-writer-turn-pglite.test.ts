/**
 * A CREATE TABLE AS that waits for the writer turn resolves whole after the holder (owner/compose.ts
 * `#ddl`): its columns and its rows come from one plan, against the catalog the holder left.
 *
 * Law: the writer-turn rule (#69 r9): a waiting write runs, by name, after the holder; PostgreSQL 18
 * CREATE TABLE AS takes the query's column names, types and rows from one analysis of the query.
 * So the copy equals PostgreSQL running the holder's transaction and then the CTAS, serially: the
 * same outcome (or SQLSTATE), column names and types, and rows. #87 review (Astra): a queued copy
 * persisted `(a, b) = (10, 20)` after the holder swapped the two column names; PostgreSQL's serial
 * outcomes are `(a, b) = (1, 2)` and `(b, a) = (10, 20)`.
 *
 * Generated: the source columns' types (int, bigint, real, double precision, text) × its rows
 * (values that tell real and double apart: 16777216 and 16777217) × the holder's transaction
 * (column names swapped, a column added with a default, a column dropped, values updated, a row
 * inserted; then COMMIT or ROLLBACK) × the copy's select list (`*`, the two named columns, an
 * expression over one) × an optional `WHERE col = $1` on either column, bound to a value of that
 * column's original type. #87 r2 review: with a real and a double column swapped, the queued copy
 * kept the parameter type inferred before the holder and copied row 1 where PostgreSQL copies
 * row 2 (PostgreSQL types a parameter when it analyses the statement, after the holder).
 *
 * #87 r7 (r6 review: reach was met only by pinned examples): half the cases draw their two
 * columns from the pairs whose swap changes what `$1` means (PAIRS), half the holders swap first,
 * and three in four commit, so every state is met by random histories at the committed run count;
 * the pinned examples are the reviews' cases. A handle runs through the protocol client or the
 * facade's PreparedStatement, which sends its text with the handle: either way a resend keeps the
 * prepared types. `$1` carries no typmod from its first plan (lower/coerce.ts `parameterType`).
 *
 * #87 r6: the statement is the copy or an assignment of `$1` to `a` (`INSERT INTO src (a) VALUES
 * ($1)`, `UPDATE src SET a = $1`), over columns that include numeric(4,2) and numeric(10,2); and a
 * prepared statement's request may be lost before the owner sees it, then resent on a new
 * connection. Law, prepared: PostgreSQL fixes a statement's parameter types at Parse without
 * their modifiers (`plansource->param_types`, type OIDs only) and re-analyses with them, so a
 * value that fits the column the holder left is written; and the same handle in the same serial
 * order gives the same result whatever happens to its request in transit (protocol.ts
 * "Exactly-once": a resend means the same on any connection). #87 r5 review: a re-plan kept
 * numeric(4,2) for `$1` after a rename swap and refused 12345.67 with 22023; a lost request was
 * re-planned from its text with fresh types and copied row 2 where PostgreSQL copies row 1.
 */
import { PGlite, protocol } from "@electric-sql/pglite";
import fc from "fast-check";
import { expect, it, vi } from "vitest";
import { createReach, CTAS_WRITER_TURN_REACH } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import {
  COPY_PLANNED_BEFORE_THE_TURN,
  DML_PLANNED_BEFORE_THE_TURN,
  NUMBER_VALUE_FOR_TEXT_PARAMETER,
  REAL_AS_FLOAT32,
  REAL_INTEGER_ARITHMETIC_IS_REAL,
  REAL_INTEGER_COMPARISON_IS_REAL,
  TEXT_VALUE_FOR_NUMERIC_PARAMETER,
  WHERE_BEFORE_SELECT_LIST,
} from "./divergences.js";
import { ProtocolClient } from "../owner/client.js";
import { listedGap } from "./next-parity-gaps.js";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import { setup, until } from "./live-runtime.test-support.js";

vi.setConfig({ testTimeout: 600_000 });

const ACTIONS = {
  swap: [
    "ALTER TABLE src RENAME COLUMN a TO temp_col",
    "ALTER TABLE src RENAME COLUMN b TO a",
    "ALTER TABLE src RENAME COLUMN temp_col TO b",
  ],
  add: ["ALTER TABLE src ADD COLUMN z INT DEFAULT 7"],
  drop: ["ALTER TABLE src DROP COLUMN b"],
  update: ["UPDATE src SET a = a * 10"],
  insert: ["INSERT INTO src (a) VALUES (99)"],
} as const;
type Action = keyof typeof ACTIONS;

const TYPES = [
  "INT",
  "BIGINT",
  "REAL",
  "DOUBLE PRECISION",
  "TEXT",
  "NUMERIC(4,2)",
  "NUMERIC(10,2)",
] as const;
type ColumnType = (typeof TYPES)[number];
const VALUES = [-2, 0, 1, 2, 5, 16777216, 16777217] as const;

/**
 * Column pairs whose swap changes what `$1` means: a real against an integer or a double (#87 r2,
 * r4), two numeric typmods (#87 r5), an integer against text (#87 r6). Half of the cases draw
 * their columns from these, in either order (#87 r6 review: drawn uniformly, a prepared
 * assignment over two numeric typmods was about 0.4% of cases, met only by a pinned example).
 */
const PAIRS = [
  ["REAL", "INT"],
  ["REAL", "DOUBLE PRECISION"],
  ["NUMERIC(4,2)", "NUMERIC(10,2)"],
  ["INT", "TEXT"],
] as const satisfies ReadonlyArray<readonly [ColumnType, ColumnType]>;
const typesArb: fc.Arbitrary<readonly [ColumnType, ColumnType]> = fc.oneof(
  fc
    .constantFrom(...PAIRS)
    .chain(([x, y]) => fc.constantFrom<readonly [ColumnType, ColumnType]>([x, y], [y, x])),
  fc.tuple(fc.constantFrom(...TYPES), fc.constantFrom(...TYPES)),
);
const ACTION_NAMES = Object.keys(ACTIONS) as Action[];
/**
 * The holder's actions: any one to three; or, as often, a swap followed by up to two actions that
 * are not a swap, so the names stay swapped (the cases a parameter type changes in).
 */
const actionsArb: fc.Arbitrary<Action[]> = fc.oneof(
  fc.array(fc.constantFrom(...ACTION_NAMES), { minLength: 1, maxLength: 3 }),
  fc
    .array(fc.constantFrom(...ACTION_NAMES.filter((action) => action !== "swap")), {
      maxLength: 2,
    })
    .map((rest): Action[] => ["swap", ...rest]),
);

/**
 * Copies of `a` beside `$1`, which PostgreSQL types with their common type: it keeps a modifier
 * only when every input has it (select_common_typmod), and `$1` has none. COALESCE copies `a`;
 * its column's type shows the modifier.
 */
const BESIDE = ["case", "union", "coalesce"] as const;
const BESIDE_SQL = {
  case: "SELECT CASE WHEN a IS NULL THEN a ELSE $1 END AS x FROM src",
  union: "SELECT a AS x FROM src UNION ALL SELECT $1",
  coalesce: "SELECT COALESCE(a, $1) AS x FROM src",
} as const;

const caseArb = fc
  .record({
    types: typesArb,
    rows: fc.array(fc.tuple(fc.constantFrom(...VALUES), fc.constantFrom(...VALUES)), {
      minLength: 1,
      maxLength: 3,
    }),
    /** `WHERE <column> = $1`, bound to the first row's value of that column; or no predicate. */
    predicate: fc.constantFrom("none" as const, "a" as const, "b" as const),
    actions: actionsArb,
    /** Committed three times in four: a rolled-back holder changes no parameter's type. */
    end: fc.oneof(
      { arbitrary: fc.constant("COMMIT" as const), weight: 3 },
      { arbitrary: fc.constant("ROLLBACK" as const), weight: 1 },
    ),
    select: fc.constantFrom("*", "a, b", "a + 1 AS x"),
    /**
     * Sent as text, or run from a handle prepared before the holder began; that request may be lost
     * before the owner sees it, then resent when the client reconnects.
     */
    via: fc.constantFrom(
      "text" as const,
      "prepared" as const,
      "prepared, request lost" as const,
      "prepared in a transaction" as const,
    ),
    /**
     * A handle's client: the protocol client's `execute(id)`, or the facade's
     * `PreparedStatement.execute`, which sends the statement's text with its handle (#87 r6 review:
     * a resend from the facade dropped the prepared types).
     */
    client: fc.constantFrom("protocol" as const, "facade" as const),
    /**
     * The copy; `$1` assigned to `a`; or a copy of `a` beside `$1` in CASE, UNION ALL or COALESCE
     * (#87 r7 review: a handle's first plan kept `a`'s numeric(4,2) for the common type, its re-plan
     * did not).
     */
    statement: fc.oneof(
      { arbitrary: fc.constant("copy" as const), weight: 4 },
      { arbitrary: fc.constantFrom("insert" as const, "update" as const), weight: 4 },
      { arbitrary: fc.constantFrom(...BESIDE), weight: 3 },
    ),
    /** The assigned value (bound for `a`'s original type). */
    assigned: fc.constantFrom(1, 12.5, 12345.67),
  })
  // #87 r8 (r7 review: mutant MP, the types sent only with a resend, passed the generator): a
  // handle prepared inside the copy's client's own transaction, which the owner does not keep
  // (server.ts `#prepare`), as in the pinned in-transaction test. Only the facade, which sends
  // its text with the handle, can run it after that transaction; its first send must carry the
  // prepared types, or the owner infers them again.
  .map((c) => (c.via === "prepared in a transaction" ? { ...c, client: "facade" as const } : c));
type Case = typeof caseArb extends fc.Arbitrary<infer T> ? T : never;
/** `$1` assigned to `a` (the other statements are copies). */
const assignment = (c: Case) => c.statement === "insert" || c.statement === "update";

/** The holder's statements, in order: an action that no longer applies (b dropped) is skipped. */
function holderScript(c: Case): string[] {
  const out: string[] = [];
  let dropped = false;
  let added = false;
  for (const action of c.actions) {
    // Arithmetic on, or an integer into, a text column is no holder the copy can wait behind;
    // nor is `a * 10` past a numeric(p,s) column's precision.
    if ((action === "update" || action === "insert") && c.types.includes("TEXT")) continue;
    if (action === "update" && c.types.some((type) => type.startsWith("NUMERIC"))) continue;
    if (action === "drop") {
      if (dropped) continue;
      dropped = true;
    }
    if (action === "swap" && dropped) continue;
    if (action === "add") {
      if (added) continue;
      added = true;
    }
    out.push(...ACTIONS[action]);
  }
  return out;
}

type Image =
  | { readonly ok: true; readonly columns: string[]; readonly rows: string }
  | { readonly ok: false; readonly code: string };

const sortedRows = (rows: ReadonlyArray<readonly unknown[]>) =>
  JSON.stringify(rows.map((row) => JSON.stringify(row.map((value) => String(value)))).sort());

/** A generated value as a column of `type` stores it: numeric(4,2) keeps it in range. */
function cell(type: ColumnType, value: number): number | string {
  if (type === "TEXT") return `v${String(value)}`;
  if (type === "NUMERIC(4,2)") return (value % 100) + 0.25;
  if (type === "NUMERIC(10,2)") return value + 0.25;
  return value;
}
const literal = (type: ColumnType, value: number) => {
  const stored = cell(type, value);
  return typeof stored === "string" ? `'${stored}'` : String(stored);
};
const STATEMENT = (c: Case) =>
  c.statement === "insert"
    ? "INSERT INTO src (a) VALUES ($1)"
    : c.statement === "update"
      ? "UPDATE src SET a = $1"
      : c.statement === "copy"
        ? `CREATE TABLE copied AS SELECT ${c.select} FROM src${c.predicate === "none" ? "" : ` WHERE ${c.predicate} = $1`}`
        : `CREATE TABLE copied AS ${BESIDE_SQL[c.statement]}`;
/** The table the statement writes: read back afterwards. */
const TARGET = (c: Case) => (assignment(c) ? "src" : "copied");
/**
 * The bound value: for the copy, the first row's value of the predicate column, typed as that
 * column was; for an assignment or a copy beside `$1`, the assigned value, typed as `a` was (an
 * integer for an integer or float column, so every type stores it exactly).
 */
function params(c: Case): Array<number | string> {
  if (c.statement !== "copy") {
    const type = c.types[0];
    if (type === "TEXT") return [`v${String(c.assigned)}`];
    return [type.startsWith("NUMERIC") ? c.assigned : Math.round(c.assigned)];
  }
  if (c.predicate === "none") return [];
  const column = c.predicate === "a" ? 0 : 1;
  return [cell(c.types[column], c.rows[0]?.[column] ?? 0)];
}
/** The holder renamed `b` to `a` an odd number of times: `a` is the other column now. */
const swapped = (c: Case) =>
  c.end === "COMMIT" &&
  holderScript(c).filter((sql) => sql.includes("RENAME COLUMN b TO a")).length % 2 === 1;
const INITIAL = (c: Case) => [
  `CREATE TABLE src (a ${c.types[0]}, b ${c.types[1]})`,
  ...(c.rows.length === 0
    ? []
    : [
        `INSERT INTO src VALUES ${c.rows.map(([a, b]) => `(${literal(c.types[0], a)}, ${literal(c.types[1], b)})`).join(", ")}`,
      ]),
];

const failed = (error: unknown) =>
  ({ ok: false, code: (error as { code?: string }).code ?? String(error) }) as const;
const wire = (...messages: Uint8Array[]) => {
  const out = new Uint8Array(messages.reduce((n, m) => n + m.length, 0));
  let at = 0;
  for (const m of messages) {
    out.set(m, at);
    at += m.length;
  }
  return out;
};

/**
 * PostgreSQL, serially: the holder's transaction, then the copy. A prepared copy is a named Parse
 * before the holder began, bound and executed after it: PostgreSQL re-analyses it then with the
 * parameter types Parse fixed (plancache.c `RevalidateCachedQuery`, `plansource->param_types`).
 */
/**
 * A prepared copy whose predicate compares a real with an integer: `$1` keeps its prepared type
 * (one of them) and the holder swapped in a column of the other (REAL_INTEGER_COMPARISON_IS_REAL).
 */
function mixedRealComparison(c: Case): boolean {
  if (c.statement !== "copy" || c.predicate === "none" || c.via === "text" || !swapped(c))
    return false;
  const integer = (type: ColumnType) => type === "INT" || type === "BIGINT";
  const [first, second] = c.types;
  return (first === "REAL" && integer(second)) || (second === "REAL" && integer(first));
}

/** The code PostgreSQL refuses `sql` with, or null when it runs. */
const refusal = (pg: PGlite, sql: string, values: Array<number | string> = []) =>
  pg.query(sql, values).then(
    () => null,
    (error: unknown) => (error as { code?: string }).code ?? String(error),
  );

/**
 * PostgreSQL, serially; and for a copy `mixedRealComparison` names, the rows it copies when both
 * sides of its predicate are cast to real (what REAL_INTEGER_COMPARISON_IS_REAL computes). For a
 * refused copy with a predicate, on the holder's catalog: the code its select list alone is
 * refused with, and its WHERE alone (`$1` typed as the copy's was: by Parse, before the holder,
 * for a handle), for WHERE_BEFORE_SELECT_LIST.
 */
async function postgres(
  pg: PGlite,
  c: Case,
): Promise<{
  image: Image;
  comparedInReal: string | null;
  parts: { select: string | null; where: string | null } | null;
}> {
  const image = await postgresImage(pg, c);
  if (!image.ok && c.statement === "copy" && c.predicate !== "none") {
    const column = c.predicate === "a" ? 0 : 1;
    const prepared = c.types[column].replace(/\(.*\)$/u, "");
    const parameter = c.via === "text" ? "$1" : `$1::${prepared}`;
    return {
      image,
      comparedInReal: null,
      parts: {
        select: await refusal(pg, `SELECT ${c.select} FROM src`),
        where: await refusal(
          pg,
          `SELECT 1 FROM src WHERE ${c.predicate} = ${parameter}`,
          params(c),
        ),
      },
    };
  }
  if (!mixedRealComparison(c) || !image.ok) return { image, comparedInReal: null, parts: null };
  const r = await pg.query<Record<string, unknown>>(
    `SELECT ${c.select} FROM src WHERE ${c.predicate}::real = $1::real`,
    params(c),
  );
  return {
    image,
    comparedInReal: sortedRows(r.rows.map((row) => Object.values(row))),
    parts: null,
  };
}

async function postgresImage(pg: PGlite, c: Case): Promise<Image> {
  await pg.exec("DEALLOCATE ALL; DROP TABLE IF EXISTS copied, src");
  const statement = STATEMENT(c);
  for (const sql of INITIAL(c)) await pg.exec(sql);
  const s = protocol.serialize;
  if (c.via !== "text")
    try {
      await pg.execProtocol(wire(s.parse({ name: "copy", text: statement, types: [] }), s.sync()));
    } catch (error) {
      return failed(error);
    }
  await pg.exec("BEGIN");
  for (const sql of holderScript(c))
    try {
      await pg.exec(sql);
    } catch (error) {
      await pg.exec("ROLLBACK");
      throw new Error(`the holder's ${sql} failed in PostgreSQL`, { cause: error });
    }
  await pg.exec(c.end);
  try {
    if (c.via === "text") await pg.query(statement, params(c));
    else
      await pg.execProtocol(
        wire(s.bind({ statement: "copy", values: params(c).map(String) }), s.execute({}), s.sync()),
      );
  } catch (error) {
    return failed(error);
  }
  const attributes = await pg.query<{ name: string; type: string }>(
    `SELECT attname AS name, format_type(atttypid, atttypmod) AS type FROM pg_attribute WHERE attrelid = '${TARGET(c)}'::regclass AND attnum > 0 AND NOT attisdropped ORDER BY attnum`,
  );
  const rows = await pg.query<Record<string, unknown>>(`SELECT * FROM ${TARGET(c)}`);
  return {
    ok: true,
    columns: attributes.rows.map((a) => `${a.name}:${a.type}`),
    rows: sortedRows(rows.rows.map((row) => Object.values(row))),
  };
}

type Db = Awaited<ReturnType<typeof setup>>;

/**
 * A client port to `server` that loses the first statement request once `dropStatement` is set:
 * it leaves the client and no owner sees it.
 */
function droppingLink(server: Db["server"]): {
  readonly port: MessagePort;
  dropStatement: boolean;
  dropped: boolean;
  close(): void;
} {
  const channel = new MessageChannel();
  server.accept(channel.port1);
  const inner = channel.port2;
  const link = {
    dropStatement: false,
    dropped: false,
    port: {
      postMessage(message: { t?: unknown }, transfer: Transferable[] = []) {
        if (link.dropStatement && !link.dropped && message.t === "statement") {
          link.dropped = true;
          return;
        }
        inner.postMessage(message, transfer);
      },
      get onmessage() {
        return inner.onmessage;
      },
      set onmessage(handler) {
        inner.onmessage = handler;
      },
      close() {
        inner.close();
      },
    } as unknown as MessagePort,
    close() {
      channel.port1.close();
      inner.close();
    },
  };
  return link;
}
type Handle =
  | { readonly ok: true; readonly run: (params: Array<number | string>) => Promise<unknown> }
  | { readonly ok: false; code: string };

/**
 * A handle for the statement, prepared now through the case's client; or the code its Parse
 * failed with.
 */
const prepare = (client: ProtocolClient, c: Case): Promise<Handle> =>
  (c.client === "facade"
    ? new MinnowDatabaseClient(client, { ready: Promise.resolve() })
        .prepare(STATEMENT(c))
        .then((statement) => (values: Array<number | string>) => statement.execute(values))
    : client
        .prepare(STATEMENT(c))
        .then((info) => (values: Array<number | string>) => client.execute(info.id, values))
  ).then(
    (run) => ({ ok: true as const, run }),
    (error: unknown) => ({
      ok: false as const,
      code: (error as { sqlState?: string }).sqlState ?? String(error),
    }),
  );
/** A handle prepared now, inside a transaction of its own client for that `via`. */
async function prepareFor(client: ProtocolClient, c: Case): Promise<Handle> {
  if (c.via !== "prepared in a transaction") return prepare(client, c);
  await client.query("BEGIN");
  try {
    return await prepare(client, c);
  } finally {
    await client.query("COMMIT");
  }
}
/** The statement, as text or from its handle. */
const run = (client: ProtocolClient, c: Case, handle: Handle | null) =>
  handle?.ok === true ? handle.run(params(c)) : client.query(STATEMENT(c), params(c));

/** The statement's outcome read back through `db`. */
async function image(
  db: Db,
  c: Case,
  answered: { ok: true } | { ok: false; code: string },
): Promise<Image> {
  if (!answered.ok) return { ok: false, code: answered.code };
  return { ok: true, ...(await read(db, c)) };
}

/**
 * The target's columns and rows through `db`; a numeric column read as its text (the protocol
 * client's raw rows do not render a decimal), as PostgreSQL's driver returns it.
 */
async function read(db: Db, c: Case): Promise<{ columns: string[]; rows: string }> {
  const r = await db.client.query(`SELECT * FROM ${TARGET(c)}`);
  const list = r.columns
    .map((column) => `"${column.name}"${column.sqlType.startsWith("numeric") ? "::text" : ""}`)
    .join(", ");
  const rows = await db.client.query(`SELECT ${list} FROM ${TARGET(c)}`);
  return {
    columns: r.columns.map((column) => `${column.name}:${column.sqlType}`),
    rows: sortedRows(rows.rows()),
  };
}

const settle = (run: Promise<unknown>) =>
  run.then(
    () => ({ ok: true as const }),
    (error: unknown) => ({
      ok: false as const,
      code: (error as { sqlState?: string }).sqlState ?? String(error),
      message: String((error as { message?: unknown }).message),
    }),
  );

/**
 * next/ serially, on a fresh owner: the holder's transaction, then the copy. Also the code a copy
 * planned against the catalog before the holder fails with (null when that plan succeeds).
 */
async function serially(c: Case): Promise<{
  readonly image: Image;
  readonly before: string | null;
  /** The refusal's message, when the statement was refused. */
  readonly message: string | null;
}> {
  const db = await setup();
  try {
    for (const sql of INITIAL(c)) await db.client.query(sql);
    let before: string | null = null;
    try {
      db.engine.plan(STATEMENT(c));
    } catch (error) {
      before = (error as { sqlState?: string }).sqlState ?? String(error);
    }
    const handle = c.via === "text" ? null : await prepareFor(db.client, c);
    if (handle !== null && !handle.ok) return { image: handle, before, message: null };
    await db.client.query("BEGIN");
    for (const sql of holderScript(c)) await db.client.query(sql);
    await db.client.query(c.end);
    const answered = await settle(run(db.client, c, handle));
    return {
      image: await image(db, c, answered),
      before,
      message: answered.ok ? null : answered.message,
    };
  } finally {
    await db.close();
  }
}

/**
 * next/'s serial outcome against PostgreSQL's: equal, or one registered entry explains the one
 * difference (divergences.ts), or the registered parity gap row-site-variable-expression
 * (next-parity-gaps.ts), each matched narrowly. Five are known bugs awaiting their own fix
 * (TEXT_VALUE_FOR_NUMERIC_PARAMETER, its mirror NUMBER_VALUE_FOR_TEXT_PARAMETER,
 * REAL_INTEGER_ARITHMETIC_IS_REAL, REAL_INTEGER_COMPARISON_IS_REAL, WHERE_BEFORE_SELECT_LIST),
 * not accepted divergences; COPY_PLANNED_BEFORE_THE_TURN and DML_PLANNED_BEFORE_THE_TURN (a known
 * bug on main) wait for #69.
 */
function agreesWithPostgres(
  c: Case,
  minnow: Image,
  pg: Image,
  comparedInReal: string | null,
  message: string | null,
  parts: { select: string | null; where: string | null } | null,
): string | null {
  if (JSON.stringify(minnow) === JSON.stringify(pg)) return null;
  // REAL_AS_FLOAT32 (R21): the same columns and rows, but for cells of a real column that hold
  // the same float4 (12345.669921875 here, 12345.67 in PostgreSQL's output).
  if (minnow.ok && pg.ok && JSON.stringify(minnow.columns) === JSON.stringify(pg.columns)) {
    const real = pg.columns.map((column) => column.endsWith(":real"));
    const asFloat4 = (rows: string) =>
      JSON.stringify(
        (JSON.parse(rows) as string[])
          .map((row) =>
            JSON.stringify(
              (JSON.parse(row) as string[]).map((value, at) =>
                real[at] === true && value !== "null" ? String(Math.fround(Number(value))) : value,
              ),
            ),
          )
          .sort(),
      );
    if (real.includes(true) && asFloat4(minnow.rows) === asFloat4(pg.rows))
      return REAL_AS_FLOAT32.id;
  }
  // WHERE_BEFORE_SELECT_LIST: a copy whose select list and WHERE both fail on the holder's
  // catalog; PostgreSQL reports the select list's code, next/ the WHERE's (each part checked in
  // PostgreSQL on its own).
  if (
    parts !== null &&
    !minnow.ok &&
    !pg.ok &&
    parts.select === pg.code &&
    parts.where !== null &&
    parts.where === minnow.code
  )
    return WHERE_BEFORE_SELECT_LIST.id;
  // The registered parity gap row-site-variable-expression (next-parity-gaps.ts): a handle
  // prepared when `a` was a number keeps `$1` a number (PostgreSQL's Parse types); the holder
  // swapped in a text `a`, so `INSERT ... VALUES ($1)` casts the number to text in VALUES, which
  // the executor refuses with 0A000. PostgreSQL writes the number's text. (Main re-inferred `$1`
  // as text and refused the number with 22023, also not PostgreSQL's answer.)
  if (
    c.statement === "insert" &&
    c.via !== "text" &&
    swapped(c) &&
    c.types[0] !== "TEXT" &&
    c.types[1] === "TEXT" &&
    pg.ok &&
    !minnow.ok &&
    listedGap({ sqlState: minnow.code, message })?.id === "row-site-variable-expression"
  )
    return "row-site-variable-expression";
  const asReal = (rows: string) =>
    JSON.stringify(
      (JSON.parse(rows) as string[])
        .map((row) => (JSON.parse(row) as string[]).map((value) => Math.fround(Number(value))))
        .map((row) => JSON.stringify(row))
        .sort(),
    );
  /** REAL_INTEGER_ARITHMETIC_IS_REAL's column: `a + 1` over a real, typed real, not double. */
  const realArithmetic =
    c.statement === "copy" &&
    c.select === "a + 1 AS x" &&
    JSON.stringify(minnow.ok ? minnow.columns : null) === JSON.stringify(["x:real"]) &&
    JSON.stringify(pg.ok ? pg.columns : null) === JSON.stringify(["x:double precision"]);
  // REAL_INTEGER_COMPARISON_IS_REAL: the same columns, and exactly the rows PostgreSQL copies
  // when the predicate compares in real. With REAL_INTEGER_ARITHMETIC_IS_REAL too (seed 424242
  // after #87 r8's draws: `a + 1` over the real column swapped in, `b = $1` an int against a
  // prepared real): that column typed real, its values the real-compared rows' as float4.
  if (comparedInReal !== null && minnow.ok && pg.ok) {
    if (
      JSON.stringify(minnow.columns) === JSON.stringify(pg.columns) &&
      minnow.rows === comparedInReal
    )
      return REAL_INTEGER_COMPARISON_IS_REAL.id;
    if (realArithmetic && asReal(minnow.rows) === asReal(comparedInReal))
      return `${REAL_INTEGER_COMPARISON_IS_REAL.id}+${REAL_INTEGER_ARITHMETIC_IS_REAL.id}`;
  }
  // TEXT_VALUE_FOR_NUMERIC_PARAMETER: a value that does not fit its numeric parameter (text, or a
  // fraction for an integer), which PostgreSQL's input function refuses with 22P02. (#87 r7: a
  // number past a numeric(p,s) target is no longer one: `$1` is plain numeric, and the column's
  // assignment cast refuses it with PostgreSQL's 22003.)
  if (
    params(c).length > 0 &&
    !minnow.ok &&
    !pg.ok &&
    minnow.code === "22023" &&
    pg.code === "22P02"
  )
    return TEXT_VALUE_FOR_NUMERIC_PARAMETER.id;
  // NUMBER_VALUE_FOR_TEXT_PARAMETER: a statement sent as text, whose number (bound for its
  // column's original, numeric type) meets a parameter now inferred text: the holder swapped in a
  // text column under that name (an odd number of times: two swaps restore the numeric column).
  if (
    c.via === "text" &&
    typeof params(c)[0] === "number" &&
    c.types.includes("TEXT") &&
    swapped(c) &&
    !minnow.ok &&
    minnow.code === "22023" &&
    pg.ok
  )
    return NUMBER_VALUE_FOR_TEXT_PARAMETER.id;
  // REAL_INTEGER_ARITHMETIC_IS_REAL: the one expression column over a real is typed real where
  // PostgreSQL resolves real + integer to double precision; its values are PostgreSQL's rounded
  // to a real (float4).
  if (realArithmetic && minnow.ok && pg.ok && asReal(minnow.rows) === asReal(pg.rows))
    return REAL_INTEGER_ARITHMETIC_IS_REAL.id;
  return "unexplained";
}

for (const seed of seedsFor("next-ctas-writer-turn", [0xc7b1, 0xc7b2]))
  it(`a queued CREATE TABLE AS equals the serial outcome after the holder (seed ${String(seed)})`, async () => {
    const reach = createReach("CTAS behind a writer", CTAS_WRITER_TURN_REACH);
    /** The registered entries (two known bugs, one awaiting #69) that explained a case. */
    const explanations = new Set<string>();
    const pg = new PGlite();
    try {
      await fc.assert(
        fc.asyncProperty(caseArb, async (c) => {
          reach.beginHistory();
          const { image: expected, comparedInReal, parts } = await postgres(pg, c);
          const serial = await serially(c);
          const explained = agreesWithPostgres(
            c,
            serial.image,
            expected,
            comparedInReal,
            serial.message,
            parts,
          );
          expect(
            explained,
            `next/'s serial outcome ${JSON.stringify(serial.image)} is PostgreSQL's ${JSON.stringify(expected)}`,
          ).not.toBe("unexplained");
          // A registered entry explains next/'s serial outcome (not a state to reach).
          if (explained !== null) explanations.add(explained);
          // #87 r5 review: a prepared assignment whose column's typmod the holder changed is
          // PostgreSQL's exactly (the queued run below may meet DML_PLANNED_BEFORE_THE_TURN).
          if (
            explained === null &&
            serial.image.ok &&
            assignment(c) &&
            c.via !== "text" &&
            swapped(c) &&
            c.types.every((type) => type.startsWith("NUMERIC")) &&
            c.types[0] !== c.types[1]
          )
            reach.reach("prepared, assignment typmod changed");
          const db = await setup();
          const other = new ProtocolClient();
          const first = droppingLink(db.server);
          const links = [first];
          await other.connect(first.port);
          const holder = (sql: string) => db.client.query(sql);
          let waiting = false;
          const begin = db.h.path.begin.bind(db.h.path);
          const spy = vi.spyOn(db.h.path, "begin").mockImplementation((...args) => {
            waiting = true;
            return begin(...args);
          });
          try {
            for (const sql of INITIAL(c)) await holder(sql);
            const handle = c.via === "text" ? null : await prepareFor(other, c);
            if (handle !== null && !handle.ok) {
              // Its Parse failed before the holder began: nothing is left to queue.
              expect(handle, "refused at Parse as serially").toEqual(serial.image);
              return;
            }
            await holder("BEGIN");
            for (const sql of holderScript(c)) await holder(sql);
            waiting = false;
            // The copy is planned now, against the committed catalog, then waits for the turn.
            const early = { answered: false };
            const lost = c.via === "prepared, request lost" ? first : undefined;
            if (lost !== undefined) lost.dropStatement = true;
            const copy = settle(run(other, c, handle)).then((result) => {
              if (!waiting) early.answered = true;
              return result;
            });
            if (lost !== undefined) {
              // Lost before any owner saw it; the holder ends while it is in transit, and the
              // client resends it on its next connection, after the holder (#87 r5 review).
              await until(() => lost.dropped);
              await holder(c.end);
              const next = droppingLink(db.server);
              links.push(next);
              await other.reconnect(next.port);
            } else {
              await until(() => waiting || early.answered);
              if (early.answered) {
                // COPY_PLANNED_BEFORE_THE_TURN: a copy whose plan fails against the catalog the
                // holder has not changed yet is refused at once, with that plan's code.
                expect(serial.before, "the copy failed to plan before the holder").not.toBeNull();
                const refused = await copy;
                expect(
                  refused.ok ? refused : { ok: false, code: refused.code },
                  "refused with its plan's code",
                ).toEqual({ ok: false, code: serial.before });
                explanations.add(COPY_PLANNED_BEFORE_THE_TURN.id);
                await holder(c.end);
                return;
              }
              reach.reach("copy waited for the turn");
              await holder(c.end);
            }
            const answered = await copy;
            if (
              lost === undefined &&
              !answered.ok &&
              assignment(c) &&
              answered.code === "0A000" &&
              answered.message.startsWith("The plan was lowered at catalog version") &&
              c.end === "COMMIT" &&
              holderScript(c).some((sql) => sql.startsWith("ALTER TABLE"))
            ) {
              // DML_PLANNED_BEFORE_THE_TURN: a write queued behind committed DDL runs the plan it
              // was lowered with on arrival (on main too; #69's rule).
              explanations.add(DML_PLANNED_BEFORE_THE_TURN.id);
              return;
            }
            const actual = await image(db, c, answered);
            // The writer-turn law, exactly: the queued copy (or the resent one) is the serial one.
            expect(actual, `serial outcome of ${JSON.stringify(holderScript(c))} ${c.end}`).toEqual(
              serial.image,
            );
            if (!actual.ok && !expected.ok) reach.reach("refused as PostgreSQL refuses");
            reach.reach(
              c.end === "COMMIT" ? "after a committed change" : "after a rolled-back change",
            );
            if (c.end === "COMMIT" && c.actions.includes("swap")) reach.reach("names swapped");
            if (c.via !== "text") reach.reach("prepared");
            if (c.via === "prepared in a transaction") reach.reach("prepared in a transaction");
            if (lost !== undefined) reach.reach("prepared request lost, resent");
            if (assignment(c)) reach.reach("assignment");
            if (c.statement !== "copy" && !assignment(c)) {
              reach.reach(
                c.statement === "case"
                  ? "beside $1 in CASE"
                  : c.statement === "union"
                    ? "beside $1 in UNION"
                    : "beside $1 in COALESCE",
              );
              // #87 r7 review: the handle's first plan saw a numeric(p,s) `a`, its re-plan or
              // resend the other typmod, and both are PostgreSQL's.
              if (
                c.via !== "text" &&
                swapped(c) &&
                c.types.every((type) => type.startsWith("NUMERIC")) &&
                c.types[0] !== c.types[1]
              )
                reach.reach("prepared, beside $1, typmod changed");
            }
            if (c.statement === "copy" && c.predicate !== "none") {
              reach.reach("parameterized");
              if (
                c.end === "COMMIT" &&
                holderScript(c).some((sql) => sql.includes("RENAME COLUMN b TO a")) &&
                c.types[0] !== c.types[1]
              )
                reach.reach(
                  c.via === "text"
                    ? "parameter type changed"
                    : lost === undefined
                      ? "prepared, parameter type changed"
                      : "prepared request lost, parameter type changed",
                );
            }
            if (actual.ok) {
              await db.changeOwner();
              expect((await read(db, c)).rows, "after a reopen").toBe(actual.rows);
              reach.reach("reopened");
            }
          } finally {
            spy.mockRestore();
            other.close();
            for (const link of links) link.close();
            await db.close();
          }
        }),
        {
          seed,
          numRuns: 256,
          examples: [
            // The review's case.
            [
              {
                types: ["INT", "INT"],
                rows: [[1, 2]],
                predicate: "none",
                actions: ["swap", "update"],
                end: "COMMIT",
                select: "*",
                via: "text",
                client: "protocol",
                statement: "copy",
                assigned: 1,
              },
            ],
            [
              {
                types: ["INT", "INT"],
                rows: [[1, 2]],
                predicate: "none",
                actions: ["drop"],
                end: "COMMIT",
                select: "a, b",
                via: "text",
                client: "protocol",
                statement: "copy",
                assigned: 1,
              },
            ],
            [
              {
                types: ["INT", "INT"],
                rows: [[1, 2]],
                predicate: "none",
                actions: ["swap"],
                end: "ROLLBACK",
                select: "*",
                via: "text",
                client: "protocol",
                statement: "copy",
                assigned: 1,
              },
            ],
            // #87 r2 review: a real and a double column swapped under a parameterized copy (row
            // 2 is the serial outcome), and an int and a text column.
            [
              {
                types: ["REAL", "DOUBLE PRECISION"],
                // $1 is 16777217: a real stores it as 16777216; after the swap `a` is the double
                // column, where only the second row holds 16777217.
                rows: [
                  [16777217, 16777216],
                  [16777216, 16777217],
                ],
                predicate: "a",
                actions: ["swap"],
                end: "COMMIT",
                select: "*",
                via: "text",
                client: "protocol",
                statement: "copy",
                assigned: 1,
              },
            ],
            [
              {
                types: ["INT", "TEXT"],
                rows: [[1, 5]],
                predicate: "b",
                actions: ["swap"],
                end: "COMMIT",
                select: "a, b",
                via: "text",
                client: "protocol",
                statement: "copy",
                assigned: 1,
              },
            ],
            // #87 r4 review: the same swap under a handle prepared before the holder, run after
            // it committed: PostgreSQL re-analyses with the type Parse fixed (real), row 1.
            [
              {
                types: ["REAL", "DOUBLE PRECISION"],
                rows: [
                  [16777217, 16777216],
                  [16777216, 16777217],
                ],
                predicate: "a",
                actions: ["swap"],
                end: "COMMIT",
                select: "*",
                via: "prepared",
                client: "protocol",
                statement: "copy",
                assigned: 1,
              },
            ],
            // #87 r5 review: the same, its request lost before the owner saw it and resent on a
            // new connection: still row 1, as on a stable connection.
            [
              {
                types: ["REAL", "DOUBLE PRECISION"],
                rows: [
                  [16777217, 16777216],
                  [16777216, 16777217],
                ],
                predicate: "a",
                actions: ["swap"],
                end: "COMMIT",
                select: "*",
                via: "prepared, request lost",
                client: "protocol",
                statement: "copy",
                assigned: 1,
              },
            ],
            // #87 r6 review: the same through the facade's PreparedStatement, which sends its
            // text with the handle: resent with the prepared type (real), still row 1.
            [
              {
                types: ["REAL", "DOUBLE PRECISION"],
                rows: [
                  [16777217, 16777216],
                  [16777216, 16777217],
                ],
                predicate: "a",
                actions: ["swap"],
                end: "COMMIT",
                select: "*",
                via: "prepared, request lost",
                client: "facade",
                statement: "copy",
                assigned: 1,
              },
            ],
            // #87 r5 review: numeric(4,2) and numeric(10,2) swapped under a prepared assignment of
            // 12345.67: PostgreSQL's prepared $1 is numeric (no typmod), so the value is written.
            [
              {
                types: ["NUMERIC(4,2)", "NUMERIC(10,2)"],
                rows: [[1, 1]],
                predicate: "none",
                actions: ["swap"],
                end: "COMMIT",
                select: "*",
                via: "prepared",
                client: "protocol",
                statement: "insert",
                assigned: 12345.67,
              },
            ],
            [
              {
                types: ["NUMERIC(4,2)", "NUMERIC(10,2)"],
                rows: [[1, 1]],
                predicate: "none",
                actions: ["swap"],
                end: "COMMIT",
                select: "*",
                via: "prepared, request lost",
                client: "protocol",
                statement: "update",
                assigned: 12345.67,
              },
            ],
            // #87 r7 review, seed 1001 without examples: a REAL `a` written 12345.67 reads back
            // as the float4 12345.669921875, PostgreSQL's float4 output 12345.67
            // (REAL_AS_FLOAT32, R21).
            [
              {
                types: ["NUMERIC(4,2)", "REAL"],
                rows: [[-2, -2]],
                predicate: "none",
                actions: ["swap", "add"],
                end: "COMMIT",
                select: "*",
                via: "text",
                client: "protocol",
                statement: "update",
                assigned: 12345.67,
              },
            ],
            // #87 r6 review, the generator's counterexamples at 256 runs. Seed 51122: one handle
            // answered 22023 on a stable connection and 22003 when resent (its first plan kept
            // numeric(4,2) for `$1`); PostgreSQL answers 22003 both ways. Seed 51121: a handle
            // prepared over an integer `a`, run after a text `a` was swapped in: the registered
            // parity gap row-site-variable-expression (PostgreSQL writes '1').
            [
              {
                types: ["NUMERIC(4,2)", "INT"],
                rows: [[-2, -2]],
                predicate: "none",
                actions: ["swap"],
                end: "ROLLBACK",
                select: "*",
                via: "prepared, request lost",
                client: "protocol",
                statement: "insert",
                assigned: 12345.67,
              },
            ],
            [
              {
                types: ["INT", "TEXT"],
                rows: [[-2, -2]],
                predicate: "none",
                actions: ["swap", "drop"],
                end: "COMMIT",
                select: "*",
                via: "prepared, request lost",
                client: "protocol",
                statement: "insert",
                assigned: 1,
              },
            ],
          ],
        },
      );
      reach.assertReached();
      if (explanations.size > 0)
        console.info(
          `known bugs and registered divergences seen: ${[...explanations].sort().join(", ")}`,
        );
    } finally {
      await pg.close();
    }
  });

it("CASE, UNION and COALESCE over numeric(4,2) and a wider value write PostgreSQL's values", async () => {
  // #87 r7 review: a CASE or UNION of a numeric(4,2) column and a value of another scale (a `$1`
  // or a literal such as 1.005) was typed numeric(4,2) while its rows kept their own scale, so
  // writing them failed with an internal TypeError (\"A decimal of scale 3 cannot join a column of
  // scale 2\"; the literal forms on main too). PostgreSQL types it numeric (select_common_typmod)
  // and rounds only on assignment to a numeric(4,2) column.
  const source = [
    "CREATE TABLE t (id INT, n NUMERIC(4,2))",
    "INSERT INTO t VALUES (1, 1)",
    "CREATE TABLE c1 (x NUMERIC(4,2))",
    "CREATE TABLE c2 (x NUMERIC(4,2))",
    "CREATE TABLE c3 (x NUMERIC(4,2))",
    "CREATE TABLE c4 (x NUMERIC)",
  ];
  const cases: ReadonlyArray<readonly [string, string, string[]]> = [
    ["c1", "INSERT INTO c1 SELECT CASE WHEN id = 2 THEN n ELSE 1.005 END FROM t", []],
    ["c2", "INSERT INTO c2 SELECT n FROM t UNION ALL SELECT 1.005", []],
    ["c3", "INSERT INTO c3 SELECT CASE WHEN id = 2 THEN n ELSE $1 END FROM t", ["1.005"]],
    ["c4", "INSERT INTO c4 SELECT CASE WHEN id = 2 THEN n ELSE $1 END FROM t", ["1.005"]],
    ["x5", "CREATE TABLE x5 AS SELECT CASE WHEN id = 2 THEN n ELSE 1.005 END AS x FROM t", []],
    ["x6", "CREATE TABLE x6 AS SELECT n AS x FROM t UNION ALL SELECT $1", ["1.005"]],
    ["x7", "CREATE TABLE x7 AS SELECT COALESCE(n, $1) AS x FROM t", ["1.005"]],
  ];
  const read = (table: string) => `SELECT CAST(x AS TEXT) AS x FROM ${table} ORDER BY 1`;
  const pg = new PGlite();
  const expected: string[] = [];
  try {
    for (const statement of source) await pg.exec(statement);
    for (const [table, sql, values] of cases) {
      await pg.query(sql, values);
      const type = await pg.query<{ type: string }>(
        `SELECT format_type(atttypid, atttypmod) AS type FROM pg_attribute WHERE attrelid = '${table}'::regclass AND attname = 'x'`,
      );
      const rows = await pg.query<{ x: string }>(read(table));
      expected.push(JSON.stringify([type.rows[0]?.type, rows.rows.map((row) => row.x)]));
    }
  } finally {
    await pg.close();
  }
  const db = await setup();
  try {
    for (const statement of source) await db.client.query(statement);
    for (const [at, [table, sql, values]] of cases.entries()) {
      await db.client.query(sql, values);
      const type = (await db.client.query(`SELECT x FROM ${table}`)).columns[0]?.sqlType;
      const rows = (await db.client.query(read(table))).rows().map((row) => row[0]);
      expect(JSON.stringify([type, rows]), sql).toBe(expected[at]);
    }
  } finally {
    await db.close();
  }
});

it("a placeholder beside a varchar(n) column carries no length, as in PostgreSQL", async () => {
  // #87 r7 review (mutant MT): a `$n` takes no modifier from what it is compared or unified with
  // (parse_param.c; select_common_typmod), so a value longer than the column's length passes
  // through CASE, UNION, COALESCE, NULLIF and || unchanged. A `$1` that kept varchar(3) was a
  // bounded-text parameter, refused 0A000. PostgreSQL (PGlite) gives each answer.
  const queries = [
    "SELECT CASE WHEN v IS NULL THEN v ELSE $1 END AS x FROM t",
    "SELECT v AS x FROM t UNION ALL SELECT $1",
    "SELECT COALESCE(v, $1) AS x FROM t",
    "SELECT NULLIF(v, $1) AS x FROM t",
    "SELECT $1 || v AS x FROM t",
  ];
  const source = ["CREATE TABLE t (id INT, v VARCHAR(3))", "INSERT INTO t VALUES (1, NULL)"];
  const value = "abcdefgh";
  const pg = new PGlite();
  const expected: string[] = [];
  try {
    for (const statement of source) await pg.exec(statement);
    for (const sql of queries)
      expected.push(
        JSON.stringify(
          (await pg.query<Record<string, unknown>>(sql, [value])).rows.map((row) =>
            Object.values(row),
          ),
        ),
      );
  } finally {
    await pg.close();
  }
  const db = await setup();
  const facade = new MinnowDatabaseClient(db.client, { ready: Promise.resolve() });
  try {
    for (const statement of source) await db.client.query(statement);
    for (const [at, sql] of queries.entries()) {
      expect(JSON.stringify((await facade.query(sql, [value])).tuples()), sql).toBe(expected[at]);
      const prepared = await facade.prepare(sql);
      expect(JSON.stringify((await prepared.query([value])).tuples()), `${sql}, prepared`).toBe(
        expected[at],
      );
    }
  } finally {
    await db.close();
  }
});

it("a statement prepared inside a transaction keeps the parameter types Parse fixed, as in PostgreSQL", async () => {
  // #87 r6 review: the owner kept no handle for a statement prepared inside a transaction, so each
  // run planned its text with fresh types; after the swap `a = $1` compared in double precision
  // and returned row 2. PostgreSQL's Parse fixes `$1` as real (the type of `a` then).
  const swap = ACTIONS.swap;
  const source = [
    "CREATE TABLE src (id INT, a REAL, b DOUBLE PRECISION)",
    "INSERT INTO src VALUES (1, 0, 16777216), (2, 0, 16777217)",
  ];
  const sql = "SELECT id FROM src WHERE a = $1";
  const pg = new PGlite();
  let expected: string;
  try {
    for (const statement of source) await pg.exec(statement);
    // SQL PREPARE fixes `$1`'s type as Parse does (parse_analyze_varparams), then EXECUTE
    // re-analyses with it after the swap.
    await pg.exec("BEGIN");
    await pg.exec(`PREPARE p AS ${sql}`);
    for (const statement of swap) await pg.exec(statement);
    const rows = await pg.query<{ id: number }>("EXECUTE p(16777217)");
    await pg.exec("ROLLBACK");
    expected = JSON.stringify(rows.rows.map((row) => [row.id]));
  } finally {
    await pg.close();
  }
  const db = await setup();
  const facade = new MinnowDatabaseClient(db.client, { ready: Promise.resolve() });
  try {
    for (const statement of source) await db.client.query(statement);
    const rows = await facade.transaction(async (tx) => {
      const prepared = await tx.prepare(sql);
      for (const statement of swap) await tx.execute(statement);
      return (await prepared.query([16777217])).tuples();
    });
    expect(expected).toBe("[[1]]");
    expect(JSON.stringify(rows)).toBe(expected);
  } finally {
    await db.close();
  }
});
