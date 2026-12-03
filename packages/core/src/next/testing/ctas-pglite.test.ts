/**
 * CREATE TABLE … AS through the owner (owner/compose.ts `#ddl`), against PostgreSQL 18 (PGlite).
 *
 * Law (PostgreSQL 18, CREATE TABLE AS): the table takes the query's column names and types and
 * its rows, atomically with the statement; it is rolled back with its transaction (or savepoint);
 * WITH NO DATA creates it empty; IF NOT EXISTS over an existing table does nothing; a repeated
 * column name is 42701. Command tag: `SELECT n` when the query runs, `CREATE TABLE AS` otherwise
 * (PGlite reports its first word). A statement that fails, by cancellation (57014) or a memory
 * refusal (53200, memory/governor.ts), changes nothing: the database matches PostgreSQL running
 * the same script with that statement failing.
 *
 * Before the fix the follow-up INSERT was planned against the committed catalog (42P01 in
 * autocommit) and its result stream was cancelled, which cancelled it (57014 in a transaction);
 * a repeated name was numbered (`a`, `a_2`) instead of refused.
 *
 * Generated: the select list (source columns of seven types, aliased expressions, `*`, a repeated
 * name), the filter (all rows, none, some), WITH [NO] DATA, an existing target (plain or IF NOT
 * EXISTS), the transaction (autocommit, COMMIT after reading the table, ROLLBACK, ROLLBACK TO a
 * savepoint), the source resident or flushed, and a fault (none, the follow-up cancelled while it
 * runs, a cancellation that reaches the owner after the follow-up executed, a memory refusal).
 */
import { PGlite } from "@electric-sql/pglite";
import fc from "fast-check";
import { expect, it, vi } from "vitest";
import { CTAS_PGLITE_REACH, createReach } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import { QueryCancelledError } from "../exec/errors.js";
import type { Execution, PreparedPlan } from "../exec/executor.js";
import type { PhysicalPlan } from "../ir/ir.js";
import { PLANNING_ERROR_IN_ABORTED_TRANSACTION } from "./divergences.js";
import { setup } from "./live-runtime.test-support.js";
import { MinnowDatabase } from "../owner/database.js";
import { MemoryBackend } from "../storage/memory-store.js";

// The one divergence the outcome comparison maps (see its use below).
void PLANNING_ERROR_IN_ABORTED_TRANSACTION;

vi.setConfig({ testTimeout: 600_000 });

const MiB = 1 << 20;
const SOURCE =
  "CREATE TABLE src (id INT, b BIGINT, t TEXT, f BOOLEAN, n NUMERIC(10,2), d DOUBLE PRECISION, dt DATE)";
const POOLS: Record<string, readonly string[]> = {
  b: ["NULL", "0", "10", "-9007199254740993"],
  t: ["NULL", "''", "'a'", "'it''s'", "'Ω'"],
  f: ["NULL", "true", "false"],
  n: ["NULL", "0.00", "1.50", "-12345678.99"],
  d: ["NULL", "0.5", "1e300", "3"],
  dt: ["NULL", "DATE '2024-01-02'", "DATE '1999-12-31'"],
};
const COLUMNS = ["id", "b", "t", "f", "n", "d", "dt"] as const;
const EXPRESSIONS = [
  "id + 1 AS e_add",
  "t || '!' AS e_cat",
  "n * 2 AS e_mul",
  "1 AS e_one",
  "'lit' AS e_lit",
  "NULL AS e_null",
  "coalesce(b, 0) AS e_coal",
  "CAST(id AS BIGINT) AS e_cast",
  "NOT f AS e_not",
  "d * 2 AS e_dbl",
] as const;

const caseArb = fc.record({
  rows: fc.array(
    fc.record({
      b: fc.nat(3),
      t: fc.nat(4),
      f: fc.nat(2),
      n: fc.nat(3),
      d: fc.nat(3),
      dt: fc.nat(2),
    }),
    { maxLength: 6 },
  ),
  select: fc.oneof(
    fc.constant("*" as const),
    fc.record({
      columns: fc.subarray([...COLUMNS]),
      expressions: fc.subarray([...EXPRESSIONS]),
      repeat: fc.boolean(),
    }),
  ),
  filter: fc.constantFrom("", " WHERE id > 1000", " WHERE f", " WHERE id % 2 = 0"),
  clause: fc.constantFrom("", " WITH DATA", " WITH NO DATA"),
  existing: fc.constantFrom("none" as const, "plain" as const, "if not exists" as const),
  mode: fc.constantFrom(
    "autocommit" as const,
    "commit" as const,
    "rollback" as const,
    "savepoint" as const,
  ),
  flushed: fc.boolean(),
  fault: fc.constantFrom(
    "none" as const,
    "cancel running" as const,
    "cancel after executed" as const,
    "memory" as const,
    "startup refusal" as const,
  ),
});
type Case = typeof caseArb extends fc.Arbitrary<infer T> ? T : never;

function selectList(c: Case): string {
  if (c.select === "*") return "*";
  const items: string[] = [...c.select.columns, ...c.select.expressions];
  if (items.length === 0) items.push("id");
  if (c.select.repeat)
    items.push(`${c.select.columns[0] ?? "id"} AS ${c.select.columns[0] ?? "id"}`);
  return items.join(", ");
}

function ctasText(c: Case): string {
  const ifNotExists = c.existing === "if not exists" ? "IF NOT EXISTS " : "";
  return `CREATE TABLE ${ifNotExists}copied AS SELECT ${selectList(c)} FROM src${c.filter}${c.clause}`;
}

/** The statements around the CTAS (index `at`), as the mode says. */
function script(c: Case, ctas: string): { statements: string[]; at: number } {
  switch (c.mode) {
    case "autocommit":
      return { statements: [ctas], at: 0 };
    case "commit":
      return { statements: ["BEGIN", ctas, "SELECT count(*) FROM copied", "COMMIT"], at: 1 };
    case "rollback":
      return { statements: ["BEGIN", ctas, "ROLLBACK"], at: 1 };
    case "savepoint":
      return {
        statements: ["BEGIN", "SAVEPOINT s", ctas, "ROLLBACK TO SAVEPOINT s", "COMMIT"],
        at: 2,
      };
  }
}

type Outcome =
  | {
      readonly ok: true;
      readonly command: string;
      readonly rowCount: number | null;
      readonly rows: string;
    }
  | { readonly ok: false; readonly code: string };

/** A sortable text image of a result's rows (values cast to text in SQL). */
function image(rows: ReadonlyArray<readonly unknown[]>): string {
  return JSON.stringify(rows.map((row) => JSON.stringify(row)).sort());
}

async function tableImage(
  query: (sql: string) => Promise<{ names: string[]; types: string[]; rows: unknown[][] }>,
  columns: readonly string[],
): Promise<string> {
  if (columns.length === 0) return "[]";
  const text = columns.map((name) => `"${name}"::text`).join(", ");
  return image((await query(`SELECT ${text} FROM copied`)).rows);
}

for (const seed of seedsFor("next-ctas-pglite", [0xc7a5, 0xc7a6]))
  it(`CREATE TABLE AS matches PostgreSQL (seed ${String(seed)})`, async () => {
    const reach = createReach("CTAS against PostgreSQL", CTAS_PGLITE_REACH);
    const pg = new PGlite();
    try {
      await fc.assert(
        fc.asyncProperty(caseArb, async (c) => {
          reach.beginHistory();
          // ---- PostgreSQL's view of a script (the faulted statement, if any, fails instead) ----
          const runPg = async (statements: readonly string[]) => {
            await pg.exec("ROLLBACK").catch(() => undefined);
            await pg.exec("DROP TABLE IF EXISTS copied, src, wide");
            await pg.exec(SOURCE);
            // PostgreSQL has no memory cap: its wide value is small.
            await pg.exec("CREATE TABLE wide (id INT, v TEXT); INSERT INTO wide VALUES (1, 'x')");
            await setupRows(c, (sql) => pg.exec(sql));
            if (c.existing !== "none") for (const sql of EXISTING) await pg.exec(sql);
            const outcomes: Outcome[] = [];
            for (const sql of statements)
              try {
                const r = await pg.query<Record<string, unknown>>(sql);
                outcomes.push({
                  ok: true,
                  command: r.command ?? "",
                  rowCount:
                    r.command === "SELECT" && sql.startsWith("CREATE")
                      ? ((r as { rowCount?: number }).rowCount ?? null)
                      : null,
                  rows: image(r.rows.map((row) => Object.values(row).map(String))),
                });
              } catch (error) {
                outcomes.push({
                  ok: false,
                  code: (error as { code?: string }).code ?? String(error),
                });
              }
            const exists =
              (await pg.query<{ e: boolean }>("SELECT to_regclass('copied') IS NOT NULL AS e"))
                .rows[0]?.e === true;
            let shape: string[] = [];
            let rows = "[]";
            if (exists) {
              const attributes = await pg.query<{ name: string; type: string }>(
                "SELECT attname AS name, format_type(atttypid, atttypmod) AS type FROM pg_attribute WHERE attrelid = 'copied'::regclass AND attnum > 0 AND NOT attisdropped ORDER BY attnum",
              );
              shape = attributes.rows.map((a) => `${a.name}:${a.type}`);
              rows = await tableImage(
                async (sql) => {
                  const r = await pg.query<Record<string, unknown>>(sql);
                  return { names: [], types: [], rows: r.rows.map((row) => Object.values(row)) };
                },
                attributes.rows.map((a) => a.name),
              );
            }
            return { outcomes, exists, shape, rows };
          };

          // ---- Minnow ----
          let armed = false;
          // Set by the engine wrapper below (a closure): not narrowed to its initial value.
          let landed = false as boolean;
          let clientAbort: AbortController | null = null;
          // The CTAS statement's full tag (summary.command), checked against the rule below.
          let ownTag: string | null = null;
          const o = await setup(32 * MiB, (engine) => {
            // The engine's own prepare (owner/compose.ts `ComposedEngine.prepare`), wrapped.
            const native = engine as unknown as { prepare(plan: PhysicalPlan): PreparedPlan };
            const prepare = native.prepare.bind(native);
            Object.assign(engine, {
              prepare(plan: PhysicalPlan): PreparedPlan {
                const p = prepare(plan);
                return {
                  ...p,
                  execute(args: Parameters<PreparedPlan["execute"]>[0]): Execution {
                    if (!armed) return p.execute(args);
                    armed = false;
                    if (c.fault === "cancel running") {
                      // The follow-up is cancelled after it started (its executor sees 57014).
                      const cancel = new AbortController();
                      const execution = p.execute({
                        ...args,
                        signal:
                          args.signal === undefined
                            ? cancel.signal
                            : AbortSignal.any([args.signal, cancel.signal]),
                      });
                      landed = true;
                      cancel.abort(new QueryCancelledError());
                      return execution;
                    }
                    // The client's cancel reaches the owner once the follow-up has executed: its
                    // result is held until the owner's signal says so.
                    const execution = p.execute(args);
                    const next = execution.results.next.bind(execution.results);
                    let held = false;
                    return Object.assign(Object.create(execution) as Execution, {
                      results: {
                        ...execution.results,
                        columns: execution.results.columns,
                        poll: execution.results.poll.bind(execution.results),
                        cancel: execution.results.cancel.bind(execution.results),
                        async next() {
                          if (!held) {
                            held = true;
                            await execution.executed.catch(() => undefined);
                            clientAbort?.abort(CLIENT_REASON);
                            for (let k = 0; k < 100_000 && args.signal?.aborted !== true; k++)
                              await new Promise((resolve) => setImmediate(resolve));
                            landed = args.signal?.aborted === true;
                          }
                          return next();
                        },
                      },
                      executed: execution.executed,
                      cancel: execution.cancel.bind(execution),
                      acknowledgeCommit: execution.acknowledgeCommit.bind(execution),
                    });
                  },
                };
              },
            });
          });
          const q = (sql: string, params: unknown[] = [], signal?: AbortSignal) =>
            o.client.query(sql, params as never, signal === undefined ? {} : { signal });
          const minnowOutcomes: Outcome[] = [];
          let exists = false;
          let shape: string[] = [];
          let rows = "[]";
          const ctas = ctasText(c);
          const ifNotExists = c.existing === "if not exists" ? "IF NOT EXISTS " : "";
          // A startup refusal: the executor refuses the follow-up's cast when it starts (0A000,
          // a synchronous throw after the table was created; PostgreSQL supports the cast).
          const faulted =
            c.fault === "memory"
              ? `CREATE TABLE ${ifNotExists}copied AS SELECT id, ${Array.from({ length: 40 }, () => "v").join(" || ")} AS w FROM wide`
              : c.fault === "startup refusal"
                ? `CREATE TABLE ${ifNotExists}copied AS SELECT 'abcd'::varchar(2) AS v`
                : ctas;
          const { statements, at } = script(c, faulted);
          try {
            await q(SOURCE);
            await setupRows(c, (sql) => q(sql));
            await q("CREATE TABLE wide (id INT, v TEXT)");
            if (c.fault === "memory") await q("INSERT INTO wide VALUES (1, $1)", ["x".repeat(MiB)]);
            if (c.existing !== "none") for (const sql of EXISTING) await q(sql);
            if (c.flushed) {
              await o.h.path.recycleLog();
              await o.h.path.quiesce();
              reach.reach("flushed source");
            }
            for (const [index, sql] of statements.entries()) {
              const cancelling =
                index === at &&
                (c.fault === "cancel running" || c.fault === "cancel after executed");
              if (cancelling) {
                armed = true;
                clientAbort = new AbortController();
              }
              try {
                const r = await q(
                  sql,
                  [],
                  cancelling ? (clientAbort?.signal ?? undefined) : undefined,
                );
                if (index === at) ownTag = r.summary.command;
                minnowOutcomes.push({
                  ok: true,
                  command: r.summary.command.split(" ")[0] ?? "",
                  rowCount:
                    r.summary.command === "SELECT" && sql.startsWith("CREATE")
                      ? ((r.summary as { rowCount?: number | null }).rowCount ?? null)
                      : null,
                  rows: image(r.rows().map((row) => row.map(String))),
                });
              } catch (error) {
                minnowOutcomes.push({
                  ok: false,
                  code: (error as { sqlState?: string }).sqlState ?? String(error),
                });
              } finally {
                armed = false;
              }
            }
            try {
              const r = await q("SELECT * FROM copied");
              exists = true;
              shape = r.columns.map((column) => `${column.name}:${column.sqlType}`);
              const columns = r.columns.map((column) => column.name);
              rows = await tableImage(async (sql) => {
                const t = await q(sql);
                return { names: [], types: [], rows: t.rows() };
              }, columns);
            } catch (error) {
              expect(error, "a missing table is 42P01").toMatchObject({ sqlState: "42P01" });
            }
          } catch (error) {
            await o.close();
            throw error;
          }

          // The CTAS statement's own outcome decides which PostgreSQL script is the oracle.
          const own = minnowOutcomes[at];
          // The fault landed when the statement failed with the fault's own code; any other
          // outcome (42P07 over an existing table, a skip, a cancel that came too late) is
          // compared with PostgreSQL running the same statement.
          // A client whose own signal cancelled the request is told with that signal's reason.
          const landedCodes =
            c.fault === "memory"
              ? ["53200"]
              : c.fault === "startup refusal"
                ? ["0A000"]
                : ["57014", String(CLIENT_REASON)];
          const failed =
            c.fault !== "none" && own !== undefined && !own.ok && landedCodes.includes(own.code);
          if (c.fault === "startup refusal" && c.existing === "none") {
            expect(own, "the executor refuses the cast at startup").toEqual({
              ok: false,
              code: "0A000",
            });
            reach.reach("startup refusal");
          }
          // The full tag, by PostgreSQL's rule (CreateCommandTag, ExecCreateTableAs): `SELECT n`
          // when the query ran, `CREATE TABLE AS` for WITH NO DATA or an IF NOT EXISTS skip.
          if (own?.ok === true)
            expect(ownTag, "the full command tag").toBe(
              c.existing === "if not exists" || c.clause.includes("NO DATA")
                ? "CREATE TABLE AS"
                : "SELECT",
            );
          if (c.fault === "memory" && c.existing === "none") {
            expect(own, "a memory refusal is the typed 53200").toEqual({
              ok: false,
              code: "53200",
            });
            reach.reach("memory refusal");
          }
          // A follow-up cancelled while it runs fails the statement (a CTAS refused at planning or
          // WITH NO DATA runs none; the pinned cases make sure one does).
          if (c.fault === "cancel running" && landed) {
            expect(own, "a cancelled follow-up is 57014").toEqual({ ok: false, code: "57014" });
            reach.reach("cancelled while running");
          }
          if (c.fault === "cancel after executed" && landed) {
            // Autocommit checks the cancel before it commits; inside a transaction the statement's
            // work is done, and it completes (PostgreSQL discards a cancel that arrives once the
            // statement has finished). Either way the database matches what the client was told.
            if (c.mode === "autocommit") {
              expect(failed, `a cancel before the commit fails it: ${JSON.stringify(own)}`).toBe(
                true,
              );
              reach.reach("cancelled after executing");
            } else if (own?.ok === true) reach.reach("late cancel completes in a transaction");
          }
          const oracleStatements = [...statements];
          if (failed) oracleStatements[at] = "SELECT 1/0";
          const expected = await runPg(oracleStatements);
          const actualOutcomes = minnowOutcomes.map((outcome, index): Outcome => {
            if (index === at && failed) return { ok: false, code: "22012" };
            const postgres = expected.outcomes[index];
            // PLANNING_ERROR_IN_ABORTED_TRANSACTION: after a failed statement in this
            // transaction, PostgreSQL's 25P02 where next/ answers the statement's planning error.
            if (
              !outcome.ok &&
              outcome.code === "42P01" &&
              postgres?.ok === false &&
              postgres.code === "25P02" &&
              c.mode !== "autocommit" &&
              minnowOutcomes.slice(1, index).some((earlier) => !earlier.ok)
            ) {
              return postgres;
            }
            return outcome;
          });
          // COMMIT of a failed transaction is ROLLBACK in PostgreSQL: compare outcomes, not tags.
          expect(
            actualOutcomes.map((outcome, index) =>
              outcome.ok && index !== at ? { ok: true, rows: outcome.rows } : outcome,
            ),
            `statement outcomes: ${JSON.stringify(statements)}`,
          ).toEqual(
            expected.outcomes.map((outcome, index) =>
              outcome.ok && index !== at ? { ok: true, rows: outcome.rows } : outcome,
            ),
          );
          expect(exists, "the table exists exactly when PostgreSQL's does").toBe(expected.exists);
          expect(shape, "column names and types").toEqual(expected.shape);
          expect(rows, "rows").toEqual(expected.rows);
          if (own?.ok === true) {
            reach.reach(c.mode);
            if (c.existing === "if not exists") reach.reach("if not exists skipped");
            else if (c.clause.includes("NO DATA")) reach.reach("with no data");
            else if (own.rowCount === 0) reach.reach("empty result");
            else reach.reach("rows copied");
            if (c.select !== "*" && c.select.expressions.length > 0) reach.reach("expressions");
          } else if (own?.ok === false && own.code === "42701")
            reach.reach("repeated name refused");
          else if (own?.ok === false && own.code === "42P07") reach.reach("existing refused");

          // The owner stays usable, and a reopen sees what the client was told.
          const again = await q("CREATE TABLE again AS SELECT id FROM src");
          expect(again.summary.command).toBe("SELECT");
          try {
            await o.changeOwner();
            let reopened: { shape: string[]; rows: string } | null = null;
            try {
              const r = await q("SELECT * FROM copied");
              const names = r.columns.map((column) => column.name);
              reopened = {
                shape: r.columns.map((column) => `${column.name}:${column.sqlType}`),
                rows: await tableImage(async (sql) => {
                  const t = await q(sql);
                  return { names: [], types: [], rows: t.rows() };
                }, names),
              };
            } catch (error) {
              expect(error, "a missing table is 42P01").toMatchObject({ sqlState: "42P01" });
            }
            expect(reopened, "after a reopen").toEqual(
              expected.exists ? { shape: expected.shape, rows: expected.rows } : null,
            );
            const copies = await q("SELECT count(*) FROM again");
            expect(copies.rows()).toEqual([[c.rows.length]]);
          } finally {
            await o.close();
          }
          expect(o.h.governor.usedBytes, "everything returned at close").toBe(0);
          reach.reach("reopened");
        }),
        {
          seed,
          numRuns: 64,
          examples: PINNED.map((c) => [c]),
        },
      );
      reach.assertReached();
    } finally {
      await pg.close();
    }
  });

const CLIENT_REASON = new Error("cancelled by the test");
const EXISTING = ["CREATE TABLE copied (z INT)", "INSERT INTO copied VALUES (7)"];

async function setupRows(c: Case, run: (sql: string) => Promise<unknown>): Promise<void> {
  if (c.rows.length === 0) return;
  const values = c.rows.map(
    (row, k) =>
      `(${String(k + 1)}, ${(["b", "t", "f", "n", "d", "dt"] as const)
        .map((column) => POOLS[column]?.[row[column]] ?? "NULL")
        .join(", ")})`,
  );
  await run(`INSERT INTO src VALUES ${values.join(", ")}`);
}

const ALL = { b: 1, t: 2, f: 1, n: 2, d: 1, dt: 1 };
const BASE: Case = {
  rows: [ALL, { b: 0, t: 0, f: 0, n: 0, d: 0, dt: 0 }, { b: 3, t: 4, f: 2, n: 3, d: 2, dt: 2 }],
  select: "*",
  filter: "",
  clause: "",
  existing: "none",
  mode: "autocommit",
  flushed: false,
  fault: "none",
};
/** The shapes that failed before the fix (42P01 in autocommit, 57014 in a transaction). */
const PINNED: Case[] = [
  BASE,
  { ...BASE, mode: "commit" },
  { ...BASE, mode: "commit", flushed: true },
  { ...BASE, select: { columns: ["id"], expressions: [], repeat: true } },
  { ...BASE, fault: "cancel running" },
  { ...BASE, mode: "commit", fault: "cancel running" },
  { ...BASE, mode: "savepoint", fault: "memory" },
  { ...BASE, clause: " WITH NO DATA", mode: "rollback" },
  { ...BASE, fault: "cancel after executed" },
  { ...BASE, mode: "commit", fault: "cancel after executed" },
  { ...BASE, mode: "savepoint", flushed: true },
  // #87 review: a refusal when the follow-up starts, inside a savepoint (its statement rolled back
  // at once, so ROLLBACK TO works and the name can be reused).
  { ...BASE, mode: "savepoint", fault: "startup refusal" },
  { ...BASE, fault: "startup refusal" },
];

it("CREATE TABLE AS with data creates and fills its table through the composed owner and the public database", async () => {
  // L-C (2026-12-03), on main: through the composed owner and `MinnowDatabase.open`, both
  // shapes failed with 42P01 ("relation c does not exist") and created nothing. Law: PostgreSQL
  // 18 CREATE TABLE AS creates the table with the query's columns and rows (PGlite).
  const shapes = [
    ["c", "CREATE TABLE c AS SELECT id, v FROM src"],
    ["d", "CREATE TABLE d AS SELECT 1 AS a"],
  ] as const;
  const source = ["CREATE TABLE src (id INT, v TEXT)", "INSERT INTO src VALUES (1, 'a'), (2, 'b')"];
  const read = (table: string) => `SELECT * FROM ${table} ORDER BY 1`;
  const pg = new PGlite();
  const expected: string[] = [];
  try {
    for (const sql of source) await pg.exec(sql);
    for (const [table, sql] of shapes) {
      await pg.exec(sql);
      const r = await pg.query<Record<string, unknown>>(read(table), [], { rowMode: "array" });
      expected.push(JSON.stringify(r.rows));
    }
  } finally {
    await pg.close();
  }
  const composed = await setup();
  try {
    for (const sql of source) await composed.client.query(sql);
    for (const [at, [table, sql]] of shapes.entries()) {
      await composed.client.query(sql);
      const rows = (await composed.client.query(read(table))).rows();
      expect(JSON.stringify(rows), `${sql}, composed owner`).toBe(expected[at]);
    }
  } finally {
    await composed.close();
  }
  const db = await MinnowDatabase.open({
    backend: new MemoryBackend(),
    memoryLimitBytes: 32 * MiB,
  });
  try {
    for (const sql of source) await db.execute(sql);
    for (const [at, [table, sql]] of shapes.entries()) {
      await db.execute(sql);
      const rows = (await db.query(read(table))).tuples();
      expect(JSON.stringify(rows), `${sql}, public database`).toBe(expected[at]);
    }
  } finally {
    await db.close();
  }
});
