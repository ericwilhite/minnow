/**
 * Every served standalone request is answered once (format/ledger.ts "Outcomes by kind"): a resend
 * gets the original answer and changes nothing, whatever changed in between, also after an owner
 * change. The lead's ruling (2026-12-02): an outcome that recorded nothing let a resent `DROP ...
 * IF EXISTS` drop a table created since, and a resent write that changed no row change rows.
 *
 * Law: owner/protocol.ts (the owner answers a recorded duplicate from the ledger: a committed
 * write gets `done` with `summary.replayed: true` and the original counts; a failure, the same
 * error code) and format/ledger.ts (a commit, and a standalone request's refusal, are recorded
 * durably by the frame that carries the request; the root's ledger checkpoints them).
 *
 * Generated: the request (an IF [NOT] EXISTS that skips, a write that matches no row, a conflict
 * that inserts nothing, a refusal while planned, a refusal while running, a write with an
 * effect) × whether a change that would alter a rerun comes between (the skipped table dropped,
 * the missing one created, the missing row inserted, the missing column added, ...) × the resend
 * on the same owner, after an owner change (the frame replays), or after a log recycle and an owner
 * change (the root's ledger checkpoint holds it).
 * Oracle: the first answer (command, rows, LSN; or the SQLSTATE) and the database as it stood
 * before the resend.
 */
import fc from "fast-check";
import { expect, it, vi } from "vitest";
import { createReach, REQUEST_OUTCOME_REACH } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import { setup, until } from "./live-runtime.test-support.js";
import { raw } from "./owner-harness.js";

vi.setConfig({ testTimeout: 600_000 });

/** One request, and the change that would make running it again do something else. */
const KINDS = {
  "create if not exists skip": {
    sql: "CREATE TABLE IF NOT EXISTS t (id INT PRIMARY KEY, v INT)",
    change: "DROP TABLE t",
  },
  "drop if exists skip": { sql: "DROP TABLE IF EXISTS u", change: "CREATE TABLE u (id INT)" },
  "create index if not exists skip": {
    sql: "CREATE INDEX IF NOT EXISTS tv ON t (v)",
    change: "DROP INDEX tv",
  },
  "create table as skip": {
    sql: "CREATE TABLE IF NOT EXISTS t AS SELECT 1 AS id",
    change: "DROP TABLE t",
  },
  "update matching no row": {
    sql: "UPDATE t SET v = v + 1 WHERE id = 9",
    change: "INSERT INTO t VALUES (9, 0)",
  },
  "delete matching no row": {
    sql: "DELETE FROM t WHERE id = 9",
    change: "INSERT INTO t VALUES (9, 0)",
  },
  "insert that conflicts": {
    sql: "INSERT INTO t VALUES (1, 5) ON CONFLICT (id) DO NOTHING",
    change: "DELETE FROM t WHERE id = 1",
  },
  "refused while planned": {
    sql: "INSERT INTO t (id, w) VALUES (5, 1)",
    change: "ALTER TABLE t ADD COLUMN w INT",
  },
  "refused while running": {
    sql: "INSERT INTO t VALUES (1, 5)",
    change: "DELETE FROM t WHERE id = 1",
  },
  "write with an effect": {
    sql: "INSERT INTO t VALUES (7, 7)",
    change: "DELETE FROM t WHERE id = 7",
  },
} as const;
type Kind = keyof typeof KINDS;

const caseArb = fc.record({
  kind: fc.constantFrom(...(Object.keys(KINDS) as Kind[])),
  change: fc.boolean(),
  resend: fc.constantFrom(
    "same owner" as const,
    "after an owner change" as const,
    "after a log recycle and an owner change" as const,
  ),
});
type Case = typeof caseArb extends fc.Arbitrary<infer T> ? T : never;

type Db = Awaited<ReturnType<typeof setup>>;

/** What the database holds: its tables, its indexes, and every row of t and u. */
async function dump(db: Db): Promise<string> {
  const rows = async (table: string) => {
    try {
      const r = await db.client.query(`SELECT * FROM ${table}`);
      return JSON.stringify(
        r
          .rows()
          .map((row) => row.map(String))
          .sort(),
      );
    } catch {
      return "absent";
    }
  };
  const catalog = db.h.path.catalog;
  return JSON.stringify({
    tables: catalog.tables.map((table) => table.name).sort(),
    indexes: catalog.tables.flatMap((table) => table.indexes.map((index) => index.name)).sort(),
    t: await rows("t"),
    u: await rows("u"),
  });
}

/** The answer a client sees: the command, rows and LSN of a `done`, or an error's SQLSTATE. */
function answer(message: unknown): string {
  const m = message as {
    t: string;
    summary?: { command: string; rowCount: number | null; lsn: number | null };
    error?: { props?: { sqlState?: string } };
  };
  return m.t === "done"
    ? `done ${String(m.summary?.command)} ${String(m.summary?.rowCount)} @${String(m.summary?.lsn)}`
    : `error ${String(m.error?.props?.sqlState)}`;
}

for (const seed of seedsFor("next-request-outcomes", [0xd1a1, 0xd1a2]))
  it(`a resend gets the first answer and changes nothing (seed ${String(seed)})`, async () => {
    const reach = createReach("request outcomes", REQUEST_OUTCOME_REACH);
    await fc.assert(
      fc.asyncProperty(caseArb, async (c: Case) => {
        reach.beginHistory();
        const db = await setup();
        try {
          await db.client.query("CREATE TABLE t (id INT PRIMARY KEY, v INT)");
          await db.client.query("INSERT INTO t VALUES (1, 0)");
          await db.client.query("CREATE INDEX tv ON t (v)");
          const { sql, change } = KINDS[c.kind];
          let client = raw(db.server);
          const request = client.statement(1, sql);
          client.deliver(request);
          const first = await client.reply(1);
          expect(first.t, `${sql}: answered`).toMatch(/^(done|error)$/);
          if (first.t === "error")
            expect(
              (first as { error: { props?: { sqlState?: string } } }).error.props?.sqlState,
              `${sql}: refused with a SQLSTATE`,
            ).toBeDefined();
          if (first.t === "done")
            expect(
              (first as { summary: { lsn: number | null } }).summary.lsn,
              `${sql}: recorded`,
            ).not.toBeNull();
          if (c.change) {
            await db.client.query(change);
            reach.reach("changed in between");
          } else reach.reach("unchanged in between");
          if (c.resend !== "same owner") {
            // A recycle checkpoints the ledger into the root: the outcome then comes from the
            // root, not from replaying the frame that recorded it.
            if (c.resend === "after a log recycle and an owner change")
              await (db.h.path as unknown as { recycleLog(): Promise<void> }).recycleLog();
            await db.changeOwner();
            client = raw(db.server);
          }
          const before = await dump(db);
          client.deliver({ ...request, retry: true });
          const replies = () =>
            client.replies.filter(
              (message) =>
                (message.t === "done" || message.t === "error") &&
                "seq" in message &&
                message.seq === 1,
            );
          const expected = c.resend === "same owner" ? 2 : 1;
          await until(() => replies().length === expected);
          const resent = replies()[expected - 1];
          expect(answer(resent), `${sql}: the resend's answer`).toBe(answer(first));
          if (resent?.t === "done")
            expect(
              (resent as { summary: { replayed: boolean } }).summary.replayed,
              `${sql}: replayed`,
            ).toBe(true);
          expect(await dump(db), `${sql}: the resend changed nothing`).toBe(before);
          reach.reach(c.kind);
          reach.reach(`resent ${c.resend}`);
          reach.reach(first.t === "done" ? "first answer done" : "first answer refused");
        } finally {
          await db.close();
        }
      }),
      {
        seed,
        numRuns: 40,
        // Every kind with its change, each resend mode in turn.
        examples: (Object.keys(KINDS) as Kind[]).map((kind, k) => [
          {
            kind,
            change: true,
            resend: (
              [
                "same owner",
                "after an owner change",
                "after a log recycle and an owner change",
              ] as const
            )[k % 3],
          },
        ]),
      },
    );
    reach.assertReached();
  });
