/**
 * The plan-stale-wait histories (testing/plan-stale-wait-pglite.test-support.ts) as both oracles run them:
 * the changes a holder makes, the waiters' verbs and their SQL, each verb's name resolution in
 * PostgreSQL's order, the pinned histories, the final probe, and next/'s side of a history
 * (`minnow`). The PGlite model (plan-stale-wait-pglite.test-support.ts) and the recorded live PostgreSQL
 * 18.3 outcomes (plan-stale-wait-live.test.ts) are compared with what `minnow` observes.
 */
import fc from "fast-check";
import { expect } from "vitest";
import { chunkReads } from "../exec/scan.js";
import { createLowerer } from "../lower/create.js";
import { Governor } from "../memory/governor.js";
import { ProtocolClient } from "../owner/client.js";
import { CancelledError } from "../owner/errors.js";
import { composeEngine } from "../owner/compose.js";
import { OwnerServer } from "../owner/server.js";
import { MemorySpillService } from "../spill/memory-spill.js";
import { Harness } from "../write/test-support.js";

export const BASE = "CREATE TABLE t (id integer PRIMARY KEY, k integer, v text)";
/** A second table no change of A touches (a CREATE INDEX on a table A did not change). */
export const T2 = "CREATE TABLE t2 (id integer PRIMARY KEY, v text)";
export const U = "CREATE TABLE u (id integer PRIMARY KEY)";
/** The enum of t's column m in "recreate t and its enum" (plan-stale-wait-serial only). */
export const MOOD = "CREATE TYPE mood AS ENUM ('calm', 'busy')";
/** A name nobody's change touches: a waiter may drop it, and a later one create it again. */
export const SPARE = "CREATE TABLE spare (id integer)";
/** What a stalled holder's backpressure is filled with (no waiter touches it). */
export const PAD = "CREATE TABLE pad (id integer PRIMARY KEY, v text)";
export const AUDIT = "CREATE TABLE audit (id integer PRIMARY KEY, n integer)";
/** A child of t (the row-lock changes' setup): its rows reference t's row 1. */
export const TC = "CREATE TABLE tc (id integer PRIMARY KEY, pid integer REFERENCES t (id))";
export const ROWS = "INSERT INTO t VALUES (1, 1, 'a'), (2, 2, 'a'), (3, 3, 'a'), (4, 4, 'a')";
export const MINNOW_TRIGGER =
  "CREATE TRIGGER t_bump AFTER INSERT ON t FOR EACH ROW BEGIN UPDATE audit SET n = n + 1 WHERE id = 1; END";
export const POSTGRES_TRIGGER =
  "CREATE TRIGGER t_bump AFTER INSERT ON t FOR EACH ROW EXECUTE FUNCTION bump()";

/** PostgreSQL's table lock modes (Table 13.2), and the modes each conflicts with. */
export type Mode = "AS" | "RS" | "RX" | "SUX" | "S" | "SRX" | "X" | "AX";
export const CONFLICTS: Record<Mode, readonly Mode[]> = {
  AS: ["AX"],
  RS: ["X", "AX"],
  RX: ["S", "SRX", "X", "AX"],
  SUX: ["SUX", "S", "SRX", "X", "AX"],
  S: ["RX", "SUX", "SRX", "X", "AX"],
  SRX: ["RX", "SUX", "S", "SRX", "X", "AX"],
  X: ["RS", "RX", "SUX", "S", "SRX", "X", "AX"],
  AX: ["AS", "RS", "RX", "SUX", "S", "SRX", "X", "AX"],
};

export interface Change {
  readonly minnow: readonly string[];
  readonly postgres: readonly string[];
  /** t has the trigger before A's transaction. */
  readonly trigger?: true;
  /** Run (on both) before A's transaction: what A's change drops. */
  readonly setup?: readonly string[];
  /** `setup` in PostgreSQL's syntax, where it differs (a trigger body is a function there). */
  readonly postgresSetup?: readonly string[];
  /** The locks A's change holds on committed relations (PostgreSQL's, per statement). */
  readonly locks: Readonly<Record<string, readonly Mode[]>>;
  /** Names A's change creates, uncommitted until it commits (relations; `trigger t_bump`). */
  readonly creates?: readonly string[];
  /**
   * The row lock A's change holds on t's row 1 (a locking read): a waiter whose row lock on it
   * conflicts (PostgreSQL 18 Table 13.3) waits for A, the others run at once.
   */
  readonly rowLock?: RowLock;
  /**
   * The row lock A's change holds on tc's row 5, a child of t's row 1: a waiter's DELETE of it, or
   * a DELETE of t's row 1 whose foreign key's NO ACTION check (FOR KEY SHARE) or ON DELETE CASCADE
   * (FOR UPDATE) reaches it, waits for A when its lock conflicts (Table 13.3; ri_triggers.c).
   */
  readonly childRowLock?: RowLock;
  /** tc's foreign key cascades a DELETE of t's row: the DELETE locks tc's row 5 FOR UPDATE. */
  readonly cascadesChild?: true;
  /**
   * A's `childRowLock` is of tc's row 6, a child of t's row 4, not of row 5 (#69 r14 review P2):
   * no waiter reaches it, and PostgreSQL runs a DELETE of t's row 1 at once; a child INSERT behind
   * it then reads the row it deleted.
   */
  readonly otherChildRow?: true;
  /**
   * A's `rowLock` is of t's row 4, which no waiter writes, not of row 1 (#69 r15 review P1 2): a
   * DELETE of row 1 runs at once in PostgreSQL, and a child INSERT under row 1, or an INSERT of key
   * 1 again, after it reads the row it deleted; next/ keeps both behind the DELETE (by table).
   */
  readonly otherRow?: true;
  /** A trigger on tc updates t's row 1 (v): a child INSERT locks it FOR NO KEY UPDATE too. */
  readonly childTrigger?: true;
  /**
   * tre, tri and trj, whose triggers read t's row 1 (`READERS`), are there: an INSERT into one
   * reads, through its trigger, the row A changed and a waiting write changes again.
   */
  readonly readers?: true;
  /**
   * Drawn with ROLLBACK only: after A's COMMIT of a key change PostgreSQL wakes the waiters queued
   * on the row in either order (#69 r13 review P2: the ROLLBACK end is deterministic).
   */
  readonly rollbackOnly?: true;
  /** One statement: it may be the autocommit holder in begin()'s merge stall. */
  readonly stallable?: true;
  /** Drawn by plan-stale-wait-serial only (its histories add what the PGlite schedule cannot). */
  readonly serialOnly?: true;
  /**
   * Committed (on both) after the waiters prepared and before A's transaction: a prepared
   * statement's shape is then stale before it is first executed (#69 r18 review P1-3).
   */
  readonly afterPrepare?: readonly string[];
  /** Drawn by `analysisHistory` only (its waiters and `after` are fixed by its shape). */
  readonly analysisOnly?: true;
  /**
   * The locks A still holds after `ROLLBACK TO SAVEPOINT s` (`History.after`): those it took
   * before the savepoint. The others are released then (#69 r19 review P1-2).
   */
  readonly retained?: Readonly<Record<string, readonly Mode[]>>;
}
export const same = (...sql: string[]) => ({ minnow: sql, postgres: sql });

/** A row-level lock (PostgreSQL 18 explicit locking, Table 13.3). */
export type RowLock = "update" | "no key update" | "share" | "key share";
/** Table 13.3: the row locks each one conflicts with. */
export const ROW_CONFLICTS: Record<RowLock, readonly RowLock[]> = {
  "key share": ["update"],
  share: ["no key update", "update"],
  "no key update": ["share", "no key update", "update"],
  update: ["key share", "share", "no key update", "update"],
};

/**
 * Tables whose AFTER INSERT trigger counts audit up when t's row 1 has A's v = 'b' (#69 r17 review
 * P1 2): its body reads t through EXISTS, IN, or a join inside EXISTS (next/'s trigger bodies read
 * other tables through subqueries in WHERE). PostgreSQL's INSERT runs at once beside A's row lock
 * and reads row 1 as committed ('a'); next/'s waits behind a write of row 1 queued ahead of it and
 * reads what that write left ('9'), the serial order of arrival. One that passed the queued write
 * would read A's commit ('b'): neither.
 */
const READER_BODIES = [
  [
    "tre",
    "UPDATE audit SET n = n + 1 WHERE id = 1 AND EXISTS (SELECT 1 FROM t WHERE id = 1 AND v = 'b')",
  ],
  ["tri", "UPDATE audit SET n = n + 1 WHERE id IN (SELECT id FROM t WHERE id = 1 AND v = 'b')"],
  [
    "trj",
    "UPDATE audit SET n = n + 1 WHERE id = 1 AND EXISTS (SELECT 1 FROM t JOIN audit a2 ON a2.id = t.id WHERE t.id = 1 AND t.v = 'b')",
  ],
  // tre's predicate inside n left-nested `(… OR id < 0)`, its read of t at the deep end (#69 r18
  // review P1-2): the same rows, only deeper. t's node is at depth n + 6 of the lock walk, which
  // r18 cut at 64, so it kept n = 58 and lost the read from n = 59.
  ...([58, 59, 64] as const).map(
    (n) =>
      [
        `tr${String(n)}`,
        `UPDATE audit SET n = n + 1 WHERE ${"(".repeat(n)}id = 1 AND EXISTS (SELECT 1 FROM t WHERE id = 1 AND v = 'b')${" OR id < 0)".repeat(n)}`,
      ] as const,
  ),
] as const;
const READERS = {
  minnow: READER_BODIES.flatMap(([table, body]) => [
    `CREATE TABLE ${table} (id integer PRIMARY KEY)`,
    `CREATE TRIGGER ${table}_read AFTER INSERT ON ${table} FOR EACH ROW BEGIN ${body}; END`,
  ]),
  postgres: READER_BODIES.flatMap(([table, body]) => [
    `CREATE TABLE ${table} (id integer PRIMARY KEY)`,
    `CREATE OR REPLACE FUNCTION ${table}_read() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN ${body}; RETURN NULL; END $$`,
    `CREATE TRIGGER ${table}_read AFTER INSERT ON ${table} FOR EACH ROW EXECUTE FUNCTION ${table}_read()`,
  ]),
};

/**
 * trv, whose AFTER INSERT trigger counts audit up while t has row 1: an INSERT into trv reads t only
 * when its trigger fires, after PostgreSQL resolved the INSERT's own target and columns (#69 r18
 * review P1-1).
 */
const TRV_BODY =
  "UPDATE audit SET n = n + 1 WHERE id = 1 AND EXISTS (SELECT 1 FROM t WHERE id = 1)";
const TRV = {
  minnow: [
    "CREATE TABLE trv (id integer PRIMARY KEY)",
    `CREATE TRIGGER trv_read AFTER INSERT ON trv FOR EACH ROW BEGIN ${TRV_BODY}; END`,
  ],
  postgres: [
    "CREATE TABLE trv (id integer PRIMARY KEY)",
    `CREATE OR REPLACE FUNCTION trv_read() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN ${TRV_BODY}; RETURN NULL; END $$`,
    "CREATE TRIGGER trv_read AFTER INSERT ON trv FOR EACH ROW EXECUTE FUNCTION trv_read()",
  ],
};

/**
 * The relations an INSERT into rt names, in the order PostgreSQL locks them (#69 r19 review P1-1
 * and P1-2; lead rulings #69 r20): its target rt, rs (an INSERT … SELECT's source), rp (its foreign
 * key's parent, locked RowShare by the key check as the statement ends) and rr (which its AFTER
 * INSERT trigger reads as it fires). `releaseHistory`'s A holds a lock of one of them.
 */
export const RELEASE_RELATIONS = ["rt", "rs", "rp", "rr"] as const;
export type ReleaseRelation = (typeof RELEASE_RELATIONS)[number];
const RT_BODY =
  "UPDATE audit SET n = n + 1 WHERE id = 1 AND EXISTS (SELECT 1 FROM rr WHERE id = 1)";
const RELEASE_TABLES = [
  "CREATE TABLE rp (id integer PRIMARY KEY, n integer)",
  "INSERT INTO rp VALUES (1, 0)",
  "CREATE TABLE rs (id integer PRIMARY KEY, n integer)",
  "INSERT INTO rs VALUES (5, 0)",
  "CREATE TABLE rr (id integer PRIMARY KEY, n integer)",
  "INSERT INTO rr VALUES (1, 0)",
  "CREATE TABLE rt (id integer PRIMARY KEY, pid integer REFERENCES rp (id), n integer)",
];
const RT = {
  minnow: [
    ...RELEASE_TABLES,
    `CREATE TRIGGER rt_read AFTER INSERT ON rt FOR EACH ROW BEGIN ${RT_BODY}; END`,
  ],
  postgres: [
    ...RELEASE_TABLES,
    `CREATE OR REPLACE FUNCTION rt_read() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN ${RT_BODY}; RETURN NULL; END $$`,
    "CREATE TRIGGER rt_read AFTER INSERT ON rt FOR EACH ROW EXECUTE FUNCTION rt_read()",
  ],
};
/**
 * A's hold of one relation of `RELEASE_RELATIONS`: an ALTER (AccessExclusive), released at its
 * end; the same after a savepoint (released by ROLLBACK TO), and also before it (kept); or a
 * write of no rows (RowExclusive), beside which a queued ALTER of the relation is the blocker.
 */
const RELEASE_CHANGES: Record<string, Change> = Object.fromEntries(
  RELEASE_RELATIONS.flatMap((rel): Array<[string, Change]> => {
    const base = { setup: RT.minnow, postgresSetup: RT.postgres, analysisOnly: true } as const;
    const alter = `ALTER TABLE ${rel} ADD COLUMN z integer`;
    return [
      [`alter ${rel}`, { ...same(alter), ...base, locks: { [rel]: ["AX"] } }],
      [
        `alter ${rel} after a savepoint`,
        { ...same("SAVEPOINT s", alter), ...base, locks: { [rel]: ["AX"] }, retained: {} },
      ],
      [
        `alter ${rel} before and after a savepoint`,
        {
          ...same(`ALTER TABLE ${rel} ADD COLUMN y integer`, "SAVEPOINT s", alter),
          ...base,
          locks: { [rel]: ["AX"] },
          retained: { [rel]: ["AX"] },
        },
      ],
      [
        `write ${rel}`,
        { ...same(`UPDATE ${rel} SET n = n WHERE false`), ...base, locks: { [rel]: ["RX"] } },
      ],
    ] satisfies Array<[string, Change]>;
  }),
);

/**
 * qa's AFTER INSERT trigger updates qm twice, first a column named like two others joined (`"a,b"`)
 * or one that is not (`ab`), then a and b, or the other way round: changing a, a foreign key of qp,
 * checks qp's key, RowShare on qp (#69 r19 review P2-3: the walk's visited key joined the column
 * names, so `["a,b"]` and `["a", "b"]` were one visit and qp's lock was lost).
 */
export const QUOTED_NAMES = ['"a,b"', "ab"] as const;
const QUOTED_CHANGES: Record<string, Change> = Object.fromEntries(
  QUOTED_NAMES.flatMap((quoted) =>
    (["quoted", "plain"] as const).map((first) => {
      const updates = [
        `UPDATE qm SET ${quoted} = 1 WHERE id = 1`,
        "UPDATE qm SET a = 2, b = 1 WHERE id = 1",
      ];
      const body = (first === "quoted" ? updates : updates.reverse()).join("; ");
      const tables = [
        "CREATE TABLE qp (id integer PRIMARY KEY)",
        "INSERT INTO qp VALUES (1), (2)",
        `CREATE TABLE qm (id integer PRIMARY KEY, a integer REFERENCES qp (id), b integer, ${quoted} integer)`,
        "INSERT INTO qm VALUES (1, 1, 0, 0)",
        "CREATE TABLE qa (id integer PRIMARY KEY)",
      ];
      const change: Change = {
        ...same("INSERT INTO qa VALUES (1)"),
        setup: [
          ...tables,
          `CREATE TRIGGER qa_fire AFTER INSERT ON qa FOR EACH ROW BEGIN ${body}; END`,
        ],
        postgresSetup: [
          ...tables,
          `CREATE OR REPLACE FUNCTION qa_fire() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN ${body}; RETURN NULL; END $$`,
          "CREATE TRIGGER qa_fire AFTER INSERT ON qa FOR EACH ROW EXECUTE FUNCTION qa_fire()",
        ],
        locks: { qa: ["RX"], qm: ["RX"], qp: ["RS"] },
        analysisOnly: true,
      };
      return [`qa's trigger updates ${quoted}, ${first} first`, change] as const;
    }),
  ),
);

/** The holder's change, while the waiters wait. */
export const CHANGES: Record<string, Change> = {
  none: { ...same(), locks: {} },
  // u committed, and A changes nothing before the waiters arrive (#69 r9 review P1 1: a
  // conditional CREATE … AS of u, behind a waiter's change of t, while A then changes t and u).
  "none, u kept": { ...same(), setup: [U], locks: {}, serialOnly: true },
  // t and its enum column's type dropped and created again, alike (#69 r10 review P1 1: a held
  // prepared write whose result names the enum ran on the replacement; PostgreSQL's re-analysis
  // finds another type and refuses it, 0A000).
  "recreate t and its enum": {
    ...same(
      "DROP TABLE t",
      "DROP TYPE mood",
      MOOD,
      "CREATE TABLE t (id integer PRIMARY KEY, k integer, v text, m mood)",
      // Named columns: next/ refuses fewer VALUES than columns without a list (42601), which
      // PostgreSQL fills with defaults.
      ROWS.replace("INSERT INTO t VALUES", "INSERT INTO t (id, k, v) VALUES"),
    ),
    setup: [MOOD, "ALTER TABLE t ADD COLUMN m mood"],
    locks: { t: ["AX"] },
    creates: ["t"],
    serialOnly: true,
  },
  // A writes a table no waiter names, so it holds the turn (#69 r10 review P1 2's holder).
  "write audit": {
    ...same("UPDATE audit SET n = n + 10 WHERE id = 1"),
    locks: { audit: ["RX"] },
    serialOnly: true,
  },
  // A only looks u up: a DROP … IF EXISTS of a missing u inserts no catalog row, so a waiter's
  // conditional CREATE of u does not race it (#69 r11 review P1: it answered 23505 once A created u
  // after it arrived).
  "drop u if exists first": {
    ...same("DROP TABLE IF EXISTS u"),
    locks: {},
    serialOnly: true,
  },
  // A creates u conditionally before the waiters arrive: a waiter's conditional CREATE of u races
  // A's uncommitted catalog row (23505 on COMMIT, as PostgreSQL answers it; CREATOR_RACE).
  "create u if not exists first": {
    ...same("CREATE TABLE IF NOT EXISTS u (id integer PRIMARY KEY, a integer)"),
    locks: {},
    creates: ["u"],
    serialOnly: true,
  },
  // A locks t's row 1 with a locking read; tc's rows reference it (#69 r11 review P2: a child
  // INSERT, whose foreign-key check takes FOR KEY SHARE of row 1, passed a parent DELETE waiting
  // behind A's FOR UPDATE). All four strengths (#69 r12: FOR NO KEY UPDATE and FOR SHARE were
  // recorded traces only).
  ...Object.fromEntries(
    (["update", "no key update", "share", "key share"] as const).map((lock) => [
      `lock row 1 for ${lock}`,
      {
        ...same(`SELECT id FROM t WHERE id = 1 FOR ${lock.toUpperCase()}`),
        setup: [TC],
        locks: { t: ["RS"] },
        rowLock: lock,
      } satisfies Change,
    ]),
  ),
  // A holds t's row 4, which no waiter writes, by a locking read or an UPDATE (#69 r15 review P1 2:
  // r15 skipped the comparison with writes queued ahead on a table A held rows of, so a child
  // INSERT under row 1, or an INSERT of key 1, passed a waiting DELETE of row 1).
  "lock row 4 for update": {
    ...same("SELECT id FROM t WHERE id = 4 FOR UPDATE"),
    setup: [TC],
    locks: { t: ["RS"] },
    rowLock: "update",
    otherRow: true,
  },
  "update row 4": {
    ...same("UPDATE t SET v = 'b' WHERE id = 4"),
    setup: [TC],
    locks: { t: ["RX"] },
    rowLock: "no key update",
    otherRow: true,
  },
  // Row 1 written by a trigger's UPDATE (on x, which A creates) or by a foreign key's action of
  // t's column pid (a child of tp): PostgreSQL locks the row FOR NO KEY UPDATE unless the UPDATE
  // changes a column of a unique index, then FOR UPDATE (#69 r12 review P2: next/ counted every
  // such write as a key change, so a child INSERT's check waited where PostgreSQL ran it at once).
  // A stored generated column of a unique index follows the column the trigger sets: PostgreSQL's
  // heap_update compares the key columns' values, g's among them (#69 r13 review P2).
  ...Object.fromEntries(
    (
      [
        ["v = 'b'", "no key update", [], "v"],
        ["k = 11", "update", ["CREATE UNIQUE INDEX t_k ON t (k)"], "k"],
        [
          "n = 5",
          "update",
          [
            "DROP TABLE t",
            "CREATE TABLE t (id integer PRIMARY KEY, k integer, v text, n integer, g integer GENERATED ALWAYS AS (n * 2) STORED UNIQUE)",
            ROWS.replace("INSERT INTO t VALUES", "INSERT INTO t (id, k, v) VALUES"),
          ],
          "n, generating a unique g",
        ],
      ] as const
    ).map(([set, lock, index, name]) => [
      `trigger sets row 1's ${name}`,
      {
        minnow: [
          "CREATE TABLE x (id integer)",
          `CREATE TRIGGER x_touch AFTER INSERT ON x FOR EACH ROW BEGIN UPDATE t SET ${set} WHERE id = 1; END`,
          "INSERT INTO x VALUES (1)",
        ],
        postgres: [
          "CREATE TABLE x (id integer)",
          `CREATE OR REPLACE FUNCTION touch() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN UPDATE t SET ${set} WHERE id = 1; RETURN NULL; END $$`,
          "CREATE TRIGGER x_touch AFTER INSERT ON x FOR EACH ROW EXECUTE FUNCTION touch()",
          "INSERT INTO x VALUES (1)",
        ],
        setup: [...index, TC, ...(name === "v" ? READERS.minnow : [])],
        ...(name === "v" ? { postgresSetup: [...index, TC, ...READERS.postgres] } : {}),
        locks: { t: ["RX"] },
        creates: ["x", "trigger x_touch"],
        rowLock: lock,
        ...(name === "v" ? { readers: true as const } : {}),
      } satisfies Change,
    ]),
  ),
  ...Object.fromEntries(
    (
      [
        ["set null", "ON DELETE SET NULL", "DELETE FROM tp WHERE id = 1"],
        ["set default", "ON DELETE SET DEFAULT", "DELETE FROM tp WHERE id = 1"],
        ["cascade", "ON UPDATE CASCADE", "UPDATE tp SET id = 3 WHERE id = 1"],
        // t's pid unique (its other rows' pid NULL): the action changes a key, FOR UPDATE.
        [
          "cascade",
          "UNIQUE REFERENCES tp (id) ON UPDATE CASCADE",
          "UPDATE tp SET id = 3 WHERE id = 1",
        ],
      ] as const
    ).map(([name, action, statement]) => [
      `parent action ${name}s row 1${action.startsWith("UNIQUE") ? "'s unique pid" : ""}`,
      {
        ...same(statement),
        setup: [
          "CREATE TABLE tp (id integer PRIMARY KEY)",
          "INSERT INTO tp VALUES (1), (2)",
          "DROP TABLE t",
          action.startsWith("UNIQUE")
            ? `CREATE TABLE t (id integer PRIMARY KEY, k integer, v text, pid integer ${action})`
            : `CREATE TABLE t (id integer PRIMARY KEY, k integer, v text, pid integer DEFAULT 2 REFERENCES tp (id) ${action})`,
          ROWS.replace("INSERT INTO t VALUES", "INSERT INTO t (id, k, v) VALUES"),
          // Row 1 only references tp's row 1: the action writes row 1 alone.
          "UPDATE t SET pid = 1 WHERE id = 1",
          TC,
        ],
        locks: { tp: ["RX"], t: ["RX"] },
        ...(action.startsWith("UNIQUE")
          ? { rowLock: "update" as const, rollbackOnly: true as const }
          : { rowLock: "no key update" as const }),
      } satisfies Change,
    ]),
  ),
  // A child INSERT's own trigger updates t's row 1 (#69 r13 review P2, the waiter-side twin): beside
  // A's FOR SHARE or FOR NO KEY UPDATE its FOR KEY SHARE check runs at once, but the trigger's
  // UPDATE waits for A and then for the writes queued on row 1 before it.
  ...Object.fromEntries(
    (["share", "no key update"] as const).map((lock) => [
      `lock row 1 for ${lock}, tc's trigger updates it`,
      {
        ...same(`SELECT id FROM t WHERE id = 1 FOR ${lock.toUpperCase()}`),
        setup: [
          TC,
          "CREATE TRIGGER tc_touch AFTER INSERT ON tc FOR EACH ROW BEGIN UPDATE t SET v = 'b' WHERE id = 1; END",
        ],
        postgresSetup: [
          TC,
          "CREATE OR REPLACE FUNCTION touch_t() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN UPDATE t SET v = 'b' WHERE id = 1; RETURN NULL; END $$",
          "CREATE TRIGGER tc_touch AFTER INSERT ON tc FOR EACH ROW EXECUTE FUNCTION touch_t()",
        ],
        locks: { t: ["RS"] },
        rowLock: lock,
        childTrigger: true,
      } satisfies Change,
    ]),
  ),
  // A holds tc's row 5, which references t's row 1 (#69 r13 review P2, ROW_LOCK_SOURCES item 3): a
  // DELETE of t's row 1 reaches it by its NO ACTION check, or by its CASCADE. Or A holds tc's row
  // 6, a child of t's row 4, which nothing reaches (#69 r14 review P2): the DELETE runs at once in
  // PostgreSQL, and a child INSERT of row 1 after it fails 23503; next/ keeps it behind the DELETE.
  // With NO ACTION, row 5 is then a child of row 4 too, so the DELETE of row 1 succeeds.
  ...Object.fromEntries(
    (
      [
        [
          "lock child row $ for update",
          "SELECT id FROM tc WHERE id = $ FOR UPDATE",
          "RS",
          "update",
          "",
        ],
        ["delete child row $", "DELETE FROM tc WHERE id = $", "RX", "update", ""],
        [
          "update child row $, cascading",
          "UPDATE tc SET v = 1 WHERE id = $",
          "RX",
          "no key update",
          " ON DELETE CASCADE",
        ],
        // #69 r14 review (R5): a cascade's DELETE is a fired key write (FOR UPDATE), which A's FOR
        // KEY SHARE of the child row blocks.
        [
          "lock child row $ for key share, cascading",
          "SELECT id FROM tc WHERE id = $ FOR KEY SHARE",
          "RS",
          "key share",
          " ON DELETE CASCADE",
        ],
      ] as const
    ).flatMap(([name, statement, mode, lock, action]) =>
      ([5, 6] as const).map((row) => [
        name.replace("$", String(row)),
        {
          ...same(statement.replace("$", String(row))),
          setup: [
            `CREATE TABLE tc (id integer PRIMARY KEY, pid integer REFERENCES t (id)${action}, v integer)`,
            row === 5
              ? "INSERT INTO tc VALUES (5, 1, 0)"
              : `INSERT INTO tc VALUES (5, ${action === "" ? "4" : "1"}, 0), (6, 4, 0)`,
          ],
          locks: { tc: [mode] },
          childRowLock: lock,
          ...(action === "" ? {} : { cascadesChild: true as const }),
          ...(row === 6 ? { otherChildRow: true as const } : {}),
        } satisfies Change,
      ]),
    ),
  ),
  "add column": {
    ...same("ALTER TABLE t ADD COLUMN c integer"),
    locks: { t: ["AX"] },
    stallable: true,
  },
  "rename column": {
    ...same("ALTER TABLE t RENAME COLUMN v TO c"),
    locks: { t: ["AX"] },
    stallable: true,
  },
  "drop column": { ...same("ALTER TABLE t DROP COLUMN v"), locks: { t: ["AX"] }, stallable: true },
  "recreate identical": {
    ...same("DROP TABLE t", BASE, ROWS),
    locks: { t: ["AX"] },
    creates: ["t"],
  },
  // Nullability is no part of a result type: a prepared statement survives it.
  "recreate k not null": {
    ...same(
      "DROP TABLE t",
      "CREATE TABLE t (id integer PRIMARY KEY, k integer NOT NULL, v text)",
      ROWS,
    ),
    locks: { t: ["AX"] },
    creates: ["t"],
  },
  "recreate v integer": {
    ...same(
      "DROP TABLE t",
      "CREATE TABLE t (id integer PRIMARY KEY, k integer, v integer)",
      "INSERT INTO t VALUES (1, 1, 0), (2, 2, 0), (3, 3, 0), (4, 4, 0)",
    ),
    locks: { t: ["AX"] },
    creates: ["t"],
  },
  "unique index": {
    ...same("CREATE UNIQUE INDEX t_k ON t (k)"),
    locks: { t: ["S"] },
    creates: ["t_k"],
    stallable: true,
  },
  "other table": { ...same(U), locks: {}, creates: ["u"], stallable: true },
  "drop u": { ...same("DROP TABLE u"), setup: [U], locks: { u: ["AX"] }, stallable: true },
  "drop and recreate u": {
    ...same("DROP TABLE u", "CREATE TABLE u (id integer PRIMARY KEY, y integer)"),
    setup: [U],
    locks: { u: ["AX"] },
    creates: ["u"],
  },
  // DROP INDEX locks the index's table AccessExclusive first (RemoveRelations).
  "drop index t_k": {
    ...same("DROP INDEX t_k"),
    setup: ["CREATE INDEX t_k ON t (k)"],
    locks: { t: ["AX"], t_k: ["AX"] },
    stallable: true,
  },
  "drop view on w": {
    ...same("DROP VIEW vw"),
    setup: ["ALTER TABLE t ADD COLUMN w integer", "CREATE VIEW vw AS SELECT w FROM t"],
    locks: { vw: ["AX"] },
    stallable: true,
  },
  "drop index on w": {
    ...same("DROP INDEX t_w"),
    setup: ["ALTER TABLE t ADD COLUMN w integer", "CREATE INDEX t_w ON t (w)"],
    locks: { t: ["AX"], t_w: ["AX"] },
    stallable: true,
  },
  "add trigger": {
    minnow: [MINNOW_TRIGGER],
    postgres: [POSTGRES_TRIGGER],
    locks: { t: ["SRX"] },
    creates: ["trigger t_bump"],
    stallable: true,
  },
  "drop trigger": {
    minnow: ["DROP TRIGGER t_bump"],
    postgres: ["DROP TRIGGER t_bump ON t"],
    trigger: true,
    locks: { t: ["AX"] },
    stallable: true,
  },
  // A locks the table trv's trigger reads, or trv itself (#69 r18 review P1-1): an INSERT into trv
  // whose own column is missing is 42703 at once beside the first, and waits for the second.
  "alter t beside trv": {
    ...same("ALTER TABLE t ADD COLUMN z integer"),
    setup: TRV.minnow,
    postgresSetup: TRV.postgres,
    locks: { t: ["AX"] },
    analysisOnly: true,
  },
  "alter trv": {
    ...same("ALTER TABLE trv ADD COLUMN z integer"),
    setup: TRV.minnow,
    postgresSetup: TRV.postgres,
    locks: { trv: ["AX"] },
    analysisOnly: true,
  },
  // t gains q after a waiter prepared `RETURNING *` on it, so its shape is stale from the start;
  // then A holds RowExclusive on t (a write of row 4), which a prepared INSERT does not conflict
  // with, or Share (an index), which it does (#69 r18 review P1-3).
  "update row 4, t reshaped": {
    ...same("UPDATE t SET v = 'b' WHERE id = 4"),
    afterPrepare: ["ALTER TABLE t ADD COLUMN q integer"],
    locks: { t: ["RX"] },
    analysisOnly: true,
  },
  "index t, t reshaped": {
    ...same("CREATE INDEX t_q ON t (k)"),
    afterPrepare: ["ALTER TABLE t ADD COLUMN q integer"],
    locks: { t: ["S"] },
    creates: ["t_q"],
    analysisOnly: true,
  },
  ...RELEASE_CHANGES,
  ...QUOTED_CHANGES,
};
export const TRIGGERED = new Set(["add trigger", "drop trigger"]);

/** Statements that take the writer turn as DDL: some name the column, some conflict. */
export const DDL_VERBS = [
  "drop column",
  "create index",
  "create table as",
  "add column",
  "unique index",
  "drop table",
] as const;
/** DDL whose answer depends on where PostgreSQL locks (#69 r5, r7). */
export const LOCK_VERBS = [
  "create table u",
  "create view u",
  "create table u as",
  "create index u",
  "create index t_k on t",
  "create index t_k on t2",
  "drop trigger",
  "drop column w",
  "drop spare",
  "create spare",
  "drop u if exists",
  "create u if not exists",
] as const;
export const INDEX_ON_T = new Set<string>(["create index u", "create index t_k on t"]);
/**
 * Statements naming u, drawn after a creator of u that a waiting writer may hold (#69 r17 review
 * P1 1): `create index on u` and `drop view u if exists` are DDL; `insert u` writes u, and
 * `select u` reads it (a read never waits for the writer turn: SINGLE_WRITER_READ_BEFORE_QUEUED_WRITE).
 */
export const HELD_DEPENDENT_DDL = ["create index on u", "drop view u if exists"] as const;
export const DDL = new Set<string>([...DDL_VERBS, ...LOCK_VERBS, ...HELD_DEPENDENT_DDL]);
/** The lock verbs each change makes matter (drawn more often beside it). */
export const U_VERBS = [
  "create table u",
  "create view u",
  "create table u as",
  "create index u",
  "drop u if exists",
  "create u if not exists",
] as const;
export const RELEVANT: Record<string, ReadonlyArray<(typeof LOCK_VERBS)[number]>> = {
  "other table": U_VERBS,
  "drop u": U_VERBS,
  "drop and recreate u": U_VERBS,
  "drop index t_k": ["create index t_k on t", "create index t_k on t2", "create index u"],
  "unique index": ["create index t_k on t", "create index t_k on t2"],
  "add trigger": ["drop trigger"],
  "drop trigger": ["drop trigger"],
  "drop view on w": ["drop column w"],
  "drop index on w": ["drop column w"],
};

export interface Waiter {
  readonly verb:
    | "insert"
    | "insert select"
    | "update"
    | "delete"
    | "upsert"
    | (typeof DDL_VERBS)[number]
    | (typeof LOCK_VERBS)[number]
    /** A table with a foreign key to t (plan-stale-wait-serial only). */
    | "create child fk"
    /** CREATE TABLE IF NOT EXISTS u AS of t's k2 (plan-stale-wait-serial only, #69 r9 review P1 1). */
    | "create u if not exists as"
    /** A row of tc referencing t's row 1 (beside the row-lock changes only). */
    | "insert child"
    /** t's key 1 again, after a DELETE of row 1 (beside `Change.otherRow` only). */
    | "insert deleted key"
    /** tc's row 5, and t's row 1, which it references (beside `Change.childRowLock` only). */
    | "delete child"
    | "delete parent"
    /**
     * Beside a row-lock change (#69 r16 review P1): a write whose scan a later write PostgreSQL runs
     * at once may reach. `update by predicate` updates row 1 and every row from id 100 (the rows
     * later waiters insert or copy); `update while t2 is empty` updates row 1 unless t2 has a row
     * (a subquery in WHERE: next/ refuses one in SET, 0A000).
     */
    | "update by predicate"
    | "update while t2 is empty"
    /** Writes t2, which `update while t2 is empty` reads. */
    | "insert t2"
    /** Copies row 1 (into 301), which a waiting write of row 1 changes. */
    | "copy row 1"
    /** What a creator of u made, named after it (`HELD_DEPENDENT_DDL`). */
    | (typeof HELD_DEPENDENT_DDL)[number]
    | "insert u"
    | "select u"
    /**
     * An INSERT into tre, tri or trj, whose trigger reads t's row 1 through EXISTS, IN, or a join
     * inside EXISTS (beside `Change.readers` only; #69 r17 review P1 2).
     */
    | "insert tre"
    | "insert tri"
    | "insert trj"
    /**
     * tre's predicate nested in 58, 59 or 64 ORs (`READER_BODIES`; beside `analysisHistory`'s
     * `Change.readers` only; #69 r18 review P1-2).
     */
    | "insert tr58"
    | "insert tr59"
    | "insert tr64"
    /**
     * An INSERT into trv, whose AFTER INSERT trigger reads t (`TRV`): with column c it names a
     * column trv lacks unless A adds it (beside `analysisHistory` only; #69 r18 review P1-1).
     */
    | "insert trv"
    /**
     * An INSERT into rt (`releaseHistory`; #69 r19 review P1-1 and P1-2) from VALUES, or from rs:
     * with column c, the first two name a target column rt lacks unless A adds it, and the third
     * reads a column rs lacks unless A adds it.
     */
    | "insert rt"
    | "insert rt from rs"
    | "insert rt from rs's c"
    /** An ALTER of `relation`, queued behind A's write of it (`releaseHistory`'s blocker). */
    | "add w to"
    /** Drops qp's c, which A adds after it arrived (`quotedHistory`). */
    | "drop qp's c";
  /** The non-key column it names: t's own v, or c (added or renamed by some changes). */
  readonly column: "v" | "c";
  /** The relation an "add w to" alters. */
  readonly relation?: ReleaseRelation;
  readonly parameters: "none" | "key" | "key and value";
  readonly returning: "none" | "computed" | "star";
  readonly prepared: boolean;
  readonly cancel: boolean;
}

export interface History {
  /** A's transaction, or an autocommit statement held in begin()'s merge stall. */
  readonly holder: "transaction" | "stalled";
  readonly change: string;
  /** For a stalled holder: COMMIT is its release, ROLLBACK its cancellation. */
  readonly end: "COMMIT" | "ROLLBACK";
  readonly waiters: readonly Waiter[];
  /**
   * What A's transaction does once every waiter has arrived (`AFTER`; plan-stale-wait-serial only,
   * #69 r8 review: no history had A act after a waiter arrived).
   */
  readonly after?: string;
}

/**
 * A's statements after arrival in `releaseHistory` and `quotedHistory`, on the relations their
 * setups create (rt, rs, qp) and the savepoint their changes open. Only those generators draw them:
 * the serial suite's setup has neither, so A would fail and roll back (#69 r20: drawn there, they
 * also moved its seeds' draws off r19's).
 */
export const RELEASE_AFTER: Record<
  string,
  { readonly minnow: readonly string[]; readonly postgres: readonly string[] }
> = {
  // #69 r19 review P1-2: A rolls back to its savepoint, releasing the locks it took after it, and
  // may then add the column a waiter named (rt's) or read (rs's).
  "rollback to s": same("ROLLBACK TO SAVEPOINT s"),
  "rollback to s, add c to rt": same(
    "ROLLBACK TO SAVEPOINT s",
    "ALTER TABLE rt ADD COLUMN c integer",
  ),
  "rollback to s, add c to rs": same(
    "ROLLBACK TO SAVEPOINT s",
    "ALTER TABLE rs ADD COLUMN c integer",
  ),
  "add c to rt": same("ALTER TABLE rt ADD COLUMN c integer"),
  "add c to rs": same("ALTER TABLE rs ADD COLUMN c integer"),
  // #69 r19 review P2-3: A adds the column a waiter drops.
  "add c to qp": same("ALTER TABLE qp ADD COLUMN c integer"),
};

/** Statements A's transaction runs once every waiter has arrived (`History.after`). */
export const AFTER: Record<
  string,
  { readonly minnow: readonly string[]; readonly postgres: readonly string[] }
> = {
  // t replaced, its trigger with it (#69 r8 review P1 1: a waiter's trigger effect on audit lost).
  "replace t with trigger": {
    minnow: ["DROP TABLE t", BASE, MINNOW_TRIGGER],
    postgres: ["DROP TABLE t", BASE, POSTGRES_TRIGGER],
  },
  // t's keys copied out, then t replaced (P1 1's second shape: a waiter's row in neither).
  "copy keys and replace t": {
    minnow: ["CREATE TABLE kept AS SELECT id FROM t", "DROP TABLE t", BASE],
    postgres: ["CREATE TABLE kept AS SELECT id FROM t", "DROP TABLE t", BASE],
  },
  // t dropped (P1 2: a CREATE whose foreign key names t answered as created, and no table).
  "drop t": { minnow: ["DROP TABLE t"], postgres: ["DROP TABLE t"] },
  // t gains k2 (= 17) and u is dropped (#69 r9 review P1 1: a conditional CREATE … AS of u reading
  // k2, decided on its turn, must create u from it).
  "add k2 and drop u": {
    minnow: [
      "ALTER TABLE t ADD COLUMN k2 integer",
      "UPDATE t SET k2 = 17",
      "DROP TABLE IF EXISTS u",
    ],
    postgres: [
      "ALTER TABLE t ADD COLUMN k2 integer",
      "UPDATE t SET k2 = 17",
      "DROP TABLE IF EXISTS u",
    ],
  },
  // A creates u conditionally after the waiters arrived (#69 r10 review P1 2: a waiter's
  // conditional CREATE of u, free when it arrived, answered 23505).
  "create u if not exists": {
    minnow: ["CREATE TABLE IF NOT EXISTS u (id integer PRIMARY KEY, a integer)"],
    postgres: ["CREATE TABLE IF NOT EXISTS u (id integer PRIMARY KEY, a integer)"],
  },
  // A creates u unconditionally after the waiters arrived (#69 r11 review P1's variant).
  "create u": {
    minnow: ["CREATE TABLE u (id integer PRIMARY KEY, a integer)"],
    postgres: ["CREATE TABLE u (id integer PRIMARY KEY, a integer)"],
  },
  // A writes a table no waiter names.
  "write audit": {
    minnow: ["UPDATE audit SET n = n + 10 WHERE id = 1"],
    postgres: ["UPDATE audit SET n = n + 10 WHERE id = 1"],
  },
  // A adds the column an INSERT into trv named and missed (#69 r18 review P1-1).
  "add c to trv": same("ALTER TABLE trv ADD COLUMN c integer"),
  // A drops t's q again, so a prepared statement's shape is the one it was prepared with (#69 r18
  // review P1-3).
  "restore t's shape": same("ALTER TABLE t DROP COLUMN q"),
  ...RELEASE_AFTER,
};

/**
 * The verbs drawn beside a row-lock change: the DELETE and the child INSERT of the shape; and a
 * write that scans by predicate or reads t2 in a subquery, with the writes that reach its scan or
 * copy its row (#69 r16 review P1: none of the waiters scanned past its own row by key).
 */
const ROW_VERBS = fc.oneof(
  { weight: 3, arbitrary: fc.constantFrom<Waiter["verb"]>("delete", "insert child") },
  {
    weight: 2,
    arbitrary: fc.constantFrom<Waiter["verb"]>("insert", "insert select", "update", "upsert"),
  },
  {
    weight: 2,
    arbitrary: fc.constantFrom<Waiter["verb"]>(
      "update by predicate",
      "update while t2 is empty",
      "insert t2",
      "copy row 1",
    ),
  },
);
/** Waiters whose scan the oracle reads at its arrival snapshot (`Snapshot`): never prepared. */
export const SCANS = new Set<Waiter["verb"]>(["update by predicate", "update while t2 is empty"]);
const ROW_SHAPES = new Set<Waiter["verb"]>([...SCANS, "insert t2", "copy row 1"]);

/**
 * Beside A's lock of tc's row 5: its DELETE, the DELETE of t's row 1, and writes of other rows (a
 * DELETE of row 1 and a child INSERT of it are left out: a DELETE of row 1 queued for tc's row has
 * already deleted row 1, which a later write of row 1 waits for, and this model has no such lock).
 */
const CHILD_ROW_VERBS = fc.oneof(
  { weight: 3, arbitrary: fc.constantFrom<Waiter["verb"]>("delete child", "delete parent") },
  { weight: 2, arbitrary: fc.constantFrom<Waiter["verb"]>("insert", "update") },
);

export const waiter = (change: string): fc.Arbitrary<Waiter> =>
  fc
    .record({
      // Beside a row lock: writes of row 1 and of tc (a child of t, so no DDL drops t).
      verb:
        CHANGES[change]?.childRowLock !== undefined
          ? CHILD_ROW_VERBS
          : CHANGES[change]?.rowLock !== undefined
            ? ROW_VERBS
            : fc.oneof(
                {
                  weight: 3,
                  arbitrary: fc.constantFrom<Waiter["verb"]>(
                    "insert",
                    "insert select",
                    "update",
                    "delete",
                    "upsert",
                  ),
                },
                { weight: 1, arbitrary: fc.constantFrom<Waiter["verb"]>(...DDL_VERBS) },
                { weight: 1, arbitrary: fc.constantFrom<Waiter["verb"]>(...LOCK_VERBS) },
                // A DROP of a name nobody else touches, and its CREATE again.
                {
                  weight: 2,
                  arbitrary: fc.constantFrom<Waiter["verb"]>("drop spare", "create spare"),
                },
                ...(RELEVANT[change] === undefined
                  ? []
                  : [
                      {
                        weight: 3,
                        arbitrary: fc.constantFrom<Waiter["verb"]>(...(RELEVANT[change] ?? [])),
                      },
                    ]),
              ),
      column: fc.constantFrom<Waiter["column"]>("v", "c"),
      parameters: fc.constantFrom<Waiter["parameters"]>("none", "key", "key and value"),
      returning: fc.constantFrom<Waiter["returning"]>("none", "computed", "star"),
      prepared: fc.boolean(),
      cancel: fc.constantFrom(false, false, false, true),
    })
    .map((w): Waiter =>
      DDL.has(w.verb) || w.verb === "select u"
        ? // DDL (and the read of u): simple protocol, no parameters, no RETURNING.
          { ...w, parameters: "none", returning: "none", prepared: false }
        : {
            ...w,
            // Beside a row-lock change, where t has no c: the scans' shapes name v.
            column: ROW_SHAPES.has(w.verb) ? "v" : w.column,
            // Header: a non-key parameter only where its type is fixed (prepared), no prepared
            // upsert, no RETURNING beside a trigger.
            parameters:
              w.parameters === "key and value" && !(w.prepared && w.verb !== "upsert")
                ? "key"
                : w.parameters,
            prepared: w.prepared && w.verb !== "upsert" && !SCANS.has(w.verb),
            returning:
              TRIGGERED.has(change) ||
              (CHANGES[change]?.childTrigger === true && w.verb === "insert child")
                ? "none"
                : w.returning,
          },
    );

/**
 * Shapes the waiters reach that next/ refuses with no one waiting (header), exactly: an index a
 * waiter creates while a trigger is present when it runs, DROP TRIGGER after a waiter dropped t,
 * DROP COLUMN of w while the index A drops stays, and DROP COLUMN of a column a waiter indexed.
 */
// A trigger is there when a waiter runs only if A commits its creation or rolls back its removal
// (#69 r7 review P3: every "drop trigger" history was filtered, its COMMIT end too).
export const triggerAtWaiters = (h: History) =>
  (h.change === "add trigger" && h.end === "COMMIT") ||
  (h.change === "drop trigger" && h.end === "ROLLBACK");
export const columnAfterA = (h: History, column: "v" | "c") =>
  column === "v"
    ? !(h.end === "COMMIT" && (h.change === "drop column" || h.change === "rename column"))
    : h.end === "COMMIT" && (h.change === "add column" || h.change === "rename column");
export const reachable = (h: History): boolean =>
  h.waiters.every((w, i) => {
    if (
      triggerAtWaiters(h) &&
      (w.verb === "create index" || w.verb === "unique index" || INDEX_ON_T.has(w.verb))
    )
      return false;
    if (
      w.verb === "drop trigger" &&
      h.waiters.slice(0, i).some((earlier) => earlier.verb === "drop table")
    )
      return false;
    if (w.verb === "drop column w" && h.change === "drop index on w" && h.end === "ROLLBACK")
      return false;
    if (w.verb !== "drop column") return true;
    return !h.waiters
      .slice(0, i)
      .some(
        (earlier) =>
          earlier.verb === "create index" &&
          earlier.column === w.column &&
          columnAfterA(h, w.column),
      );
  });

/** #69 r5's and r7's changes, drawn twice as often as each earlier one. */
export const LOCK_CHANGES = new Set([
  "drop u",
  "drop and recreate u",
  "drop index t_k",
  "drop view on w",
  "drop index on w",
  "other table",
  "add trigger",
]);
const drawn = Object.keys(CHANGES).filter(
  (change) => CHANGES[change]?.serialOnly !== true && CHANGES[change]?.analysisOnly !== true,
);
/**
 * The row-lock holders (`Change.rowLock`) are drawn as one choice, a locking read of row 1 twice
 * as often as a trigger's or an action's write, so the random histories reach their waiters (#69
 * r12 review P3: only the pins did) and the other changes keep their share.
 */
const CHANGE_CHOICES = [
  ...drawn
    .filter(
      (change) =>
        CHANGES[change]?.rowLock === undefined && CHANGES[change]?.childRowLock === undefined,
    )
    .map((change) => ({
      weight: LOCK_CHANGES.has(change) ? 2 : 1,
      arbitrary: fc.constant(change),
    })),
  {
    weight: 5,
    arbitrary: fc.oneof(
      ...drawn
        .filter(
          (change) =>
            CHANGES[change]?.rowLock !== undefined || CHANGES[change]?.childRowLock !== undefined,
        )
        .map((change) => ({
          // The change beside which tre, tri and trj are there (`rowLockArms`), drawn often
          // enough that each seed reaches their pair (`PLAN_STALE_WAIT_ARMS_REACH`).
          weight:
            CHANGES[change]?.readers === true ? 10 : change.startsWith("lock row 1 for ") ? 2 : 1,
          arbitrary: fc.constant(change),
        })),
    ),
  },
];
const changeArbitrary = fc.oneof(...CHANGE_CHOICES);
/** A creator of u, then a statement naming what it created (`HELD_DEPENDENT_DDL`). */
const HELD_PAIRS: ReadonlyArray<readonly [Waiter["verb"], Waiter["verb"]]> = [
  ...(
    [
      "insert u",
      "drop u if exists",
      "create u if not exists",
      "create index on u",
      "select u",
    ] as const
  ).map((dependent) => ["create table u as", dependent] as const),
  ...(["select u", "drop view u if exists", "create u if not exists"] as const).map(
    (dependent) => ["create view u", dependent] as const,
  ),
  ...(["insert u", "select u", "drop u if exists"] as const).map(
    (dependent) => ["create table u", dependent] as const,
  ),
];
/** A pair of `HELD_PAIRS`, a read of u twice as often as the rest together. */
const heldPair = fc.oneof(
  {
    weight: 2,
    arbitrary: fc.constantFrom(...HELD_PAIRS.filter(([, dependent]) => dependent === "select u")),
  },
  {
    weight: 1,
    arbitrary: fc.constantFrom(...HELD_PAIRS.filter(([, dependent]) => dependent !== "select u")),
  },
);
const named = (verb: Waiter["verb"]): Waiter =>
  DDL.has(verb) ? ddl(verb) : write(verb, "none", "v");
/**
 * Beside A's lock of row 1, pairs the random waiters reach too rarely, each its own arm (#69 r17
 * review P2: a predicate scan followed by a write into its range was drawn 6 times in 4,500
 * histories): a scan by predicate, then a write into its range; an UPDATE while t2 is empty, then
 * a write of t2; a write of row 1, then a copy of it; a write of row 1, then a creator of u
 * PostgreSQL runs at once (one that reads t is held behind the write), then a statement naming u
 * (#69 r17 review P1 1); and, where tre, tri and trj are there, a write of row 1, then an INSERT
 * whose trigger reads row 1 (P1 2).
 */
function rowLockArms(change: string): Array<fc.WeightedArbitrary<readonly Waiter[]>> {
  const c = CHANGES[change];
  if (c?.rowLock === undefined || c.otherRow === true) return [];
  const extra = fc.option(waiter(change), { nil: undefined });
  const and = (waiters: readonly Waiter[], more: Waiter | undefined): readonly Waiter[] =>
    more === undefined ? waiters : [...waiters, more];
  return [
    {
      weight: 2,
      arbitrary: fc
        .tuple(
          fc.constantFrom<Waiter["verb"]>("insert", "insert select", "upsert", "copy row 1"),
          extra,
        )
        .map(([verb, more]) =>
          and([write("update by predicate", "none", "v"), write(verb, "none", "v")], more),
        ),
    },
    {
      weight: 2,
      arbitrary: extra.map((more) =>
        and(
          [write("update while t2 is empty", "none", "v"), write("insert t2", "none", "v")],
          more,
        ),
      ),
    },
    {
      weight: 2,
      arbitrary: extra.map((more) =>
        and([write("update", "none", "v"), write("copy row 1", "none", "v")], more),
      ),
    },
    // B updates v, which the copy of u (id, k) leaves out, so u's rows are the same in either
    // order; the copy residue itself is pinned by plan-stale-wait-postgres heldcreator cases.
    {
      weight: 4,
      arbitrary: heldPair.map(([creator, dependent]) => [
        write("update", "none", "v"),
        named(creator),
        named(dependent),
      ]),
    },
    ...(c.readers === true
      ? [
          {
            weight: 6,
            arbitrary: fc
              .tuple(
                fc.constantFrom<Waiter["verb"]>("insert tre", "insert tri", "insert trj"),
                extra,
              )
              .map(([verb, more]) =>
                and([write("update", "none", "v"), write(verb, "none", "v")], more),
              ),
          },
        ]
      : []),
  ];
}
export const history: fc.Arbitrary<History> = changeArbitrary
  .chain((change) =>
    fc.record({
      holder:
        CHANGES[change]?.stallable === true
          ? fc.constantFrom<History["holder"]>("transaction", "transaction", "stalled")
          : fc.constant<History["holder"]>("transaction"),
      change: fc.constant(change),
      end:
        CHANGES[change]?.rollbackOnly === true
          ? fc.constant<History["end"]>("ROLLBACK")
          : fc.constantFrom<History["end"]>("COMMIT", "COMMIT", "ROLLBACK"),
      waiters:
        CHANGES[change]?.rowLock === undefined && CHANGES[change]?.childRowLock === undefined
          ? fc.array(waiter(change), { minLength: 1, maxLength: 3 })
          : fc.oneof(
              { weight: 2, arbitrary: fc.array(waiter(change), { minLength: 1, maxLength: 3 }) },
              ...rowLockArms(change),
              {
                weight: 2,
                arbitrary:
                  // The shape's pair, maybe a third: A DELETE of row 1, then a child INSERT whose
                  // foreign-key check reads row 1: whether the check waits behind the DELETE depends on
                  // A's strength (#69 r11 review P2; drawn as a pair, #69 r12 review P3). Beside tc's
                  // trigger, an UPDATE of row 1 before the child INSERT; beside A's lock of a child row,
                  // its DELETE and the DELETE of row 1, in either order (#69 r13 review P2), or the
                  // DELETE of row 1 and then a child INSERT of row 1 (#69 r14 review P2), with their
                  // rows returned (#69 r14 review: R5's order is seen in them).
                  fc
                    .tuple(fc.option(waiter(change), { nil: undefined }), fc.constantFrom(0, 1, 2))
                    .map(([extra, pair]) => [
                      ...(CHANGES[change]?.childRowLock !== undefined
                        ? ([
                            [write("delete child", "star"), write("delete parent", "star")],
                            [write("delete parent", "star"), write("delete child", "star")],
                            [write("delete parent", "star"), write("insert child", "star")],
                          ][pair] ?? [])
                        : CHANGES[change]?.childTrigger === true
                          ? [write("update", "none", "v"), write("insert child")]
                          : CHANGES[change]?.otherRow === true && pair !== 0
                            ? [
                                write("delete", "none", "v"),
                                write("insert deleted key", "star", "v"),
                              ]
                            : [write("delete", "none", "v"), write("insert child")]),
                      ...(extra === undefined ? [] : [extra]),
                    ]),
              },
            ),
    }),
  )
  .filter(reachable);

/** A granted creator and a later creator blocked on the same uncommitted name. */
export const grantedCreatorHistory: fc.Arbitrary<History> = fc
  .record({
    holder: fc.constantFrom<History["holder"]>("transaction", "stalled"),
    end: fc.constantFrom<History["end"]>("ROLLBACK", "COMMIT"),
    alter: fc.constantFrom<Waiter["verb"]>("add column", "drop column"),
    cancel: fc.boolean(),
  })
  .map(({ holder, end, alter, cancel }) => ({
    holder,
    change: "other table",
    end,
    waiters: [{ ...ddl(alter), cancel }, ddl("create index u", "c"), ddl("create table u")],
  }));

/** P1-1 (`analysisHistory`). */
const insertTrv: fc.Arbitrary<History> = fc
  .record({
    change: fc.constantFrom("alter t beside trv", "alter trv"),
    supply: fc.constantFrom(true, true, false),
    end: fc.constantFrom<History["end"]>("COMMIT", "COMMIT", "ROLLBACK"),
    waiters: fc.array(
      fc.record({
        column: fc.constantFrom<Waiter["column"]>("c", "v"),
        parameters: fc.constantFrom<Waiter["parameters"]>("none", "key"),
        prepared: fc.constantFrom(false, false, false, true),
        cancel: fc.constantFrom(false, false, false, true),
      }),
      { minLength: 1, maxLength: 2 },
    ),
  })
  .filter(
    ({ change, supply, waiters }) =>
      !(change === "alter t beside trv" && supply && waiters.some((w) => w.column === "v")),
  )
  .map(({ change, supply, end, waiters }): History => ({
    holder: "transaction",
    change,
    end,
    waiters: waiters.map((w) => ({ ...w, verb: "insert trv", returning: "none" })),
    ...(supply ? { after: "add c to trv" } : {}),
  }));

/** P1-3 (`analysisHistory`). */
const preparedReshaped: fc.Arbitrary<History> = fc
  .record({
    // Index t, the CREATE cancelled and q dropped, each twice as often: the cell where the
    // cancellation leaves a blocker and A then restores the shape needs all three.
    change: fc.constantFrom(
      "update row 4, t reshaped",
      "index t, t reshaped",
      "index t, t reshaped",
    ),
    cancel: fc.constantFrom(true, true, false),
    restore: fc.constantFrom(true, true, false),
    end: fc.constantFrom<History["end"]>("COMMIT", "COMMIT", "ROLLBACK"),
    parameters: fc.constantFrom<Waiter["parameters"]>("none", "key"),
  })
  .map(({ change, cancel, restore, end, parameters }): History => ({
    holder: "transaction",
    change,
    end,
    waiters: [
      { ...ddl("create child fk"), cancel },
      { ...write("insert", "star", "v"), parameters, prepared: true },
    ],
    ...(restore ? { after: "restore t's shape" } : {}),
  }));

/** P1-2 (`analysisHistory`). */
const deepReader: fc.Arbitrary<History> = fc
  .record({
    verb: fc.constantFrom<Waiter["verb"]>(
      "insert tre",
      "insert tr58",
      "insert tr59",
      "insert tr64",
    ),
    end: fc.constantFrom<History["end"]>("COMMIT", "ROLLBACK"),
  })
  .map(({ verb, end }): History =>
    tx("trigger sets row 1's v", end, [write("update", "none", "v"), write(verb, "none", "v")]),
  );
/**
 * #69 r18 review P1-1, P1-2 and P1-3: where a statement's analysis and its execution need
 * different locks, and the trigger bodies whose source the lock walk must reach at any depth.
 *
 * P1-1: one or two INSERTs into trv, each naming a column trv lacks (c) or not, while A holds the
 * table trv's trigger reads (t) or trv itself, and then, after they arrived, adds c to trv or not.
 * PostgreSQL resolves the INSERT's target and columns before its trigger fires: one naming c is
 * 42703 at once beside A's lock of t, and waits for A's lock of trv (then served if A added c).
 * Left out: a valid INSERT beside A's lock of t while A then adds c to trv. That INSERT holds trv's
 * RowExclusive while its trigger waits for t, and A's ALTER of trv waits for it: a deadlock.
 *
 * P1-3: a prepared `INSERT … RETURNING *` whose shape t's committed q made stale, queued behind a
 * waiting CREATE TABLE … REFERENCES t (ShareRowExclusive on t), while A holds RowExclusive on t
 * (which the INSERT does not conflict with) or Share (which it does). The CREATE is cancelled or
 * not, so its cancellation removes the INSERT's last blocker or not; then A drops q, restoring the
 * shape, or not. Where the cancellation removes the last blocker PostgreSQL re-analyses at once
 * and refuses it 0A000; otherwise it runs once A ends, served if A restored the shape.
 *
 * P1-2: r17's audit history (A's trigger sets row 1's v; B updates row 1 and waits; C inserts into
 * a table whose trigger reads row 1), C's trigger predicate shallow (tre) or the same predicate in
 * 58, 59 or 64 nested ORs, on either side of r18's walk cutoff: every one has the same outcome.
 */
export const analysisHistory: fc.Arbitrary<History> = fc.oneof(
  // Weighted by how many of their cells the reach needs (`PLAN_STALE_WAIT_ARMS_REACH`).
  { weight: 3, arbitrary: insertTrv },
  { weight: 2, arbitrary: preparedReshaped },
  { weight: 2, arbitrary: deepReader },
);

/** How A's lock of the relation an INSERT waits for ends (`releaseHistory`). */
export const RELEASE_KINDS = [
  "COMMIT",
  "ROLLBACK",
  "ROLLBACK TO",
  "ROLLBACK TO, lock kept",
  "cancel",
] as const;
/**
 * #69 r19 review P1-1 and P1-2 (lead rulings #69 r20). Law (PostgreSQL's analysis order,
 * transformInsertStmt): an error PostgreSQL raises in parse analysis before it requests a lock is
 * never delayed by that lock, whichever relation it is (the target, a source, a foreign key's
 * parent, a trigger's read); and every release of a lock (COMMIT, ROLLBACK, ROLLBACK TO a
 * savepoint, a cancelled waiter ahead) runs again every analysis waiting on it.
 *
 * One INSERT into rt (VALUES, or SELECT from rs), naming a target column rt lacks, reading a
 * column rs lacks, or neither, while A holds a lock of rt, rs, rp or rr: an ALTER (AccessExclusive)
 * that A's COMMIT or ROLLBACK ends, the same after a savepoint that A rolls back to, also with an
 * earlier ALTER before the savepoint whose lock ROLLBACK TO keeps, or a write (RowExclusive) beside
 * which an ALTER of the relation queued ahead of the INSERT is the blocker, then cancelled. A may
 * then add the missing column (only where a column is missing, so no INSERT holding rt's
 * RowExclusive while it waits ever meets A's ALTER of rt: a deadlock).
 */
export const releaseHistory: fc.Arbitrary<History> = fc
  .record({
    relation: fc.constantFrom(...RELEASE_RELATIONS),
    release: fc.constantFrom(...RELEASE_KINDS),
    error: fc.constantFrom("none", "target column", "source column"),
    select: fc.constantFrom(true, true, false),
    supply: fc.constantFrom(true, true, true, false),
    end: fc.constantFrom<History["end"]>("COMMIT", "COMMIT", "ROLLBACK"),
    parameters: fc.constantFrom<Waiter["parameters"]>("none", "none", "key"),
  })
  .map(({ relation, release, error, select, supply, end, parameters }): History => {
    const verb: Waiter["verb"] =
      error === "source column"
        ? "insert rt from rs's c"
        : select
          ? "insert rt from rs"
          : "insert rt";
    const insert: Waiter = { ...write(verb, "none", error === "none" ? "v" : "c"), parameters };
    const savepoint = release === "ROLLBACK TO" || release === "ROLLBACK TO, lock kept";
    const added = error === "target column" ? "rt" : error === "source column" ? "rs" : null;
    const supplied = supply && added !== null ? `add c to ${added}` : null;
    const after = savepoint
      ? supplied === null
        ? "rollback to s"
        : `rollback to s, ${supplied}`
      : supplied;
    return {
      holder: "transaction",
      change:
        release === "cancel"
          ? `write ${relation}`
          : release === "ROLLBACK TO"
            ? `alter ${relation} after a savepoint`
            : release === "ROLLBACK TO, lock kept"
              ? `alter ${relation} before and after a savepoint`
              : `alter ${relation}`,
      end: release === "COMMIT" || release === "ROLLBACK" ? release : end,
      waiters:
        release === "cancel" ? [{ ...ddl("add w to"), relation, cancel: true }, insert] : [insert],
      ...(after === null ? {} : { after }),
    };
  });

/**
 * #69 r19 review P2-3: A's INSERT into qa fires a trigger that updates qm's quoted column `"a,b"`
 * (or `ab`) and then a and b, or the other way round; a is a foreign key of qp, so A holds RowShare
 * on qp. B's DROP of a column qp lacks waits for it (PostgreSQL), and A may then add the column.
 */
export const quotedHistory: fc.Arbitrary<History> = fc
  .record({
    quoted: fc.constantFrom(...QUOTED_NAMES),
    first: fc.constantFrom("quoted", "plain"),
    supply: fc.boolean(),
    end: fc.constantFrom<History["end"]>("COMMIT", "COMMIT", "ROLLBACK"),
  })
  .map(({ quoted, first, supply, end }): History => ({
    holder: "transaction",
    change: `qa's trigger updates ${quoted}, ${first} first`,
    end,
    waiters: [ddl("drop qp's c")],
    ...(supply ? { after: "add c to qp" } : {}),
  }));

/**
 * What a waiting scan read when it arrived (PostgreSQL's statement snapshot, READ COMMITTED): the
 * ids its predicate matched, or its subquery's value as a literal. PostgreSQL re-checks a target
 * row another writer changed meanwhile on its latest version (EvalPlanQual), so the predicate is
 * kept beside the ids; a row inserted after the snapshot is never seen (#69 r16 review P1).
 */
export interface Snapshot {
  readonly ids?: readonly number[];
  readonly scalar?: string;
}

/** Waiter `i`'s SQL and parameters. Waiters write disjoint rows (header). */
export function render(
  w: Waiter,
  i: number,
  snapshot?: Snapshot,
): { sql: string; params: Array<number | string>; postgres?: string } {
  const params: Array<number | string> = [];
  const bind = (value: number | string, literal: string): string => {
    if (w.parameters === "none" || (typeof value === "string" && w.parameters !== "key and value"))
      return literal;
    params.push(value);
    return `$${String(params.length)}`;
  };
  const key = (n: number) => bind(n, String(n));
  const value = () => bind("9", "'9'");
  const c = w.column;
  const returning =
    w.returning === "none"
      ? ""
      : w.returning === "computed"
        ? " RETURNING id * 2 AS d"
        : " RETURNING *";
  const body = (() => {
    switch (w.verb) {
      case "insert":
        return `INSERT INTO t (id, k, ${c}) VALUES (${key(100 + i)}, '${String(50 + i)}', ${value()})`;
      case "insert select":
        return `INSERT INTO t (id, k, ${c}) SELECT id + 200, k + 200, ${c} FROM t WHERE id = ${key(i + 1)}`;
      case "update":
        return `UPDATE t SET ${c} = ${value()} WHERE id = ${key(i + 1)}`;
      case "delete":
        return `DELETE FROM t WHERE id = ${key(i + 1)} AND ${c} IS NOT NULL`;
      case "upsert":
        return `INSERT INTO t (id, k, ${c}) VALUES (${key(100 + i)}, '${String(i + 1)}', ${value()}) ON CONFLICT (k) DO NOTHING`;
      case "drop column":
        return `ALTER TABLE t DROP COLUMN ${c}`;
      case "create index":
        return `CREATE INDEX t_${c}_${String(i)} ON t (${c})`;
      case "create table as":
        return `CREATE TABLE copy_${String(i)} AS SELECT id, ${c} FROM t`;
      case "add column":
        return `ALTER TABLE t ADD COLUMN d${String(i)} integer`;
      case "unique index":
        return `CREATE UNIQUE INDEX t_k_${String(i)} ON t (k)`;
      case "drop table":
        return "DROP TABLE t";
      case "create table u":
        return "CREATE TABLE u (id integer PRIMARY KEY, z integer)";
      case "create view u":
        return "CREATE VIEW u AS SELECT id FROM t";
      case "create table u as":
        return "CREATE TABLE u AS SELECT id, k FROM t";
      case "create index u":
        return "CREATE INDEX u ON t (id)";
      case "create index t_k on t":
        return "CREATE INDEX t_k ON t (id)";
      case "create index t_k on t2":
        return "CREATE INDEX t_k ON t2 (id)";
      case "drop trigger":
        return "DROP TRIGGER t_bump";
      case "drop column w":
        return "ALTER TABLE t DROP COLUMN w";
      case "drop spare":
        return "DROP TABLE spare";
      case "create spare":
        return SPARE;
      case "drop u if exists":
        return "DROP TABLE IF EXISTS u";
      case "create u if not exists":
        return "CREATE TABLE IF NOT EXISTS u (id integer PRIMARY KEY, z integer)";
      case "create child fk":
        return `CREATE TABLE child_${String(i)} (pid integer REFERENCES t (id))`;
      case "create u if not exists as":
        return "CREATE TABLE IF NOT EXISTS u AS SELECT id, k2 FROM t";
      case "insert child":
        return `INSERT INTO tc (id, pid) VALUES (${key(10 + i)}, 1)`;
      case "insert deleted key":
        return `INSERT INTO t (id, k, ${c}) VALUES (${key(1)}, '${String(60 + i)}', ${value()})`;
      case "delete child":
        return `DELETE FROM tc WHERE id = ${key(5)}`;
      case "delete parent":
        return `DELETE FROM t WHERE id = ${key(1)}`;
      case "update by predicate": {
        const set = `UPDATE t SET ${c} = ${value()} WHERE (id = ${key(1)} OR id >= 100)`;
        if (snapshot?.ids === undefined) return set;
        return snapshot.ids.length === 0
          ? `${set} AND false`
          : `${set} AND id IN (${snapshot.ids.join(", ")})`;
      }
      case "update while t2 is empty":
        return `UPDATE t SET ${c} = ${value()} WHERE id = ${key(1)} AND ${snapshot?.scalar ?? "NOT EXISTS (SELECT 1 FROM t2)"}`;
      case "insert t2":
        return `INSERT INTO t2 (id, v) VALUES (${key(10 + i)}, ${value()})`;
      case "copy row 1":
        return `INSERT INTO t (id, k, ${c}) SELECT id + 300, k + 300, ${c} FROM t WHERE id = ${key(1)}`;
      case "create index on u":
        return "CREATE INDEX u_i ON u (id)";
      case "drop view u if exists":
        return "DROP VIEW IF EXISTS u";
      case "insert u":
        return `INSERT INTO u (id) VALUES (${key(500 + i)})`;
      case "select u":
        return "SELECT * FROM u ORDER BY 1";
      case "insert tre":
      case "insert tri":
      case "insert trj":
      case "insert tr58":
      case "insert tr59":
      case "insert tr64":
        return `INSERT INTO ${w.verb.slice(7)} (id) VALUES (${key(10 + i)})`;
      case "insert trv":
        return c === "c"
          ? `INSERT INTO trv (id, c) VALUES (${key(10 + i)}, 9)`
          : `INSERT INTO trv (id) VALUES (${key(10 + i)})`;
      case "insert rt":
        return c === "c"
          ? `INSERT INTO rt (id, pid, c) VALUES (${key(20 + i)}, 1, 9)`
          : `INSERT INTO rt (id, pid) VALUES (${key(20 + i)}, 1)`;
      case "insert rt from rs":
        return c === "c"
          ? `INSERT INTO rt (id, pid, c) SELECT id + ${key(100 + 10 * i)}, 1, 9 FROM rs`
          : `INSERT INTO rt (id, pid) SELECT id + ${key(100 + 10 * i)}, 1 FROM rs`;
      case "insert rt from rs's c":
        return `INSERT INTO rt (id, pid) SELECT id + ${key(100 + 10 * i)}, 1 FROM rs WHERE ${c === "c" ? "c IS NULL" : "n = 0"}`;
      case "add w to":
        return `ALTER TABLE ${w.relation ?? "rt"} ADD COLUMN w${String(i)} integer`;
      case "drop qp's c":
        return "ALTER TABLE qp DROP COLUMN c";
    }
  })();
  // next/ has no `DROP TRIGGER … ON t` (42601): PostgreSQL's form names the table.
  if (w.verb === "drop trigger") return { sql: body, params, postgres: "DROP TRIGGER t_bump ON t" };
  return { sql: body + returning, params };
}

/**
 * Waiter `i`'s name resolution in PostgreSQL's order (header), declared per verb: a lock of a
 * relation (`ifExists`: a DROP's skip; `ifVisible`: a dependent object, locked when there), the
 * check of a new name, or `DROP TRIGGER … ON t`'s trigger lookup (then AccessExclusive on t).
 */
export type Step =
  | {
      readonly lock: string;
      readonly mode: Mode;
      readonly ifExists?: true;
      readonly ifVisible?: true;
      /** The row lock it takes on t's row 1 (`Change.rowLock`). */
      readonly row?: RowLock;
      /** The row lock it takes on tc's row 5 (`Change.childRowLock`). */
      readonly childRow?: RowLock;
      /**
       * Taken by a fired action as it executes (a trigger body's read), after the statement was
       * analysed: a conflict here never delays the statement's own analysis error (#69 r18 review
       * P1-1).
       */
      readonly fired?: true;
      /**
       * An INSERT's target columns, checked once its target's lock is granted and before this
       * lock (a source of its SELECT) is requested (transformInsertStmt; #69 r19 review P1-1).
       */
      readonly afterTargets?: { readonly table: string; readonly columns: readonly string[] };
    }
  | { readonly create: string; readonly ifNotExists?: true }
  | { readonly trigger: string };
export function steps(w: Waiter, i: number, change?: Change): readonly Step[] {
  const c = w.column;
  switch (w.verb) {
    case "delete child":
      return [{ lock: "tc", mode: "RX", childRow: "update" }];
    // Its foreign key's NO ACTION check reads tc's rows FOR KEY SHARE; a CASCADE deletes them.
    // It deletes t's row 1 (FOR UPDATE) before its foreign key's AFTER trigger runs, and holds it
    // while that waits.
    case "delete parent":
      return [
        { lock: "t", mode: "RX", row: "update" },
        change?.cascadesChild === true
          ? { lock: "tc", mode: "RX", childRow: "update" }
          : { lock: "tc", mode: "RS", childRow: "key share" },
      ];
    // Waiter i writes row i + 1: waiter 0's DELETE locks row 1 FOR UPDATE, its UPDATE of a non-key
    // column FOR NO KEY UPDATE.
    case "delete":
      return [{ lock: "t", mode: "RX", ...(i === 0 ? { row: "update" as const } : {}) }];
    case "update":
      return [{ lock: "t", mode: "RX", ...(i === 0 ? { row: "no key update" as const } : {}) }];
    case "insert":
    case "upsert":
    case "insert deleted key":
      return [{ lock: "t", mode: "RX" }];
    // Its foreign-key check reads row 1 FOR KEY SHARE (ri_triggers.c RI_FKey_check).
    // Beside tc's trigger, the trigger's UPDATE of row 1 too (FOR NO KEY UPDATE).
    case "insert child":
      return [
        { lock: "tc", mode: "RX" },
        { lock: "t", mode: "RS", row: "key share" },
        ...(change?.childTrigger === true
          ? [{ lock: "t", mode: "RX", row: "no key update" } as const]
          : []),
      ];
    case "insert select":
    case "copy row 1":
      return [
        { lock: "t", mode: "RX" },
        { lock: "t", mode: "AS" },
      ];
    // Its scan reaches row 1, which it locks FOR NO KEY UPDATE (a non-key UPDATE), whatever its
    // place.
    case "update by predicate":
      return [{ lock: "t", mode: "RX", row: "no key update" }];
    case "update while t2 is empty":
      return [
        { lock: "t", mode: "RX", row: "no key update" },
        { lock: "t2", mode: "AS" },
      ];
    case "insert t2":
      return [{ lock: "t2", mode: "RX" }];
    case "drop column":
    case "add column":
      return [{ lock: "t", mode: "AX" }];
    case "drop table":
      // findDependentObjects locks each dependent view and checks it again (#69 r7 review P2).
      return [
        { lock: "t", mode: "AX" },
        { lock: "vw", mode: "AX", ifVisible: true },
      ];
    case "create index":
      return [{ lock: "t", mode: "S" }, { create: `t_${c}_${String(i)}` }];
    case "create table as":
      return [{ lock: "t", mode: "AS" }, { create: `copy_${String(i)}` }];
    case "unique index":
      return [{ lock: "t", mode: "S" }, { create: `t_k_${String(i)}` }];
    case "create table u":
      return [{ create: "u" }];
    case "create view u":
    case "create table u as":
      return [{ lock: "t", mode: "AS" }, { create: "u" }];
    case "create index u":
      return [{ lock: "t", mode: "S" }, { create: "u" }];
    case "create index t_k on t":
      return [{ lock: "t", mode: "S" }, { create: "t_k" }];
    case "create index t_k on t2":
      return [{ lock: "t2", mode: "S" }, { create: "t_k" }];
    case "drop trigger":
      return [{ lock: "t", mode: "AS" }, { trigger: "t_bump" }];
    case "drop column w":
      // findDependentObjects locks each dependent object and checks it again.
      return [
        { lock: "t", mode: "AX" },
        { lock: "vw", mode: "AX", ifVisible: true },
        { lock: "t_w", mode: "AX", ifVisible: true },
      ];
    case "drop spare":
      return [{ lock: "spare", mode: "AX" }];
    case "create spare":
      return [{ create: "spare" }];
    case "drop u if exists":
      return [{ lock: "u", mode: "AX", ifExists: true }];
    case "create u if not exists":
      return [{ create: "u", ifNotExists: true }];
    case "create child fk":
      // A foreign key locks its referenced table ShareRowExclusive (ATAddForeignKeyConstraint).
      return [{ lock: "t", mode: "SRX" }, { create: `child_${String(i)}` }];
    case "create u if not exists as":
      // Its query first, then the name (transformCreateTableAsStmt).
      return [
        { lock: "t", mode: "AS" },
        { create: "u", ifNotExists: true },
      ];
    case "create index on u":
      return [{ lock: "u", mode: "S" }, { create: "u_i" }];
    case "drop view u if exists":
      return [{ lock: "u", mode: "AX", ifExists: true }];
    case "insert u":
      return [{ lock: "u", mode: "RX" }];
    case "select u":
      return [{ lock: "u", mode: "AS" }];
    // Its trigger's body reads t when it fires (AccessShare; no row lock).
    case "insert tre":
    case "insert tri":
    case "insert trj":
    case "insert tr58":
    case "insert tr59":
    case "insert tr64":
    case "insert trv":
      return [
        { lock: w.verb.slice(7), mode: "RX" },
        { lock: "t", mode: "AS", fired: true },
      ];
    // Its target; its SELECT's source after the target's columns; then, as it ends, its foreign
    // key's check of rp (RowShare) and its AFTER INSERT trigger's read of rr (the key check's
    // internal trigger is named RI_…, before rt_read).
    case "insert rt":
    case "insert rt from rs":
    case "insert rt from rs's c":
      return [
        { lock: "rt", mode: "RX" },
        ...(w.verb === "insert rt"
          ? []
          : [
              {
                lock: "rs",
                mode: "AS",
                afterTargets: {
                  table: "rt",
                  columns:
                    w.verb === "insert rt from rs" && c === "c"
                      ? ["id", "pid", "c"]
                      : ["id", "pid"],
                },
              } as const,
            ]),
        { lock: "rp", mode: "RS", fired: true },
        { lock: "rr", mode: "AS", fired: true },
      ];
    case "add w to":
      return [{ lock: w.relation ?? "rt", mode: "AX" }];
    case "drop qp's c":
      return [{ lock: "qp", mode: "AX" }];
  }
}

/** An answer as compared: the result's column names and rows, or the SQLSTATE. */
export type Answer = string;
export const served = (columns: readonly string[], rows: unknown) =>
  `ok ${JSON.stringify(columns)} ${JSON.stringify(rows)}`;
/** Relation names a waiter may create or drop: the final state says which exist. */
export const NAMES = [
  "u",
  "u_i",
  "spare",
  "vw",
  "t_k",
  "t_w",
  ...[0, 1, 2].flatMap((i) => [`copy_${String(i)}`, `t_v_${String(i)}`, `t_c_${String(i)}`]),
  ...[0, 1, 2].map((i) => `t_k_${String(i)}`),
];

export const BUMP =
  "CREATE FUNCTION bump() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN UPDATE audit SET n = n + 1 WHERE id = 1; RETURN NULL; END $$";
export async function namesTaken(ask: (sql: string) => Promise<Answer>): Promise<string> {
  const taken: string[] = [];
  for (const name of NAMES) {
    await ask("BEGIN");
    const answer = await ask(`CREATE INDEX ${name} ON pad (id)`);
    await ask("ROLLBACK");
    if (answer === "42P07") taken.push(name);
  }
  return taken.join(",");
}

/** The schedule PostgreSQL runs (header), in PGlite. */
/**
 * The final probe: t's rows; an INSERT into t, which fires any trigger that survived (#69 r7
 * review: a trigger lost or kept left the state unchanged while nothing fired it); audit; tc's
 * rows where there is a tc (a parent DELETE's cascade, #69 r13 review); and the relation names
 * taken.
 */
export async function finalState(ask: (sql: string) => Promise<Answer>): Promise<string> {
  return [
    await ask("SELECT * FROM t ORDER BY id"),
    await ask("INSERT INTO t (id, k) VALUES (900, 900)"),
    await ask("SELECT n FROM audit"),
    // tc's rows, where a history has tc (the recorded live histories have none).
    ...[await ask("SELECT id, pid FROM tc ORDER BY id")].filter((rows) => rows !== "42P01"),
    await namesTaken(ask),
  ].join("\n");
}

export const minnowState = (error: unknown) =>
  String((error as { sqlState?: unknown }).sqlState ?? (error as { name?: unknown }).name);

export interface Observed {
  readonly answers: ReadonlyArray<Answer | null>;
  readonly state: string;
  /** Answered while the holder was there. */
  readonly early: ReadonlySet<number>;
  /** Cancelled after it was queued for the turn, and answered 57014. */
  readonly cancelledWaiting: ReadonlySet<number>;
  /** A stalled holder cancelled: answered 57014 while the merge it waited on was still held. */
  readonly holderCancelledAtOnce: boolean;
  /** A's change, and its `after` statements, took effect: every statement served, then COMMIT. */
  readonly holderCommitted: boolean;
}

/** Writes until the write path reports backpressure (level 0 at the stall bound), merges held. */
export async function fill(a: ProtocolClient, h: Harness): Promise<void> {
  for (let i = 0; i < 40; i++) {
    if (h.path.stats().backpressure) return;
    await a.query(`INSERT INTO pad VALUES (${String(2 * i)}, 'x'), (${String(2 * i + 1)}, 'x')`);
    for (let w = 0; w < 20 && !h.path.stats().backpressure; w++)
      await new Promise((resolve) => setTimeout(resolve, 5));
  }
  throw new Error("never reached backpressure");
}

export async function minnow(
  h: History,
  cancelled: ReadonlySet<number>,
  probe: (ask: (sql: string) => Promise<Answer>) => Promise<string> = finalState,
  /**
   * A cancellation may find its waiter answered already (another's cancellation decided it again,
   * at once): then it was not cancelled. Off, every waiter in `cancelled` must answer 57014 (the
   * oracles that cancel only what their model shows waiting).
   */
  cancelRace = false,
): Promise<Observed> {
  const change = CHANGES[h.change];
  if (change === undefined) throw new Error(h.change);
  Governor.stallAfterMs = 5_000;
  // Merges stall writers at two level-0 runs, and every merge read can be held: a writer that
  // takes the slot then waits in begin()'s merge-stall loop, claimed, with no transaction yet.
  const harness = new Harness("strict", "memory", 4, undefined, {
    merges: { fanIn: 2, stallRuns: 2 },
  });
  await harness.open();
  let holding = false;
  let open: () => void = () => undefined;
  let gate: Promise<void> = Promise.resolve();
  const space = harness.space as unknown as {
    read(refs: unknown, options?: unknown): Promise<unknown>;
  };
  const read = space.read.bind(space);
  space.read = async (refs, options) => {
    const label = (options as { budget?: { label?: string } } | undefined)?.budget?.label ?? "";
    if (holding && label.startsWith("merge")) await gate;
    return read(refs, options);
  };
  const hold = () => {
    holding = true;
    gate = new Promise<void>((resolve) => {
      open = resolve;
    });
  };
  const release = () => {
    holding = false;
    open();
  };
  const engine = composeEngine({
    planner: createLowerer(),
    writePath: harness.path,
    governor: harness.governor,
    spill: new MemorySpillService(),
    reads: chunkReads,
  });
  const server = new OwnerServer(engine, { ownerId: "plan-stale-gen", epoch: 1, build: "test" });
  const clients: ProtocolClient[] = [];
  const ports: MessagePort[] = [];
  for (let k = 0; k <= h.waiters.length + 1; k++) {
    const { port1, port2 } = new MessageChannel();
    ports.push(port1, port2);
    server.accept(port1);
    const client = new ProtocolClient();
    await client.connect(port2);
    clients.push(client);
  }
  const clientAt = (k: number): ProtocolClient => {
    const client = clients[k];
    if (client === undefined) throw new Error(`no connection ${String(k)}`);
    return client;
  };
  const a = clientAt(0);
  /** The probe connection (A's may be busy with a stalled statement). */
  const probeClient = clientAt(h.waiters.length + 1);
  const answer = (result: { columns: ReadonlyArray<{ name: string }>; rows(): unknown[][] }) =>
    served(
      result.columns.map((column) => column.name),
      result.rows(),
    );
  try {
    for (const sql of [BASE, ROWS, T2, SPARE, PAD, AUDIT]) await a.query(sql);
    await a.query("INSERT INTO audit VALUES (1, 0)");
    for (const sql of change.setup ?? []) await a.query(sql);
    if (change.trigger === true) await a.query(MINNOW_TRIGGER);
    const rendered = h.waiters.map((w, i) => render(w, i));
    const prepared = await Promise.all(
      h.waiters.map(async (w, i) =>
        w.prepared
          ? clientAt(i + 1)
              .prepare(rendered[i]?.sql ?? "")
              .then((info) => ({ id: info.id }), minnowState)
          : null,
      ),
    );
    for (const sql of change.afterPrepare ?? []) await a.query(sql);
    // The holder takes the turn.
    const stop = new AbortController();
    let holderDone: Promise<Answer> | null = null;
    if (h.holder === "transaction") {
      await a.query("BEGIN");
      for (const sql of change.minnow) await a.query(sql);
    } else {
      hold();
      await fill(a, harness);
      const [statement] = change.minnow;
      if (statement === undefined) throw new Error("a stalled holder needs a statement");
      // Observed through begin() itself (not what the write path reports of it, which a check
      // here would take on trust): the holder has entered begin() and nothing waits for the slot,
      // so it holds it, in the merge stall.
      const begin = harness.path.begin.bind(harness.path);
      let inBegin = 0;
      harness.path.begin = async (options) => {
        inBegin++;
        try {
          return await begin(options);
        } finally {
          inBegin--;
        }
      };
      holderDone = a.query(statement, [], { signal: stop.signal }).then(answer, minnowState);
      const deadline = Date.now() + 5_000;
      while (inBegin === 0 || harness.path.waitingWriters > 0) {
        if (Date.now() > deadline) throw new Error("the holder never took the slot");
        await new Promise((resolve) => setTimeout(resolve, 1));
      }
    }
    const aborts = h.waiters.map(() => new AbortController());
    let settledEarly = 0;
    let holderThere = true;
    const early = new Set<number>();
    const answers = h.waiters.map((_, i): Promise<Answer> | Answer => {
      const handle = prepared[i];
      if (typeof handle === "string") {
        // Its prepare failed: never sent, never queued.
        early.add(i);
        return handle;
      }
      const client = clientAt(i + 1);
      const { sql, params } = rendered[i] ?? { sql: "", params: [] };
      const signal = aborts[i]?.signal;
      const sent =
        handle === null || handle === undefined
          ? client.query(sql, params, signal === undefined ? {} : { signal })
          : client.execute(handle.id, params, 0, -1, signal === undefined ? {} : { signal });
      return sent.then(answer, minnowState).finally(() => {
        settledEarly++;
        if (holderThere) early.add(i);
      });
    });
    // Observed, not timed: every sent waiter is queued for the turn or answered.
    const sent = answers.filter((x) => typeof x !== "string").length;
    const deadline = Date.now() + 5_000;
    while (settledEarly + harness.path.waitingWriters < sent) {
      if (Date.now() > deadline) throw new Error("the waiters never queued behind the holder");
      await new Promise((resolve) => setTimeout(resolve, 1));
    }
    const cancelledWaiting = new Set<number>();
    for (const i of cancelled) {
      const pending = answers[i];
      if (typeof pending === "string" || pending === undefined || early.has(i)) continue;
      aborts[i]?.abort(new CancelledError());
      const got = await pending;
      if (!cancelRace) expect(got, `waiter ${String(i)} cancelled while it waited`).toBe("57014");
      if (got === "57014") cancelledWaiting.add(i);
    }
    // A cancellation releases the waiters behind it that waited only for it (#69 r7 review P1 4):
    // each is answered or queued again (observed, not timed) before the holder ends.
    const settleBy = Date.now() + 5_000;
    while (settledEarly + harness.path.waitingWriters < sent) {
      if (Date.now() > settleBy) throw new Error("the waiters never settled after a cancellation");
      await new Promise((resolve) => setTimeout(resolve, 1));
    }
    let holderCancelledAtOnce = false;
    // A acts once every waiter has arrived (`History.after`): each answered, a failure leaving
    // its transaction to roll back.
    let holderFailed = false;
    if (h.after !== undefined) {
      if (h.holder !== "transaction") throw new Error("only a transaction acts after arrival");
      for (const sql of AFTER[h.after]?.minnow ?? [])
        if (!holderFailed)
          holderFailed = !(await a.query(sql).then(answer, minnowState)).startsWith("ok ");
      // A ROLLBACK TO releases locks: each waiter it released is answered or queued again
      // (observed, not timed) before A goes on (#69 r19 review P1-2).
      const settledBy = Date.now() + 5_000;
      while (settledEarly + harness.path.waitingWriters < sent) {
        if (Date.now() > settledBy)
          throw new Error("the waiters never settled after A's statements");
        await new Promise((resolve) => setTimeout(resolve, 1));
      }
    }
    // What was answered while the holder was there (its statements after arrival included), the
    // cancelled left out.
    const answeredEarly = new Set([...early].filter((i) => !cancelledWaiting.has(i)));
    if (h.holder === "transaction") {
      holderThere = false;
      if (holderFailed) await a.query("ROLLBACK");
      else await a.query(h.end);
    } else if (h.end === "COMMIT") {
      holderThere = false;
      release();
      expect(await holderDone, "the stalled holder, released").toMatch(/^ok /u);
    } else {
      // Cancelled in the stall: answered with the cancellation at once, the merge still held
      // (#69 r6 P2: it stayed pending until the merge ended).
      stop.abort(new CancelledError());
      const got = await Promise.race([
        holderDone,
        new Promise<Answer>((resolve) => setTimeout(() => resolve("pending"), 2_000)),
      ]);
      holderCancelledAtOnce = got === "57014";
      expect(got, "the stalled holder, cancelled").toBe("57014");
      holderThere = false;
      release();
    }
    release();
    const settled: Array<Answer | null> = [];
    for (const [i] of h.waiters.entries()) {
      const pending = answers[i];
      settled.push(cancelledWaiting.has(i) ? null : ((await pending) ?? null));
    }
    const ask = (sql: string) => probeClient.query(sql).then(answer, minnowState);
    return {
      answers: settled,
      state: await probe(ask),
      early: answeredEarly,
      cancelledWaiting,
      holderCancelledAtOnce,
      holderCommitted: h.end === "COMMIT" && !holderFailed,
    };
  } finally {
    release();
    Governor.stallAfterMs = null;
    for (const client of clients) client.close();
    const stop = server.quiesce("closing");
    await stop.drained;
    stop.finish();
    for (const port of ports) port.close();
    await engine.close();
    await harness.close();
  }
}

/** Cases the reviews named, as the generator writes them. */
export const ddl = (verb: Waiter["verb"], column: Waiter["column"] = "v"): Waiter => ({
  verb,
  column,
  parameters: "none",
  returning: "none",
  prepared: false,
  cancel: false,
});
export const write = (
  verb: Waiter["verb"],
  returning: Waiter["returning"] = "none",
  column: Waiter["column"] = "c",
): Waiter => ({ verb, column, parameters: "none", returning, prepared: false, cancel: false });
export const tx = (change: string, end: History["end"], waiters: readonly Waiter[]): History => ({
  holder: "transaction",
  change,
  end,
  waiters,
});
/**
 * The r19 review's two histories (#69 r19 review P1-1 and P1-2): an INSERT … SELECT naming a column
 * rt lacks, while A holds its source rs, then adds the column to rt; and an INSERT naming it while
 * A holds rt only after a savepoint, rolls back to it, then adds the column. PostgreSQL refuses
 * both 42703 (the first at once, the second at the ROLLBACK TO) and writes no row.
 */
export const RELEASE_PINNED: readonly History[] = [
  {
    holder: "transaction",
    change: "alter rs",
    end: "COMMIT",
    waiters: [write("insert rt from rs")],
    after: "add c to rt",
  },
  {
    holder: "transaction",
    change: "alter rt after a savepoint",
    end: "COMMIT",
    waiters: [write("insert rt")],
    after: "rollback to s, add c to rt",
  },
];

export const PINNED: readonly History[] = [
  // #69 r18 (seed 3): A's CREATE TABLE u rolls back; B's DROP COLUMN ran at once, so C's CREATE
  // INDEX u ON t is resolved after it, and C and D's CREATE TABLE u are both blocked on A's u.
  // PostgreSQL granted C's locks: C is blocked on the catalog row as D is, and goes first (it
  // was ranked as a lock waiter, served after D, and refused 23505).
  ...(["stalled", "transaction"] as const).map((holder): History => ({
    holder,
    change: "other table",
    end: "ROLLBACK",
    waiters: [ddl("drop column"), ddl("create index u", "c"), ddl("create table u")],
  })),
  // #69 r17 (review r16 P1): behind A's FOR UPDATE of row 1, B's predicate UPDATE (row 1 or
  // id >= 100), or its UPDATE of row 1 while t2 is empty, waits for row 1 on its arrival snapshot;
  // C's INSERT into that range, or into t2, and D's copy of row 1, which PostgreSQL runs at once,
  // wait behind B, so B misses their rows, as PostgreSQL's does (plan-stale-wait-postgres.json
  // phantom/…, subquery/…, copy/…). The generator reaches these pairs too rarely to count on.
  ...(["COMMIT", "ROLLBACK"] as const).flatMap((end) => [
    tx("lock row 1 for update", end, [
      write("update by predicate", "none", "v"),
      write("insert", "none", "v"),
      write("copy row 1", "none", "v"),
    ]),
    tx("lock row 1 for update", end, [
      write("update while t2 is empty", "none", "v"),
      write("insert t2", "none", "v"),
    ]),
  ]),
  // #69 r11 review P2: behind A's FOR UPDATE of row 1, a DELETE of it, then a child INSERT whose
  // check of row 1 waits behind the DELETE (PostgreSQL 18.3: the DELETE first, the INSERT 23503);
  // behind FOR KEY SHARE PostgreSQL's INSERT runs at once and the DELETE fails 23503, and next/'s
  // waits behind the DELETE, main's answer (ROW_LOCKS_BY_TABLE, #69 r16: r15 matched PostgreSQL
  // here only by skipping the queue on a table A held rows of).
  ...(["update", "key share"] as const).flatMap((lock) =>
    (["COMMIT", "ROLLBACK"] as const).map((end) =>
      tx(`lock row 1 for ${lock}`, end, [write("delete", "none", "v"), write("insert child")]),
    ),
  ),
  // Alone, the child INSERT's check runs at once beside A's FOR KEY SHARE in PostgreSQL.
  tx("lock row 1 for key share", "COMMIT", [write("insert child")]),
  // #69 r13 review P2s: C's check of row 1 behind A's trigger change of a generated unique g, or
  // behind its action on a unique pid; C's own trigger's UPDATE of row 1 behind A's FOR SHARE; a
  // DELETE of row 1 whose NO ACTION check or CASCADE reaches tc's row 5, which A holds. Each waits
  // for A behind B, queued on the row first (PostgreSQL 18.3, plan-stale-wait-postgres.json).
  tx("trigger sets row 1's n, generating a unique g", "ROLLBACK", [
    write("delete", "none", "v"),
    write("insert child"),
  ]),
  tx("parent action cascades row 1's unique pid", "ROLLBACK", [
    write("delete", "none", "v"),
    write("insert child"),
  ]),
  ...(["COMMIT", "ROLLBACK"] as const).map((end) =>
    tx("lock row 1 for share, tc's trigger updates it", end, [
      write("update", "none", "v"),
      write("insert child"),
    ]),
  ),
  ...(
    ["lock child row 5 for update", "delete child row 5", "update child row 5, cascading"] as const
  ).map((change) =>
    tx(change, "ROLLBACK", [write("delete child", "star"), write("delete parent", "star")]),
  ),
  // #69 r14 review P2: a parent DELETE, then a child INSERT of row 1, beside A's lock of row 1's
  // child (both wait, in arrival order) or of another child row (PostgreSQL runs the DELETE at
  // once, and the INSERT fails 23503 after it; next/ keeps it behind the DELETE). R5: a cascade
  // behind A's FOR KEY SHARE of the child row.
  ...(
    [
      "lock child row 5 for update",
      "lock child row 6 for update",
      "delete child row 6",
      "update child row 6, cascading",
    ] as const
  ).map((change) =>
    tx(change, "ROLLBACK", [write("delete parent", "star"), write("insert child", "star")]),
  ),
  tx("lock child row 5 for key share, cascading", "ROLLBACK", [
    write("delete child", "star"),
    write("delete parent", "star"),
  ]),
  // #69 r12, found once the row-lock holders took all four strengths (seeds 31, 123, 159): a
  // DROP TRIGGER of a trigger nobody has, behind a DROP COLUMN run at once (next/'s names no table:
  // 42704 at once); a CREATE TABLE u behind a CREATE VIEW u that waits in next/ behind a DROP
  // COLUMN run at once (42P07 after it); a CREATE VIEW u AS … FROM t behind a DROP TABLE t run at
  // once, while A creates u (PostgreSQL analyses the view's query first: 42P01, not 23505).
  tx("drop view on w", "COMMIT", [ddl("drop column"), ddl("drop trigger")]),
  tx("drop u", "COMMIT", [ddl("drop column"), ddl("create view u"), ddl("create table u")]),
  tx("other table", "COMMIT", [ddl("drop table"), ddl("create view u")]),
  // #69 r8 review P1 3: the first of two ALTERs ahead of a DROP TRIGGER is cancelled; the second
  // still blocks it (PostgreSQL keeps its queue order), so the DROP TRIGGER drops the trigger A
  // commits, after A.
  ...(["COMMIT", "ROLLBACK"] as const).map((end) =>
    tx("add trigger", end, [
      { ...ddl("drop column"), cancel: true },
      ddl("add column"),
      ddl("drop trigger"),
    ]),
  ),
  // #69 re-review P2: B1 names the column A adds and arrives first; B2 conflicts and arrives
  // second. PostgreSQL grants their locks in arrival order: B1 runs before B2.
  tx("add column", "COMMIT", [write("insert"), ddl("drop table")]),
  tx("add column", "COMMIT", [write("insert"), ddl("unique index")]),
  tx("add column", "COMMIT", [write("update", "star"), ddl("add column")]),
  // DDL naming A's new column waits for A, as PostgreSQL's does.
  tx("add column", "COMMIT", [
    ddl("drop column", "c"),
    ddl("create index", "c"),
    ddl("create table as", "c"),
  ]),
  // A typo behind a transaction that holds no conflicting lock is answered at once.
  tx("none", "COMMIT", [write("insert")]),
  tx("none", "COMMIT", [ddl("drop table"), write("insert")]),
  // #69 r6 P1: DROP TABLE IF EXISTS of A's new table, and DROP TRIGGER of A's new trigger.
  tx("other table", "COMMIT", [ddl("drop u if exists")]),
  tx("add trigger", "COMMIT", [ddl("drop trigger")]),
  // #69 r6 P2: two creators of a name free on arrival (23505), and IF NOT EXISTS of a dropped name.
  tx("other table", "COMMIT", [ddl("create table u")]),
  tx("unique index", "COMMIT", [ddl("create index t_k on t")]),
  tx("drop u", "COMMIT", [ddl("create u if not exists")]),
  // A name created by a waiter PostgreSQL ran at once, ahead of one waiting for a lock: a third
  // creating it is 42P07 at once there (#69 r7, found by mutant N10).
  tx("drop index t_k", "COMMIT", [
    ddl("create index u"),
    ddl("create table u"),
    ddl("create table u"),
  ]),
  // #69 r6 P2: a CREATE after a queued DROP of its name, and again.
  tx("add column", "COMMIT", [ddl("drop spare"), ddl("create spare"), ddl("create spare")]),
  // #69 r6 P2: the stalled DROP holds its lock on u: CREATE INDEX u ON t is 42P07 at once.
  { holder: "stalled", change: "drop u", end: "COMMIT", waiters: [ddl("create index u")] },
  // #69 r6 P2: the stalled holder cancelled answers at once, its merge still held.
  { holder: "stalled", change: "add column", end: "ROLLBACK", waiters: [write("insert")] },
  { holder: "stalled", change: "add column", end: "COMMIT", waiters: [write("insert", "star")] },
  {
    holder: "transaction",
    change: "add column",
    end: "COMMIT",
    waiters: [
      {
        verb: "insert",
        column: "v",
        parameters: "key",
        returning: "star",
        prepared: true,
        cancel: false,
      },
      {
        verb: "insert",
        column: "c",
        parameters: "key",
        returning: "star",
        prepared: false,
        cancel: false,
      },
      {
        verb: "upsert",
        column: "v",
        parameters: "none",
        returning: "star",
        prepared: false,
        cancel: true,
      },
    ],
  },
  tx("recreate v integer", "COMMIT", [
    {
      verb: "update",
      column: "v",
      parameters: "key and value",
      returning: "none",
      prepared: true,
      cancel: false,
    },
  ]),
  tx("unique index", "ROLLBACK", [
    {
      verb: "upsert",
      column: "v",
      parameters: "key",
      returning: "computed",
      prepared: false,
      cancel: false,
    },
  ]),
  // Unprepared, it is served with the columns of the plan it runs.
  tx("add column", "COMMIT", [
    {
      verb: "insert",
      column: "v",
      parameters: "none",
      returning: "star",
      prepared: false,
      cancel: false,
    },
  ]),
  // #69 r15 review P1 2: A holds t's row 4; a DELETE of row 1 (PostgreSQL runs it at once), then a
  // child INSERT under row 1 (23503) or an INSERT of key 1 again (served), each behind it.
  ...(["lock row 4 for update", "update row 4"] as const).flatMap((change) =>
    (["COMMIT", "ROLLBACK"] as const).flatMap((end) => [
      tx(change, end, [write("delete", "none", "v"), write("insert child")]),
      tx(change, end, [write("delete", "none", "v"), write("insert deleted key", "star", "v")]),
    ]),
  ),
];
