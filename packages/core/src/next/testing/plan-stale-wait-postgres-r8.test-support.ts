/**
 * The #69 r7 review's cases (later-holder, catalog, constant-query, relation-kinds, drop-dependent,
 * queued-trigger, read-scope), as testing/plan-stale-wait-postgres.test.ts runs them and as the
 * live recorder ran them on PostgreSQL 18.3 (their traces are in plan-stale-wait-postgres.json).
 * `pgSetup`, `pgA`, `pgB` and `pgAfterArrival` stand for PostgreSQL's syntax where next/'s differs (a trigger body is
 * a function there; `DROP TRIGGER … ON t`); `afterArrival` runs on A once every waiter arrived.
 */
export interface StaleWaitCase {
  readonly id: string;
  readonly setup: readonly string[];
  readonly a: readonly string[];
  readonly b: readonly string[];
  readonly state: string;
  readonly post?: readonly string[];
  readonly afterArrival?: readonly string[];
  readonly pgSetup?: readonly string[];
  readonly pgA?: readonly string[];
  readonly pgB?: readonly string[];
  readonly pgAfterArrival?: readonly string[];
  /** The ends recorded, when PostgreSQL's other end is not deterministic. Default: both. */
  readonly ends?: ReadonlyArray<"COMMIT" | "ROLLBACK">;
}

const T = "CREATE TABLE t (id integer PRIMARY KEY, k integer)";
const U = "CREATE TABLE u (id integer PRIMARY KEY)";
const HIDDEN = [U, "INSERT INTO u VALUES (99)"];
const REPLACE = "CREATE OR REPLACE VIEW u AS SELECT id FROM t";
const AUDITED = [
  T,
  U,
  "CREATE TABLE audit (id integer PRIMARY KEY, n integer)",
  "INSERT INTO audit VALUES (1, 0)",
];
const TRIGGER =
  "CREATE TRIGGER tt AFTER INSERT ON t FOR EACH ROW BEGIN UPDATE audit SET n = n + 1 WHERE id = 1; END";
const PG_FUNCTION =
  "CREATE FUNCTION tf() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN UPDATE audit SET n = n + 1 WHERE id = 1; RETURN NULL; END $$";
const PG_TRIGGER = "CREATE TRIGGER tt AFTER INSERT ON t FOR EACH ROW EXECUTE FUNCTION tf()";

const FK_PARENT = [
  "CREATE TABLE p (id integer PRIMARY KEY)",
  "CREATE TABLE child (id integer PRIMARY KEY, pid integer REFERENCES p (id) ON DELETE CASCADE)",
  "CREATE TABLE ix (id integer PRIMARY KEY)",
  "INSERT INTO p VALUES (1)",
  "INSERT INTO child VALUES (9, 1)",
];

const IT = "CREATE TABLE t (id integer PRIMARY KEY)";
const IN_BASE = [
  IT,
  "CREATE TABLE other (id integer PRIMARY KEY)",
  "CREATE TABLE audit (id integer PRIMARY KEY, n integer)",
  "INSERT INTO audit VALUES (1, 0)",
];
const IN_TRIGGER =
  "CREATE TRIGGER trig AFTER INSERT ON t FOR EACH ROW BEGIN UPDATE audit SET n = n + 1 WHERE id = 1; END";
const IN_READ = "SELECT id, n FROM audit UNION ALL SELECT id, 100 FROM t ORDER BY id";
const independent = (
  id: string,
  setup: readonly string[],
  b: string,
  afterArrival: readonly string[],
  state = IN_READ,
  post?: readonly string[],
): StaleWaitCase => ({
  id: `independent/${id}`,
  setup,
  a: ["INSERT INTO other VALUES (1)"],
  b: [b],
  afterArrival,
  state,
  ...(post === undefined ? {} : { post }),
});
const INDEPENDENT: readonly StaleWaitCase[] = [
  independent("audit-on-gone-target", [...IN_BASE, IN_TRIGGER], "INSERT INTO t VALUES (7)", [
    "DROP TABLE t",
    IT,
  ]),
  independent(
    "audit-both-targets",
    [...IN_BASE, IN_TRIGGER],
    "INSERT INTO t VALUES (7)",
    ["DROP TABLE t", IT, IN_TRIGGER],
    "SELECT n FROM audit",
  ),
  independent("copy-before-replace", IN_BASE, "INSERT INTO t VALUES (7)", [
    "INSERT INTO audit SELECT id, id FROM t",
    "DROP TABLE t",
    IT,
  ]),
  independent(
    "constraint-on-gone-target",
    [...IN_BASE, "INSERT INTO t VALUES (7)"],
    "INSERT INTO t VALUES (7)",
    ["DROP TABLE t", IT],
  ),
  independent(
    "replaced-trigger",
    [...IN_BASE, IN_TRIGGER],
    "DROP TRIGGER trig",
    ["DROP TABLE t", IT, IN_TRIGGER],
    IN_READ,
    ["INSERT INTO t VALUES (2)"],
  ),
  independent("added-trigger", IN_BASE, "INSERT INTO t VALUES (7)", [IN_TRIGGER]),
  independent(
    "column-identity",
    [
      "CREATE TABLE t (id integer PRIMARY KEY, k integer)",
      "INSERT INTO t VALUES (1, 2)",
      "CREATE TABLE other (id integer PRIMARY KEY)",
    ],
    "UPDATE t SET k = 7 WHERE id = 1",
    ["ALTER TABLE t RENAME COLUMN k TO old_k", "ALTER TABLE t ADD COLUMN k integer"],
    "SELECT old_k, k FROM t",
  ),
  independent(
    "copy-from-gone-source",
    [...IN_BASE, "INSERT INTO t VALUES (2)"],
    "INSERT INTO audit SELECT id, id FROM t",
    ["DROP TABLE t", IT, "INSERT INTO t VALUES (3)"],
  ),
];

const later = (b: string, state: string): StaleWaitCase => ({
  id: `replace-target/${b}`,
  setup: [
    "CREATE TABLE t (id integer PRIMARY KEY)",
    "CREATE TABLE u (id integer PRIMARY KEY)",
    "INSERT INTO u VALUES (1)",
  ],
  a: ["INSERT INTO t VALUES (2)"],
  b: [b],
  afterArrival: [
    "DROP TABLE IF EXISTS u",
    "CREATE TABLE u (id integer PRIMARY KEY)",
    "INSERT INTO u VALUES (99)",
  ],
  state,
});

export const R8_CASES: readonly StaleWaitCase[] = [
  // #69 r7 P1 1: B's write PostgreSQL ran on arrival; A replaces its object afterwards. next/
  // runs B after A, by name (WAITING_WRITE_RUNS_AFTER_HOLDER, lead ruling 2026-12-01).
  later("DROP TABLE u", "SELECT * FROM u ORDER BY id"),
  later("ALTER TABLE u ADD COLUMN k integer", "SELECT k FROM u"),
  later("INSERT INTO u VALUES (7)", "SELECT * FROM u ORDER BY id"),
  // WAITING_WRITE_RUNS_AFTER_HOLDER: next/ runs the waiting write after A, on A's new u.
  later("INSERT INTO u VALUES (7) RETURNING id", "SELECT * FROM u ORDER BY id"),
  later("TRUNCATE u", "SELECT * FROM u ORDER BY id"),
  // P1 2: a CREATE OR REPLACE blocked on A's uncommitted name changes nothing for a later arrival.
  {
    id: "replace-blocked-drop",
    setup: [T],
    a: HIDDEN,
    b: [REPLACE, "DROP TABLE IF EXISTS u"],
    state: "SELECT id FROM u",
  },
  {
    id: "replace-blocked-insert",
    setup: [T],
    a: HIDDEN,
    b: [REPLACE, "INSERT INTO u VALUES (7)"],
    state: "SELECT * FROM u ORDER BY id",
  },
  {
    id: "replace-blocked-alter",
    setup: [T],
    a: HIDDEN,
    b: [REPLACE, "ALTER TABLE u ADD COLUMN late integer"],
    state: "SELECT late FROM u",
  },
  // P1 3: a constant query's source is no relation.
  {
    id: "constant-view",
    setup: [],
    a: ["CREATE VIEW u AS SELECT 11 AS n"],
    b: ["CREATE OR REPLACE VIEW u AS SELECT 22 AS n"],
    state: "SELECT n FROM u",
  },
  {
    id: "cte-alias-before-source",
    setup: [T],
    a: ["ALTER TABLE t ADD COLUMN z integer"],
    b: ["CREATE TABLE u AS WITH c AS (SELECT 1 AS j) SELECT z FROM c JOIN t ON c.j = t.id"],
    state: "SELECT z FROM u",
  },
  // P2: a savepoint's rollback releases what ran after it.
  {
    id: "savepoint-lock",
    setup: [T, U],
    a: [
      "SAVEPOINT x",
      "ALTER TABLE t ADD COLUMN j integer",
      "ROLLBACK TO SAVEPOINT x",
      "DROP TABLE u",
    ],
    b: ["CREATE INDEX u ON t (k)"],
    state: "DROP INDEX u",
  },
  // P2: OR REPLACE locks any relation of the name before checking its kind.
  {
    id: "replace-sequence",
    setup: [T, "CREATE SEQUENCE u"],
    a: ["DROP SEQUENCE u"],
    b: [REPLACE],
    state: "DROP VIEW u",
  },
  {
    id: "replace-index",
    setup: [T, "CREATE INDEX u ON t (k)"],
    a: ["DROP INDEX u"],
    b: ["CREATE OR REPLACE VIEW u AS SELECT 1 AS j"],
    state: "DROP VIEW u",
  },
  // P2 (#69b): PostgreSQL creates the relation before its foreign key.
  {
    id: "fk-creation-order",
    setup: [T],
    a: [U, "CREATE TABLE p (id integer PRIMARY KEY)"],
    b: ["CREATE TABLE u (n integer REFERENCES p (id))"],
    state: "SELECT id FROM u",
  },
  // Filed separately: next/ refuses a scalar subquery in a CREATE TABLE AS select list (0A000).
  {
    id: "select-list-before-from",
    setup: [T],
    a: ["ALTER TABLE t ADD COLUMN z integer", U, "INSERT INTO u VALUES (99)"],
    b: ["CREATE TABLE result AS SELECT (SELECT id FROM u) AS k FROM t"],
    state: "SELECT * FROM result",
  },
  {
    id: "held-cte-source",
    setup: [T, U],
    a: ["INSERT INTO t SELECT 1, 1 FROM u", "DROP TABLE u"],
    b: ["CREATE VIEW u AS SELECT id FROM t"],
    state: "DROP VIEW u",
  },
  // P2: a holder's statement holds what its triggers' statements lock.
  {
    id: "trigger-induced-lock",
    setup: [...AUDITED, TRIGGER],
    pgSetup: [...AUDITED, PG_FUNCTION, PG_TRIGGER],
    a: ["INSERT INTO t VALUES (2, 2)", "DROP TABLE u"],
    b: ["CREATE INDEX u ON audit (n)"],
    state: "DROP INDEX u",
  },
  // P2: an UPDATE of a row A updated waits for its row lock.
  {
    id: "row-lock-queue",
    setup: [T, "INSERT INTO t VALUES (1, 0)"],
    a: ["UPDATE t SET k = 1 WHERE id = 1"],
    b: ["UPDATE t SET id = 2 WHERE id = 1", "INSERT INTO t VALUES (2, 7)"],
    state: "SELECT * FROM t ORDER BY id",
  },
  {
    id: "failed-unique-index-prefix",
    setup: [T, "INSERT INTO t VALUES (1, 1), (2, 1)"],
    a: HIDDEN,
    b: ["CREATE UNIQUE INDEX bad ON t (k)", "CREATE INDEX u ON t (k)", "DROP TABLE IF EXISTS u"],
    state: "SELECT id FROM u",
  },
  {
    id: "no-op-holder",
    setup: [T, U],
    a: [
      "CREATE TABLE IF NOT EXISTS x (i integer)",
      "CREATE INDEX IF NOT EXISTS ix ON t (k)",
      "DROP TABLE u",
    ],
    b: ["CREATE INDEX u ON t (k)"],
    state: "DROP INDEX u",
  },
  // P2: DROP TABLE locks the views that depend on it.
  ...(
    [
      ["view", "CREATE VIEW v AS SELECT id FROM t", "DROP VIEW v"],
      ["foreign-key", "CREATE TABLE child (id integer REFERENCES t (id))", "DROP TABLE child"],
    ] as const
  ).map(([kind, object, drop]): StaleWaitCase => ({
    id: `drop-dependent-${kind}`,
    setup: ["CREATE TABLE t (id integer PRIMARY KEY)", "INSERT INTO t VALUES (1)", object],
    a: [drop],
    b: ["DROP TABLE t"],
    state: "SELECT id FROM t",
  })),
  // P2: a DROP TRIGGER behind a writer PostgreSQL ran at once that created the trigger.
  {
    id: "queued-trigger",
    setup: AUDITED,
    pgSetup: [...AUDITED, PG_FUNCTION],
    a: ["INSERT INTO u VALUES (1)"],
    b: [TRIGGER, "DROP TRIGGER tt"],
    pgB: [PG_TRIGGER, "DROP TRIGGER tt ON t"],
    post: ["INSERT INTO t VALUES (1, 1)"],
    state: "SELECT n FROM audit",
  },
  // #69 r8 review P1 1 and P1 5: a write PostgreSQL ran on arrival whose objects A then replaced,
  // with effects beyond them (a trigger's write, a copy, a key, a column, a trigger, a source).
  // Live traces from the review, which also ran both serial orders on PostgreSQL.
  ...INDEPENDENT,
  // #69 r8 review P2 7: locks a write takes without naming them (live traces from the review).
  {
    id: "upsert-updated-row",
    setup: ["CREATE TABLE t (id integer PRIMARY KEY, k integer)", "INSERT INTO t VALUES (1, 4)"],
    a: ["INSERT INTO t VALUES (1, 6) ON CONFLICT (id) DO UPDATE SET k = EXCLUDED.k"],
    b: ["UPDATE t SET id = 2 WHERE id = 1", "INSERT INTO t VALUES (2, 7)"],
    state: "SELECT * FROM t ORDER BY id",
  },
  {
    id: "cascade-writes-child",
    setup: FK_PARENT,
    a: ["DELETE FROM p WHERE id = 1", "DROP TABLE ix"],
    b: ["CREATE INDEX ix ON child (pid)"],
    state: "DROP INDEX ix",
  },
  {
    id: "insert-holds-foreign-key-parent",
    setup: FK_PARENT,
    a: ["INSERT INTO child VALUES (8, 1)", "DROP TABLE ix"],
    b: ["ALTER TABLE p ADD COLUMN extra integer", "CREATE INDEX ix ON p (id)"],
    state: "DROP INDEX ix",
  },
  // Filed separately: a SELECT is no autocommit write.
  {
    id: "select-after-drop",
    setup: ["CREATE TABLE t (id integer PRIMARY KEY)", "INSERT INTO t VALUES (9)"],
    a: ["DROP TABLE t"],
    b: ["SELECT id FROM t"],
    state: "SELECT id FROM t",
  },
];

/**
 * The #69 r9 review's P1 1 (kept-ctas, kept-index): a conditional CREATE whose query names what a
 * waiter ahead (run at once by PostgreSQL) changes, while A later drops the name it creates and
 * adds the column its query reads. Recorded on PostgreSQL 18.3 by L-P for #69 r10, as R8_CASES.
 */
const conditional = (id: string, create: string, state: string): StaleWaitCase => ({
  id: `conditional-${id}`,
  setup: [
    "CREATE TABLE gate (id integer PRIMARY KEY)",
    "CREATE TABLE src (id integer PRIMARY KEY)",
    "INSERT INTO src VALUES (1)",
    "CREATE TABLE dest (id integer PRIMARY KEY)",
  ],
  a: ["INSERT INTO gate VALUES (9)"],
  b: ["ALTER TABLE src ADD COLUMN b integer", create],
  afterArrival: [
    "ALTER TABLE src ADD COLUMN k integer",
    "UPDATE src SET k = 17",
    "DROP TABLE dest",
  ],
  state,
});

/** The #69 r9 review's findings 4 and 5 (fk-order): a foreign key's implicit locks. */
const FK_ORDER = [
  "CREATE TABLE p (id integer PRIMARY KEY, v integer)",
  "CREATE TABLE child (id integer PRIMARY KEY, pid integer REFERENCES p (id) ON UPDATE CASCADE, v integer)",
  "INSERT INTO p VALUES (1, 0)",
  "INSERT INTO child VALUES (11, 1, 0)",
  "CREATE TABLE ix (id integer PRIMARY KEY)",
];

export const R10_CASES: readonly StaleWaitCase[] = [
  conditional("ctas", "CREATE TABLE IF NOT EXISTS dest AS SELECT k FROM src", "SELECT * FROM dest"),
  conditional("index", "CREATE INDEX IF NOT EXISTS dest ON src (k)", "DROP INDEX dest"),
  // Finding 4: A's child row key-shares parent key 1; B's key UPDATE waits for it, C's INSERT of
  // key 2 runs first, and B then fails 23505.
  {
    id: "fk/key-share-blocks-key-update",
    setup: FK_ORDER,
    a: ["INSERT INTO child VALUES (12, 1, 0)"],
    b: ["UPDATE p SET id = 2 WHERE id = 1", "INSERT INTO p VALUES (2, 9)"],
    state: "SELECT id, v FROM p UNION ALL SELECT id, pid FROM child ORDER BY id",
  },
  // Finding 5: an UPDATE of other columns locks no foreign-key work.
  {
    id: "fk/non-key-child-update",
    setup: FK_ORDER,
    a: ["UPDATE child SET v = 1 WHERE id = 11", "DROP TABLE ix"],
    b: ["ALTER TABLE p ADD COLUMN b integer", "CREATE INDEX ix ON p (id)"],
    state: "DROP INDEX ix",
  },
  {
    id: "fk/non-key-parent-update",
    setup: FK_ORDER,
    a: ["UPDATE p SET v = 1 WHERE id = 1", "DROP TABLE ix"],
    b: ["CREATE INDEX ix ON child (pid)"],
    state: "DROP INDEX ix",
  },
  {
    id: "fk/insert-only-upsert",
    setup: ["CREATE TABLE p (id integer PRIMARY KEY, v integer)", "INSERT INTO p VALUES (1, 0)"],
    a: ["INSERT INTO p VALUES (3, 8) ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v"],
    b: ["UPDATE p SET id = 2 WHERE id = 1", "INSERT INTO p VALUES (2, 9)"],
    state: "SELECT * FROM p ORDER BY id",
  },
  // Finding 6: A's read of t holds AccessShare to its end; B's ALTER waits for it, C behind B.
  {
    id: "holder-read",
    setup: ["CREATE TABLE t (id integer PRIMARY KEY)", "CREATE TABLE ix (id integer PRIMARY KEY)"],
    a: ["DROP TABLE ix", "SELECT * FROM t"],
    b: ["ALTER TABLE t ADD COLUMN k integer", "CREATE INDEX ix ON t (id)"],
    state: "DROP INDEX ix",
  },
];

/** The #69 r10 review's findings (review69-r10), recorded on PostgreSQL 18.3. */
export const R11_CASES: readonly StaleWaitCase[] = [
  // P1 2: B's conditional CREATE arrives with dest free; A creates dest conditionally only after B
  // arrived. PostgreSQL ran B at once (dest has b, A skipped); next/ decides B on its turn, after
  // A: dest has a and B skips. Never 23505: neither serial order gives it.
  {
    id: "later-creator",
    setup: ["CREATE TABLE gate (id integer)"],
    a: ["INSERT INTO gate VALUES (1)"],
    b: ["CREATE TABLE IF NOT EXISTS dest (b integer)"],
    afterArrival: ["CREATE TABLE IF NOT EXISTS dest (a integer)"],
    state: "SELECT a FROM dest",
  },
  // P1 2's control: A had created dest, uncommitted, when B arrived. PostgreSQL's catalog insertion
  // waits for A's row and fails 23505 on COMMIT: the race next/ keeps, as PostgreSQL answers it.
  {
    id: "creator-race",
    setup: ["CREATE TABLE gate (id integer)"],
    a: ["CREATE TABLE dest (a integer)"],
    b: ["CREATE TABLE IF NOT EXISTS dest (b integer)"],
    state: "SELECT b FROM dest",
  },
  // P2 fk-arrival: B's UPDATE of a child's non-key column takes no lock on the parent A altered,
  // so PostgreSQL runs it at once, and C's DELETE behind it finds v = 2 and deletes nothing.
  {
    id: "fk-arrival",
    setup: [
      "CREATE TABLE p (id integer PRIMARY KEY)",
      "CREATE TABLE child (id integer PRIMARY KEY, pid integer REFERENCES p (id), v integer)",
      "INSERT INTO p VALUES (1)",
      "INSERT INTO child VALUES (1, 1, 0)",
    ],
    a: ["ALTER TABLE p ADD COLUMN k integer"],
    b: [
      "UPDATE child SET v = 2 WHERE id = 1 RETURNING v",
      "DELETE FROM child WHERE v = 0 RETURNING id",
    ],
    state: "SELECT * FROM child ORDER BY id",
  },
  // P2 locking-read: A's FOR UPDATE locks row 1; B's key UPDATE of it waits, C's INSERT of key 2
  // runs at once and B fails 23505.
  ...(["UPDATE", "KEY SHARE"] as const).map((strength): StaleWaitCase => ({
    id: `locking-read/${strength}`,
    setup: ["CREATE TABLE t (id integer PRIMARY KEY, v integer)", "INSERT INTO t VALUES (1, 0)"],
    a: [`SELECT id FROM t WHERE id = 1 FOR ${strength}`],
    b: [
      "UPDATE t SET id = 2 WHERE id = 1 RETURNING id",
      "INSERT INTO t VALUES (2, 9) RETURNING id",
    ],
    state: "SELECT * FROM t ORDER BY id",
  })),
  // FOR KEY SHARE's control: an UPDATE of a non-key column takes FOR NO KEY UPDATE, which it does
  // not block.
  {
    id: "locking-read/KEY SHARE, non-key update",
    setup: ["CREATE TABLE t (id integer PRIMARY KEY, v integer)", "INSERT INTO t VALUES (1, 0)"],
    a: ["SELECT id FROM t WHERE id = 1 FOR KEY SHARE"],
    b: ["UPDATE t SET v = 2 WHERE id = 1 RETURNING v", "DELETE FROM t WHERE v = 0 RETURNING id"],
    state: "SELECT * FROM t ORDER BY id",
  },
  // P2 read-lock: A's ordinary read holds AccessShare on t (through a view, or two), so B's ALTER
  // waits and is analysed after A: on COMMIT A dropped k and B adds it. Without the read lock B
  // answers 42701 at arrival (the r10 mutant R1).
  ...["t", "v1", "v2"].map((source): StaleWaitCase => ({
    id: `read-lock/${source}`,
    setup: [
      "CREATE TABLE t (id integer PRIMARY KEY, k integer)",
      "CREATE VIEW v1 AS SELECT id FROM t",
      "CREATE VIEW v2 AS SELECT id FROM v1",
    ],
    a: [`SELECT id FROM ${source}`],
    b: ["ALTER TABLE t ADD COLUMN k integer"],
    afterArrival: ["ALTER TABLE t DROP COLUMN k"],
    state: "SELECT k FROM t",
  })),
];

const FK_CHECK = [
  "CREATE TABLE p (id integer PRIMARY KEY)",
  "CREATE TABLE c (id integer PRIMARY KEY, pid integer REFERENCES p (id))",
  "INSERT INTO p VALUES (1)",
];

/** The #69 r11 review's findings (review69-r11), recorded on PostgreSQL 18.3. */
export const R12_CASES: readonly StaleWaitCase[] = [
  // P1: A only looked dest up (a DROP … IF EXISTS of a missing relation inserts no catalog row), so
  // B's conditional CREATE arrives with dest free and PostgreSQL runs it at once; A's later CREATE
  // skips. next/ decides B on its turn, after A; never 23505, which no serial order gives.
  ...["TABLE", "VIEW"].map((kind): StaleWaitCase => ({
    id: `phantom-creator/DROP ${kind} IF EXISTS`,
    setup: ["CREATE TABLE gate (id integer)"],
    a: [`DROP ${kind} IF EXISTS dest`],
    b: ["CREATE TABLE IF NOT EXISTS dest (b integer)"],
    afterArrival: ["CREATE TABLE IF NOT EXISTS dest (a integer)"],
    state: "SELECT a FROM dest",
  })),
  // Its control: A creates nothing after the DROP.
  {
    id: "phantom-creator/no later creator",
    setup: ["CREATE TABLE gate (id integer)"],
    a: ["DROP TABLE IF EXISTS dest"],
    b: ["CREATE TABLE IF NOT EXISTS dest (b integer)"],
    state: "SELECT b FROM dest",
  },
  // P2 oracle: two conditional creators wait on A's uncommitted catalog row of dest. On COMMIT both
  // fail 23505 (CREATOR_RACE); on ROLLBACK the first creates dest and the second, waiting on the
  // first's row, fails 23505 (WAITING_CREATOR_RACE).
  {
    id: "creator-race/two waiters",
    setup: ["CREATE TABLE gate (id integer)"],
    a: ["CREATE TABLE IF NOT EXISTS dest (a integer)"],
    b: [
      "CREATE TABLE IF NOT EXISTS dest (b integer)",
      "CREATE TABLE IF NOT EXISTS dest (c integer)",
    ],
    state: "SELECT b FROM dest",
  },
  // P2 fk-check: a child INSERT's foreign-key check takes FOR KEY SHARE on p(1), which only A's FOR
  // UPDATE blocks (Table 13.3): C waits there behind B's DELETE, and B deletes first. FOR NO KEY
  // UPDATE and FOR SHARE do not block it: C runs at once and B's DELETE then fails 23503.
  ...["UPDATE", "NO KEY UPDATE", "SHARE"].map((strength): StaleWaitCase => ({
    id: `fk-check/FOR ${strength}`,
    setup: FK_CHECK,
    a: [`SELECT id FROM p WHERE id = 1 FOR ${strength}`],
    b: ["DELETE FROM p WHERE id = 1 RETURNING id", "INSERT INTO c VALUES (1, 1) RETURNING id"],
    state: "SELECT id, pid FROM c ORDER BY id",
  })),
  // A's UPDATE of p's key to its own value: PostgreSQL compares the values and takes FOR NO KEY
  // UPDATE; next/ goes by the columns assigned (ROW_LOCKS_BY_TABLE).
  {
    id: "fk-check/key set to itself",
    setup: FK_CHECK,
    a: ["UPDATE p SET id = 1 WHERE id = 1"],
    b: ["DELETE FROM p WHERE id = 1 RETURNING id", "INSERT INTO c VALUES (1, 1) RETURNING id"],
    state: "SELECT id, pid FROM c ORDER BY id",
  },
  // #69 r12 (found by the PGlite schedule's row-lock holders): a write that waits only for A's row
  // locks had its relation locks granted, so PostgreSQL analysed it on arrival: a missing column is
  // 42703 at once; the valid write behind it waits for the row.
  ...[
    ["SELECT id FROM t WHERE id = 1 FOR UPDATE", "DELETE FROM t WHERE id = 1 AND c IS NOT NULL"],
    ["UPDATE t SET v = 5 WHERE id = 1", "UPDATE t SET c = 5 WHERE id = 1"],
  ].map(([holder, invalid]): StaleWaitCase => ({
    id: `row-wait analysed/${String(holder)}`,
    setup: ["CREATE TABLE t (id integer PRIMARY KEY, v integer)", "INSERT INTO t VALUES (1, 0)"],
    a: [String(holder)],
    b: [String(invalid), "UPDATE t SET v = 7 WHERE id = 1 RETURNING v"],
    state: "SELECT * FROM t ORDER BY id",
  })),
  // A's UPDATE moves p's key: FOR UPDATE, so the child's check waits for A and behind B's DELETE.
  {
    id: "fk-check/key changed",
    setup: FK_CHECK,
    a: ["UPDATE p SET id = 5 WHERE id = 1"],
    b: ["DELETE FROM p WHERE id = 1 RETURNING id", "INSERT INTO c VALUES (1, 1) RETURNING id"],
    state: "SELECT id, pid FROM c ORDER BY id",
  },
  // A deletes the parent: the child's check waits for A, and fails 23503 on COMMIT.
  {
    id: "fk-check/parent deleted",
    setup: [...FK_CHECK, "INSERT INTO p VALUES (2)"],
    a: ["DELETE FROM p WHERE id = 1"],
    b: [
      "INSERT INTO c VALUES (1, 1) RETURNING id",
      "UPDATE p SET id = 3 WHERE id = 2 RETURNING id",
    ],
    state: "SELECT id FROM p ORDER BY id",
  },
];

/** #69 r13's cases: a parent p, its child c with `action`, and c's child gc. */
const ACTION_CHILD = (action: string) => [
  "CREATE TABLE p (id integer PRIMARY KEY)",
  `CREATE TABLE c (id integer PRIMARY KEY, pid integer DEFAULT 1 REFERENCES p (id) ${action})`,
  "CREATE TABLE gc (id integer PRIMARY KEY, cid integer REFERENCES c (id))",
  "INSERT INTO p VALUES (1), (2)",
  "INSERT INTO c VALUES (5, 2), (6, 1)",
];
const ACTION_STATE =
  "SELECT c.id, c.pid, gc.id AS g FROM c FULL JOIN gc ON gc.cid = c.id ORDER BY c.id, gc.id";
const TRIGGER_BASE = [
  "CREATE TABLE p (id integer PRIMARY KEY, n integer)",
  "CREATE TABLE c (id integer PRIMARY KEY, pid integer REFERENCES p (id))",
  "CREATE TABLE t (id integer PRIMARY KEY)",
  "INSERT INTO p VALUES (1, 0)",
];
const TRIGGER_STATE =
  "SELECT p.id, p.n, c.id AS child FROM p FULL JOIN c ON c.pid = p.id ORDER BY p.id, c.id";
/** A trigger on t whose body runs `body` (next/'s syntax, PostgreSQL's function). */
const triggered = (body: string) => ({
  setup: [...TRIGGER_BASE, `CREATE TRIGGER bump AFTER INSERT ON t FOR EACH ROW BEGIN ${body}; END`],
  pgSetup: [
    ...TRIGGER_BASE,
    `CREATE FUNCTION bump() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN ${body}; RETURN NULL; END $$`,
    "CREATE TRIGGER bump AFTER INSERT ON t FOR EACH ROW EXECUTE FUNCTION bump()",
  ],
});

const C2 = [
  "CREATE TABLE c2 (id integer PRIMARY KEY, pid integer UNIQUE REFERENCES p (id) ON UPDATE CASCADE)",
  "INSERT INTO c2 VALUES (5, 1)",
  "CREATE TABLE gc2 (id integer PRIMARY KEY, cid integer REFERENCES c2 (id))",
];

export const R13_CASES: readonly StaleWaitCase[] = [
  // #69 r12 review P2 (keyLocks): A's referential action updates c(5)'s foreign-key column, not a
  // key, so PostgreSQL locks the row FOR NO KEY UPDATE: B's DELETE of c(5) waits for A, C's
  // check of c(5) (FOR KEY SHARE) does not, and C wins. ON DELETE CASCADE deletes c(5) (FOR
  // UPDATE): then C waits behind B. (An ON UPDATE CASCADE of a unique column takes FOR UPDATE too,
  // but on COMMIT PostgreSQL wakes B and C in either order.)
  ...(
    [
      ["SET NULL", "ON DELETE SET NULL", "DELETE FROM p WHERE id = 2"],
      ["SET DEFAULT", "ON DELETE SET DEFAULT", "DELETE FROM p WHERE id = 2"],
      ["ON UPDATE CASCADE", "ON UPDATE CASCADE", "UPDATE p SET id = 3 WHERE id = 2"],
      ["ON DELETE CASCADE", "ON DELETE CASCADE", "DELETE FROM p WHERE id = 2"],
    ] as const
  ).map(([name, action, holder]): StaleWaitCase => ({
    id: `action keyLocks/${name}`,
    setup: ACTION_CHILD(action),
    a: [holder],
    b: ["DELETE FROM c WHERE id = 5 RETURNING id", "INSERT INTO gc VALUES (1, 5) RETURNING id"],
    state: ACTION_STATE,
  })),
  // The same for a trigger body's UPDATE of p(1)'s non-key column: C's check runs at once.
  {
    id: "trigger keyLocks/non-key",
    ...triggered("UPDATE p SET n = n + 1 WHERE id = 1"),
    a: ["INSERT INTO t VALUES (1)"],
    b: ["DELETE FROM p WHERE id = 1 RETURNING id", "INSERT INTO c VALUES (1, 1) RETURNING id"],
    state: TRIGGER_STATE,
  },
  // A body's UPDATE fires the actions of the columns it assigns only: p's n, not its key, so the
  // ON UPDATE CASCADE of c2's unique pid never runs and takes no FOR UPDATE of c2's rows. A's own
  // FOR NO KEY UPDATE of c2(5) blocks B's DELETE of it, not C's check of it (FOR KEY SHARE): C
  // wins, as in `trigger keyLocks/non-key`. Fired on every column, the action counted as a key
  // lock on c2, and C waited behind B.
  {
    id: "trigger keyLocks/assigned columns only",
    ...(({ setup, pgSetup }) => ({
      setup: [...setup, ...C2],
      pgSetup: [...pgSetup, ...C2],
    }))(triggered("UPDATE p SET n = n + 1 WHERE id = 1")),
    a: ["SELECT id FROM c2 WHERE id = 5 FOR NO KEY UPDATE", "INSERT INTO t VALUES (1)"],
    b: ["DELETE FROM c2 WHERE id = 5 RETURNING id", "INSERT INTO gc2 VALUES (1, 5) RETURNING id"],
    state:
      "SELECT c2.id, c2.pid, gc2.id AS child FROM c2 FULL JOIN gc2 ON gc2.cid = c2.id ORDER BY 1",
  },
  // #69 r12 review P2 (analysed): W1 creates a type, or a sequence, at once; W2 waits only for A's
  // row lock and was analysed by PostgreSQL after W1: it is served, not refused at once.
  ...(
    [
      ["type", "CREATE TYPE mood AS ENUM ('calm')", "CAST(CAST('calm' AS mood) AS text)"],
      ["sequence", "CREATE SEQUENCE s", "CAST(nextval('s') AS text)"],
    ] as const
  ).map(([name, created, value]): StaleWaitCase => ({
    id: `analysed behind a run-at-once ${name}`,
    setup: ["CREATE TABLE t (id integer PRIMARY KEY, v text)", "INSERT INTO t VALUES (1, 'a')"],
    a: ["SELECT id FROM t WHERE id = 1 FOR UPDATE"],
    b: [created, `UPDATE t SET v = ${value} WHERE id = 1 RETURNING v`],
    state: "SELECT * FROM t ORDER BY id",
  })),
  // #69 r12 review P2 (oracle): A creates u, B's conditional CREATE waits on A's row of u, A drops
  // u and commits: the row B waited on is dead, so PostgreSQL serves B (never CREATOR_RACE).
  {
    id: "creator-race/A drops its u",
    setup: ["CREATE TABLE gate (id integer)"],
    a: [U],
    b: ["CREATE TABLE IF NOT EXISTS u (id integer PRIMARY KEY, z integer)"],
    afterArrival: ["DROP TABLE IF EXISTS u"],
    state: "SELECT z FROM u",
  },
  // #69 r12 (found by the PGlite schedule's row-lock holders): a creator that races A's
  // uncommitted name is analysed first. PostgreSQL's DefineView analyses the view's query before it
  // inserts u's catalog row, so behind a DROP TABLE t run at once, `CREATE VIEW u AS … FROM t` is
  // 42P01 at once, whoever holds u; with t there it waits on A's row and is 23505 once A commits.
  {
    id: "creator-race/analysed first",
    setup: [T],
    a: [U],
    b: ["DROP TABLE t", "CREATE VIEW u AS SELECT id FROM t"],
    state: "SELECT id FROM u",
  },
  {
    id: "creator-race/view",
    setup: [T],
    a: [U],
    b: ["CREATE VIEW u AS SELECT id FROM t"],
    state: "SELECT id FROM u",
  },
];

/** #69 r13 review's cases: g's unique k is generated from n, and gc references it. */
const GEN = [
  "CREATE TABLE g (id integer PRIMARY KEY, n integer, k integer GENERATED ALWAYS AS (n * 2) STORED UNIQUE)",
  "CREATE TABLE gc (id integer PRIMARY KEY, gk integer REFERENCES g (k))",
  "CREATE TABLE t (id integer PRIMARY KEY)",
  "INSERT INTO g (id, n) VALUES (1, 1)",
];
const GEN_BODY = "UPDATE g SET n = n + 1 WHERE id = 1";
const GEN_STATE =
  "SELECT g.id, g.n, g.k, gc.id AS child FROM g FULL JOIN gc ON gc.gk = g.k ORDER BY 1, 4";
const genTrigger = (unique: boolean) => {
  const base = unique
    ? GEN
    : GEN.map((s) => s.replace(" STORED UNIQUE", " STORED").replace(" REFERENCES g (k)", ""));
  return {
    setup: [...base, `CREATE TRIGGER bump AFTER INSERT ON t FOR EACH ROW BEGIN ${GEN_BODY}; END`],
    pgSetup: [
      ...base,
      `CREATE FUNCTION bump() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN ${GEN_BODY}; RETURN NULL; END $$`,
      "CREATE TRIGGER bump AFTER INSERT ON t FOR EACH ROW EXECUTE FUNCTION bump()",
    ],
  };
};
const GEN_WAITERS = [
  "DELETE FROM g WHERE id = 1 RETURNING id",
  "INSERT INTO gc VALUES (1, 2) RETURNING id",
];
/** A p whose row 1 a trigger on t updates (`p.n`). */
const BUMP = "UPDATE p SET n = n + 1 WHERE id = 1";
const BUMP_BASE = [
  "CREATE TABLE p (id integer PRIMARY KEY, n integer)",
  "CREATE TABLE t (id integer PRIMARY KEY)",
  "INSERT INTO p VALUES (1, 0)",
];
const BUMPED = {
  setup: [...BUMP_BASE, `CREATE TRIGGER bump AFTER INSERT ON t FOR EACH ROW BEGIN ${BUMP}; END`],
  pgSetup: [
    ...BUMP_BASE,
    `CREATE FUNCTION bump() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN ${BUMP}; RETURN NULL; END $$`,
    "CREATE TRIGGER bump AFTER INSERT ON t FOR EACH ROW EXECUTE FUNCTION bump()",
  ],
};
const PARENT_SIDE = (action: string) => [
  "CREATE TABLE p (id integer PRIMARY KEY)",
  `CREATE TABLE c (id integer PRIMARY KEY, pid integer REFERENCES p (id)${action}, v integer)`,
  "INSERT INTO p VALUES (1), (2)",
  "INSERT INTO c VALUES (5, 2, 0)",
];
const PARENT_STATE = "SELECT p.id, c.id AS child FROM p FULL JOIN c ON c.pid = p.id ORDER BY 1, 2";
const WAITER_ACTION = (action: string) => [
  "CREATE TABLE p (id integer PRIMARY KEY)",
  `CREATE TABLE c (id integer PRIMARY KEY, pid integer REFERENCES p (id) ${action}, v integer)`,
  "INSERT INTO p VALUES (1)",
  "INSERT INTO c VALUES (5, 1, 0)",
];
const GATE = ["CREATE TABLE gate (id integer)"];

export const R14_CASES: readonly StaleWaitCase[] = [
  // #69 r13 review P2 (generated keys): A's trigger body, A's own UPDATE, or a referential action
  // assigns n (or pid), and g's (c's) stored generated unique k follows it. PostgreSQL's
  // heap_update compares the old and new values of the key columns (HeapDetermineColumnsInfo),
  // the recomputed k among them, and takes FOR UPDATE: C's foreign-key check (FOR KEY SHARE)
  // waits for A and queues behind B's DELETE. On ROLLBACK B deletes and C fails 23503; on COMMIT
  // k moved, and C fails either way.
  {
    id: "genkey/trigger",
    ...genTrigger(true),
    a: ["INSERT INTO t VALUES (1)"],
    b: GEN_WAITERS,
    state: GEN_STATE,
  },
  {
    id: "genkey/holder's own UPDATE",
    setup: GEN,
    a: ["UPDATE g SET n = 2 WHERE id = 1"],
    b: GEN_WAITERS,
    state: GEN_STATE,
  },
  {
    id: "genkey/action",
    setup: [
      "CREATE TABLE p (id integer PRIMARY KEY)",
      "CREATE TABLE c (id integer PRIMARY KEY, pid integer REFERENCES p (id) ON DELETE SET NULL, k integer GENERATED ALWAYS AS (COALESCE(pid, 0) * 100 + id) STORED UNIQUE)",
      "CREATE TABLE gc (id integer PRIMARY KEY, ck integer REFERENCES c (k))",
      "INSERT INTO p VALUES (1), (2)",
      "INSERT INTO c (id, pid) VALUES (5, 2), (6, 1)",
    ],
    a: ["DELETE FROM p WHERE id = 2"],
    b: ["DELETE FROM c WHERE id = 5 RETURNING id", "INSERT INTO gc VALUES (1, 205) RETURNING id"],
    state:
      "SELECT c.id, c.pid, c.k, gc.id AS child FROM c FULL JOIN gc ON gc.ck = c.k ORDER BY 1, 4",
  },
  // Its control: k generated but in no unique index, so no key changes and C runs at once.
  {
    id: "genkey/control: not unique",
    ...genTrigger(false),
    a: ["INSERT INTO t VALUES (1)"],
    b: GEN_WAITERS,
    state: GEN_STATE,
  },
  // #69 r13 review P2 (OR REPLACE): W's CREATE OR REPLACE VIEW u raced A's uncommitted u.
  // PostgreSQL never sees A's view: its insertion of u waits for A's row and fails 23505 on
  // COMMIT, whatever u's columns are; on ROLLBACK W creates u.
  ...(
    [
      [
        "columns differ",
        "CREATE VIEW u AS SELECT 1 AS b",
        "CREATE OR REPLACE VIEW u AS SELECT 2 AS c",
      ],
      [
        "narrower",
        "CREATE VIEW u AS SELECT 1 AS b, 2 AS c",
        "CREATE OR REPLACE VIEW u AS SELECT 3 AS b",
      ],
      [
        "control: same columns",
        "CREATE VIEW u AS SELECT 1 AS b",
        "CREATE OR REPLACE VIEW u AS SELECT 2 AS b",
      ],
      [
        "control: A's table",
        "CREATE TABLE u (b integer)",
        "CREATE OR REPLACE VIEW u AS SELECT 2 AS c",
      ],
    ] as const
  ).map(([name, a, b]): StaleWaitCase => ({
    id: `race-replace/${name}`,
    setup: GATE,
    a: [a],
    b: [b],
    state: "SELECT * FROM u",
  })),
  // #69 r12 review P3 5 (ROW_LOCK_SOURCES item 2): A's FOR UPDATE OF q locks q's rows only, so
  // PostgreSQL runs B's key UPDATE of p at once; C's INSERT of key 2 fails 23505.
  {
    id: "row-lock/FOR UPDATE OF another table",
    setup: [
      "CREATE TABLE p (id integer PRIMARY KEY, v integer)",
      "INSERT INTO p VALUES (1, 0)",
      "CREATE TABLE q (id integer PRIMARY KEY)",
      "INSERT INTO q VALUES (1)",
    ],
    a: ["SELECT p.id FROM p JOIN q ON q.id = p.id WHERE p.id = 1 FOR UPDATE OF q"],
    b: [
      "UPDATE p SET id = 2 WHERE id = 1 RETURNING id",
      "INSERT INTO p VALUES (2, 9) RETURNING id",
    ],
    state: "SELECT * FROM p ORDER BY id",
  },
  // #69 r13 review P2 (ROW_LOCK_SOURCES item 3): C's parent DELETE reaches c(5), which A holds, by
  // its NO ACTION check (FOR KEY SHARE) or its CASCADE (FOR UPDATE): it waits for A, and queues
  // behind B's DELETE of c(5), which arrived first.
  ...(
    [
      ["NO ACTION behind A's child DELETE", "", "DELETE FROM c WHERE id = 5"],
      ["NO ACTION behind A's FOR UPDATE", "", "SELECT id FROM c WHERE id = 5 FOR UPDATE"],
      ["CASCADE behind A's UPDATE", " ON DELETE CASCADE", "UPDATE c SET v = 1 WHERE id = 5"],
    ] as const
  ).map(([name, action, a]): StaleWaitCase => ({
    id: `parent side/${name}`,
    setup: PARENT_SIDE(action),
    a: [a],
    b: ["DELETE FROM c WHERE id = 5 RETURNING id", "DELETE FROM p WHERE id = 2 RETURNING id"],
    state: PARENT_STATE,
    // On COMMIT PostgreSQL wakes B and C in either order (#69 r14 review: B [[5]] in 20 of 30
    // runs, [] in 10): ROLLBACK only.
    ...(name.startsWith("CASCADE") ? { ends: ["ROLLBACK"] as const } : {}),
  })),
  // #69 r13 review P2 (the waiter-side twin): C's own trigger, or its referential action, writes a
  // row A holds: PostgreSQL's C waits for A there, and queues behind B's write of that row.
  {
    id: "waiter fired/trigger behind A's FOR UPDATE",
    ...BUMPED,
    a: ["SELECT id FROM p WHERE id = 1 FOR UPDATE"],
    b: ["UPDATE p SET n = 5 WHERE id = 1 RETURNING n", "INSERT INTO t VALUES (1)"],
    state: "SELECT * FROM p ORDER BY id",
  },
  {
    id: "waiter fired/trigger behind A's UPDATE",
    ...BUMPED,
    a: ["UPDATE p SET n = 2 WHERE id = 1"],
    b: ["UPDATE p SET n = n * 10 WHERE id = 1 RETURNING n", "INSERT INTO t VALUES (1)"],
    state: "SELECT * FROM p ORDER BY id",
  },
  ...(["ON DELETE SET NULL", "ON DELETE CASCADE"] as const).map((action): StaleWaitCase => ({
    id: `waiter fired/${action} behind A's FOR UPDATE`,
    setup: WAITER_ACTION(action),
    a: ["SELECT id FROM c WHERE id = 5 FOR UPDATE"],
    b: ["UPDATE c SET v = 1 WHERE id = 5 RETURNING pid", "DELETE FROM p WHERE id = 1 RETURNING id"],
    state: "SELECT * FROM c ORDER BY id",
  })),
  // …and a waiter whose trigger or action changes a key of a row A holds FOR KEY SHARE: the
  // write locks the row FOR UPDATE, which A's FOR KEY SHARE blocks, so it queues behind B's
  // DELETE of that row (`firedKeys` against `keyShares`).
  {
    id: "waiter fired/trigger key UPDATE behind A's FOR KEY SHARE",
    setup: [
      ...BUMP_BASE,
      "CREATE TRIGGER bump AFTER INSERT ON t FOR EACH ROW BEGIN UPDATE p SET id = 3 WHERE id = 1; END",
    ],
    pgSetup: [
      ...BUMP_BASE,
      "CREATE FUNCTION bump() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN UPDATE p SET id = 3 WHERE id = 1; RETURN NULL; END $$",
      "CREATE TRIGGER bump AFTER INSERT ON t FOR EACH ROW EXECUTE FUNCTION bump()",
    ],
    a: ["SELECT id FROM p WHERE id = 1 FOR KEY SHARE"],
    b: ["DELETE FROM p WHERE id = 1 RETURNING id", "INSERT INTO t VALUES (1)"],
    state: "SELECT * FROM p ORDER BY id",
  },
  {
    id: "waiter fired/ON DELETE SET NULL of a unique column behind A's FOR KEY SHARE",
    setup: [
      "CREATE TABLE gp (id integer PRIMARY KEY)",
      "CREATE TABLE p (id integer PRIMARY KEY, gid integer UNIQUE REFERENCES gp (id) ON DELETE SET NULL)",
      "INSERT INTO gp VALUES (1)",
      "INSERT INTO p VALUES (1, 1)",
    ],
    a: ["SELECT id FROM p WHERE id = 1 FOR KEY SHARE"],
    b: ["DELETE FROM p WHERE gid = 1 RETURNING id", "DELETE FROM gp WHERE id = 1 RETURNING id"],
    state: "SELECT * FROM p ORDER BY id",
  },
  // #69 r13 review P2 (N2): A's ON UPDATE CASCADE changes c's unique pid, a key, so it locks c(5)
  // FOR UPDATE: C's check of c(5) waits and queues behind B's DELETE. On ROLLBACK B deletes c(5)
  // and C fails 23503; on COMMIT PostgreSQL wakes the two in either order, so only ROLLBACK.
  {
    id: "keyLocks/ON UPDATE CASCADE of a unique child column",
    setup: [
      "CREATE TABLE p (id integer PRIMARY KEY)",
      "CREATE TABLE c (id integer PRIMARY KEY, pid integer UNIQUE REFERENCES p (id) ON UPDATE CASCADE)",
      "CREATE TABLE gc (id integer PRIMARY KEY, cid integer REFERENCES c (id))",
      "INSERT INTO p VALUES (1), (2)",
      "INSERT INTO c VALUES (5, 2), (6, 1)",
    ],
    a: ["UPDATE p SET id = 3 WHERE id = 2"],
    b: ["DELETE FROM c WHERE id = 5 RETURNING id", "INSERT INTO gc VALUES (1, 5) RETURNING id"],
    state: "SELECT c.id, c.pid, gc.id AS g FROM c FULL JOIN gc ON gc.cid = c.id ORDER BY 1, 3",
    ends: ["ROLLBACK"],
  },
  // #69 r13 review P3 (UNNAMED_CHANGE): `analysed behind a run-at-once type` with a comment before
  // the CREATE TYPE, which the lexer skips.
  ...(
    [
      ["block comment", "/* run at once */ CREATE TYPE mood AS ENUM ('calm')"],
      ["line comment", "-- run at once\nCREATE TYPE mood AS ENUM ('calm')"],
    ] as const
  ).map(([name, created]): StaleWaitCase => ({
    id: `analysed behind a run-at-once type, ${name}`,
    setup: ["CREATE TABLE t (id integer PRIMARY KEY, v text)", "INSERT INTO t VALUES (1, 'a')"],
    a: ["SELECT id FROM t WHERE id = 1 FOR UPDATE"],
    b: [created, "UPDATE t SET v = CAST(CAST('calm' AS mood) AS text) WHERE id = 1 RETURNING v"],
    state: "SELECT * FROM t ORDER BY id",
  })),
  // #69 r13 review P3 (implicit sequences): W1, run at once by PostgreSQL, creates a serial or
  // identity column's sequence; W2's DROP SEQUENCE of it is analysed after W1 and refused 2BP01
  // (the column owns it), not 42P01 (or the IF EXISTS skip) at once.
  ...(
    [
      [
        "serial",
        "CREATE TABLE t2 (id serial PRIMARY KEY, v integer)",
        "DROP SEQUENCE t2_id_seq",
        "t2",
      ],
      [
        "serial, IF EXISTS",
        "CREATE TABLE t2 (id serial PRIMARY KEY, v integer)",
        "DROP SEQUENCE IF EXISTS t2_id_seq",
        "t2",
      ],
      [
        "identity",
        "CREATE TABLE t3 (id integer GENERATED ALWAYS AS IDENTITY, v integer)",
        "DROP SEQUENCE t3_id_seq",
        "t3",
      ],
      ["control: CREATE SEQUENCE", "CREATE SEQUENCE s", "DROP SEQUENCE s", "gate"],
    ] as const
  ).map(([name, created, drop, table]): StaleWaitCase => ({
    id: `implicit sequence/${name}`,
    setup: GATE,
    a: ["INSERT INTO gate VALUES (1)"],
    b: [created, drop],
    state: `SELECT CAST(count(*) AS integer) FROM ${table}`,
  })),
];

/** p(1) has no child; p(2) has c(5) and c(6) (`FIRED_OTHER`), or p(1) has c(5) and p(2) c(6). */
const firedParent = (action: string, childOfOne: boolean) => [
  "CREATE TABLE p (id integer PRIMARY KEY)",
  `CREATE TABLE c (id integer PRIMARY KEY, pid integer REFERENCES p (id) ${action}, v integer)`,
  "INSERT INTO p VALUES (1), (2)",
  `INSERT INTO c VALUES (5, ${childOfOne ? "1" : "2"}, 0), (6, 2, 0)`,
];
const FIRED_STATE =
  "SELECT p.id, c.id AS child, c.v FROM p FULL JOIN c ON c.pid = p.id ORDER BY 1, 2";
const FIRED_WAITERS = [
  "DELETE FROM p WHERE id = 1 RETURNING id",
  "INSERT INTO c VALUES (7, 1, 0) RETURNING id",
];
const firedTrigger = {
  setup: [
    "CREATE TABLE p (id integer PRIMARY KEY, n integer UNIQUE)",
    "CREATE TABLE t (id integer PRIMARY KEY)",
    "INSERT INTO p VALUES (1, 0), (2, 100)",
    "CREATE TRIGGER bump AFTER INSERT ON t FOR EACH ROW BEGIN UPDATE p SET n = 5 WHERE id = 1; END",
  ],
  pgSetup: [
    "CREATE TABLE p (id integer PRIMARY KEY, n integer UNIQUE)",
    "CREATE TABLE t (id integer PRIMARY KEY)",
    "INSERT INTO p VALUES (1, 0), (2, 100)",
    "CREATE FUNCTION bump() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN UPDATE p SET n = 5 WHERE id = 1; RETURN NULL; END $$",
    "CREATE TRIGGER bump AFTER INSERT ON t FOR EACH ROW EXECUTE FUNCTION bump()",
  ],
  b: ["INSERT INTO t VALUES (1)", "INSERT INTO p VALUES (3, 5) RETURNING id"],
  state: "SELECT p.id, p.n, t.id AS fired FROM p FULL JOIN t ON t.id = p.id ORDER BY 1, 3",
};

/**
 * #69 r14 review P2 (fired by table): B's parent-side check, ON DELETE action or trigger write
 * reaches a table A holds rows of, so B waits for A by table; C, arriving after B, reaches the
 * rows B changes first (p(1), which B deletes, or the key its trigger takes). Each with A holding
 * another row of that table (`other`: PostgreSQL runs B at once, and C follows it) and the same
 * row (`same`: B waits for A, and C for B, or, where C needs no row A holds, C passes both).
 */
export const R15_CASES: readonly StaleWaitCase[] = [
  ...(
    [
      ["NO ACTION, FOR UPDATE", "", "SELECT id FROM c WHERE id = $ FOR UPDATE"],
      ["NO ACTION, DELETE", "", "DELETE FROM c WHERE id = $"],
      ["SET NULL", "ON DELETE SET NULL", "UPDATE c SET v = 1 WHERE id = $"],
      ["CASCADE", "ON DELETE CASCADE", "SELECT id FROM c WHERE id = $ FOR NO KEY UPDATE"],
    ] as const
  ).flatMap(([name, action, held]) =>
    (["other", "same"] as const).map((row): StaleWaitCase => ({
      id: `fired/${name}, ${row} row`,
      // Other: A holds c(6), and p(1) has no child (NO ACTION) or c(5). Same: A holds c(5),
      // p(1)'s child.
      setup: firedParent(action, action !== "" || row === "same"),
      a: [held.replace("$", row === "same" ? "5" : "6")],
      b: FIRED_WAITERS,
      state: FIRED_STATE,
    })),
  ),
  // C inserts the parent key B's waiting DELETE deletes: PostgreSQL's unique index queues it
  // behind B.
  ...(["other", "same"] as const).map((row): StaleWaitCase => ({
    id: `fired/INSERT of the key B deletes, ${row} row`,
    setup: firedParent("", row === "same"),
    a: [`SELECT id FROM c WHERE id = ${row === "same" ? "5" : "6"} FOR UPDATE`],
    b: ["DELETE FROM p WHERE id = 1 RETURNING id", "INSERT INTO p VALUES (1) RETURNING id"],
    state: FIRED_STATE,
  })),
  // Control: B waits for A's NO KEY UPDATE of p(1) itself, and C's FOR KEY SHARE of p(1) does
  // not conflict with it: PostgreSQL runs C at once, ahead of B.
  {
    id: "fired/control: C's check passes B waiting for A's row",
    setup: firedParent("", false),
    a: ["SELECT id FROM p WHERE id = 1 FOR NO KEY UPDATE"],
    b: FIRED_WAITERS,
    state: FIRED_STATE,
  },
  // B's trigger sets p(1).n = 5 (n unique), and C inserts n = 5.
  {
    id: "fired/trigger key, other row locked",
    ...firedTrigger,
    a: ["SELECT id FROM p WHERE id = 2 FOR UPDATE"],
  },
  {
    id: "fired/trigger key, other row updated",
    ...firedTrigger,
    a: ["UPDATE p SET n = 101 WHERE id = 2"],
  },
  {
    id: "fired/trigger key, same row",
    ...firedTrigger,
    a: ["SELECT id FROM p WHERE id = 1 FOR UPDATE"],
  }, // #69 r14 review P3 (owned names): a DROP SEQUENCE of another name than the one W1's serial
  // column owns is answered at once, as PostgreSQL answers it (42P01, or the IF EXISTS skip).
  ...(["DROP SEQUENCE nothere", "DROP SEQUENCE IF EXISTS nothere"] as const).map(
    (drop): StaleWaitCase => ({
      id: `owned/${drop} behind a run-at-once serial CREATE TABLE`,
      setup: GATE,
      a: ["INSERT INTO gate VALUES (1)"],
      b: ["CREATE TABLE t3 (id serial PRIMARY KEY)", drop],
      state: "SELECT CAST(count(*) AS integer) FROM t3",
    }),
  ),
  // #69 r14 review P3 (evidence, M1): A's locking read spelled after a comment, which `parseAny`
  // does not see as a query: B's key UPDATE waits for A's row, and C's INSERT of key 2 goes first.
  ...(
    [
      ["block", "/* A locks */ SELECT id FROM p WHERE id = 1 FOR UPDATE"],
      ["line", "-- A locks\nSELECT id FROM p WHERE id = 1 FOR UPDATE"],
    ] as const
  ).map(([name, read]): StaleWaitCase => ({
    id: `comment/A's locking read after a ${name} comment`,
    setup: ["CREATE TABLE p (id integer PRIMARY KEY, v integer)", "INSERT INTO p VALUES (1, 0)"],
    a: [read],
    b: [
      "UPDATE p SET id = 2 WHERE id = 1 RETURNING id",
      "INSERT INTO p VALUES (2, 9) RETURNING id",
    ],
    state: "SELECT * FROM p ORDER BY id",
  })),
  // #69 r14 review P3 (deadlocks): B waits for A's row (its trigger's UPDATE of p(1), or its
  // parent DELETE's NO ACTION check of c(5)), and A then waits for B's (the t key B inserted, or
  // the p(1) B deleted). PostgreSQL aborts B with 40P01; next/ runs B after A
  // (ROW_LOCK_DEADLOCK_SERIAL).
  {
    id: "deadlock/A locks p(1); B's trigger updates p(1); A inserts B's t key",
    setup: [
      "CREATE TABLE p (id integer PRIMARY KEY, n integer)",
      "CREATE TABLE t (id integer PRIMARY KEY)",
      "INSERT INTO p VALUES (1, 0)",
      "CREATE TRIGGER bump AFTER INSERT ON t FOR EACH ROW BEGIN UPDATE p SET n = n + 1 WHERE id = 1; END",
    ],
    pgSetup: [
      "CREATE TABLE p (id integer PRIMARY KEY, n integer)",
      "CREATE TABLE t (id integer PRIMARY KEY)",
      "INSERT INTO p VALUES (1, 0)",
      "CREATE FUNCTION bump() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN UPDATE p SET n = n + 1 WHERE id = 1; RETURN NULL; END $$",
      "CREATE TRIGGER bump AFTER INSERT ON t FOR EACH ROW EXECUTE FUNCTION bump()",
    ],
    a: ["SELECT id FROM p WHERE id = 1 FOR UPDATE"],
    b: ["INSERT INTO t VALUES (1)"],
    afterArrival: ["INSERT INTO t VALUES (1)"],
    state: "SELECT p.id, p.n, t.id AS t FROM p FULL JOIN t ON t.id = p.id ORDER BY 1, 3",
  },
  {
    id: "deadlock/A locks c(5); B deletes p(1), its check reads c(5); A moves p(1)",
    setup: [
      "CREATE TABLE p (id integer PRIMARY KEY)",
      "CREATE TABLE c (id integer PRIMARY KEY, pid integer REFERENCES p (id))",
      "INSERT INTO p VALUES (1), (2)",
      "INSERT INTO c VALUES (5, 1), (6, 2)",
    ],
    a: ["SELECT id FROM c WHERE id = 5 FOR UPDATE"],
    b: ["DELETE FROM p WHERE id = 1 RETURNING id"],
    afterArrival: ["DELETE FROM c WHERE id = 5", "UPDATE p SET id = 3 WHERE id = 1"],
    state: "SELECT p.id, c.id AS child FROM p FULL JOIN c ON c.pid = p.id ORDER BY 1, 2",
  },
];

/** p(1) has no child; p(2) has c(6). c references p with NO ACTION. */
const PC = [
  "CREATE TABLE p (id integer PRIMARY KEY, v integer)",
  "CREATE TABLE c (id integer PRIMARY KEY, pid integer REFERENCES p (id), v integer)",
  "INSERT INTO p VALUES (1, 0), (2, 0)",
  "INSERT INTO c VALUES (6, 2, 0)",
];
const PC_STATE = "SELECT p.id, p.v, c.id AS child FROM p FULL JOIN c ON c.pid = p.id ORDER BY 1, 3";
/** g(1) and g(2); p references g ON DELETE CASCADE; c references p (NO ACTION). */
const GPC = [
  "CREATE TABLE g (id integer PRIMARY KEY)",
  "CREATE TABLE p (id integer PRIMARY KEY, gid integer REFERENCES g (id) ON DELETE CASCADE, v integer)",
  "CREATE TABLE c (id integer PRIMARY KEY, pid integer REFERENCES p (id), v integer)",
  "INSERT INTO g VALUES (1), (2)",
  "INSERT INTO p VALUES (1, 1, 0), (2, 2, 0)",
  "INSERT INTO c VALUES (6, 2, 0)",
];
/** t's AFTER INSERT trigger moves p(1)'s unique n from 5 to 6, freeing 5. */
const FREE = [
  "CREATE TABLE p (id integer PRIMARY KEY, n integer UNIQUE)",
  "CREATE TABLE t (id integer PRIMARY KEY)",
  "INSERT INTO p VALUES (1, 5), (2, 100)",
];
const FREE_BODY = "UPDATE p SET n = 6 WHERE id = 1";
/** p(1) has c1(5) and c2(8), both ON DELETE CASCADE; `first`'s foreign key is created first, and
 * PostgreSQL fires its action first (RI_ConstraintTrigger_a_<oid>, by name). */
const twoChildren = (first: "c1" | "c2") => {
  const c1 =
    "CREATE TABLE c1 (id integer PRIMARY KEY, pid integer REFERENCES p (id) ON DELETE CASCADE)";
  const c2 =
    "CREATE TABLE c2 (id integer PRIMARY KEY, pid integer REFERENCES p (id) ON DELETE CASCADE, v integer)";
  return [
    "CREATE TABLE p (id integer PRIMARY KEY)",
    ...(first === "c1" ? [c1, c2] : [c2, c1]),
    "INSERT INTO p VALUES (1), (2)",
    "INSERT INTO c1 VALUES (5, 1)",
    "INSERT INTO c2 VALUES (8, 1, 0)",
  ];
};
const DEADLOCK_BODY = "UPDATE p SET n = n + 1 WHERE id = 1";
const DEADLOCK = [
  "CREATE TABLE p (id integer PRIMARY KEY, n integer)",
  "CREATE TABLE t (id integer PRIMARY KEY)",
  "INSERT INTO p VALUES (1, 0)",
];
const other = (row: "other" | "same", same: string, another: string) =>
  row === "same" ? same : another;

/**
 * #69 r15 review (P1 2 and its P3s), recorded from the review's probes. Each with A holding another
 * row of the table the waiter B writes (`other`) and the same row (`same`):
 * * - held/…: B's DELETE of p(1), its own or its cascade's, waits for A by table; C,
 *   arriving after it, inserts a child of p(1) or p(1) again. With another row, PostgreSQL runs B
 *   at once and C after it.
 * - frees/…: B's action or trigger frees a key A's row holds (c(5), or p(1)'s n = 5); C inserts it.
 * - order/…: B's cascade reaches c1 first or c2 first; A holds c1(5); C moves c2(8).
 * - owned/…: W1's serial column takes the name t3_id_seq1, as t3_id_seq is W0's; W2 drops it.
 * - deadlock/…, waits 1.5 s: A's write comes after deadlock_timeout (1 s) from B's wait.
 * - comment/…, C reads p: A's locking read spelled after a comment holds B behind it, so C, which
 *   reads p and PostgreSQL runs at once, reads it before B's key UPDATE.
 */
export const R16_CASES: readonly StaleWaitCase[] = [
  {
    id: "held/A inserts c(9) under p(2); B deletes p(1); C inserts c(7) under p(1)",
    setup: PC,
    a: ["INSERT INTO c VALUES (9, 2, 0)"],
    b: ["DELETE FROM p WHERE id = 1 RETURNING id", "INSERT INTO c VALUES (7, 1, 0) RETURNING id"],
    state: PC_STATE,
  },
  ...(["other", "same"] as const).flatMap((row): StaleWaitCase[] => [
    {
      id: `held/A updates p(${other(row, "1", "2")}).v; B deletes p(1); C inserts c(7) under p(1)`,
      setup: PC,
      a: [`UPDATE p SET v = 1 WHERE id = ${other(row, "1", "2")}`],
      b: ["DELETE FROM p WHERE id = 1 RETURNING id", "INSERT INTO c VALUES (7, 1, 0) RETURNING id"],
      state: PC_STATE,
    },
    {
      id: `held/A locks p(${other(row, "1", "2")}) FOR NO KEY UPDATE; B deletes p(1); C inserts p(1) again`,
      setup: PC,
      a: [`SELECT id FROM p WHERE id = ${other(row, "1", "2")} FOR NO KEY UPDATE`],
      b: ["DELETE FROM p WHERE id = 1 RETURNING id", "INSERT INTO p VALUES (1, 9) RETURNING id"],
      state: PC_STATE,
    },
    {
      id: `held/A locks p(${other(row, "1", "2")}) FOR NO KEY UPDATE; B deletes g(1), cascading to p(1); C inserts c(7) under p(1)`,
      setup: GPC,
      a: [`SELECT id FROM p WHERE id = ${other(row, "1", "2")} FOR NO KEY UPDATE`],
      b: ["DELETE FROM g WHERE id = 1 RETURNING id", "INSERT INTO c VALUES (7, 1, 0) RETURNING id"],
      state: PC_STATE,
    },
    {
      id: `frees/A locks c(${other(row, "5", "6")}) FOR UPDATE; B deletes p(1), cascading to c(5); C inserts c(5) under p(2)`,
      setup: firedParent("ON DELETE CASCADE", true),
      a: [`SELECT id FROM c WHERE id = ${other(row, "5", "6")} FOR UPDATE`],
      b: ["DELETE FROM p WHERE id = 1 RETURNING id", "INSERT INTO c VALUES (5, 2, 0) RETURNING id"],
      state: FIRED_STATE,
    },
    {
      id: `frees/A locks p(${other(row, "1", "2")}) FOR UPDATE; B's trigger moves p(1).n from 5 to 6; C inserts p(3) with n = 5`,
      setup: [
        ...FREE,
        `CREATE TRIGGER bump AFTER INSERT ON t FOR EACH ROW BEGIN ${FREE_BODY}; END`,
      ],
      pgSetup: [
        ...FREE,
        `CREATE FUNCTION bump() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN ${FREE_BODY}; RETURN NULL; END $$`,
        "CREATE TRIGGER bump AFTER INSERT ON t FOR EACH ROW EXECUTE FUNCTION bump()",
      ],
      a: [`SELECT id FROM p WHERE id = ${other(row, "1", "2")} FOR UPDATE`],
      b: ["INSERT INTO t VALUES (1)", "INSERT INTO p VALUES (3, 5) RETURNING id"],
      state: firedTrigger.state,
    },
  ]),
  ...(["c1", "c2"] as const).map((first): StaleWaitCase => ({
    id: `order/A locks c1(5); B deletes p(1), cascading to c1 and c2 (${first}'s foreign key first); C moves c2(8) to p(2)`,
    setup: twoChildren(first),
    a: ["SELECT id FROM c1 WHERE id = 5 FOR UPDATE"],
    b: [
      "DELETE FROM p WHERE id = 1 RETURNING id",
      "UPDATE c2 SET pid = 2 WHERE id = 8 RETURNING id",
    ],
    state:
      "SELECT id, 0 AS t FROM p UNION ALL SELECT id, 1 FROM c1 UNION ALL SELECT id, pid + 10 FROM c2 ORDER BY 2, 1",
  })),
  ...(["DROP SEQUENCE t3_id_seq1", "DROP SEQUENCE IF EXISTS t3_id_seq1"] as const).map(
    (drop): StaleWaitCase => ({
      id: `owned/W0 creates t3_id_seq; W1 creates t3 (id serial); W2 ${drop}`,
      setup: GATE,
      a: ["INSERT INTO gate VALUES (1)"],
      b: ["CREATE SEQUENCE t3_id_seq", "CREATE TABLE t3 (id serial PRIMARY KEY)", drop],
      state: "SELECT CAST(count(*) AS integer) FROM t3",
    }),
  ),
  {
    id: "deadlock/A locks p(1); B's trigger updates p(1); A waits 1.5 s, then inserts B's t key",
    setup: [
      ...DEADLOCK,
      `CREATE TRIGGER bump AFTER INSERT ON t FOR EACH ROW BEGIN ${DEADLOCK_BODY}; END`,
    ],
    pgSetup: [
      ...DEADLOCK,
      `CREATE FUNCTION bump() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN ${DEADLOCK_BODY}; RETURN NULL; END $$`,
      "CREATE TRIGGER bump AFTER INSERT ON t FOR EACH ROW EXECUTE FUNCTION bump()",
    ],
    a: ["SELECT id FROM p WHERE id = 1 FOR UPDATE"],
    b: ["INSERT INTO t VALUES (1)"],
    afterArrival: ["INSERT INTO t VALUES (1)"],
    pgAfterArrival: ["SELECT pg_sleep(1.5)", "INSERT INTO t VALUES (1)"],
    state: "SELECT p.id, p.n, t.id AS t FROM p FULL JOIN t ON t.id = p.id ORDER BY 1, 3",
  },
  ...(
    [
      ["block", "/* A locks */ SELECT id FROM p WHERE id = 1 FOR UPDATE"],
      ["line", "-- A locks\nSELECT id FROM p WHERE id = 1 FOR UPDATE"],
    ] as const
  ).map(([name, read]): StaleWaitCase => ({
    id: `comment/A's locking read after a ${name} comment; C reads p`,
    setup: [
      "CREATE TABLE p (id integer PRIMARY KEY, v integer)",
      "CREATE TABLE q (n integer)",
      "INSERT INTO p VALUES (1, 0)",
    ],
    a: [read],
    b: [
      "UPDATE p SET id = 2 WHERE id = 1 RETURNING id",
      "INSERT INTO q SELECT CAST(count(*) AS integer) FROM p WHERE id = 2 RETURNING n",
    ],
    state: "SELECT id, 0 AS t FROM p UNION ALL SELECT n, 1 FROM q ORDER BY 2, 1",
  })),
];

/**
 * The #69 r16 review's P1 histories (its probes16-scripts.ts). A holds u's row 1; B's write waits
 * for it; C's, which PostgreSQL runs at once, writes what B's scan or subquery reads (`phantom/`,
 * `subquery/`), or copies the row A and B change (`copy/`). PostgreSQL's B finds only rows
 * committed when it began, and its subqueries read that snapshot (READ COMMITTED; EvalPlanQual
 * re-checks only a target row another writer changed). `control/`: C writes a table B does not
 * read. And the owned sequence name a writer ahead takes by its own serial column (`owned2/`).
 */
const PU = ["CREATE TABLE u (id integer PRIMARY KEY, k integer)", "INSERT INTO u VALUES (1, 0)"];
const PUX = [
  ...PU,
  "CREATE TABLE x (id integer PRIMARY KEY, v integer)",
  "INSERT INTO x VALUES (1, 1)",
];
const PU_STATE = "SELECT id, k FROM u ORDER BY id";
const PUX_STATE = "SELECT 0 AS r, id, k FROM u UNION ALL SELECT 1, id, v FROM x ORDER BY 1, 2";
const PU_HOLDERS = [
  ["A updates u(1)", "UPDATE u SET k = 1 WHERE id = 1"],
  ["A locks u(1) FOR UPDATE", "SELECT id FROM u WHERE id = 1 FOR UPDATE"],
  ["A locks u(1) FOR NO KEY UPDATE", "SELECT id FROM u WHERE id = 1 FOR NO KEY UPDATE"],
] as const;
export const R17_CASES: readonly StaleWaitCase[] = [
  ...PU_HOLDERS.flatMap(([holder, a]): StaleWaitCase[] => [
    ...(
      [
        ["UPDATE u SET k = k + 10", "UPDATE u SET k = k + 10"],
        ["UPDATE u SET k = k + 10 WHERE k >= 0", "UPDATE u SET k = k + 10 WHERE k >= 0"],
        ["DELETE FROM u WHERE k >= 0", "DELETE FROM u WHERE k >= 0"],
      ] as const
    ).map(([name, b]): StaleWaitCase => ({
      id: `phantom/${holder}; B: ${name}; C inserts u(2)`,
      setup: PU,
      a: [a],
      b: [b, "INSERT INTO u VALUES (2, 0)"],
      state: PU_STATE,
    })),
    ...(
      [
        // A subquery in WHERE (next/ refuses one in SET, 0A000, with no one waiting).
        [
          "UPDATE u(1) WHERE NOT EXISTS (SELECT FROM x WHERE id = 2); C inserts x(2)",
          "UPDATE u SET k = k + 10 WHERE id = 1 AND NOT EXISTS (SELECT 1 FROM x WHERE id = 2)",
          "INSERT INTO x VALUES (2, 1)",
        ],
        [
          "UPDATE u(1) WHERE EXISTS (SELECT FROM x WHERE v = 50); C updates x(1)",
          "UPDATE u SET k = k + 10 WHERE id = 1 AND EXISTS (SELECT 1 FROM x WHERE v = 50)",
          "UPDATE x SET v = 50 WHERE id = 1",
        ],
        [
          "DELETE u(1) WHERE EXISTS (SELECT FROM x WHERE id = 2); C inserts x(2)",
          "DELETE FROM u WHERE id = 1 AND EXISTS (SELECT 1 FROM x WHERE id = 2)",
          "INSERT INTO x VALUES (2, 1)",
        ],
      ] as const
    ).map(([name, b, c]): StaleWaitCase => ({
      id: `subquery/${holder}; B: ${name}`,
      setup: PUX,
      a: [a],
      b: [b, c],
      state: PUX_STATE,
    })),
    {
      id: `control/${holder}; B: UPDATE u(1) SET k = k + 10; C inserts x(2)`,
      setup: PUX,
      a: [a],
      b: ["UPDATE u SET k = k + 10 WHERE id = 1", "INSERT INTO x VALUES (2, 1)"],
      state: PUX_STATE,
    },
  ]),
  {
    id: "copy/A: UPDATE u(1) SET k = k + 1; B: SET k = k - 1; C copies u(1) into x",
    setup: PUX,
    a: ["UPDATE u SET k = k + 1 WHERE id = 1"],
    b: ["UPDATE u SET k = k - 1 WHERE id = 1", "INSERT INTO x SELECT 3, k FROM u WHERE id = 1"],
    state: PUX_STATE,
  },
  {
    id: "copy/A: UPDATE u(1) SET k = k + 1; B: SET k = k - 1; C copies u(1) into u",
    setup: PU,
    a: ["UPDATE u SET k = k + 1 WHERE id = 1"],
    b: ["UPDATE u SET k = k - 1 WHERE id = 1", "INSERT INTO u SELECT 3, k FROM u WHERE id = 1"],
    state: PU_STATE,
  },
  ...(
    [
      "DROP SEQUENCE a_b_c_seq1",
      "DROP SEQUENCE IF EXISTS a_b_c_seq1",
      "DROP SEQUENCE a_b_c_seq",
    ] as const
  ).map((drop): StaleWaitCase => ({
    id: `owned2/W0 creates a (b_c serial); W1 creates a_b (c serial); W2 ${drop}`,
    setup: ["CREATE TABLE k (id integer PRIMARY KEY)", "INSERT INTO k VALUES (1)"],
    a: ["UPDATE k SET id = 2 WHERE id = 1"],
    b: ["CREATE TABLE a (b_c serial)", "CREATE TABLE a_b (c serial)", drop],
    // next/ refuses scalar subqueries in a select list (0A000).
    state:
      "SELECT 0 AS r, CAST(count(*) AS integer) FROM a UNION ALL SELECT 1, CAST(count(*) AS integer) FROM a_b ORDER BY 1",
  })),
];

/**
 * The #69 r17 review's P1s. `heldcreator/`: A changes u(1), B waits for it, and C, which
 * PostgreSQL runs at once (AccessShare on u, no row lock), creates a relation from u; D then
 * names that relation. `trigbody/`: C's INSERT into t fires a trigger whose body reads u, which A
 * changed and B waits to change back. PostgreSQL's C reads u as committed before A.
 */
const HELD_STATE = "SELECT 0 AS r, id, k FROM u UNION ALL SELECT 1, id, k FROM y ORDER BY 1, 2";
const TB = [
  ...PU,
  "CREATE TABLE t (id integer PRIMARY KEY)",
  "CREATE TABLE log (id integer, v integer)",
  "CREATE TABLE audit (id integer PRIMARY KEY, n integer)",
  "INSERT INTO audit VALUES (1, 0)",
];
export const R18_CASES: readonly StaleWaitCase[] = [
  ...(
    [
      [
        "C: CREATE TABLE y AS SELECT FROM u; D inserts into y",
        "CREATE TABLE y AS SELECT id, k FROM u",
        "INSERT INTO y VALUES (5, 5)",
        HELD_STATE,
      ],
      [
        "C: CREATE TABLE y AS SELECT FROM u; D: CREATE TABLE y",
        "CREATE TABLE y AS SELECT id, k FROM u",
        "CREATE TABLE y (id integer)",
        HELD_STATE,
      ],
      [
        "C: CREATE TABLE y AS SELECT FROM u; D: DROP TABLE IF EXISTS y",
        "CREATE TABLE y AS SELECT id, k FROM u",
        "DROP TABLE IF EXISTS y",
        HELD_STATE,
      ],
      [
        "C: CREATE VIEW v AS SELECT FROM u; D: DROP VIEW v",
        "CREATE VIEW v AS SELECT id, k FROM u",
        "DROP VIEW v",
        "SELECT 0 AS r, id, k FROM u UNION ALL SELECT 1, id, k FROM v ORDER BY 1, 2",
      ],
      // A read of what C created (SINGLE_WRITER_READ_BEFORE_QUEUED_WRITE).
      [
        "C: CREATE TABLE y AS SELECT FROM u; D reads y",
        "CREATE TABLE y AS SELECT id, k FROM u",
        "SELECT id, k FROM y ORDER BY id",
        HELD_STATE,
      ],
      [
        "C: CREATE VIEW v AS SELECT FROM u; D reads v",
        "CREATE VIEW v AS SELECT id, k FROM u",
        "SELECT id, k FROM v ORDER BY id",
        "SELECT 0 AS r, id, k FROM u UNION ALL SELECT 1, id, k FROM v ORDER BY 1, 2",
      ],
      [
        "C: CREATE TABLE y AS SELECT FROM x (control)",
        "CREATE TABLE y AS SELECT id, v AS k FROM x",
        "INSERT INTO y VALUES (5, 5)",
        HELD_STATE,
      ],
    ] as const
  ).map(([label, c, d, state]): StaleWaitCase => ({
    id: `heldcreator/A updates u(1); B: UPDATE u(1) SET k = k + 10; ${label}`,
    setup: PUX,
    a: ["UPDATE u SET k = 1 WHERE id = 1"],
    b: ["UPDATE u SET k = k + 10 WHERE id = 1", c, d],
    state,
  })),
  ...(
    [
      // next/'s trigger bodies read other tables through subqueries in WHERE; a scalar subquery
      // (an init-plan input) and INSERT … SELECT or UPDATE … FROM bodies are refused (0A000,
      // 42601) with no one waiting.
      [
        "UPDATE audit … WHERE EXISTS (SELECT FROM u WHERE k = 0)",
        "UPDATE audit SET n = n + 1 WHERE id = 1 AND EXISTS (SELECT 1 FROM u WHERE k = 0)",
      ],
      [
        "UPDATE audit … WHERE id IN (SELECT id FROM u WHERE k = 0)",
        "UPDATE audit SET n = n + 1 WHERE id IN (SELECT id FROM u WHERE k = 0)",
      ],
      [
        "UPDATE audit … WHERE EXISTS (SELECT FROM u JOIN audit)",
        "UPDATE audit SET n = n + 1 WHERE id = 1 AND EXISTS (SELECT 1 FROM u JOIN audit a2 ON a2.id = u.id WHERE u.k = 0)",
      ],
    ] as const
  ).map(([label, body]): StaleWaitCase => ({
    id: `trigbody/A: UPDATE u(1) SET k = k + 1; B: SET k = k - 1; C inserts t, its trigger runs ${label}`,
    setup: [...TB, `CREATE TRIGGER tb AFTER INSERT ON t FOR EACH ROW BEGIN ${body}; END`],
    pgSetup: [
      ...TB,
      `CREATE FUNCTION tbf() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN ${body}; RETURN NULL; END $$`,
      "CREATE TRIGGER tb AFTER INSERT ON t FOR EACH ROW EXECUTE FUNCTION tbf()",
    ],
    a: ["UPDATE u SET k = k + 1 WHERE id = 1"],
    b: ["UPDATE u SET k = k - 1 WHERE id = 1", "INSERT INTO t VALUES (1)"],
    state:
      "SELECT 0 AS r, id, k FROM u UNION ALL SELECT 1, id, v FROM log UNION ALL SELECT 2, id, n FROM audit ORDER BY 1, 2, 3",
  })),
];
