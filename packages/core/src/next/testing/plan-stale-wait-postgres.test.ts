/**
 * Writes and DDL that arrive while connection A's transaction holds the writer turn, against
 * PostgreSQL 18.3's own answers: 55 cases, each ended by COMMIT and by ROLLBACK, run through the
 * owner protocol and compared with traces recorded from independent PostgreSQL backends
 * (`plan-stale-wait-postgres.json`, the #69 r6 review's live runs; this machine has no
 * PostgreSQL server, so they are frozen here).
 *
 * Law (lead ruling 2026-11-30; owner/locks.ts): PostgreSQL resolves every name against the
 * committed catalog when the statement arrives. A name not visible then is answered at once
 * (42P01, 42704, 42883, or the IF EXISTS skip), and so is a name already taken (42P07, or the IF
 * NOT EXISTS skip). A visible relation whose lock conflicts with one A holds makes it wait, and
 * once the lock is granted it resolves again against the catalog A left. Otherwise it runs at once
 * on the catalog it arrived to.
 *
 * Each trace is the phase of every waiter (`early`: answered while A was open; `wait`: still
 * waiting when A ended, for PostgreSQL a reported blocker, for next/ queued for the writer turn),
 * its answer (rows or SQLSTATE), and a final probe. next/ must give PostgreSQL's trace, except
 * where `EXPECTED` names a declared divergence or a parity gap and gives next/'s trace instead:
 * a change that makes next/ match, or moves it further, fails here and is noticed.
 */
import { expect, it } from "vitest";
import { chunkReads } from "../exec/scan.js";
import { createLowerer } from "../lower/create.js";
import { ProtocolClient } from "../owner/client.js";
import { composeEngine } from "../owner/compose.js";
import { OwnerServer } from "../owner/server.js";
import { MemorySpillService } from "../spill/memory-spill.js";
import { Harness } from "../write/test-support.js";
import recorded from "./plan-stale-wait-postgres.json" with { type: "json" };
import {
  FK_CREATION_ORDER,
  ROW_LOCKS_BY_TABLE,
  ROW_LOCK_DEADLOCK_SERIAL,
  ROW_LOCK_SOURCES,
  WAITING_WRITE_RUNS_AFTER_HOLDER,
  SINGLE_WRITER_READS_HOLDER_COMMIT,
  SINGLE_WRITER_READ_BEFORE_QUEUED_WRITE,
  SINGLE_WRITER_TURN_WAIT,
  WAITING_CREATOR_RACE,
} from "./divergences.js";
import {
  R8_CASES,
  R10_CASES,
  R11_CASES,
  R12_CASES,
  R13_CASES,
  R14_CASES,
  R15_CASES,
  R16_CASES,
  R17_CASES,
  R18_CASES,
} from "./plan-stale-wait-postgres-r8.test-support.js";

interface Trace {
  readonly phase: readonly string[];
  readonly answers: readonly string[];
  readonly state: string;
}
type Outcome = Trace | { readonly setupError: string };

const T = "CREATE TABLE t (id integer PRIMARY KEY, k integer)";
const U = "CREATE TABLE u (id integer PRIMARY KEY)";
const IX = "CREATE INDEX t_k ON t(k)";
const CHANGE = "ALTER TABLE t ADD COLUMN z integer";
const BASE = [T, "INSERT INTO t VALUES (1,1)"];
const SELECT = "SELECT * FROM t ORDER BY id";
const VIEW = "CREATE VIEW vv AS SELECT k FROM t";
const TRIGGER =
  "CREATE TRIGGER tt AFTER INSERT ON t FOR EACH ROW BEGIN UPDATE audit SET n = n + 1 WHERE id = 1; END";
const AUDIT = [
  "CREATE TABLE audit (id integer PRIMARY KEY, n integer)",
  "INSERT INTO audit VALUES (1,0)",
];

interface Case {
  readonly id: string;
  readonly setup: readonly string[];
  readonly a: readonly string[];
  readonly b: readonly string[];
  readonly state: string;
  readonly post?: readonly string[];
  /** Run on A once every waiter arrived (the #69 r7 review's later-holder cases). */
  readonly afterArrival?: readonly string[];
  /** The ends recorded (`StaleWaitCase.ends`). Default: both. */
  readonly ends?: readonly End[];
}
const CASES: Case[] = [];
function add(
  id: string,
  setup: readonly string[],
  a: readonly string[],
  b: string | readonly string[],
  state = SELECT,
  post?: readonly string[],
): void {
  CASES.push({
    id,
    setup: [...BASE, ...setup],
    a,
    b: typeof b === "string" ? [b] : b,
    state,
    ...(post === undefined ? {} : { post }),
  });
}
add("source-ctas", [U], ["ALTER TABLE t DROP COLUMN k"], "CREATE TABLE u AS SELECT k FROM t");
add("source-view", [U], ["ALTER TABLE t DROP COLUMN k"], "CREATE VIEW u AS SELECT k FROM t");
add(
  "source-freed",
  [U],
  [CHANGE, "DROP TABLE u"],
  "CREATE TABLE u AS SELECT id FROM t",
  "SELECT * FROM u",
);
add(
  "index-dml",
  [U],
  ["UPDATE t SET k=2", "DROP TABLE u"],
  "CREATE INDEX u ON t(k)",
  "SELECT * FROM u",
);
add(
  "index-compatible",
  [U],
  ["CREATE INDEX other_ix ON t(id)", "DROP TABLE u"],
  "CREATE INDEX u ON t(k)",
);
add("late-source", [], [CHANGE, U], "INSERT INTO t (id,k) SELECT id,id FROM u");
add("new-target", [], [U], "INSERT INTO u VALUES(1)");
add("two-creators", [], [U], U, "SELECT * FROM u");
add("two-index-creators", [], [IX], IX);
add(
  "if-exists-table",
  [U],
  ["DROP TABLE u"],
  "CREATE TABLE IF NOT EXISTS u (alt integer)",
  "SELECT * FROM u",
);
add(
  "if-exists-ctas",
  [U],
  ["DROP TABLE u"],
  "CREATE TABLE IF NOT EXISTS u AS SELECT id FROM t",
  "SELECT * FROM u",
);
add("if-exists-other-kind", [IX], [], "CREATE TABLE IF NOT EXISTS t_k AS SELECT id FROM t");
add(
  "replace-wrong-kind",
  [U],
  ["DROP TABLE u"],
  "CREATE OR REPLACE VIEW u AS SELECT id FROM t",
  "SELECT * FROM u",
);
add(
  "replace-existing",
  [VIEW],
  ["DROP VIEW vv"],
  "CREATE OR REPLACE VIEW vv AS SELECT k FROM t",
  "SELECT * FROM vv",
);
add("drop-missing-index", [], [IX], "DROP INDEX t_k");
add("drop-new-seq", [], ["CREATE SEQUENCE sq"], "DROP SEQUENCE sq");
add(
  "sequence-name",
  ["CREATE SEQUENCE sq"],
  ["DROP SEQUENCE sq"],
  "CREATE TABLE sq AS SELECT id FROM t",
);
add("rename-column", [], ["ALTER TABLE t RENAME COLUMN k TO z"], "UPDATE t SET z=11 WHERE id=1");
add("rename-table", [U], ["ALTER TABLE u RENAME TO v"], "CREATE TABLE u (j integer)");
add(
  "constraint-add",
  [],
  ["ALTER TABLE t ADD CONSTRAINT positive CHECK(k>0)"],
  "ALTER TABLE t DROP CONSTRAINT positive",
);
add(
  "constraint-drop",
  ["ALTER TABLE t ADD CONSTRAINT positive CHECK(k>0)"],
  ["ALTER TABLE t DROP CONSTRAINT positive"],
  "ALTER TABLE t ADD CONSTRAINT positive CHECK(k>0)",
);
add(
  "fk",
  [],
  ["CREATE UNIQUE INDEX t_k ON t(k)"],
  "CREATE TABLE child (id integer PRIMARY KEY, kk integer REFERENCES t(k))",
);
add("truncate", [], [CHANGE], "TRUNCATE TABLE t");
add("truncate-dml", [U], ["TRUNCATE TABLE t", "DROP TABLE u"], "CREATE INDEX u ON t(k)");
add("idx-same", [IX], ["DROP INDEX t_k"], IX);
add("idx-other", [IX, U], ["DROP INDEX t_k"], "CREATE INDEX t_k ON u(id)");
add("view-dependent", [VIEW], ["DROP VIEW vv"], "ALTER TABLE t DROP COLUMN k");
add("index-dependent", [IX], ["DROP INDEX t_k"], "ALTER TABLE t DROP COLUMN k");
add("trigger", AUDIT, [TRIGGER], "DROP TRIGGER tt", "SELECT n FROM audit", [
  "INSERT INTO t VALUES(2,2)",
]);
add("taken", [U], ["DROP TABLE u"], U);
add("declared", [U], [CHANGE], ["DROP TABLE u", U], "SELECT * FROM u");
add("declared-twice", [U], [CHANGE], ["DROP TABLE u", U, U], "SELECT * FROM u");
add("queued-create", [], [CHANGE], [U, "INSERT INTO u VALUES(1)"], "SELECT * FROM u");
add("insert", [], [CHANGE], "INSERT INTO t(id,z) VALUES(2,2) RETURNING *");
add("update", [], [CHANGE], "UPDATE t SET z=2 RETURNING *");
add("delete", [], [CHANGE], "DELETE FROM t WHERE z IS NULL RETURNING *");
add(
  "merge",
  [],
  [CHANGE],
  "MERGE INTO t USING (SELECT 1 AS id) AS s ON t.id=s.id WHEN MATCHED THEN UPDATE SET z=2",
);
add(
  "source-dml-other",
  [U],
  ["UPDATE t SET k=7 WHERE id=1"],
  "INSERT INTO u SELECT k FROM t",
  "SELECT * FROM u",
);
add("qualified", [], [IX], "CREATE INDEX t_k ON public.t(k)");
add(
  "drop-if-exists",
  [],
  [U, "INSERT INTO u VALUES(99)"],
  "DROP TABLE IF EXISTS u",
  "SELECT * FROM u",
);
add("drop-index-if-exists", [], [IX], "DROP INDEX IF EXISTS t_k", "DROP INDEX t_k");
add(
  "drop-sequence-if-exists",
  [],
  ["CREATE SEQUENCE sq"],
  "DROP SEQUENCE IF EXISTS sq",
  "DROP SEQUENCE sq",
);
add(
  "same-index-observe",
  [U],
  ["CREATE INDEX other_ix ON t(id)", "DROP TABLE u"],
  "CREATE INDEX u ON t(k)",
  "DROP INDEX u",
);
add(
  "late-source-row",
  [],
  [CHANGE, U, "INSERT INTO u VALUES(2)"],
  "INSERT INTO t(id,k) SELECT id,id FROM u",
);
add(
  "create-race-if-not-exists",
  [],
  [U],
  "CREATE TABLE IF NOT EXISTS u (alt integer)",
  "SELECT * FROM u",
);
add("qualified-table", [], [], "CREATE TABLE public.u (j integer)");
add("qualified-select", [], [], "SELECT id FROM public.t");
add("abort-control", [], [CHANGE], "INSERT INTO t(id,z) VALUES(3,1)");
add("trigger-after-alter", AUDIT, [CHANGE, TRIGGER], "DROP TRIGGER tt", "SELECT n FROM audit", [
  "INSERT INTO t(id,k) VALUES(2,2)",
]);
add("add-constraint-waiter", [], [CHANGE], "ALTER TABLE t ADD CONSTRAINT positive CHECK(k>0)");
add("drop-constraint-waiter", [], [CHANGE], "ALTER TABLE t DROP CONSTRAINT t_pkey");
add(
  "upsert",
  [],
  ["CREATE UNIQUE INDEX t_k ON t(k)"],
  "INSERT INTO t(id,k) VALUES(2,1) ON CONFLICT (k) DO NOTHING",
);
add(
  "insert-select-returning",
  [],
  [CHANGE],
  "INSERT INTO t(id,k,z) SELECT id+1,k,7 FROM t RETURNING *",
);
add(
  "merge-control",
  [],
  [],
  "MERGE INTO t USING (SELECT 1 AS id) AS s ON t.id=s.id WHEN MATCHED THEN UPDATE SET k=2",
);
add("truncate-control", [], [], "TRUNCATE TABLE t");

// The #69 r7 review's cases (plan-stale-wait-postgres-r8.test-support.ts), as the review ran them.
for (const c of [
  ...R8_CASES,
  ...R10_CASES,
  ...R11_CASES,
  ...R12_CASES,
  ...R13_CASES,
  ...R14_CASES,
  ...R15_CASES,
  ...R16_CASES,
  ...R17_CASES,
  ...R18_CASES,
])
  CASES.push(c);

type End = "COMMIT" | "ROLLBACK";
/**
 * Where next/ gives another trace than PostgreSQL's, and why: a declared divergence
 * (testing/divergences.ts), or SQL next/ does not support yet (each a refusal next/ gives with no
 * one waiting). The trace is next/'s.
 */
const EXPECTED: Record<
  string,
  Partial<Record<End, { readonly why: string; readonly trace: Outcome }>>
> = {};
const expectFor = (id: string, ends: readonly End[], why: string, trace: (end: End) => Outcome) => {
  const entry: Partial<Record<End, { why: string; trace: Outcome }>> = (EXPECTED[id] ??= {});
  for (const end of ends) entry[end] = { why, trace: trace(end) };
};
const BOTH: readonly End[] = ["COMMIT", "ROLLBACK"];
const pgTraces = recorded.traces as Record<string, Partial<Record<End, Trace>>>;
const pg = (id: string, end: End): Trace => {
  const trace = pgTraces[id]?.[end];
  if (trace === undefined) throw new Error(`no PostgreSQL trace for ${id} ${end}`);
  return trace;
};
// Single writer: these run at once on PostgreSQL (no lock of A's conflicts with theirs) and wait
// for next/'s writer turn; their answers and the data they leave are PostgreSQL's.
for (const id of [
  "declared",
  "declared-twice",
  "queued-create",
  "merge-control",
  "truncate-control",
])
  expectFor(id, BOTH, SINGLE_WRITER_TURN_WAIT.id, (end) => ({
    ...pg(id, end),
    phase: pg(id, end).phase.map(() => "wait"),
  }));
// …and the rows it reads are those A committed (PostgreSQL's ran before A ended).
expectFor("source-dml-other", ["COMMIT"], SINGLE_WRITER_READS_HOLDER_COMMIT.id, () => ({
  phase: ["wait"],
  answers: ["[]"],
  state: "[[7]]",
}));
expectFor("source-dml-other", ["ROLLBACK"], SINGLE_WRITER_TURN_WAIT.id, () => ({
  ...pg("source-dml-other", "ROLLBACK"),
  phase: ["wait"],
}));
// Not supported yet, with no one waiting too.
const UNSUPPORTED =
  "unsupported SQL (next-parity-gaps.ts, or refused 42601/0A000 with no one waiting)";
for (const id of ["rename-table", "truncate-dml"])
  expectFor(id, BOTH, UNSUPPORTED, () => ({ setupError: "0A000" }));
for (const id of ["constraint-add", "constraint-drop"])
  expectFor(id, BOTH, UNSUPPORTED, () => ({ setupError: "42601" }));
// A statement next/ cannot parse is answered at once, as PostgreSQL's parser answers one it cannot
// parse (PostgreSQL parses these, so it waits for A's lock where one conflicts).
for (const id of [
  "add-constraint-waiter",
  "drop-constraint-waiter",
  "qualified",
  "qualified-table",
  "qualified-select",
])
  expectFor(id, BOTH, UNSUPPORTED, (end) => ({
    ...pg(id, end),
    phase: ["early"],
    answers: ["42601"],
  }));
expectFor("truncate", BOTH, UNSUPPORTED, (end) => ({
  phase: ["wait"],
  answers: ["0A000"],
  state: end === "COMMIT" ? "[[1,1,null]]" : "[[1,1]]",
}));
expectFor("merge", ["COMMIT"], UNSUPPORTED, () => ({
  phase: ["wait"],
  answers: ["0A000"],
  state: "[[1,1,null]]",
}));
for (const id of ["merge-control", "truncate-control"])
  expectFor(id, BOTH, UNSUPPORTED, () => ({
    phase: ["wait"],
    answers: ["0A000"],
    state: "[[1,1]]",
  }));
// DROP COLUMN of an indexed column (next-parity-gaps.ts "drop-column-dependent-index").
expectFor(
  "index-dependent",
  ["ROLLBACK"],
  "next-parity-gaps.ts drop-column-dependent-index",
  () => ({
    phase: ["wait"],
    answers: ["2BP01"],
    state: "[[1,1]]",
  }),
);

// The #69 r7 review's cases. Run at once on PostgreSQL, they wait for next/'s turn: the same
// answers and data.
for (const id of ["queued-trigger"])
  expectFor(id, BOTH, SINGLE_WRITER_TURN_WAIT.id, (end) => ({
    ...pg(id, end),
    phase: pg(id, end).phase.map(() => "wait"),
  }));
// The second write PostgreSQL ran while A's row lock held the first.
// #69 r15 review P1 (lead ruling for r16 (2)): a write behind a waiting write (B, waiting for a
// row A holds) that deletes rows of a table or changes its keys waits behind B by table, whatever
// key it inserts or checks there. Where PostgreSQL ran it at once, while B still waited for A, and
// it took the key or passed its foreign-key check first, next/ runs B first, and B takes the key
// or deletes the parent: main's answer, the serial order of arrival (ROW_LOCKS_BY_TABLE).
// r15 gave PostgreSQL's answers here by skipping the comparison on a table A holds, which, with A
// on another row of it, let a write pass a waiting DELETE it depends on (`held/…`, neither
// PostgreSQL's data nor main's).
const behindQueued = (
  id: string,
  answers: readonly string[],
  state: string | Record<End, string>,
) =>
  expectFor(id, BOTH, ROW_LOCKS_BY_TABLE.id, (end) => ({
    phase: answers.map(() => "wait"),
    answers: [...answers],
    state: typeof state === "string" ? state : state[end],
  }));
// The INSERT PostgreSQL runs at once (no row of A's is its) takes key 2 before B's UPDATE (#69 r8
// review P2 7); next/'s B takes it.
behindQueued("upsert-updated-row", ["[]", "23505"], { COMMIT: "[[2,6]]", ROLLBACK: "[[2,4]]" });
behindQueued("row-lock-queue", ["[]", "23505"], { COMMIT: "[[2,1]]", ROLLBACK: "[[2,0]]" });
// CREATE UNIQUE INDEX ran at once and failed on the duplicate keys (23505); next/'s on its turn.
expectFor("failed-unique-index-prefix", BOTH, SINGLE_WRITER_TURN_WAIT.id, (end) => ({
  ...pg("failed-unique-index-prefix", end),
  phase: ["wait", "wait", "early"],
}));
// A waiting write runs after A, by name (WAITING_WRITE_RUNS_AFTER_HOLDER, lead ruling 2026-12-01):
// on COMMIT it acts on the u A created, the serial order "A, then the write"; PostgreSQL ran it
// first, on the u A then dropped. On ROLLBACK A replaced nothing: PostgreSQL's data, on the turn.
const afterHolder: Record<string, Outcome> = {
  "replace-target/DROP TABLE u": { phase: ["wait"], answers: ["[]"], state: "42P01" },
  "replace-target/ALTER TABLE u ADD COLUMN k integer": {
    phase: ["wait"],
    answers: ["[]"],
    state: "[[null]]",
  },
  "replace-target/INSERT INTO u VALUES (7)": {
    phase: ["wait"],
    answers: ["[]"],
    state: "[[7],[99]]",
  },
  "replace-target/INSERT INTO u VALUES (7) RETURNING id": {
    phase: ["wait"],
    answers: ["[[7]]"],
    state: "[[7],[99]]",
  },
};
for (const [id, trace] of Object.entries(afterHolder)) {
  expectFor(id, ["COMMIT"], WAITING_WRITE_RUNS_AFTER_HOLDER.id, () => trace);
  expectFor(id, ["ROLLBACK"], SINGLE_WRITER_TURN_WAIT.id, () => ({
    ...pg(id, "ROLLBACK"),
    phase: ["wait"],
  }));
}
// The review's independent-effects cases: on COMMIT next/ leaves what PostgreSQL leaves running A's
// transaction, then the waiting write (`after`, recorded serially on PostgreSQL 18.3 by the review);
// on ROLLBACK, PostgreSQL's own (A changed nothing).
const AFTER_HOLDER_SERIAL: Record<string, { answers: string[]; state: string }> = {
  "independent/added-trigger": { answers: ["[]"], state: "[[1,1],[7,100]]" },
  "independent/audit-both-targets": { answers: ["[]"], state: "[[1]]" },
  "independent/audit-on-gone-target": { answers: ["[]"], state: "[[1,0],[7,100]]" },
  "independent/column-identity": { answers: ["[]"], state: "[[2,7]]" },
  "independent/constraint-on-gone-target": { answers: ["[]"], state: "[[1,0],[7,100]]" },
  "independent/copy-before-replace": { answers: ["[]"], state: "[[1,0],[7,100]]" },
  "independent/copy-from-gone-source": { answers: ["[]"], state: "[[1,0],[3,3],[3,100]]" },
  "independent/replaced-trigger": { answers: ["[]"], state: "[[1,0],[2,100]]" },
};
for (const [id, serial] of Object.entries(AFTER_HOLDER_SERIAL)) {
  expectFor(id, ["COMMIT"], WAITING_WRITE_RUNS_AFTER_HOLDER.id, () => ({
    phase: ["wait"],
    ...serial,
  }));
  expectFor(id, ["ROLLBACK"], SINGLE_WRITER_TURN_WAIT.id, () => ({
    ...pg(id, "ROLLBACK"),
    phase: ["wait"],
  }));
}
// #69 r9 review P1 1: a conditional CREATE behind a waiter PostgreSQL ran at once is decided on
// its turn, on the catalog A left, its query and its name together. On COMMIT next/ gives the
// serial order "A, then the waiters" (A dropped dest and added k = 17): served, and dest holds 17
// (the index exists), as every all-success serial order on PostgreSQL 18.3 does (the review's six
// permutations, review69-r9/kept-ctas.json, kept-index.json). PostgreSQL ran C before A: 42703.
const conditionalAfterHolder: Record<string, string> = {
  "conditional-ctas": "[[17]]",
  "conditional-index": "[]",
};
for (const [id, state] of Object.entries(conditionalAfterHolder)) {
  expectFor(id, ["COMMIT"], WAITING_WRITE_RUNS_AFTER_HOLDER.id, () => ({
    phase: ["wait", "wait"],
    answers: ["[]", "[]"],
    state,
  }));
  expectFor(id, ["ROLLBACK"], SINGLE_WRITER_TURN_WAIT.id, () => ({
    ...pg(id, "ROLLBACK"),
    phase: ["wait", "wait"],
  }));
}
// #69 r10 review P1 2: B's conditional CREATE arrived with dest free; A created dest only after it
// arrived. Decided on its turn, after A (the serial order "A, then B"): on COMMIT B skips and dest
// has A's column a; never 23505, which neither serial order gives. PostgreSQL ran B first (dest has
// b: 42703 for a). On ROLLBACK, PostgreSQL's own, on the turn.
expectFor("later-creator", ["COMMIT"], WAITING_WRITE_RUNS_AFTER_HOLDER.id, () => ({
  phase: ["wait"],
  answers: ["[]"],
  state: "[]",
}));
expectFor("later-creator", ["ROLLBACK"], SINGLE_WRITER_TURN_WAIT.id, () => ({
  ...pg("later-creator", "ROLLBACK"),
  phase: ["wait"],
}));
// #69 r11 review P1: A only looked dest up (DROP … IF EXISTS of a missing relation), so B's
// conditional CREATE is decided on its turn, after A, as `later-creator` is: on COMMIT dest is A's
// and B skips; never 23505. PostgreSQL ran B first (dest has b: 42703 for a).
for (const id of ["phantom-creator/DROP TABLE IF EXISTS", "phantom-creator/DROP VIEW IF EXISTS"]) {
  expectFor(id, ["COMMIT"], WAITING_WRITE_RUNS_AFTER_HOLDER.id, () => ({
    phase: ["wait"],
    answers: ["[]"],
    state: "[]",
  }));
  expectFor(id, ["ROLLBACK"], SINGLE_WRITER_TURN_WAIT.id, () => ({
    ...pg(id, "ROLLBACK"),
    phase: ["wait"],
  }));
}
expectFor("phantom-creator/no later creator", BOTH, SINGLE_WRITER_TURN_WAIT.id, (end) => ({
  ...pg("phantom-creator/no later creator", end),
  phase: ["wait"],
}));
// P2 oracle: after A's ROLLBACK, PostgreSQL's waiting creators race (either creates dest); next/
// serves the first to arrive (dest has b), and the second fails 23505.
expectFor("creator-race/two waiters", ["ROLLBACK"], WAITING_CREATOR_RACE.id, () => ({
  phase: ["wait", "wait"],
  answers: ["[]", "23505"],
  state: "[]",
}));
// #69 r12: behind a DROP TABLE t that PostgreSQL runs at once, CREATE VIEW u AS … FROM t is 42P01
// at once, although A holds u uncommitted. next/'s DROP waits for the turn, and the CREATE VIEW,
// naming t, waits behind it; on its turn its query is analysed before its race with A's u, so it
// answers PostgreSQL's 42P01, not 23505 (`creator-race/view`, with t there, is 23505 as on
// PostgreSQL).
expectFor("creator-race/analysed first", BOTH, SINGLE_WRITER_TURN_WAIT.id, (end) => ({
  ...pg("creator-race/analysed first", end),
  phase: ["wait", "wait"],
}));
// #69 r12 review P2 (keyLocks): A's referential action, or its trigger, updates a non-key column of
// the row B deletes (or A locks it FOR NO KEY UPDATE, its trigger's action not run): C's
// foreign-key check of it, which PostgreSQL runs at once (B 23503), no longer waits for A's row,
// but waits behind B, which deletes the parent first (`behindQueued`; C 23503).
for (const id of [
  "action keyLocks/SET NULL",
  "action keyLocks/SET DEFAULT",
  "action keyLocks/ON UPDATE CASCADE",
])
  behindQueued(id, ["[[5]]", "23503"], "[[6,1,null]]");
behindQueued("trigger keyLocks/non-key", ["[[1]]", "23503"], "[]");
behindQueued("trigger keyLocks/assigned columns only", ["[[5]]", "23503"], "[]");
// #69 r12 review P2 (analysed): W1's CREATE TYPE, run at once by PostgreSQL, waits for the turn;
// W2, behind A's row lock, is planned on its turn after W1 and served.
expectFor("analysed behind a run-at-once type", BOTH, SINGLE_WRITER_TURN_WAIT.id, (end) => ({
  ...pg("analysed behind a run-at-once type", end),
  phase: ["wait", "wait"],
}));
// …and the same behind a CREATE SEQUENCE s, which W2 names only in `nextval('s')`: planned on its
// turn, it is refused 0A000 (next/ runs no nextval in a write), not 42P01 at once.
expectFor("analysed behind a run-at-once sequence", BOTH, UNSUPPORTED, () => ({
  phase: ["wait", "wait"],
  answers: ["[]", "0A000"],
  state: '[[1,"a"]]',
}));
// #69 r13 review (R14_CASES): writes PostgreSQL runs at once wait for the turn; their answers and
// data are PostgreSQL's. C's check of a generated k in no unique index; W1's CREATE TYPE spelled
// after a comment; W1's CREATE TABLE of a serial or identity column, whose sequence W2 drops (on
// its turn after W1, 2BP01 as on PostgreSQL); the CREATE SEQUENCE control.
for (const id of [
  "genkey/control: not unique",
  "analysed behind a run-at-once type, block comment",
  "analysed behind a run-at-once type, line comment",
  "implicit sequence/serial",
  "implicit sequence/serial, IF EXISTS",
  "implicit sequence/identity",
  "implicit sequence/control: CREATE SEQUENCE",
])
  expectFor(id, BOTH, SINGLE_WRITER_TURN_WAIT.id, (end) => ({
    ...pg(id, end),
    phase: pg(id, end).phase.map(() => "wait"),
  }));
// #69 r14 review P2 (R15_CASES): B's check, action or trigger write waits for A by table; C,
// which reaches the rows B changes first, waits behind it, so the answers and data are
// PostgreSQL's whether A holds another row or the same one. Each waits for the turn.
const FIRED_CONTROL = "fired/control: C's check passes B waiting for A's row";
for (const { id } of R15_CASES)
  if (id.startsWith("fired/") && id !== "fired/trigger key, same row" && id !== FIRED_CONTROL)
    expectFor(id, BOTH, SINGLE_WRITER_TURN_WAIT.id, (end) => ({
      ...pg(id, end),
      phase: pg(id, end).phase.map(() => "wait"),
    }));
// …but where A holds the very row B's trigger changes the key of, PostgreSQL's C inserts that key
// first, unblocked, and B then fails 23505; next/ keeps C behind B's key change (by table), and B
// takes the key: main's answer, a serial order (ROW_LOCK_SOURCES).
expectFor("fired/trigger key, same row", BOTH, ROW_LOCK_SOURCES.id, () => ({
  phase: ["wait", "wait"],
  answers: ["[]", "23505"],
  state: "[[1,5,1],[2,100,null]]",
}));
// In the control, C's foreign-key check, which PostgreSQL passes while B's DELETE of its parent
// waits for A's row, waits behind B (`behindQueued`); so does C's INSERT of the key B's UPDATE
// takes behind A's locking read spelled after a comment.
behindQueued(FIRED_CONTROL, ["[[1]]", "23503"], "[[2,5,0],[2,6,0]]");
for (const { id } of R15_CASES)
  if (id.startsWith("comment/")) behindQueued(id, ["[[2]]", "23505"], "[[2,0]]");
// #69 r14 review P3 (owned names): W1, run at once by PostgreSQL, waits for the turn; W2's DROP
// SEQUENCE of a name W1's serial column does not own is answered at once, as PostgreSQL's is.
for (const { id } of R15_CASES)
  if (id.startsWith("owned/"))
    expectFor(id, BOTH, SINGLE_WRITER_TURN_WAIT.id, (end) => ({
      ...pg(id, end),
      phase: ["wait", "early"],
    }));
// #69 r15 review (owned names a writer ahead takes): W0 and W1, run at once by PostgreSQL, wait for
// the turn, and W2's DROP of the name W1's serial column takes behind W0's waits for W1; their
// answers, 2BP01 included, and the data are PostgreSQL's.
for (const { id } of R16_CASES)
  if (id.startsWith("owned/"))
    expectFor(id, BOTH, SINGLE_WRITER_TURN_WAIT.id, (end) => ({
      ...pg(id, end),
      phase: ["wait", "wait", "wait"],
    }));
// #69 r15 review P1 (`held/…`, `frees/…` with A on another row): B and C, run at once by
// PostgreSQL, wait for the turn, and C behind B, which deletes the parent it needs or the key it
// inserts; their answers and data are PostgreSQL's (r15 let C pass B: neither PostgreSQL's data nor
// main's). The same with A on the very row B deletes or cascades to: PostgreSQL's B waits for A and
// C goes first (`behindQueued`).
const SAME_ROW = /A (?:updates|locks) [pc]\(1\)|A locks c\(5\)/u;
for (const { id } of R16_CASES)
  if ((id.startsWith("held/") || id.startsWith("frees/")) && !SAME_ROW.test(id))
    expectFor(id, BOTH, SINGLE_WRITER_TURN_WAIT.id, (end) => ({
      ...pg(id, end),
      phase: ["wait", "wait"],
    }));
for (const id of [
  "held/A updates p(1).v; B deletes p(1); C inserts c(7) under p(1)",
  "held/A locks p(1) FOR NO KEY UPDATE; B deletes g(1), cascading to p(1); C inserts c(7) under p(1)",
])
  behindQueued(id, ["[[1]]", "23503"], "[[2,0,6]]");
behindQueued(
  "held/A locks p(1) FOR NO KEY UPDATE; B deletes p(1); C inserts p(1) again",
  ["[[1]]", "[[1]]"],
  "[[1,9,null],[2,0,6]]",
);
// #69 r15 review P3 (ROW_LOCK_SOURCES item 3): with A on the very row B's cascade deletes or B's
// trigger moves the unique value of, PostgreSQL's C inserts the key B is about to free, before B,
// and fails 23505; next/'s C waits behind B, which frees it, and is served. And with B's cascade
// blocked on c1's row A holds, PostgreSQL moves c2(8), which B's cascade has not reached, at once;
// next/ does not know the order of a fired write's actions, so C waits behind B, which deletes it.
// Main's answers, a serial order.
expectFor(
  "frees/A locks c(5) FOR UPDATE; B deletes p(1), cascading to c(5); C inserts c(5) under p(2)",
  BOTH,
  ROW_LOCK_SOURCES.id,
  () => ({ phase: ["wait", "wait"], answers: ["[[1]]", "[[5]]"], state: "[[2,5,0],[2,6,0]]" }),
);
expectFor(
  "frees/A locks p(1) FOR UPDATE; B's trigger moves p(1).n from 5 to 6; C inserts p(3) with n = 5",
  BOTH,
  ROW_LOCK_SOURCES.id,
  () => ({
    phase: ["wait", "wait"],
    answers: ["[]", "[[3]]"],
    state: "[[1,6,1],[2,100,null],[3,5,null]]",
  }),
);
expectFor(
  "order/A locks c1(5); B deletes p(1), cascading to c1 and c2 (c1's foreign key first); C moves c2(8) to p(2)",
  BOTH,
  ROW_LOCK_SOURCES.id,
  () => ({ phase: ["wait", "wait"], answers: ["[[1]]", "[]"], state: "[[2,0]]" }),
);
// #69 r15 review P3 (deadlock after deadlock_timeout): A's write comes 1.5 s after B began
// waiting, so PostgreSQL's deadlock check runs in A's backend and aborts A (40P01), and B is
// served; next/'s A runs on, and B after it fails 23505 on COMMIT (ROW_LOCK_DEADLOCK_SERIAL).
expectFor(
  "deadlock/A locks p(1); B's trigger updates p(1); A waits 1.5 s, then inserts B's t key",
  BOTH,
  ROW_LOCK_DEADLOCK_SERIAL.id,
  (end) => ({
    phase: ["wait"],
    answers: [end === "COMMIT" ? "23505" : "[]"],
    state: "[[1,1,1]]",
  }),
);
// #69 r14 review P3 (evidence, M1): B waits for A's locking read, spelled after a comment; C, run
// at once by PostgreSQL, waits for the turn. Where C only inserts the key B frees, C's answer and
// the data are PostgreSQL's. Where C reads p, which B writes, C waits behind B (#69 r16 review P1:
// a write passing a waiting one changed what it read or what the other's scan found) and counts
// B's row: main's answer, the serial order of arrival (ROW_LOCKS_BY_TABLE). r14 to r16 gave
// PostgreSQL's here by letting C pass B, which let other writes reach B's scan.
for (const { id } of R16_CASES)
  if (id.startsWith("comment/") && !id.endsWith("; C reads p"))
    expectFor(id, BOTH, SINGLE_WRITER_TURN_WAIT.id, (end) => ({
      ...pg(id, end),
      phase: ["wait", "wait"],
    }));
  else if (id.startsWith("comment/")) behindQueued(id, ["[[2]]", "[[1]]"], "[[2,0],[1,1]]");
// #69 r16 review P1 (R17_CASES): B waits for A's row; C, run at once by PostgreSQL, writes what
// B's scan or subquery reads, or a table B does not read (`control/`). next/'s C waits for the
// turn behind B, so B's scan does not find C's rows, as PostgreSQL's snapshot does not: answers
// and data are PostgreSQL's. `owned2/`: W0 and W1, run at once by PostgreSQL, wait for the turn,
// and W2's DROP of the name W1's serial column takes behind W0's own serial waits for W1 (2BP01).
for (const { id } of R17_CASES)
  if (!id.startsWith("copy/"))
    expectFor(id, BOTH, SINGLE_WRITER_TURN_WAIT.id, (end) => ({
      ...pg(id, end),
      phase: pg(id, end).phase.map(() => "wait"),
    }));
// `copy/`: C copies the row A and B change. PostgreSQL's C runs at once and copies the committed
// row; next/'s waits behind B, which writes the table it reads. On COMMIT that is PostgreSQL's
// data; on ROLLBACK C copies B's value, main's answer (ROW_LOCKS_BY_TABLE).
for (const { id } of R17_CASES)
  if (id.startsWith("copy/")) {
    expectFor(id, ["COMMIT"], SINGLE_WRITER_TURN_WAIT.id, (end) => ({
      ...pg(id, end),
      phase: ["wait", "wait"],
    }));
    expectFor(id, ["ROLLBACK"], ROW_LOCKS_BY_TABLE.id, () => ({
      phase: ["wait", "wait"],
      answers: ["[]", "[]"],
      state: id.endsWith("into x") ? "[[0,1,-1],[1,1,1],[1,3,-1]]" : "[[1,-1],[3,-1]]",
    }));
  }
// #69 r17 review P1 1 (R18_CASES `heldcreator/`): C, run at once by PostgreSQL, creates y or v
// from u, which B waits to change; D names what C created. next/ holds C behind B and counts it as
// run, so D is held behind C and finds what C created: PostgreSQL's answers, with every waiter
// waiting for the turn. Where y keeps C's rows, they are B's, the serial order A, B, C (a CREATE
// TABLE AS is a copy, ROW_LOCKS_BY_TABLE); main refuses C there (42P01).
for (const { id } of R18_CASES)
  if (id.startsWith("heldcreator/") && /(D inserts into y|D: CREATE TABLE y)$/u.test(id))
    expectFor(id, BOTH, ROW_LOCKS_BY_TABLE.id, (end) => ({
      ...pg(id, end),
      phase: ["wait", "wait", "wait"],
      state:
        end === "COMMIT"
          ? id.endsWith("inserts into y")
            ? "[[0,1,11],[1,1,11],[1,5,5]]"
            : "[[0,1,11],[1,1,11]]"
          : id.endsWith("inserts into y")
            ? "[[0,1,10],[1,1,10],[1,5,5]]"
            : "[[0,1,10],[1,1,10]]",
    }));
  // D's read is answered at once on the committed state, before C: 42P01 (y's rows are then the
  // copy above).
  else if (id.startsWith("heldcreator/") && / D reads [yv]$/u.test(id))
    expectFor(id, BOTH, SINGLE_WRITER_READ_BEFORE_QUEUED_WRITE.id, (end) => ({
      ...pg(id, end),
      phase: ["wait", "wait", "early"],
      answers: ["[]", "[]", "42P01"],
      ...(id.endsWith("reads y")
        ? { state: end === "COMMIT" ? "[[0,1,11],[1,1,11]]" : "[[0,1,10],[1,1,10]]" }
        : {}),
    }));
  else if (id.startsWith("heldcreator/"))
    expectFor(id, BOTH, SINGLE_WRITER_TURN_WAIT.id, (end) => ({
      ...pg(id, end),
      phase: ["wait", "wait", "wait"],
    }));
// #69 r17 review P1 2 (R18_CASES `trigbody/`): C's trigger body reads u, which B waits to change.
// next/'s C waits behind B. On COMMIT that is PostgreSQL's data; on ROLLBACK C's trigger sees B's
// change, main's answer (ROW_LOCKS_BY_TABLE).
for (const { id } of R18_CASES)
  if (id.startsWith("trigbody/")) {
    expectFor(id, ["COMMIT"], SINGLE_WRITER_TURN_WAIT.id, (end) => ({
      ...pg(id, end),
      phase: ["wait", "wait"],
    }));
    expectFor(id, ["ROLLBACK"], ROW_LOCKS_BY_TABLE.id, (end) => ({
      ...pg(id, end),
      phase: ["wait", "wait"],
      state: "[[0,1,-1],[2,1,0]]",
    }));
  }
// #69 r14 review P3 (deadlocks): PostgreSQL aborts B with 40P01; next/ runs B after A, on what A
// left (ROW_LOCK_DEADLOCK_SERIAL).
expectFor(
  "deadlock/A locks p(1); B's trigger updates p(1); A inserts B's t key",
  BOTH,
  ROW_LOCK_DEADLOCK_SERIAL.id,
  (end) => ({
    phase: ["wait"],
    answers: [end === "COMMIT" ? "23505" : "[]"],
    state: "[[1,1,1]]",
  }),
);
expectFor(
  "deadlock/A locks c(5); B deletes p(1), its check reads c(5); A moves p(1)",
  BOTH,
  ROW_LOCK_DEADLOCK_SERIAL.id,
  (end) => ({
    phase: ["wait"],
    answers: [end === "COMMIT" ? "[]" : "23503"],
    state: end === "COMMIT" ? "[[2,6],[3,null]]" : "[[1,5],[2,6]]",
  }),
);
// A's FOR UPDATE OF q locks q's rows only, but next/ counts the read's every source, p too: B's key
// UPDATE of p waits behind A, and C's INSERT of key 2 behind B (`behindQueued`), so B takes key 2
// and C fails 23505, PostgreSQL's answers and data; each waits for the turn.
expectFor("row-lock/FOR UPDATE OF another table", BOTH, SINGLE_WRITER_TURN_WAIT.id, (end) => ({
  ...pg("row-lock/FOR UPDATE OF another table", end),
  phase: ["wait", "wait"],
}));
// P2 fk-check: the child INSERT PostgreSQL runs at once (A's FOR NO KEY UPDATE or FOR SHARE does
// not block its FOR KEY SHARE) no longer waits for A's row, but waits behind B's DELETE of its
// parent (`behindQueued`). Behind A's DELETE of the parent it waits as PostgreSQL's does.
for (const id of ["fk-check/FOR NO KEY UPDATE", "fk-check/FOR SHARE"])
  behindQueued(id, ["[[1]]", "23503"], "[]");
expectFor("fk-check/parent deleted", BOTH, SINGLE_WRITER_TURN_WAIT.id, (end) => ({
  ...pg("fk-check/parent deleted", end),
  phase: ["wait", "wait"],
}));
// A's UPDATE assigns p's key its own value: next/ counts the key as changed (PostgreSQL compares
// the values), so C's check waits behind B's DELETE, which deletes first; C then fails 23503.
expectFor("fk-check/key set to itself", BOTH, ROW_LOCKS_BY_TABLE.id, () => ({
  phase: ["wait", "wait"],
  answers: ["[[1]]", "23503"],
  state: "[]",
}));
// #69 r10 review P2s (fk-arrival, locking-read): writes PostgreSQL runs at once wait for the
// turn; their answers and data are PostgreSQL's.
for (const id of ["fk-arrival", "locking-read/KEY SHARE, non-key update"])
  expectFor(id, BOTH, SINGLE_WRITER_TURN_WAIT.id, (end) => ({
    ...pg(id, end),
    phase: ["wait", "wait"],
  }));
// A key UPDATE behind A's FOR UPDATE or FOR KEY SHARE read waits for its row lock, and C's INSERT
// of the key, run at once by PostgreSQL, waits behind it (`behindQueued`).
for (const id of ["locking-read/UPDATE", "locking-read/KEY SHARE"])
  behindQueued(id, ["[[2]]", "23505"], "[[2,0]]");
// #69 r9 review finding 4: B's key UPDATE waits for the key A's child row shares, and C's INSERT of
// key 2, which PostgreSQL runs first (B 23505), waits behind it (`behindQueued`).
behindQueued("fk/key-share-blocks-key-update", ["[]", "23505"], {
  COMMIT: "[[2,0],[11,2],[12,2]]",
  ROLLBACK: "[[2,0],[11,2]]",
});
// Finding 5: A's non-key UPDATE of child locks nothing on p. B, which PostgreSQL runs at once,
// waits for the turn; C names p, which B changes, so it is decided on its turn, after A: on COMMIT
// A had dropped the table ix and C creates its index (the serial order "A, B, C"); PostgreSQL ran
// B and C before A (42P07). A named exception (lead ruling 2026-12-03, #69 r17 item 8; the
// declaration's last paragraph).
expectFor("fk/non-key-child-update", ["COMMIT"], WAITING_WRITE_RUNS_AFTER_HOLDER.id, () => ({
  phase: ["wait", "wait"],
  answers: ["[]", "[]"],
  state: "[]",
}));
expectFor("fk/non-key-child-update", ["ROLLBACK"], SINGLE_WRITER_TURN_WAIT.id, () => ({
  ...pg("fk/non-key-child-update", "ROLLBACK"),
  phase: ["wait", "wait"],
}));
// Finding 5: A's INSERT … ON CONFLICT DO UPDATE took its insert arm, yet counts as updating p's
// rows, so B's key UPDATE waits for A, and C's INSERT of key 2 behind B (`behindQueued`): B takes
// the key and C fails 23505, PostgreSQL's answers and data; each waits for the turn.
expectFor("fk/insert-only-upsert", BOTH, SINGLE_WRITER_TURN_WAIT.id, (end) => ({
  ...pg("fk/insert-only-upsert", end),
  phase: ["wait", "wait"],
}));
// The owner protocol does not execute TRUNCATE (0A000 with no one waiting; filed in OPEN-ISSUES):
// on its turn after A, of the u A created.
expectFor("replace-target/TRUNCATE u", ["COMMIT"], UNSUPPORTED, () => ({
  phase: ["wait"],
  answers: ["0A000"],
  state: "[[99]]",
}));
// The owner protocol does not execute TRUNCATE (0A000 with no one waiting; filed in OPEN-ISSUES).
expectFor("replace-target/TRUNCATE u", ["ROLLBACK"], UNSUPPORTED, () => ({
  phase: ["wait"],
  answers: ["0A000"],
  state: "[[1]]",
}));
expectFor("fk-creation-order", BOTH, FK_CREATION_ORDER.id, (end) => ({
  phase: ["early"],
  answers: ["42P01"],
  state: pg("fk-creation-order", end).state,
}));
// A scalar subquery in CREATE TABLE AS's select list: refused 0A000 with no one waiting (filed in
// OPEN-ISSUES, outside #69).
expectFor("select-list-before-from", ["COMMIT"], UNSUPPORTED, () => ({
  phase: ["wait"],
  answers: ["0A000"],
  state: "42P01",
}));
// A SELECT is no autocommit write: it reads its snapshot at once (filed in OPEN-ISSUES, outside
// #69's write-arrival rule).
expectFor(
  "select-after-drop",
  BOTH,
  "a SELECT reads its snapshot at once (OPEN-ISSUES, outside #69)",
  (end) => ({
    phase: ["early"],
    answers: ["[[9]]"],
    state: pg("select-after-drop", end).state,
  }),
);

const code = (error: unknown): string => {
  const state = (error as { sqlState?: unknown }).sqlState;
  return typeof state === "string" ? state : (error as Error).message;
};

async function minnow(c: Case, end: End): Promise<Outcome> {
  const harness = new Harness("strict", "memory");
  await harness.open();
  const engine = composeEngine({
    planner: createLowerer(),
    writePath: harness.path,
    governor: harness.governor,
    spill: new MemorySpillService(),
    reads: chunkReads,
  });
  const server = new OwnerServer(engine, { ownerId: "pg-traces", epoch: 1, build: "test" });
  const clients: ProtocolClient[] = [],
    ports: MessagePort[] = [];
  try {
    for (let i = 0; i <= c.b.length; i++) {
      const { port1, port2 } = new MessageChannel();
      ports.push(port1, port2);
      server.accept(port1);
      const client = new ProtocolClient();
      await client.connect(port2);
      clients.push(client);
    }
    const [a, ...bs] = clients;
    if (a === undefined) throw new Error("no connection");
    const ask = (client: ProtocolClient, sql: string) =>
      client.query(sql).then((result) => JSON.stringify(result.rows()), code);
    try {
      for (const sql of c.setup) await a.query(sql);
    } catch (error) {
      return { setupError: code(error) };
    }
    await a.query("BEGIN");
    try {
      try {
        for (const sql of c.a) await a.query(sql);
      } catch (error) {
        return { setupError: code(error) };
      }
      const phase: string[] = [],
        pending: Array<Promise<string>> = [];
      let early = 0;
      for (const [i, sql] of c.b.entries()) {
        const client = bs[i];
        if (client === undefined) throw new Error("no waiter connection");
        const settled = { done: false };
        pending.push(
          ask(client, sql).then((answer) => {
            settled.done = true;
            early++;
            return answer;
          }),
        );
        // Answered, or queued for the writer turn (observed, not timed).
        const deadline = Date.now() + 5_000;
        while (!settled.done && harness.path.waitingWriters + early < i + 1) {
          if (Date.now() > deadline) throw new Error(`never answered or queued: ${sql}`);
          await new Promise((resolve) => setTimeout(resolve, 1));
        }
        phase.push(settled.done ? "early" : "wait");
      }
      for (const sql of c.afterArrival ?? []) await a.query(sql);
      await a.query(end);
      const answers = await Promise.all(pending);
      for (const sql of c.post ?? []) await a.query(sql);
      return { phase, answers, state: await ask(a, c.state) };
    } finally {
      await a.query("ROLLBACK").catch(() => undefined);
    }
  } finally {
    for (const client of clients) client.close();
    const stop = server.quiesce("closing");
    await stop.drained;
    stop.finish();
    for (const port of ports) port.close();
    await engine.close();
    await harness.close();
  }
}

for (const c of CASES)
  it(`${c.id} answers as PostgreSQL 18.3 does`, async () => {
    for (const end of c.ends ?? BOTH) {
      const declared = EXPECTED[c.id]?.[end];
      const expected = declared?.trace ?? pg(c.id, end);
      const context = `${c.id} ${end}${declared === undefined ? "" : ` (${declared.why})`}`;
      expect(await minnow(c, end), context).toEqual(expected);
    }
  });

it("every case has a PostgreSQL trace, and every declared difference a case", () => {
  const ids = new Set(CASES.map((c) => c.id));
  expect(Object.keys(recorded.traces).sort()).toEqual([...ids].sort());
  for (const c of CASES)
    expect(Object.keys(pgTraces[c.id] ?? {}).sort(), c.id).toEqual([...(c.ends ?? BOTH)].sort());
  for (const id of Object.keys(EXPECTED)) expect(ids.has(id), id).toBe(true);
});
