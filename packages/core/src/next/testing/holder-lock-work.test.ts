/**
 * The turn holder's lock bookkeeping is linear in its statements (#69 r9 review finding 8: each
 * statement arriving behind a long transaction rebuilt the holder's locks from every statement it
 * had run, N(N+1)/2 parses for N updates; 8,256 for 128).
 *
 * Law (owner/locks.ts `LockSetBuilder`; the owner runs on one thread, so work per statement must
 * not grow with the holder's history): A's N statements, each followed by an arrival on another
 * connection, parse each statement once, plus one per arrival. Also when each of A's statements
 * changes its own catalog (#69 r10 review P2: N CREATE TABLEs re-parsed A's history after each,
 * 2,144 parses for 64); there the holder's statements are resolved again, not parsed again.
 */
import v8 from "node:v8";
import vm from "node:vm";
import { expect, it } from "vitest";
import { chunkReads } from "../exec/scan.js";
import { createLowerer } from "../lower/create.js";
import { ProtocolClient } from "../owner/client.js";
import { composeEngine } from "../owner/compose.js";
import { lockStepCounts, lockSteps, PARSE_KEPT_CHARS } from "../owner/locks.js";
import { OwnerServer } from "../owner/server.js";
import { MemorySpillService } from "../spill/memory-spill.js";
import { Harness } from "../write/test-support.js";

/** `body` with `count` clients of one owner, over the harness's write path. */
async function withClients<T>(
  count: number,
  body: (clients: readonly ProtocolClient[], harness: Harness) => Promise<T>,
): Promise<T> {
  const harness = new Harness("strict", "memory");
  await harness.open();
  const engine = composeEngine({
    planner: createLowerer(),
    writePath: harness.path,
    governor: harness.governor,
    spill: new MemorySpillService(),
    reads: chunkReads,
  });
  const server = new OwnerServer(engine, { ownerId: "lock-work", epoch: 1, build: "test" });
  const clients: ProtocolClient[] = [],
    ports: MessagePort[] = [];
  try {
    for (let i = 0; i < count; i++) {
      const { port1, port2 } = new MessageChannel();
      ports.push(port1, port2);
      server.accept(port1);
      const client = new ProtocolClient();
      await client.connect(port2);
      clients.push(client);
    }
    return await body(clients, harness);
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

async function parsesFor(n: number, statement: (i: number) => string): Promise<number> {
  return withClients(2, async ([a, b]) => {
    if (a === undefined || b === undefined) throw new Error("no clients");
    await a.query("CREATE TABLE long_tx (id integer PRIMARY KEY, v integer)");
    await a.query("INSERT INTO long_tx VALUES (1, 0)");
    await a.query("BEGIN");
    const before = lockStepCounts.parsed;
    for (let i = 0; i < n; i++) {
      await a.query(statement(i));
      // Answered at once (the IF EXISTS skip), while A holds the turn.
      await b.query("DROP TABLE IF EXISTS absent");
    }
    const parsed = lockStepCounts.parsed - before;
    await a.query("ROLLBACK");
    expect((await b.query("SELECT v FROM long_tx")).rows()).toEqual([[0]]);
    return parsed;
  });
}

const WORKLOADS: Record<string, (i: number) => string> = {
  update: (i) => `UPDATE long_tx SET v = ${String(i)} WHERE id = 1`,
  "create table": (i) => `CREATE TABLE tab_${String(i)} (id integer)`,
};
for (const [workload, statement] of Object.entries(WORKLOADS))
  it(`parses each of the holder's statements once, however many arrive behind it (${workload})`, async () => {
    const counts = [];
    for (const n of [32, 64, 128]) counts.push({ n, parsed: await parsesFor(n, statement) });
    for (const { n, parsed } of counts)
      expect(parsed, JSON.stringify(counts)).toBeLessThanOrEqual(2 * n + 4);
  }, 120_000);

/**
 * A write arriving behind N queued writers reads what each locks once, not once per arrival
 * (#69 r16 review P3: 1,000 queued CREATE TABLEs took 3.5× main's time to queue and 4,000 took
 * 160×, each arrival building every queued creator's locks again; r17 kept them, and still read
 * all N for each arrival, 2.2× main's time).
 *
 * Law (owner/locks.ts `QueuedIndex`; the owner runs on one thread, so the work an arrival does
 * must not grow with the writers queued ahead of it): N writers queued behind A, creating tables
 * or inserting rows, are counted into the queue's index about once each.
 */
const QUEUED: Record<string, (i: number) => string> = {
  "create table": (i) => `CREATE TABLE queued_${String(i)} (id integer)`,
  insert: (i) => `INSERT INTO queued_rows VALUES (${String(i)})`,
};
for (const [workload, statement] of Object.entries(QUEUED))
  it(`reads each queued writer's locks once, however many arrive behind it (${workload})`, async () => {
    const n = 256;
    await withClients(n + 1, async ([a, ...writers], harness) => {
      if (a === undefined) throw new Error("no clients");
      await a.query("CREATE TABLE long_tx (id integer PRIMARY KEY)");
      await a.query("CREATE TABLE queued_rows (id integer)");
      await a.query("BEGIN");
      await a.query("INSERT INTO long_tx VALUES (1)");
      const before = lockStepCounts.queued;
      const answers = writers.map((w, i) => w.query(statement(i)).then(() => "ok"));
      while (harness.path.waitingWriters < n) await new Promise((r) => setTimeout(r, 1));
      const counted = lockStepCounts.queued - before;
      await a.query("ROLLBACK");
      expect(await Promise.all(answers)).toEqual(writers.map(() => "ok"));
      expect(counted, JSON.stringify({ n, counted })).toBeLessThanOrEqual(2 * n);
    });
  }, 120_000);

/**
 * Law (engine/memory.mdx: next/ works inside the bound you choose, and long SQL consumes that
 * budget): the lock bookkeeping's parse cache, shared by every database in the process and
 * charged to no budget, keeps little of the statements it has parsed. 128 INSERTs of 2,000 rows
 * (11 MB of text; parsed, about 237 MB) leave under 4 MB once they are gone (#69 r14 review P2:
 * kept by count alone, they stayed).
 */
it("keeps no parse of a long statement once it is gone", () => {
  v8.setFlagsFromString("--expose-gc");
  const gc = vm.runInNewContext("gc") as () => void;
  const heap = () => {
    gc();
    gc();
    return process.memoryUsage().heapUsed;
  };
  const text = (i: number) =>
    "INSERT INTO t (id, k, v) VALUES " +
    Array.from(
      { length: 2000 },
      (_, r) => `(${String(i * 2000 + r)}, ${String(r)}, 'value ${String(r)} of ${String(i)}')`,
    ).join(", ");
  lockSteps("INSERT INTO t VALUES (1)");
  const before = heap();
  for (let i = 0; i < 128; i++) expect(lockSteps(text(i))).not.toBeNull();
  const retained = heap() - before;
  expect(retained).toBeLessThan(4 * 1024 * 1024);
}, 120_000);

/**
 * The relations a statement's lock walk keeps (owner/locks.ts `querySources`): each relation it
 * reads once, however often its expanded `WITH` queries name it (#69 r19 review P2-1: a view over
 * two CTEs, each used twice, kept seven steps for t), and only relations. A source the parser
 * makes (no FROM, a VALUES list, generate_series, a recursive CTE's reference to itself) is told
 * by its structure, not its name, so a real table named like one is a relation (#69 r19 review
 * P2-2: `"(dual)"` was taken for the no-FROM source and its lock was lost).
 */
it("keeps one source step per relation a statement reads, and only relations", () => {
  const sources = (sql: string) =>
    (lockSteps(sql) ?? []).flatMap((step) =>
      step.kind === "relation" && step.of === "source" ? [step.name] : [],
    );
  expect(
    sources(
      "CREATE VIEW w AS WITH c AS (SELECT id FROM t), d AS (SELECT a.id FROM c a, c b) SELECT x.id FROM d x, d y",
    ),
  ).toEqual(["t"]);
  expect(sources('CREATE VIEW v AS SELECT id FROM "(dual)"')).toEqual(["(dual)"]);
  expect(sources("CREATE VIEW v AS SELECT 1 AS one")).toEqual([]);
  expect(
    sources("INSERT INTO t (id) SELECT x FROM (VALUES (1), (2)) v (x) JOIN u ON u.id = x"),
  ).toEqual(["u"]);
  expect(sources("INSERT INTO t (id) SELECT * FROM generate_series(1, 3)")).toEqual([]);
  expect(
    sources(
      "INSERT INTO t (id) WITH RECURSIVE r (n) AS (SELECT id FROM u UNION ALL SELECT n + 1 FROM r WHERE n < 3) SELECT n FROM r",
    ),
  ).toEqual(["u"]);
});

/**
 * Law (engine/memory.mdx "Outside the budgets": the parse cache keeps the tables and lock modes it
 * derives from a text, not the parse, under 3.5 MB of heap on every supported Node.js): these
 * dense shapes leave less than 3.5 MB beyond the same texts a few characters longer, which it
 * never keeps. The bound is 20% over the largest measured (#69 r19 review P2-1: locking reads of
 * short names kept 2,738,552 bytes on Node.js 24 and 2,738,216 on 22, 2,274,200 on 26; × 1.2 is
 * 3,286,262), checked wherever the suite runs, so on each Node.js version CI runs.
 * The densest are texts naming as many distinct relations as fit (#69 r16 review P3: 1.1 MB for a
 * thousand in 4,096 characters, where memory.mdx said under 0.5 MB, measured on a shape naming one
 * relation again and again, which does not parse; #69 r17 review P3: 1.45 MB for names of one and
 * two characters in 128 texts of 512, where memory.mdx said 1.1 MB; #69 r19: 1.91 MB for that
 * shape on Node.js 22 and 24 in CI, where memory.mdx said 1.5 MB). Keeping their parses (r15)
 * left 7.6 MB for 16 SELECTs of one-digit columns (#69 r15 review P3: about 115 bytes a character).
 */
const fill = (head: string, unit: (r: number) => string, tail: string, chars: number) => {
  let body = "";
  for (let r = 0; head.length + body.length + unit(r).length + tail.length <= chars; r++)
    body += unit(r);
  return `${head}${body}${tail}`;
};
/** The shortest distinct names: a … z, then two characters whose first letter starts no
 * two-letter keyword (such as AS or ON), then q and base 36. */
const SECOND = "0123456789abcdefghijklmnopqrstuvwxyz_";
const short = (r: number) =>
  r < 26
    ? String.fromCharCode(97 + r)
    : r < 26 + 6 * SECOND.length
      ? `${"qxzjkw"[Math.floor((r - 26) / SECOND.length)] ?? ""}${SECOND[(r - 26) % SECOND.length] ?? ""}`
      : `q${r.toString(36)}`;
const DENSE: Record<string, (i: number, chars: number) => string> = {
  // Names q0, q1, … in base 36 (two letters could be keywords such as AS or ON).
  "distinct relations": (i, chars) =>
    fill(`SELECT ${String(i)} FROM zz`, (r) => `,q${r.toString(36)}`, "", chars),
  "distinct relations, short names": (i, chars) =>
    fill(`SELECT ${String(i)} FROM zzzz`, (r) => `,${short(r)}`, "", chars),
  "locking read, short names": (i, chars) =>
    fill(`SELECT ${String(i)} FROM zzzz`, (r) => `,${short(r)}`, " FOR UPDATE", chars),
  "one-digit columns": (i, chars) =>
    fill(`SELECT ${String(i)}`, (r) => `,${String(r % 10)}`, " FROM t", chars),
};
// The cache keeps at most 128 texts and 64 KiB of them: 16 of the longest kept, or 128 of 512.
for (const [shape, text] of Object.entries(DENSE))
  for (const [chars, kept] of [
    [PARSE_KEPT_CHARS, 16],
    [512, 128],
  ] as const)
    it(`keeps what it derives from a text, not its parse (${shape}, ${String(kept)} × ${String(chars)} characters)`, () => {
      v8.setFlagsFromString("--expose-gc");
      const gc = vm.runInNewContext("gc") as () => void;
      const heap = () => {
        gc();
        gc();
        return process.memoryUsage().heapUsed;
      };
      // What twice as many texts as it keeps leave: of `chars` (the last `kept` kept), less the same
      // texts padded past `PARSE_KEPT_CHARS` (never kept), which leave what compiling them leaves.
      const leaves = (keep: boolean) => {
        for (let i = 0; i < 128; i++) lockSteps(`INSERT INTO t VALUES (${String(-1 - i)})`);
        const before = heap();
        for (let i = 0; i < 2 * kept; i++) {
          const t = text(i, chars);
          lockSteps(keep ? t : t.padEnd(PARSE_KEPT_CHARS + 8, " "));
        }
        return heap() - before;
      };
      expect(text(0, chars).length).toBeLessThanOrEqual(chars);
      expect(text(0, chars).length).toBeGreaterThan(chars - 16);
      leaves(false);
      const control = leaves(false);
      const left = leaves(true);
      expect(left - control, JSON.stringify({ left, control })).toBeLessThan(3_500_000);
    }, 120_000);
