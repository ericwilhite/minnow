/**
 * Writers queued behind a waiting ALTER that is cancelled (#69 r15 review P1 1: each waiter whose
 * reconsideration ended its own wait, `wait.abort(answer)` in owner/compose.ts, re-entered the
 * write path's `#reconsiderFrom` through its cancellation, one nested loop per waiter. A few
 * hundred such waiters overflowed the stack: some were answered with a RangeError, and others
 * stayed queued after A ended).
 *
 * Law: PostgreSQL 18.3, recorded through live connections (`RECORDED`; L-P's pg-reconsider.mjs,
 * W0 cancelled with pg_cancel_backend). A's open transaction has inserted into t, and W0's
 * `ALTER TABLE t ADD COLUMN z` waits for it. Writers queue behind W0, each on its own connection:
 * `z`, an INSERT naming z; `i`, an INSERT without it; `a`, `ALTER TABLE t ADD COLUMN w<k>`. When W0
 * is cancelled, PostgreSQL wakes the queue in one pass (lock.c ProcLockWakeup): every writer ahead
 * of the first waiting `a` takes its lock while A is open, so `z` fails 42703 and `i` runs. The
 * `a`s and every writer behind one wait for A. After A ends the rest are served in order; z was
 * never added, so every `z` is 42703.
 *
 * Declared (divergences.ts SINGLE_WRITER_TURN_WAIT): an `i` PostgreSQL runs while A is open waits
 * for A's writer turn here, and is answered after A with PostgreSQL's answer and data.
 *
 * The generated dimension is the queue's size, up to 1000 writers and more, and where the kept
 * ALTERs and the INSERTs without z sit in it.
 */
import fc from "fast-check";
import { expect, it } from "vitest";
import { createReach, PLAN_STALE_RECONSIDER_REACH } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import { chunkReads } from "../exec/scan.js";
import { createLowerer } from "../lower/create.js";
import { ProtocolClient } from "../owner/client.js";
import { composeEngine } from "../owner/compose.js";
import { OwnerServer } from "../owner/server.js";
import { MemorySpillService } from "../spill/memory-spill.js";
import { Harness } from "../write/test-support.js";
import { SINGLE_WRITER_TURN_WAIT } from "./divergences.js";

type Kind = "z" | "i" | "a";
type End = "COMMIT" | "ROLLBACK";

interface Outcome {
  /** Each writer's answer while A is open, after W0 is cancelled ("waiting" if none). */
  readonly early: string;
  /** Each writer's answer once A has ended. */
  readonly late: string;
  readonly columns: string;
  readonly ids: string;
}

/** PostgreSQL 18.3's answers (pg-reconsider.mjs, minnow-plan r16-69/pg-reconsider.log). */
const RECORDED: ReadonlyArray<{ kinds: string; end: End } & Outcome> = [
  ...(["COMMIT", "ROLLBACK"] as const).flatMap((end) => [
    {
      kinds: "zzzz",
      end,
      early: "42703 42703 42703 42703",
      late: "42703 42703 42703 42703",
      columns: "id,v",
      ids: end === "COMMIT" ? "0" : "",
    },
    {
      kinds: "zazz",
      end,
      early: "42703 waiting waiting waiting",
      late: "42703 ok 42703 42703",
      columns: "id,v,w2",
      ids: end === "COMMIT" ? "0" : "",
    },
    {
      kinds: "izaiz",
      end,
      early: "ok 42703 waiting waiting waiting",
      late: "ok 42703 ok ok 42703",
      columns: "id,v,w3",
      ids: end === "COMMIT" ? "0,1,4" : "1,4",
    },
    {
      kinds: "aazz",
      end,
      early: "waiting waiting waiting waiting",
      late: "ok ok 42703 42703",
      columns: "id,v,w1,w2",
      ids: end === "COMMIT" ? "0" : "",
    },
    {
      kinds: "zaiz",
      end,
      early: "42703 waiting waiting waiting",
      late: "42703 ok ok 42703",
      columns: "id,v,w2",
      ids: end === "COMMIT" ? "0,3" : "3",
    },
  ]),
];

/** PostgreSQL's answers by the law above, for any queue. */
function expected(kinds: readonly Kind[], end: End): Outcome {
  const first = kinds.indexOf("a");
  const answer = (kind: Kind) => (kind === "z" ? "42703" : "ok");
  return {
    early: kinds.map((kind, k) => (first < 0 || k < first ? answer(kind) : "waiting")).join(" "),
    late: kinds.map(answer).join(" "),
    columns: [
      "id",
      "v",
      ...kinds.flatMap((kind, k) => (kind === "a" ? [`w${String(k + 1)}`] : [])),
    ].join(","),
    ids: [
      ...(end === "COMMIT" ? [0] : []),
      ...kinds.flatMap((kind, k) => (kind === "i" ? [k + 1] : [])),
    ].join(","),
  };
}

/** next/'s answers: PostgreSQL's, but an `i` waits for A's turn (SINGLE_WRITER_TURN_WAIT). */
function expectedHere(kinds: readonly Kind[], end: End): Outcome {
  const postgres = expected(kinds, end);
  const early = postgres.early.split(" ");
  return {
    ...postgres,
    early: kinds.map((kind, k) => (kind === "i" ? "waiting" : early[k])).join(" "),
  };
}

const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));

/** The history on next/, through OwnerServer and one protocol client per connection. */
async function minnow(kinds: readonly Kind[], end: End): Promise<Outcome & { queued: number }> {
  const h = new Harness("strict", "memory");
  await h.open();
  const engine = composeEngine({
    planner: createLowerer(),
    writePath: h.path,
    governor: h.governor,
    spill: new MemorySpillService(),
    reads: chunkReads,
  });
  // A stays open while a thousand connections queue: no idle timeout ends it.
  const server = new OwnerServer(engine, {
    ownerId: "reconsider",
    epoch: 1,
    build: "test",
    transactionIdleTimeoutMs: 600_000,
  });
  const clients: ProtocolClient[] = [];
  const ports: MessagePort[] = [];
  const uncaught: unknown[] = [];
  const onUncaught = (error: unknown) => uncaught.push(error);
  process.on("uncaughtException", onUncaught);
  try {
    for (let k = 0; k < kinds.length + 2; k++) {
      const { port1, port2 } = new MessageChannel();
      ports.push(port1, port2);
      server.accept(port1);
      const client = new ProtocolClient();
      await client.connect(port2);
      clients.push(client);
    }
    const [a, w0, ...ws] = clients as [ProtocolClient, ProtocolClient, ...ProtocolClient[]];
    await a.query("CREATE TABLE t (id integer PRIMARY KEY, v integer)");
    await a.query("BEGIN");
    await a.query("INSERT INTO t VALUES (0, 0)");
    const cancel = new AbortController();
    let alterSettled = false;
    void w0
      .query("ALTER TABLE t ADD COLUMN z integer", [], { signal: cancel.signal })
      .catch(() => undefined)
      .finally(() => (alterSettled = true));
    const until = async (done: () => boolean, what: string) => {
      const deadline = Date.now() + Number(process.env.UNTIL_MS ?? 30_000);
      while (!done()) {
        if (Date.now() > deadline)
          throw new Error(
            `timed out: ${what} (${String(h.path.waitingWriters)} waiting; ${answers.map((x) => x ?? "-").join(" ")})`,
          );
        await sleep(1);
      }
    };
    const answers: Array<string | null> = kinds.map(() => null);
    await until(() => h.path.waitingWriters >= 1, "W0 waits");
    const sent = kinds.map((kind, k) => {
      const id = String(k + 1);
      const sql =
        kind === "z"
          ? `INSERT INTO t (id, z) VALUES (${id}, 1)`
          : kind === "i"
            ? `INSERT INTO t (id) VALUES (${id})`
            : `ALTER TABLE t ADD COLUMN w${id} integer`;
      const w = ws[k];
      if (w === undefined) throw new Error(`no connection ${id}`);
      return w.query(sql).then(
        () => (answers[k] = "ok"),
        (error: unknown) => (answers[k] = String((error as { sqlState?: string }).sqlState)),
      );
    });
    // Every writer queued behind W0 (none can run while W0 waits ahead of it).
    await until(() => h.path.waitingWriters >= kinds.length + 1, "the writers queue");
    const queued = h.path.waitingWriters - 1;
    cancel.abort(new Error("cancelled"));
    await until(() => alterSettled, "W0's cancellation is answered");
    // While A is open: the writers PostgreSQL wakes are answered, and only the rest still wait.
    const first = kinds.indexOf("a");
    const woken = first < 0 ? kinds.length : first;
    // The INSERTs without z among them wait for A's turn (SINGLE_WRITER_TURN_WAIT).
    const turn = kinds.slice(0, woken).filter((kind) => kind === "i").length;
    await until(
      () => answers.slice(0, woken).every((answer, k) => answer !== null || kinds[k] === "i"),
      `the ${String(woken)} writers ahead of the first kept ALTER are answered while A is open`,
    );
    await until(
      () => h.path.waitingWriters === kinds.length - woken + turn,
      "the queue holds the rest",
    );
    await sleep(20);
    const early = answers.map((answer) => answer ?? "waiting").join(" ");
    await a.query(end);
    await Promise.all(sent);
    expect(h.path.waitingWriters, "the queue drained").toBe(0);
    const columns = (await a.query("SELECT * FROM t WHERE false")).columns.map((c) => c.name);
    const ids = (await a.query("SELECT id FROM t ORDER BY id")).rows().map((row) => String(row[0]));
    expect(uncaught, "no uncaught error").toEqual([]);
    return {
      queued,
      early,
      late: answers.join(" "),
      columns: columns.join(","),
      ids: ids.join(","),
    };
  } finally {
    process.off("uncaughtException", onUncaught);
    clients.forEach((client) => {
      client.close();
    });
    const stop = server.quiesce("closing");
    await stop.drained;
    stop.finish();
    ports.forEach((port) => {
      port.close();
    });
    await engine.close();
    await h.close();
  }
}

for (const { kinds, end, ...outcome } of RECORDED)
  it(`answers ${kinds} behind a cancelled ALTER as PostgreSQL 18.3 does (${end})`, async () => {
    const parsed = kinds.split("") as Kind[];
    expect(expected(parsed, end), "the law reproduces the recording").toEqual(outcome);
    const { queued, ...actual } = await minnow(parsed, end);
    expect(queued).toBe(parsed.length);
    expect(actual, SINGLE_WRITER_TURN_WAIT.id).toEqual(expectedHere(parsed, end));
  });

it("answers 1000 INSERTs behind a cancelled ALTER while A is open, each 42703", async () => {
  const kinds = Array.from({ length: 1000 }, (): Kind => "z");
  const { queued, ...actual } = await minnow(kinds, "ROLLBACK");
  expect(queued).toBe(1000);
  expect(actual).toEqual(expected(kinds, "ROLLBACK"));
}, 120_000);

/** A queue: its size (1000 or more drawn often) and the ALTERs it keeps waiting, by position. */
const queue = fc
  .tuple(
    fc.oneof(
      fc.integer({ min: 1, max: 12 }),
      fc.integer({ min: 100, max: 400 }),
      fc.integer({ min: 1000, max: 1100 }),
    ),
    fc.array(fc.double({ min: 0, max: 1, noNaN: true, maxExcluded: true }), { maxLength: 2 }),
    fc.array(fc.double({ min: 0, max: 1, noNaN: true, maxExcluded: true }), { maxLength: 3 }),
    fc.constantFrom<End>("COMMIT", "ROLLBACK"),
  )
  .map(([size, alters, plain, end]) => {
    const kinds = Array.from({ length: size }, (): Kind => "z");
    for (const at of plain) kinds[Math.floor(at * size)] = "i";
    for (const at of alters) kinds[Math.floor(at * size)] = "a";
    return { kinds, end };
  });

for (const seed of seedsFor("next-plan-stale-reconsider", [0x69c1, 0x69c2]))
  it(`answers every generated queue behind a cancelled ALTER as PostgreSQL does (seed ${String(seed)})`, async () => {
    const reach = createReach("plan stale reconsider", PLAN_STALE_RECONSIDER_REACH);
    for (const { kinds, end } of fc.sample(queue, { seed, numRuns: 10 })) {
      reach.beginHistory();
      const { queued, ...actual } = await minnow(kinds, end);
      expect(queued).toBe(kinds.length);
      expect(actual, `${String(kinds.length)} writers: ${kinds.join("")}`).toEqual(
        expectedHere(kinds, end),
      );
      const first = kinds.indexOf("a");
      const woken = first < 0 ? kinds.length : first;
      if (kinds.length >= 1000) reach.reach("1000 writers or more");
      if (woken >= 2) reach.reach("two or more answered on reconsideration");
      if (woken >= 300) reach.reach("300 or more answered on reconsideration");
      if (first >= 0) reach.reach("an ALTER kept waiting");
      if (first >= 0 && first < kinds.length - 1) reach.reach("a writer kept behind a kept ALTER");
      if (kinds.slice(0, woken).includes("i")) reach.reach("an INSERT run on reconsideration");
    }
    reach.assertReached();
  }, 600_000);
