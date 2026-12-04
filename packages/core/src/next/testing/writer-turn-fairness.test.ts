/**
 * A write waiting for the writer turn is served before every write that arrives after its blocker
 * ends, and waits at most for those already queued then (#69 r9 review P1 2: a stream of unrelated
 * autocommit INSERTs, each arriving while the one before held the turn, passed an older waiter
 * indefinitely; eight sent after the holder's COMMIT reply all committed before it).
 *
 * Law (lead ruling 2026-12-01; PostgreSQL 18's lock queue: once A commits, B holds its lock and
 * finishes, whatever unrelated writers do; `BeginOptions.waits`): while A holds the turn, a write
 * PostgreSQL would run at once may go before B (it does there); once A ends, B is served before
 * any write that arrives later, and after at most the writes queued when A ended.
 *
 * Generated (`seedsFor`): how many unrelated writers arrive while A is open (0–4) and after A's
 * end (1–8), whether B's write is a row or a schema change of t, and how A ends. A transaction E,
 * begun while A is open, takes the turn after A and keeps it until every late write has queued,
 * so the schedule is deterministic. Every write runs through the owner protocol and the real
 * write path; nothing is delayed or hooked.
 */
import fc from "fast-check";
import { expect, it, vi } from "vitest";
import { chunkReads } from "../exec/scan.js";
import { createLowerer } from "../lower/create.js";
import { ProtocolClient } from "../owner/client.js";
import { composeEngine } from "../owner/compose.js";
import { OwnerServer } from "../owner/server.js";
import { MemorySpillService } from "../spill/memory-spill.js";
import { Harness } from "../write/test-support.js";
import { createReach, WRITER_TURN_FAIRNESS_REACH } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";

async function owner<T>(
  clients: number,
  run: (clients: ProtocolClient[], harness: Harness) => Promise<T>,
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
  const server = new OwnerServer(engine, { ownerId: "fairness", epoch: 1, build: "test" });
  const connected: ProtocolClient[] = [],
    ports: MessagePort[] = [];
  try {
    for (let i = 0; i < clients; i++) {
      const { port1, port2 } = new MessageChannel();
      ports.push(port1, port2);
      server.accept(port1);
      const client = new ProtocolClient();
      await client.connect(port2);
      connected.push(client);
    }
    return await run(connected, harness);
  } finally {
    for (const client of connected) client.close();
    const stop = server.quiesce("closing");
    await stop.drained;
    stop.finish();
    for (const port of ports) port.close();
    await engine.close();
    await harness.close();
  }
}

const lsnOf = (result: { summary: { lsn?: unknown } }) => Number(result.summary.lsn);

it("serves a waiting write before every write that arrives after its blocker ends, generated", async () => {
  const reach = createReach("next-writer-turn-fairness", WRITER_TURN_FAIRNESS_REACH);
  for (const seed of seedsFor("next-writer-turn-fairness", [69101, 69102]))
    for (const [before, after, waiter, end] of fc.sample(
      fc.tuple(
        fc.integer({ min: 0, max: 4 }),
        fc.integer({ min: 1, max: 8 }),
        fc.constantFrom("insert", "alter"),
        fc.constantFrom("COMMIT", "ROLLBACK"),
      ),
      { seed, numRuns: 12 },
    )) {
      reach.beginHistory();
      const context = JSON.stringify({ seed, before, after, waiter, end });
      const trace = await owner(3 + before + after, async ([a, b, e, ...writers], harness) => {
        if (a === undefined || b === undefined || e === undefined) throw new Error("no clients");
        await a.query("CREATE TABLE t (id integer PRIMARY KEY)");
        await a.query("CREATE TABLE gate (id integer PRIMARY KEY)");
        await a.query("BEGIN");
        await a.query("ALTER TABLE t ADD COLUMN k integer");
        // B waits for A's lock on t.
        const waiting = b
          .query(
            waiter === "insert"
              ? "INSERT INTO t (id) VALUES (7)"
              : "ALTER TABLE t ADD COLUMN w integer",
          )
          .then(lsnOf);
        await vi.waitFor(() => {
          expect(harness.path.waitingWriters).toBe(1);
        });
        // E's BEGIN, and unrelated writes PostgreSQL would run at once, arrive while A is open:
        // they may go before B (they do in PostgreSQL).
        const eBegins = e.query("BEGIN");
        const send = (client: ProtocolClient | undefined, i: number) => {
          if (client === undefined) throw new Error("no client");
          return client.query(`INSERT INTO gate VALUES (${String(i)})`).then(lsnOf);
        };
        const early = writers.slice(0, before).map((client, i) => send(client, i));
        await vi.waitFor(() => {
          expect(harness.path.waitingWriters).toBe(2 + before);
        });
        await a.query(end);
        // E takes the turn and keeps it while every late write arrives: deterministic, they are
        // all queued before E ends, and none may go before B.
        await eBegins;
        await e.query("INSERT INTO gate VALUES (1000)");
        const late = writers.slice(before).map((client, i) => send(client, before + i));
        await vi.waitFor(() => {
          expect(harness.path.waitingWriters).toBe(1 + before + after);
        });
        const eLsn = lsnOf(await e.query("COMMIT"));
        const [bLsn, earlyLsns, lateLsns] = await Promise.all([
          waiting,
          Promise.all(early),
          Promise.all(late),
        ]);
        return { b: bLsn, e: eLsn, early: earlyLsns, late: lateLsns };
      });
      // No write that arrived after A ended goes before B.
      expect(
        trace.late.filter((lsn) => lsn < trace.b),
        `${context}: writes sent after A's end committed before the waiter (${JSON.stringify(trace)})`,
      ).toEqual([]);
      // Bounded: at most E and the writes queued when A ended go before it.
      expect(
        trace.early.filter((lsn) => lsn < trace.b).length,
        `${context}: ${JSON.stringify(trace)}`,
      ).toBeLessThanOrEqual(before);
      reach.reach(
        before > 0
          ? "writers queued while the holder was open"
          : "no writer queued before the holder ended",
      );
      reach.reach(end === "COMMIT" ? "the holder committed" : "the holder rolled back");
      if (waiter === "alter") reach.reach("a waiting schema change");
    }
  reach.assertReached();
}, 300_000);
