/**
 * Requests beside an administration command that runs for a long time.
 *
 * Law: docs, Storage, "Checking integrity": `checkIntegrity()` is "non-blocking" and runs "even while
 * other tabs are reading and writing"; `compact()` and `reindex()` likewise. So no number of requests
 * after such a command waits for it to end. protocol.ts "Exactly-once" holds as before: across a
 * reconnect each write takes effect once; a command that only reads is answered from the new
 * connection; one that changes the store is not run again and fails with an unknown outcome
 * (`SessionLostError`). And one client never has more at its owner than a window of requests
 * (`MAX_OUTSTANDING_REQUESTS`) and 64 such commands.
 *
 * Generated: up to five commands of every kind, started among writes, reads and transactions, held
 * at the owner while the client makes up to 700 requests, one after another or many at once; then
 * a cancelled command, a reconnect, or both, more requests than another window, and the commands
 * go on. The owner, its write path and its ledger are the real ones; only the start of a held
 * command waits.
 *
 * Limits: one client, and an owner that lives on (its ledger is the one the reconnect meets).
 * `migrate()` is held too, but as a plan that changes nothing.
 */
import { afterAll, expect, it, vi } from "vitest";
import { heavyTestTimeout } from "../../engine/storage-test-helpers.js";
import { column, schema, table } from "../../engine/schema.js";
import {
  ADMINISTRATION_WINDOW_REACH,
  createReach,
  RECONNECT_ORDER_REACH,
} from "../../testing/reach.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import { MAX_OUTSTANDING_REQUESTS } from "../format/ledger.js";
import type { OwnerSnapshotOperations } from "../owner/snapshot-connection.js";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import { publicOwner } from "./public-owner.test.fixture.js";

vi.setConfig({ testTimeout: heavyTestTimeout(120_000) });
const reach = createReach("next-administration-window", ADMINISTRATION_WINDOW_REACH);
const order = createReach("next-reconnect-order", RECONNECT_ORDER_REACH);
const MAX_COMMANDS_AT_ONCE = 64;

const READS = ["checkIntegrity", "catalog", "memoryStats", "storageStats"] as const;
const CHANGES = ["compact", "reindex", "migrate"] as const;
type Command = (typeof READS)[number] | (typeof CHANGES)[number];
const held = new Set<string>([...READS, ...CHANGES]);
const LONG = new Set<Command>(["checkIntegrity", ...CHANGES]);
const isRead = (op: string) => (READS as readonly string[]).includes(op);

const tables = schema([
  table("t", { id: column.integer().unique(), v: column.integer().nullable() }),
]);

/** The owner and its client, with a gate before every administration command. */
async function open() {
  const owner = await publicOwner();
  const client = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
  await client.migrate(tables);
  await client.execute("CREATE TABLE u(id INTEGER PRIMARY KEY, v INTEGER)");
  await client.execute("CREATE INDEX u_v ON u(v)");
  await client.execute("INSERT INTO u SELECT n, n % 7 FROM generate_series(1, 200) x(n)");
  let release!: () => void, gate!: Promise<void>;
  const hold = (): void => {
    gate = new Promise((resolve) => (release = resolve));
  };
  hold();
  /** Commands that reached the owner, and those there now. */
  const entered: string[] = [];
  let inside = 0,
    most = 0;
  const admin = owner.engine.admin.bind(owner.engine);
  owner.engine.admin = async (op, ...rest) => {
    if (!held.has(op)) return admin(op, ...rest);
    entered.push(op);
    most = Math.max(most, ++inside);
    try {
      await gate;
      return await admin(op, ...rest);
    } finally {
      inside--;
    }
  };
  const ports: MessageChannel[] = [];
  let port = owner.channel.port1;
  return {
    client,
    owner,
    hold,
    release: () => {
      release();
    },
    entered,
    most: () => most,
    /** From here on nothing reaches the owner, until a reconnect: it died, or its port did. */
    lose() {
      port.postMessage = () => undefined;
    },
    async reconnect() {
      const next = new MessageChannel();
      ports.push(next);
      port = next.port1;
      owner.server.accept(next.port2);
      await owner.client.reconnect(next.port1);
    },
    async close() {
      release();
      await client.close();
      await owner.close();
      for (const { port1, port2 } of ports) {
        port1.close();
        port2.close();
      }
      expect(owner.core.harness.governor.usedBytes).toBe(0);
    },
  };
}

const outcomeOf = (promise: Promise<unknown>): Promise<{ value?: unknown; error?: Error }> =>
  promise.then(
    (value) => ({ value }),
    (error: unknown) => ({ error: error as Error }),
  );

function start(client: MinnowDatabaseClient, op: Command, signal: AbortSignal): Promise<unknown> {
  if (op === "reindex") return client.reindex("u", "u_v", { signal });
  if (op === "migrate") return client.migrate(tables, { signal });
  return client[op]({ signal });
}

for (const seed of seedsFor(
  "next-administration-window",
  [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16],
))
  it(`seed ${String(seed)}`, async () => {
    reach.beginHistory();
    const random = mulberry32(seed),
      int = (n: number) => Math.floor(random() * n),
      chance = (p: number) => random() < p,
      pick = <T>(of: readonly T[]) => of[int(of.length)] as T;
    const db = await open();
    const { client, entered } = db;
    const commands: Array<{
      op: Command;
      controller: AbortController;
      outcome: ReturnType<typeof outcomeOf>;
      cancelled: boolean;
      lost: boolean;
      settled: boolean;
    }> = [];
    let next = 0,
      done = 0;
    /** Ids whose INSERT was acknowledged. */
    const written = new Set<number>();
    const command = (op: Command) => {
      const controller = new AbortController();
      const outcome = outcomeOf(start(client, op, controller.signal));
      const entry = { op, controller, outcome, cancelled: false, lost: false, settled: false };
      void outcome.then(() => (entry.settled = true));
      commands.push(entry);
    };
    const request = async (): Promise<void> => {
      const id = ++next;
      if (id % 11 === 0) {
        await client.transaction(async (tx) => {
          await tx.execute("INSERT INTO t VALUES ($1, 1)", [id]);
          await tx.query("SELECT count(*) FROM t");
        });
        reach.reach("a transaction beside a command");
        written.add(id);
      } else if (id % 5 === 0) await client.query("SELECT count(*) FROM u WHERE v = 3");
      else {
        await client.execute("INSERT INTO t VALUES ($1, 2)", [id]);
        written.add(id);
      }
      done++;
    };
    /** Fails once nothing has been answered for ten seconds: the commands are still held. */
    const answered = async (work: Promise<unknown>): Promise<void> => {
      const ended = work.then(() => true);
      ended.catch(() => undefined);
      let seen = done,
        since = Date.now();
      const tick = () =>
        new Promise<boolean>((resolve) => {
          setTimeout(() => {
            resolve(false);
          }, 100);
        });
      while (!(await Promise.race([ended, tick()]))) {
        if (done !== seen) {
          seen = done;
          since = Date.now();
        } else if (Date.now() - since > 10_000)
          throw new Error(
            `request ${String(done + 1)} waits for a command that still runs (${commands.map(({ op }) => op).join(", ")})`,
          );
      }
    };
    const requests = async (count: number): Promise<void> => {
      if (chance(0.5)) {
        // One after another, with a command started among them now and then.
        const loop = async () => {
          for (let i = 0; i < count; i++) {
            if (commands.length < 5 && chance(0.01)) command(pick([...READS, ...CHANGES]));
            await request();
          }
        };
        await answered(loop());
        reach.reach("one after another");
      } else {
        const most = chance(0.5) ? 300 : 700;
        for (let left = count; left > 0; left -= most) {
          const length = Math.min(left, most);
          // A command among them now and then: it heads the window only once those before it are
          // answered, and no later request comes to make it room.
          const at = commands.length < 5 && chance(0.5) ? int(length / 4) : -1;
          const burst = Array.from({ length }, (_, i) => {
            if (i === at) command(pick([...READS, ...CHANGES]));
            return request();
          });
          if (at >= 0 && length - at > MAX_OUTSTANDING_REQUESTS)
            reach.reach("a command among many at once");
          await answered(Promise.all(burst));
        }
        reach.reach("many at once");
      }
    };
    try {
      for (let i = 1 + int(3); i > 0; i--) command(pick([...READS, ...CHANGES]));
      if (chance(0.5)) command("checkIntegrity");
      const few = chance(0.4);
      if (few) await requests(1 + int(40));
      else {
        await requests(MAX_OUTSTANDING_REQUESTS + int(450));
        reach.reach("more requests than the window");
      }
      const passed = next > MAX_OUTSTANDING_REQUESTS;
      for (const entry of commands) {
        expect(entry.settled, `${entry.op} ended while it was held`).toBe(false);
        if (!chance(0.25)) continue;
        entry.cancelled = true;
        entry.controller.abort(new Error("no longer needed"));
        if (passed) reach.reach("cancelled behind the window");
      }
      if (few || chance(0.6)) {
        const before = entered.filter((op) => isRead(op)).length;
        const flight = Array.from({ length: chance(0.4) ? 0 : 1 + int(100) }, async () => {
          const id = ++next;
          await client.execute("INSERT INTO t VALUES ($1, 3)", [id]);
          done++;
          written.add(id);
        });
        const cancelled = chance(0.3) ? commands.find((entry) => !entry.cancelled) : undefined;
        await db.reconnect();
        for (const entry of commands) if (!isRead(entry.op)) entry.lost = true;
        await answered(Promise.all(flight));
        if (flight.length > 0) reach.reach("writes in flight at a reconnect");
        // Each read that is still wanted starts again there at once.
        const again = commands.filter((entry) => isRead(entry.op) && !entry.cancelled).length;
        if (passed && commands.some((entry) => entry.lost)) reach.reach("a change not run again");
        if (cancelled !== undefined) {
          cancelled.cancelled = true;
          cancelled.controller.abort(new Error("no longer needed"));
          reach.reach("cancelled after a reconnect");
        }
        await requests(MAX_OUTSTANDING_REQUESTS + int(100));
        expect(entered.filter((op) => isRead(op)).length).toBeGreaterThanOrEqual(before + again);
        if (again > 0)
          reach.reach(passed ? "a read asked for again" : "a read asked for again, few requests");
      }
      db.release();
      for (const { op, outcome, cancelled, lost } of commands) {
        const { value, error } = await outcome;
        const label = `${op}${cancelled ? ", cancelled" : ""}${lost ? ", reconnected" : ""}`;
        if (error === undefined) {
          // The catalog and the statistics take one step: nothing of them is left to cancel.
          expect(lost || (cancelled && LONG.has(op)), label).toBe(false);
          expect(value, label).toBeTypeOf("object");
          if (op === "checkIntegrity") expect(value, label).toMatchObject({ ok: true });
        } else if (cancelled && error.message === "no longer needed") continue;
        else {
          expect(lost, `${label}: ${error.message}`).toBe(true);
          expect(error, label).toMatchObject({
            code: "MINNOW_SESSION_LOST",
            lost: "result",
            effect: "unknown",
          });
        }
      }
      // Fewer if one was cancelled before it was sent.
      expect(entered.filter((op) => !isRead(op)).length, "a change ran again").toBeLessThanOrEqual(
        commands.filter(({ op }) => !isRead(op)).length,
      );
      const rows = (await client.query<{ id: number }>("SELECT id FROM t ORDER BY id")).rows();
      expect(rows.map(({ id }) => id)).toEqual([...written].sort((a, b) => a - b));
      await expect(client.checkIntegrity()).resolves.toMatchObject({ ok: true });
      expect(db.owner.client.pendingCount).toBe(0);
      await db.close();
    } finally {
      // After a failure, only this: a graceful close would wait for the requests that failed it.
      db.release();
    }
  });

it("sends its owner a bounded number of commands at once", async () => {
  const db = await open();
  try {
    const all = Array.from({ length: 1_000 }, () => db.client.storageStats());
    for (let seen = -1; seen !== db.entered.length;) {
      seen = db.entered.length;
      await new Promise((resolve) => setTimeout(resolve, 200));
    }
    expect(db.most()).toBeGreaterThan(MAX_COMMANDS_AT_ONCE);
    expect(db.most()).toBeLessThanOrEqual(MAX_OUTSTANDING_REQUESTS + MAX_COMMANDS_AT_ONCE);
    // One that waits for its place can still be cancelled.
    const waiting = new AbortController();
    const check = outcomeOf(db.client.checkIntegrity({ signal: waiting.signal }));
    waiting.abort(new Error("no longer needed"));
    const late = new Promise((resolve) => setTimeout(resolve, 5_000, "still waiting"));
    expect(await Promise.race([check, late])).toMatchObject({
      error: { message: "no longer needed" },
    });
    db.release();
    await Promise.all(all);
    expect(db.entered).toHaveLength(1_000);
    // Those that ended count no more: the next ones hold up nothing either.
    db.hold();
    const next = db.client.storageStats();
    const writes = Promise.all(
      Array.from({ length: MAX_OUTSTANDING_REQUESTS + 50 }, (_, id) =>
        db.client.execute("INSERT INTO t VALUES ($1, 1)", [id]),
      ),
    ).then(() => "written");
    const held = new Promise((resolve) => setTimeout(resolve, 20_000, "still waiting"));
    expect(await Promise.race([writes, held])).toBe("written");
    db.release();
    await next;
    await db.close();
  } finally {
    db.release();
  }
});

/**
 * `describeCatalog()` and `explain()` belong to the default session, and a snapshot transfer to its
 * connection, so neither is asked for anew behind later requests, as `checkIntegrity()` is.
 *
 * Law: a session runs its requests in the order they were issued. So an inspection sees every change
 * issued before it. One that had to be sent again may see later ones too, if they committed on the
 * old connection; if nothing reached the old owner, all run on the new one, in order, and it sees
 * none. A transfer that has not begun begins on the new connection; one that has ends with its own
 * (`SnapshotHandleError`), and is never joined to another.
 *
 * Limits: the exported bytes are a stand-in; the transfer that carries them is the real one.
 */
for (const seed of seedsFor("next-reconnect-order", [1, 2, 3, 4, 5, 6, 7, 8]))
  it(`inspections and exports across reconnects: seed ${String(seed)}`, async () => {
    order.beginHistory();
    const random = mulberry32(seed),
      int = (n: number) => Math.floor(random() * n);
    const db = await open();
    db.release();
    const { client } = db;
    const exported = 5_000_000;
    const snapshots: OwnerSnapshotOperations = {
      governor: db.owner.core.harness.governor,
      importGrants: [],
      exportMinimumBytes: 0,
      async export(sink) {
        for (let at = 0; at < exported; at += 1_000_000)
          await sink.write(new Uint8Array(1_000_000));
      },
      import: () => Promise.reject(new Error("not used here")),
    };
    vi.spyOn(db.owner.engine, "snapshots", "get").mockReturnValue(snapshots);
    try {
      const columns = ["id", "v"];
      for (let round = 0; round < 25; round++) {
        const work: Array<Promise<unknown>> = [];
        const unheard = int(2) === 0;
        let changed = false,
          inspected = false;
        if (unheard) {
          db.lose();
          order.reach("nothing reached the old owner");
        }
        for (let count = 1 + int(6); count > 0; count--) {
          const kind = int(5),
            expected = [...columns];
          if (kind < 2) {
            const name = `c${String(columns.length)}`;
            columns.push(name);
            work.push(client.execute(`ALTER TABLE u ADD COLUMN ${name} INTEGER`));
            if (inspected) order.reach("a change behind an inspection");
            changed = true;
          } else if (kind < 4) {
            work.push(
              client.describeCatalog().then(({ tables: all }) => {
                const seen = all.find(({ name }) => name === "u")?.columns.map(({ name }) => name);
                expect(
                  unheard ? seen : seen?.slice(0, expected.length),
                  "the columns when it was issued",
                ).toEqual(expected);
              }),
            );
            if (changed) order.reach("an inspection behind a change");
            inspected = true;
          } else {
            // The last change before it, and the column that the next one adds.
            work.push(client.explain(`SELECT ${expected.at(-1) ?? ""} FROM u`));
            if (unheard)
              work.push(
                expect(
                  client.explain(`SELECT c${String(columns.length)} FROM u`),
                ).rejects.toMatchObject({ sqlState: "42703" }),
              );
            inspected = true;
          }
        }
        if (int(3) === 0) {
          const transfer = client.exportSnapshot();
          work.push(
            transfer.then(
              (bytes) => {
                expect(bytes.length).toBe(exported);
                if (unheard) order.reach("an export begun again");
              },
              (error: unknown) => {
                expect(unheard, "a transfer that never began").toBe(false);
                expect(error).toMatchObject({ name: "SnapshotHandleError" });
                order.reach("an export lost with its connection");
              },
            ),
          );
        }
        for (let turns = int(6); turns > 0; turns--) await new Promise((r) => setTimeout(r));
        await db.reconnect();
        await Promise.all(work);
      }
      await db.close();
    } finally {
      db.release();
    }
  });

afterAll(() => {
  reach.assertReached();
  order.assertReached();
});
