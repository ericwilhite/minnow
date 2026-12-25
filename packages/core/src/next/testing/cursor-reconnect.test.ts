/**
 * Cursors on the default session across reconnects (a new owner tab, a lost port).
 *
 * Law: docs, Transactions: a cursor outside a transaction reads the snapshot it took when it
 * opened, and the statements issued beside it run without waiting for it. A reconnect sends an
 * unanswered request again (owner/client.ts "Reconnect"), and what is sent again means what it
 * meant the first time: so no statement is refused because of an open cursor, and each cursor
 * gives the rows of one committed state. Only a cursor that has handed out rows is lost, with
 * `MINNOW_SESSION_LOST`.
 *
 * Generated: cursors of nothing to many frames, with a window that one frame fills, read in part,
 * to the end, or closed early; queries, writes and transactions beside them; reconnects while
 * any of them is on its way. Every committed state has one version in all its rows.
 *
 * Limits: one client whose owner lives on; cursors inside a transaction, with row locks or with a
 * volatile function hold their session by design (cursor-loop-write.test.ts).
 */
import { afterAll, expect, it, vi } from "vitest";
import { heavyTestTimeout } from "../../engine/storage-test-helpers.js";
import { createReach, CURSOR_RECONNECT_REACH } from "../../testing/reach.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import { publicOwner } from "./public-owner.test.fixture.js";

vi.setConfig({ testTimeout: heavyTestTimeout(120_000) });
const reach = createReach("next-cursor-reconnect", CURSOR_RECONNECT_REACH);
afterAll(() => {
  reach.assertReached();
});

/** Far below the 30 s after which the owner gives an abandoned cursor up. */
const QUICK_MS = heavyTestTimeout(10_000);
interface Row {
  readonly id: number;
  readonly ver: number;
}
interface Open {
  readonly frames: AsyncIterator<{ rows(): readonly Row[] }>;
  close(): Promise<unknown>;
  /** The oldest state it may read: what was committed when it was issued. */
  readonly from: number;
  /** Its first frame, asked for at once; it is on its way until this settles. */
  first: Promise<IteratorResult<{ rows(): readonly Row[] }>> | null;
  readonly rows: Row[];
  /** Whether its caller has had a frame, or its end. */
  handedOut: boolean;
  again: boolean;
}

for (const seed of seedsFor("next-cursor-reconnect", [1, 2, 3, 4, 5, 6, 7, 8]))
  it(`seed ${String(seed)}`, async () => {
    reach.beginHistory();
    const random = mulberry32(seed),
      int = (n: number) => Math.floor(random() * n),
      chance = (p: number) => random() < p;
    const owner = await publicOwner({ memtableRows: 64 });
    const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
    const channels: MessageChannel[] = [];
    /** Rows per committed version. */
    const states = [0];
    let version = 0;
    const cursors: Open[] = [];
    const quick = async <T>(what: string, work: Promise<T>): Promise<T> => {
      let timer: ReturnType<typeof setTimeout> | undefined;
      try {
        return await Promise.race([
          work,
          new Promise<never>((_, reject) => {
            timer = setTimeout(() => {
              reject(new Error(`${what} still waits`));
            }, QUICK_MS);
          }),
        ]);
      } finally {
        clearTimeout(timer);
      }
    };
    const open = () => {
      const cursor = db.cursor<Row>("SELECT id, ver, pad FROM t ORDER BY id", [], {
        frameRows: 1 + int(20),
        prefetchBytes: 1,
      });
      const frames = cursor[Symbol.asyncIterator]() as unknown as Open["frames"];
      const first = frames.next();
      const entry: Open = {
        frames,
        close: async () => frames.return?.(),
        from: version,
        first,
        rows: [],
        handedOut: false,
        again: false,
      };
      void first.then(
        () => (entry.handedOut = true),
        () => undefined,
      );
      cursors.push(entry);
    };
    const drop = (entry: Open) => cursors.splice(cursors.indexOf(entry), 1);
    /** Takes frames; true at the end. Rows of more than one state, or of none, are refused. */
    const take = async (entry: Open, most: number): Promise<boolean> => {
      for (let taken = 0; taken < most; taken++) {
        const next = await quick("a frame", entry.first ?? entry.frames.next());
        entry.first = null;
        if (next.done === true) {
          drop(entry);
          const seen = entry.rows[0]?.ver;
          if (seen === undefined) expect(states.slice(entry.from)).toContain(0);
          else {
            expect(seen).toBeGreaterThanOrEqual(entry.from);
            expect(entry.rows.map(({ id, ver }) => ({ id, ver }))).toEqual(
              Array.from({ length: states[seen] ?? -1 }, (_, id) => ({ id, ver: seen })),
            );
          }
          return true;
        }
        entry.rows.push(...next.value.rows());
      }
      return false;
    };
    /** One commit: some rows more, and the new version in all of them. */
    const write = async (more: number): Promise<void> => {
      const count = (states[version] ?? 0) + more,
        next = version + 1;
      states.push(count);
      const from = String(count - more),
        to = String(count - 1);
      await db.execute(
        `MERGE INTO t USING (SELECT n FROM generate_series(0, ${to}) AS x(n)) AS s ON t.id = s.n WHEN MATCHED THEN UPDATE SET ver = ${String(next)} WHEN NOT MATCHED THEN INSERT (id, ver, pad) VALUES (s.n, ${String(next)}, 'row ${from}')`,
      );
      version = next;
    };
    const reconnect = async () => {
      const channel = new MessageChannel();
      channels.push(channel);
      owner.server.accept(channel.port2);
      const opened = owner.client.reconnect(channel.port1);
      const before = new Set(cursors);
      await quick("a reconnect", opened);
      const waiting = cursors.filter((entry) => before.has(entry) && !entry.handedOut);
      for (const entry of waiting) entry.again = true;
      if (waiting.length > 0) reach.reach("a cursor sent again");
      if (waiting.length > 1) reach.reach("several cursors sent again at once");
    };
    try {
      await db.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, ver INTEGER, pad TEXT)");
      if (chance(0.8)) await write(1 + int(200));
      for (let step = 0; step < 60; step++) {
        const beside = cursors.some(({ again }) => again);
        const entry = cursors[int(cursors.length)];
        const kind = int(12);
        if (kind < 3) {
          if (cursors.length < 5) open();
        } else if (kind < 5) {
          if (entry !== undefined) await take(entry, 1 + int(12));
        } else if (kind === 5) {
          if (entry !== undefined) {
            reach.reach("closed before its end");
            drop(entry);
            await quick("a close", entry.close());
          }
        } else if (kind === 6) {
          await quick("a write", write(int(20)));
          if (beside) reach.reach("a statement beside a cursor sent again");
        } else if (kind === 7) {
          const { length } = (
            await quick("a query", db.query("SELECT id FROM t WHERE id >= 0"))
          ).rows();
          expect(length).toBe(states[version]);
          if (beside) reach.reach("a statement beside a cursor sent again");
        } else if (kind === 8) {
          await quick(
            "a transaction",
            db.transaction(async (tx) => {
              const rows = (await tx.query<Row>("SELECT id, ver FROM t")).rows();
              expect(rows.length).toBe(states[version]);
            }),
          );
          if (beside) reach.reach("a transaction beside a cursor sent again");
        } else {
          // Some requests on their way, then the reconnect.
          const wanted = states[version];
          const pending: Array<Promise<unknown>> = [];
          const writes = chance(0.4);
          if (chance(0.3)) {
            reach.reach("a query sent again");
            pending.push(
              db.query("SELECT id FROM t").then((result) => {
                const { length } = result.rows();
                expect(writes ? states.slice(-2) : [wanted]).toContain(length);
              }),
            );
          }
          if (writes) {
            pending.push(write(int(20)));
            reach.reach("a write sent again");
            if (chance(0.5) && cursors.length < 5) {
              open();
              reach.reach("a cursor behind a write sent again");
            }
          }
          if (chance(0.5) && cursors.length < 5) open();
          for (let turns = int(4); turns > 0; turns--) await new Promise((r) => setTimeout(r));
          await reconnect();
          if (chance(0.2)) {
            await reconnect();
            reach.reach("reconnected twice");
          }
          await quick("a request sent again", Promise.all(pending));
          for (const lost of cursors.filter(({ handedOut }) => handedOut)) {
            // Unless every frame had come already, it ends with the loss.
            await take(lost, 1_000).catch((error: unknown) => {
              expect(error).toMatchObject({ code: "MINNOW_SESSION_LOST" });
              reach.reach("a cursor lost with frames handed out");
              drop(lost);
            });
          }
        }
      }
      for (const entry of [...cursors]) expect(await take(entry, 1_000)).toBe(true);
      expect(await db.checkIntegrity()).toMatchObject({ ok: true });
    } finally {
      await db.close();
      await owner.close();
      for (const { port1, port2 } of channels) {
        port1.close();
        port2.close();
      }
    }
  });
