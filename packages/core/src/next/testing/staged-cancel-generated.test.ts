/**
 * Large statements in a transaction whose rows spill to storage before COMMIT (access/write-path.ts
 * "What stages"), cancelled, rolled back to a savepoint, or refused memory on the way.
 *
 * Law: access/modify.ts `Statement.rollback` ("Undoes everything the statement wrote") and
 * access/write-path.ts `rollbackToAsync`; a transaction's rows are exactly its own statements'
 * that stand. The model is a map of the rows, kept beside the SQL.
 *
 * Generated: OPFS or IndexedDB, caps of 22 to 32 MiB, memtables of 256 rows to the default, rows of
 * 10 to 600 bytes; three savepoints a transaction, each around one large UPDATE, DELETE, upsert or
 * INSERT, cancelled after some event-loop turns or while a stage is being written, or with some
 * memory growths refused; half the histories yield at nearly every check of the clock. After every
 * statement the rows and three indexes match the model inside the transaction; after every
 * transaction also outside it, and `checkIntegrity()` is clean; some histories reopen.
 */
import { afterEach, expect, it, vi } from "vitest";
import { createReach, STAGED_CANCEL_REACH } from "../../testing/reach.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import { Governor } from "../memory/governor.js";
import type { MinnowDatabase } from "../owner/database.js";
import { taskClock } from "../task.js";
import { FullStorageWorld } from "./full-storage.test-support.js";

/** The writer of the newest staging, and how many rows a memtable holds (0: the default). */
const staging = vi.hoisted(() => ({
  rows: 0,
  count: 0,
  writer: null as { readonly state: string } | null,
}));
const stagingNow = () => staging.writer?.state === "open" || staging.writer?.state === "publishing";

vi.mock("../write/engine.js", async (original) => {
  const actual = await original<typeof import("../write/engine.js")>();
  type Input = Parameters<typeof actual.openWritePath>[0];
  return {
    ...actual,
    openWritePath: (input: Input) => {
      const beginWrite = input.space.beginWrite.bind(input.space);
      input.space.beginWrite = (...args) => {
        const writer = beginWrite(...args);
        if (args[0] === "stage") {
          staging.count++;
          staging.writer = writer;
        }
        return writer;
      };
      // The engine reads `tuning` from its input; only tests give one.
      const tuned = { ...input, tuning: { memtableRows: staging.rows } };
      return actual.openWritePath(staging.rows === 0 ? input : tuned);
    },
  };
});

/** Due at every check but a few after each yield, as a slow machine's clock would be. */
function dueOften(seed: number): () => void {
  const random = mulberry32(seed);
  let left = 1;
  const begin = taskClock.begin.bind(taskClock);
  const spies = [
    vi.spyOn(taskClock, "begin").mockImplementation(() => {
      left = 1 + Math.floor(random() * 20);
      begin();
    }),
    vi.spyOn(taskClock, "due").mockImplementation(() => left-- <= 0),
  ];
  return () => {
    for (const spy of spies) spy.mockRestore();
  };
}

afterEach(() => {
  vi.restoreAllMocks();
});

type Row = readonly [id: number, u: number, g: number, v: number, pad: string];
type Rows = ReadonlyMap<number, Row>;
interface Reader {
  query(sql: string): Promise<{ tuples(): unknown }>;
}
interface Runner extends Reader {
  execute(sql: string, params?: never[], options?: { signal?: AbortSignal }): Promise<unknown>;
}
const MiB = 1024 * 1024;
const HISTORIES = 8;

for (const seed of seedsFor("next-staged-cancel", [0x57a6e, 0x57a6f]))
  it(`cancelled and rolled back statements of a staged transaction leave nothing (seed ${String(seed)})`, async () => {
    const reach = createReach("staged cancel", STAGED_CANCEL_REACH);
    for (let at = 0; at < HISTORIES; at++) {
      reach.beginHistory();
      await history(seed + at * 7919, (state) => {
        reach.reach(state);
      });
      vi.restoreAllMocks();
    }
    reach.assertReached();
  }, 240_000);

async function history(
  seed: number,
  reach: (state: (typeof STAGED_CANCEL_REACH)[number]) => void,
): Promise<void> {
  const random = mulberry32(seed);
  const int = (n: number) => Math.floor(random() * n);
  const chance = (p: number) => random() < p;
  const pick = <T>(from: readonly T[]): T => from[int(from.length)] as T;
  const store = pick(["OPFS", "IndexedDB"] as const);
  const memoryLimitBytes = pick([22, 23, 24, 26, 32]) * MiB;
  staging.rows = pick([256, 512, 1024, 0]);
  staging.writer = null;
  const size = pick([1500, 4000, 9000]);
  const wide = pick([10, 200, 600]);
  const slices = chance(0.5);
  const refusing = mulberry32(seed ^ 77);
  let refuse = 0;
  const world = new FullStorageWorld({ store, durability: "strict", seed });
  let db: MinnowDatabase = await world.page({ memoryLimitBytes });
  // An optional growth may be refused at any time: other work can hold the memory.
  const governor = Governor.prototype as unknown as {
    grow(grant: unknown, bytes: number, required?: boolean): boolean;
  };
  // eslint-disable-next-line @typescript-eslint/unbound-method -- Called with its receiver below.
  const grow = governor.grow;
  vi.spyOn(governor, "grow").mockImplementation(function (this: unknown, grant, bytes, required) {
    if (required !== true && refuse > 0 && refusing() < refuse) return false;
    return grow.call(this, grant, bytes, required);
  });

  let rows: Rows;
  let serial = 0;
  const pad = (letter: string) => letter.repeat(wide);
  /** One large statement and the rows after it. */
  const statement = (before: Rows): { readonly sql: string; readonly after: Rows } => {
    const from = int(size);
    const to = from + 1 + int(chance(0.7) ? size : 100);
    const k = ++serial;
    const letter = pick(["a", "b", "c", "d"]);
    const after = new Map(before);
    const range = `BETWEEN ${String(from)} AND ${String(to)}`;
    const change = (next: (row: Row) => Row | null) => {
      for (let id = from; id <= to; id++) {
        const row = after.get(id);
        if (row === undefined) continue;
        const changed = next(row);
        if (changed === null) after.delete(id);
        else after.set(id, changed);
      }
    };
    switch (int(5)) {
      case 0:
        change(([id, u, g]) => [id, u, g, k, letter]);
        return {
          sql: `UPDATE t SET v = ${String(k)}, pad = '${pad(letter)}' WHERE id ${range}`,
          after,
        };
      case 1:
        change(() => null);
        return { sql: `DELETE FROM t WHERE id ${range}`, after };
      case 2:
        change(([id, u, g, v, p]) => [id, u, (g + 1) % 17, v, p]);
        return { sql: `UPDATE t SET g = (g + 1) % 17 WHERE id ${range}`, after };
      case 3: {
        const base = 10_000_000 + k * 100_000;
        for (let id = base; id <= base + to - from; id++)
          after.set(id, [id, id, id % 17, k, letter]);
        return {
          sql: `INSERT INTO t SELECT i, i, i % 17, ${String(k)}, '${pad(letter)}' FROM generate_series(${String(base)}, ${String(base + to - from)}) s(i)`,
          after,
        };
      }
      default: {
        const shift = 1_000_000 * k;
        for (let id = from; id <= to; id++) {
          const row = after.get(id);
          after.set(
            id,
            row === undefined
              ? [id, id + shift, id % 17, k, letter]
              : [id, row[1], row[2], row[3] + k, letter],
          );
        }
        return {
          sql: `INSERT INTO t SELECT i, i + ${String(shift)}, i % 17, ${String(k)}, '${pad(letter)}' FROM generate_series(${String(from)}, ${String(to)}) s(i) ON CONFLICT (id) DO UPDATE SET v = t.v + excluded.v, pad = excluded.pad`,
          after,
        };
      }
    }
  };
  const verify = async (on: Reader, want: Rows, where: string) => {
    const read = async (sql: string) => (await on.query(sql)).tuples();
    const all = [...want.values()].sort((a, b) => a[0] - b[0]);
    const at = `seed ${String(seed)}, ${where}`;
    expect(await read("SELECT id, u, g, v, substr(pad, 1, 1) FROM t ORDER BY id"), at).toEqual(all);
    const g = int(17);
    expect(await read(`SELECT v, id FROM t WHERE g = ${String(g)} ORDER BY v, id`), at).toEqual(
      all
        .filter((row) => row[2] === g)
        .map((row) => [row[3], row[0]] as const)
        .sort((a, b) => a[0] - b[0] || a[1] - b[1]),
    );
    const some = all[int(Math.max(1, all.length))];
    if (some !== undefined)
      expect(await read(`SELECT id FROM t WHERE u = ${String(some[1])}`), at).toEqual([[some[0]]]);
    const id = int(size);
    const row = want.get(id);
    expect(await read(`SELECT v FROM t WHERE id = ${String(id)}`), at).toEqual(
      row === undefined ? [] : [[row[3]]],
    );
  };
  /** Runs `sql`, cancelled after `turns` event-loop turns (of a stage, for half of them). */
  const run = async (on: Runner, sql: string): Promise<boolean> => {
    const cancel = new AbortController();
    const cancels = chance(0.6);
    const inStage = chance(0.5);
    let left = inStage ? int(23) : int(400);
    let watching = cancels;
    const watch = () => {
      if (!watching) return;
      if ((!inStage || stagingNow()) && left-- <= 0) {
        if (stagingNow()) reach("cancelled while a stage was being written");
        cancel.abort(new DOMException("cancelled", "AbortError"));
      } else setImmediate(watch);
    };
    if (cancels) setImmediate(watch);
    refuse = chance(0.3) ? pick([0.02, 0.2]) : 0;
    const refusals = refuse > 0;
    try {
      await on.execute(sql, [], cancels ? { signal: cancel.signal } : {});
      if (refusals) reach("a statement ran through refused growths");
      return true;
    } catch (error) {
      const { name, sqlState } = error as { name?: string; sqlState?: string };
      if (cancel.signal.aborted) reach("a statement was cancelled");
      else if (sqlState !== "53200") throw error;
      expect(["AbortError", "MemoryAdmissionError", "StatementCancelledError"]).toContain(name);
      return false;
    } finally {
      watching = false;
      refuse = 0;
    }
  };

  try {
    await db.execute(
      "CREATE TABLE t (id INT PRIMARY KEY, u INT UNIQUE, g INT, v INT NOT NULL, pad TEXT)",
    );
    await db.execute("CREATE INDEX t_g ON t(g, v)");
    const loaded = new Map<number, Row>();
    for (let from = 0; from < size; from += 500) {
      const to = Math.min(size, from + 500) - 1;
      await db.execute(
        `INSERT INTO t SELECT i, i, i % 17, 0, '${pad("a")}' FROM generate_series(${String(from)}, ${String(to)}) s(i)`,
      );
      for (let id = from; id <= to; id++) loaded.set(id, [id, id, id % 17, 0, "a"]);
    }
    rows = loaded;
    for (let step = 0; step < 4; step++) {
      const stagesBefore = staging.count;
      const abandon = chance(0.3);
      let now = rows;
      const usual = slices ? dueOften(seed + step) : null;
      const abandoned = new Error("abandoned");
      const work = db.transaction(async (tx) => {
        for (let k = 0; k < 3; k++) {
          await tx.execute(`SAVEPOINT s${String(k)}`);
          const { sql, after } = statement(now);
          const stands = await run(tx, sql);
          if (!stands || chance(0.4)) {
            await tx.execute(`ROLLBACK TO s${String(k)}`);
            if (staging.count > stagesBefore) reach("ROLLBACK TO after a stage");
          } else now = after;
          await verify(tx, now, `step ${String(step)}, statement ${String(k)}`);
        }
        if (abandon) throw abandoned;
      });
      if (abandon) await expect(work).rejects.toBe(abandoned);
      else {
        await work;
        rows = now;
      }
      if (staging.count > stagesBefore)
        reach(abandon ? "a staged transaction rolled back" : "a staged transaction committed");
      usual?.();
      await verify(db, rows, `after step ${String(step)}`);
      const { ok, issues } = await db.checkIntegrity();
      expect(issues, `seed ${String(seed)}`).toEqual([]);
      expect(ok).toBe(true);
      if (chance(0.3)) {
        await db.close();
        db = await world.page({ memoryLimitBytes });
        await verify(db, rows, "after a reopen");
        reach("reopened");
      }
    }
  } finally {
    await db.close();
  }
}
