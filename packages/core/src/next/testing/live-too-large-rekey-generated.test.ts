/**
 * Rows get other primary keys while a live query of them is too large to show, and while it runs.
 *
 * Law: extensions/live-queries.mdx, "When a result is too large", and sql/changing-keys.mdx, "Live
 * queries". Such a query rests, also when its tables change: only rows that are gone end the rest
 * early, and a changed key takes none away. `onKeyChanges` hears of the keys meanwhile. Once the
 * result fits, its rows are those of a fresh read, and a row that was shown before the error and has
 * another key now is told as one `rekey`, from the key that was shown. After `refresh()` the rows come
 * whole instead, with `reset`. With forwarding, `keyChanges` lead from every key shown to the one of
 * today, either way. Without it none is listed.
 *
 * The clock of the owner is moved here, so a rest ends only where the test says so. Rows get keys
 * that no row had: mutable-keys-live.test.ts has the other cases.
 */
import { afterAll, expect, it, vi } from "vitest";
import { until as pollUntil } from "../async.test-support.js";
import { createReach } from "../../testing/reach.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import type { KeyChange } from "../owner/api.js";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import { WITH_FORWARDS, WITHOUT_FORWARDS } from "./live-runtime.test-support.js";
import { publicOwner } from "./public-owner.test.fixture.js";

vi.setConfig({ testTimeout: 120_000 });

const SHAPES = ["sorted rows", "rows as they are found", "rows by the keys they had"] as const;
const MOVES = ["one row", "one row twice", "a few rows", "all rows"] as const;
const reach = createReach("live queries that are too large while keys change", [
  ...SHAPES,
  ...MOVES,
  "with forwarding",
  "without forwarding",
  "keys changed while it rested",
  "keys changed during a run that was refused",
  "keys changed during a run that was shown",
  "a rekey told over an error",
  "a new row beside those that moved",
]);
afterAll(() => reach.assertReached());

const until = (check: () => boolean) => pollUntil(check, 20_000, 1);
const CAP = 48 << 20;
/** What the worker keeps for live queries. */
const SHARE = (CAP * 7) / 8 / 4;
const TEXT = 20_000;
interface Row {
  readonly id: number;
  /** The row, whatever its key is. */
  readonly n: number;
  readonly v: string;
}
const brief = (rows: readonly Row[]) =>
  rows.map(({ id, n, v }) => ({ id, n, v: `${String(v.length)} ${v.slice(-6)}` }));

const SEEDS = Array.from({ length: 12 }, (_, at) => 0x7e01 + at);
for (const seed of seedsFor("next-live-too-large-rekey", SEEDS))
  it(`shows every row under its key once it fits (seed ${String(seed)})`, async () => {
    reach.beginHistory();
    const random = mulberry32(seed);
    const int = (n: number) => Math.floor(random() * n);
    const real = performance.now.bind(performance);
    let ahead = 0;
    const clock = vi.spyOn(performance, "now").mockImplementation(() => real() + ahead);
    vi.useFakeTimers({ toFake: ["setInterval", "clearInterval"] });
    const forwarding = seed % 2 === 0;
    reach.reach(forwarding ? "with forwarding" : "without forwarding");
    const owner = await publicOwner({
      capBytes: CAP,
      keyForwarding: forwarding ? WITH_FORWARDS : WITHOUT_FORWARDS,
    });
    const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
    const live = owner.engine.live;
    if (live === undefined) throw new Error("Missing live runtime");
    const pass = async (seconds: number) => {
      for (let second = 0; second < seconds; second++) {
        ahead += 1_000;
        vi.advanceTimersByTime(1_000);
        await new Promise((resolve) => setTimeout(resolve, 2));
      }
    };
    const idle = () => {
      const { dirty, running, waiting } = live.stats;
      const heard = live.seenLsn === live.feed.probe();
      // Maintenance commits too, and tells nobody. And a query runs again only once its key changes,
      // which found no memory, are sent. Both are seen at a look at the clock.
      if (!heard || (dirty > 0 && running + waiting === 0)) vi.advanceTimersByTime(1_000);
      return heard && dirty + running + waiting === 0;
    };

    const shape = SHAPES[Math.floor(seed / 2) % SHAPES.length] ?? "sorted rows";
    reach.reach(shape);
    const fitting = Math.floor((SHARE * 0.4) / TEXT);
    const total = Math.floor((SHARE * (1.4 + random() / 2)) / TEXT);
    const sql = {
      "sorted rows": "SELECT id, n, v FROM t ORDER BY v DESC, n",
      "rows as they are found": "SELECT id, n, v FROM t",
      "rows by the keys they had": `SELECT id, n, v FROM t WHERE id IN (${Array.from({ length: total + 1 }, (_, at) => String(at + 1)).join(", ")}) ORDER BY n`,
    }[shape];
    // The large query's runs, and what happens as the next one has begun.
    let runs = 0,
      cost = 0,
      meanwhile: (() => Promise<unknown>) | null = null,
      /** The change that has begun, and whether it ended before the run went on. */
      changing: Promise<unknown> = Promise.resolve();
    const inTime = { change: false };
    const { governor } = owner.core.harness;
    /**
     * Starts the change. The run goes on once that is committed, or once it waits for memory: that
     * may be what the run itself holds.
     */
    const change = async (begin: () => Promise<unknown>) => {
      let ended = false;
      changing = begin().finally(() => (ended = true));
      // Whoever awaits it hears of an error.
      changing.catch(() => undefined);
      await until(() => ended || governor.queued);
      inTime.change = ended;
    };
    const openSession = owner.engine.openSession.bind(owner.engine);
    vi.spyOn(owner.engine, "openSession").mockImplementation((...args) => {
      const session = openSession(...args);
      if (args[0] !== "live") return session;
      runs++;
      const run = session.run.bind(session);
      vi.spyOn(session, "run").mockImplementation((...input) => {
        ahead += cost;
        const execution = run(...input);
        const next = execution.results.next.bind(execution.results);
        vi.spyOn(execution.results, "next").mockImplementation(async () => {
          const begin = meanwhile;
          meanwhile = null;
          if (begin !== null) await change(begin);
          return next();
        });
        return execution;
      });
      return session;
    });

    /** Key by row. */
    const table = new Map<number, number>();
    let newest = 1_000_000;
    const insert = async (from: number, to: number) => {
      for (let at = from; at <= to; at += 100) {
        const last = Math.min(to, at + 99);
        await db.execute(
          `INSERT INTO t SELECT i, i, repeat('x', ${String(TEXT)}) || i
           FROM generate_series(${String(at)}, ${String(last)}) g(i)`,
        );
        for (let n = at; n <= last; n++) table.set(n, n);
      }
    };
    /** Gives new keys to rows, to one that is shown at least. */
    const move = async () => {
      const kind = MOVES[int(MOVES.length)] ?? "one row";
      reach.reach(kind);
      const first = 1 + int(fitting);
      const last = kind === "all rows" ? total : kind === "a few rows" ? first + 5 : first;
      for (let turn = kind === "one row twice" ? 2 : 1; turn > 0; turn--) {
        newest += 10_000;
        await db.execute("UPDATE t SET id = n + $1 WHERE n BETWEEN $2 AND $3", [
          newest,
          kind === "all rows" ? 1 : first,
          last,
        ]);
        for (const n of table.keys())
          if ((kind === "all rows" || n >= first) && n <= last) table.set(n, n + newest);
      }
    };

    try {
      await db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, n INTEGER, v TEXT)");
      await insert(1, fitting);
      const heard: KeyChange[] = [];
      await db.onKeyChanges((changes) => void heard.push(...changes));
      const store = db.liveQuery<Row>(sql, [], { key: "id", table: "t" });
      let shown: readonly Row[] = [];
      let failedSince = false,
        /** The next result comes whole. */
        refreshed = false;
      const told: KeyChange[] = [];
      const errors: unknown[] = [];
      const listen = () => {
        const now = store.getSnapshot();
        if (now.status === "error") failedSince = true;
        if (now.status !== "ready" || now.rows === shown) return;
        const before = new Map(shown.map((row) => [row.id, row]));
        const first = shown.length === 0;
        shown = now.rows;
        told.push(...(now.keyChanges ?? []));
        if (first) return;
        const keys = new Set(now.rows.map(({ id }) => id));
        const byRow = new Map(now.rows.map((row) => [row.n, row.id]));
        const expected = [...before.values()].flatMap(({ id, n }) => {
          const to = byRow.get(n);
          return to === undefined || keys.has(id) || before.has(to) ? [] : [[id, to]];
        });
        const rekeys = (now.changes ?? []).flatMap((change) =>
          change.type === "rekey" ? [[change.from, change.key]] : [],
        );
        expect(now.reset).toBe(refreshed);
        expect(rekeys.sort()).toEqual(refreshed ? [] : expected.sort());
        if (rekeys.length > 0 && failedSince) reach.reach("a rekey told over an error");
        failedSince = refreshed = false;
      };
      store.subscribe(() => {
        try {
          listen();
        } catch (error) {
          errors.push(error);
        }
      });
      const status = () => {
        if (errors.length > 0) throw errors[0];
        return store.getSnapshot().status;
      };
      /** The result at rest, against a fresh read and the keys told so far. */
      const compare = async (label: string) => {
        await until(() => status() === "ready" && idle());
        const fresh = brief((await db.query<Row>(sql)).rows());
        const rows = brief(store.getSnapshot().rows);
        const order = (all: typeof rows) =>
          shape === "rows as they are found" ? all.sort((a, b) => a.n - b.n) : all;
        expect(order(rows), label).toEqual(order(fresh));
        for (const { id, n } of rows) expect(id, label).toBe(table.get(n));
        if (!forwarding) expect(told, label).toEqual([]);
        else
          for (const { id, n } of rows)
            expect(
              told.reduce((at: unknown, one) => (one.from === at ? one.to : at), n),
              label,
            ).toBe(id);
      };
      await compare("at first");

      meanwhile = move;
      await db.execute("UPDATE t SET v = v || '!' WHERE n = 1");
      await until(() => meanwhile === null);
      await changing;
      await compare("keys changed while it ran");
      if (inTime.change) reach.reach("keys changed during a run that was shown");

      // It rests half a minute then.
      cost = 3_000;
      const early = random() < 0.5;
      await insert(fitting + 1, total);
      await until(() => status() === "error" && idle());
      if (early) {
        // It starts at once, and is refused again.
        meanwhile = move;
        void store.refresh();
        refreshed = true;
        await until(() => meanwhile === null);
        await changing;
        await until(() => status() === "error" && idle());
        if (inTime.change) reach.reach("keys changed during a run that was refused");
        else {
          // The table's number of rows, an estimate, counts those of a statement that has not ended.
          // A rest that began beside one may end early, once: the one below begins after it.
          const before = runs;
          void store.refresh();
          await until(() => runs > before && status() === "error" && idle());
        }
      }
      expect(store.getSnapshot()).toMatchObject({
        error: { code: "MINNOW_MEMORY_ADMISSION", overCap: true },
      });
      const known = runs;
      for (let turn = 1 + int(4); turn > 0; turn--) await move();
      newest += 10_000;
      await db.execute("UPDATE t SET id = $1 WHERE n = 1", [newest]);
      table.set(1, newest);
      await pass(5);
      await until(idle);
      expect(runs, "a changed key ends no rest").toBe(known);
      reach.reach("keys changed while it rested");
      expect(brief(store.getSnapshot().rows), "the rows shown stay").toEqual(brief(shown));
      if (forwarding)
        // It needs no result for that.
        await until(() => heard.at(-1)?.to === newest);

      await db.execute("DELETE FROM t WHERE n > $1", [fitting]);
      for (let n = fitting + 1; n <= total; n++) table.delete(n);
      if (random() < 0.5) {
        await insert(total + 1, total + 1);
        reach.reach("a new row beside those that moved");
      }
      if (random() < 0.5) meanwhile = move;
      await pass(3);
      await until(() => status() === "ready");
      await until(() => meanwhile === null);
      await changing;
      await compare("it fits again");
      if (forwarding) {
        const all = (changes: readonly KeyChange[]) => changes.map(({ from, to }) => [from, to]);
        expect(all(heard).slice(0, told.length)).toEqual(all(told));
      }
      await store.close();
    } finally {
      vi.useRealTimers();
      await db.close();
      await owner.close();
      clock.mockRestore();
    }
    expect(governor.usedBytes).toBe(0);
  });
