/**
 * Live queries whose refresh needs about as much memory as there is: several of them over one
 * table, one commit that touches all, and a cap at which plan and result fit together, only just,
 * or not at all. An open cursor may keep part of the memory, and gives it back later.
 *
 * Law (site docs, live queries, "How many fit"): every refresh ends after a bounded number of runs.
 * It delivers what a fresh query finds, or the subscriber gets the error beside the rows it has. A
 * query in error runs again once its data change or memory comes back, one that can never fit after
 * a rest ("When a result is too large").
 */
import { afterAll, expect, it, vi } from "vitest";
import { createReach } from "../../testing/reach.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import { MemoryAdmissionError } from "../memory/governor.js";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import { publicOwner } from "./public-owner.test.fixture.js";

type Row = Record<string, unknown> & { readonly id: number };
const reach = createReach("live queries that need all the memory", [
  "rows of many columns",
  "sorted by a column without an index",
  "a refresh that was refused and then delivered",
  "a plan without room beside an open cursor",
  "a result without room beside an open cursor",
  "a write beside an open cursor",
  "a result too large for the live share",
  "a plan that does not fit alone",
  "an error beside rows that were shown",
  "recovered from an error by a commit",
  "recovered from an error without a commit once memory came back",
  "results in turn beside a writer that never stops",
]);
afterAll(() => reach.assertReached());

/** Refused beside others, and alone, before a refresh ends (live/runtime.ts). */
const MOST_RUNS = 2 + 3;
const CAPS = [22, 24, 28, 32, 40] as const;

for (const seed of seedsFor("next-live-refresh-generated", [
  ...Array.from({ length: 10 }, (_, at) => 0x2a001 + at),
  0x2a018,
  0x2a01c,
  0x2a022,
  0x2a024,
  0x2a029,
  980004,
  980006,
]))
  it(`every refresh ends, and what it leaves is current or says why not (seed ${String(seed)})`, async () => {
    reach.beginHistory();
    const random = mulberry32(seed);
    const int = (n: number) => Math.floor(random() * n);
    const capBytes = (CAPS[seed % CAPS.length] ?? 24) << 20;
    const sorted = random() < 0.4;
    // With less memory an ordinary query of 75 columns has no room either.
    const columns = random() < 0.75 ? (capBytes < 24 << 20 ? 60 : 75) : 3;
    const width = columns === 3 ? 500 : 7,
      bytes = columns === 3 ? 1_600 : 1_000;
    // From half of the live share to more than all of it.
    const rows = Math.floor((capBytes / 5 / bytes) * (0.5 + random()));
    const count = 2 + int(4);
    if (columns > 3) reach.reach("rows of many columns");
    if (sorted) reach.reach("sorted by a column without an index");
    const owner = await publicOwner({ capBytes });
    const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
    const names = Array.from({ length: columns }, (_, at) => `c${String(at)}`);
    const values = (letter: string, factor: number) =>
      names
        .map((_, at) => `rpad('${letter}' || (i * ${String(at + factor)}), ${String(width)}, 'x')`)
        .join(", ");
    // The same rows here, so that what is expected does not depend on a query that has to fit.
    let model: Row[] = [];
    const write = (letter: string, factor: number, to: number) => {
      const written = Array.from({ length: to }, (_, at) => ({
        id: at + 1,
        ...Object.fromEntries(
          names.map((name, column) => [
            name,
            (letter + String((at + 1) * (column + factor))).padEnd(width, "x").slice(0, width),
          ]),
        ),
      }));
      model = [...written, ...model.slice(to)];
    };
    const expected = (limit: number) => {
      const order = (row: Row) => (sorted ? String(row.c1) : "");
      return [...model]
        .sort((a, b) => (order(a) < order(b) ? -1 : order(a) > order(b) ? 1 : a.id - b.id))
        .slice(0, limit);
    };
    const live = () => {
      if (owner.engine.live === undefined) throw new Error("No live queries here");
      return owner.engine.live;
    };
    const stats = () => live().stats;
    let cursor: (() => void) | null = null;
    /** Keeps a part of what is free now; returns what ends it. */
    const openCursor = async (part: (free: number) => number) => {
      const { governor } = owner.core.harness;
      const free =
        governor.capBytes -
        governor.reserveBytes -
        governor.usedBytes +
        governor.evictableCacheBytes;
      const grant = await governor.admit({
        label: "an open cursor",
        minimumBytes: Math.floor(Math.max(1 << 20, part(free))),
        spillable: false,
      });
      const ended = governor.waitForCaller(() => ({ grants: [grant] }));
      return () => {
        ended();
        grant.close();
      };
    };
    // The commits need some of it as well.
    const besideCommits = (free: number) =>
      Math.min(free * (0.2 + random() * 0.6), free - 10 * (1 << 20));
    /** Leaves room for a plan of three columns, but not for the whole result. */
    const besidePlan = (free: number) => free - (3 + 2 * random()) * (1 << 20);
    try {
      await db.execute(
        `CREATE TABLE t (id INTEGER PRIMARY KEY, ${names.map((name) => `${name} TEXT`).join(", ")})`,
      );
      for (let from = 1; from <= rows; from += 500)
        await db.execute(
          `INSERT INTO t SELECT i, ${values("v", 1)} FROM generate_series(${String(from)}, ${String(Math.min(rows, from + 499))}) g(i)`,
        );
      write("v", 1, rows);
      // Before the first results, once they are shown, or not at all.
      const opens = int(3);
      if (opens === 0 && columns === 3) {
        // What the writes keep for the next ones comes back first, not while the cursor is open.
        const { path } = owner.core.harness;
        await path.quiesce();
        await path.reclaimIdleForRetry();
        cursor = await openCursor(besidePlan);
      } else if (opens === 0) cursor = await openCursor(besideCommits);
      const watched = Array.from({ length: count }, (_, at) => {
        const limit = rows - 10 * at;
        const sql = `SELECT * FROM t ORDER BY ${sorted ? "c1, id" : "id"} LIMIT ${String(limit)}`;
        const store = db.liveQuery<Row>(sql, [], random() < 0.5 ? { key: "id" as never } : {});
        store.subscribe(() => undefined);
        return { limit, sql, store };
      });
      const inError = () => watched.filter(({ store }) => store.getSnapshot().status === "error");
      /** Waits until nothing goes on, and holds each query to the law. */
      const ends = async (runsBefore: number) => {
        const began = performance.now();
        const over = () => {
          const { dirty, running, waiting, short, runs } = stats();
          // Beside memory that may come back they run again: one of them every second.
          const rests = Math.log2(1 + (performance.now() - began) / 1_000);
          expect(runs - runsBefore).toBeLessThanOrEqual(count * MOST_RUNS * (1 + rests));
          return (
            live().seenLsn === live().feed.probe() &&
            dirty + running + waiting === 0 &&
            // Each that rests has said so, which takes five seconds where memory may come back.
            inError().length >= short &&
            watched.every(({ store }) => ["ready", "error"].includes(store.getSnapshot().status))
          );
        };
        await vi.waitFor(() => expect(over()).toBe(true), { timeout: 60_000, interval: 5 });
        for (const { limit, store } of watched) {
          const now = store.getSnapshot();
          if (now.status === "ready") {
            expect(now.rows).toEqual(expected(limit));
            continue;
          }
          if (now.status !== "error") throw new Error(`${now.status} at the end`);
          expect(now.error).toBeInstanceOf(MemoryAdmissionError);
          const { message, bytes, capacity, overCap } = now.error as MemoryAdmissionError;
          expect(bytes, message).toBeGreaterThan(capacity);
          // What the others keep for as long as they are open may be all it lacks.
          const others =
            message.includes("other live queries hold") && bytes - capacity < stats().bytes;
          expect(overCap || cursor !== null || others, message).toBe(true);
          if (
            /other statements hold|live queries and cursors (?:waiting for their caller )?keep/u.test(
              message,
            ) ||
            others
          ) {
            const what = message.includes("/fixed-buffers") ? "plan" : "result";
            if (cursor !== null) reach.reach(`a ${what} without room beside an open cursor`);
          } else if (message.includes("/fixed-buffers"))
            reach.reach("a plan that does not fit alone");
          else if (!message.includes("does not fit with nothing else running")) {
            expect(message).toContain("more than the database worker keeps for live queries");
            reach.reach("a result too large for the live share");
          }
          if (now.rows.length > 0) reach.reach("an error beside rows that were shown");
        }
      };
      /** Ends the cursor: what found no room beside it runs again without a commit. */
      const closeCursor = async () => {
        if (cursor === null) return;
        const short = inError().filter(
          ({ store }) => !(store.getSnapshot() as { error: MemoryAdmissionError }).error.overCap,
        );
        const { runs } = stats();
        cursor();
        cursor = null;
        await vi.waitFor(
          () => {
            for (const { store } of short) {
              const now = store.getSnapshot();
              if (now.status === "error")
                expect((now.error as MemoryAdmissionError).overCap).toBe(true);
              else expect(now.status).toBe("ready");
            }
          },
          { timeout: 60_000, interval: 5 },
        );
        await ends(runs);
        if (short.some(({ store }) => store.getSnapshot().status === "ready"))
          reach.reach("recovered from an error without a commit once memory came back");
      };
      await ends(0);
      // The commits need more than a plan of few columns.
      if (columns === 3) await closeCursor();
      for (let step = 0; step < 3; step++) {
        if (step === 2) await closeCursor();
        if (step === 1 && opens === 1) cursor = await openCursor(besideCommits);
        const failed = inError();
        const { runs, results } = stats();
        // The last commit leaves few rows: whatever was too large fits now.
        if (step === 2) {
          const left = int(200) + 1;
          await db.execute(`DELETE FROM t WHERE id > ${String(left)}`);
          model = model.slice(0, left);
          // What can never fit rests, whatever is written, and then finds this out.
          for (const { sql, store } of watched) {
            const fits = await db.query(sql).then(
              () => true,
              (error: unknown) => {
                expect(error).toBeInstanceOf(MemoryAdmissionError);
                return false;
              },
            );
            // An ordinary query that has no memory by itself says the same of a live one.
            if (!fits) continue;
            await vi.waitFor(() => expect(store.getSnapshot()).toMatchObject({ status: "ready" }), {
              timeout: 90_000,
              interval: 5,
            });
          }
        } else {
          const written = await db
            .execute(
              `INSERT INTO t SELECT i, ${values("w", step + 2)} FROM generate_series(1, 300) g(i)
               ON CONFLICT (id) DO UPDATE SET ${names.map((name) => `${name} = excluded.${name}`).join(", ")}`,
            )
            .then(
              () => true,
              (error: unknown) => {
                // The open cursor may leave a write too little: then it says so, and changes nothing.
                if (cursor === null || !(error instanceof MemoryAdmissionError)) throw error;
                expect(error.message).toContain("cursors waiting for their caller keep");
                expect(error).toMatchObject({ overCap: false });
                expect(error.bytes).toBeGreaterThan(error.capacity);
                return false;
              },
            );
          if (written) write("w", step + 2, 300);
          if (written && cursor !== null) reach.reach("a write beside an open cursor");
        }
        await ends(runs);
        const now = stats();
        if (now.results > results && now.runs - runs > now.results - results)
          reach.reach("a refresh that was refused and then delivered");
        if (step === 2) {
          if (failed.some(({ store }) => store.getSnapshot().status === "ready"))
            reach.reach("recovered from an error by a commit");
        }
      }
      for (const { store } of watched) await store.close();
    } finally {
      cursor?.();
      await owner.close();
    }
  }, 120_000);

for (const seed of seedsFor("next-live-refresh-steady-writer", [0x2a101, 0x2a102, 0x2a103]))
  it(`no refresh is passed over while a writer never stops (seed ${String(seed)})`, async () => {
    reach.beginHistory();
    const random = mulberry32(seed);
    const capBytes = (24 + 4 * (seed % 3)) << 20;
    // Each result takes more than half of the live share: one at a time has room.
    const rows = Math.floor((capBytes / 5 / 1_800) * (0.6 + 0.2 * random()));
    const count = 3 + Math.floor(random() * 3);
    const owner = await publicOwner({ capBytes });
    const writing = new AbortController();
    try {
      const text = (n: string) => `rpad('v' || (i * ${n}), 500, 'x')`;
      await owner.client.query("CREATE TABLE t (id INTEGER PRIMARY KEY, a TEXT, b TEXT, c TEXT)");
      for (let from = 1; from <= rows; from += 500)
        await owner.client.query(
          `INSERT INTO t SELECT i, ${text("1")}, ${text("2")}, ${text("3")} FROM generate_series(${String(from)}, ${String(Math.min(rows, from + 499))}) g(i)`,
        );
      const order: Array<{ readonly query: number; readonly at: number }> = [];
      const errors: unknown[] = [];
      const handles = Array.from({ length: count }, (_, query) =>
        owner.client.subscribeLive(
          `SELECT * FROM t ORDER BY id LIMIT ${String(rows - query)}`,
          [],
          {
            onResult: () => void order.push({ query, at: performance.now() }),
            onError: (error) => void errors.push(error),
          },
        ),
      );
      await vi.waitFor(
        () => expect(new Set(order.map(({ query }) => query)).size + errors.length).toBe(count),
        60_000,
      );
      order.length = 0;
      const start = performance.now();
      const writer = (async () => {
        for (let step = 0; !writing.signal.aborted; step++)
          await owner.client.query(
            `UPDATE t SET a = 'step ${String(step)}' WHERE id = ${String(1 + (step % 100))}`,
          );
      })();
      await vi.waitFor(() => expect(order.length).toBeGreaterThan(16 * count), 60_000);
      writing.abort();
      await writer;
      expect(errors).toEqual([]);
      // They run one after the other. A query lets those that take less go first for as long as it
      // runs itself, then it waits for one turn of each at most. The rest is for what a run
      // does not show: results of one round wait for each other, and a refused one runs twice.
      const longest = (times: readonly number[]) =>
        Math.max(...times.map((time, index) => time - (times[index - 1] ?? start)));
      const run = longest(order.map(({ at }) => at)),
        end = order.at(-1)?.at ?? start;
      for (let query = 0; query < count; query++) {
        const own = order.filter((one) => one.query === query).map(({ at }) => at);
        expect(
          longest([...own, end]),
          `query ${String(query)} of ${order.map((one) => one.query).join(" ")}, runs of ${String(run)} ms`,
        ).toBeLessThanOrEqual(3 * count * run);
      }
      reach.reach("results in turn beside a writer that never stops");
      for (const handle of handles) handle.close();
    } finally {
      writing.abort();
      await owner.close();
    }
  }, 120_000);
