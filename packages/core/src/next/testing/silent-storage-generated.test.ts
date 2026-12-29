/**
 * IndexedDB that stops answering at a random point of a random kind of operation, under writes, a
 * COMMIT, reads, a cursor, a live query and maintenance, or an import, and that comes back early,
 * late or only after the next owner asks (`silent-idb.test-support.ts`).
 *
 * Law (docs, engine/errors, "Storage that stops answering"; silence.ts):
 * - everything that waits ends in bounded time, `close()` too, with a typed error;
 * - an error that says nothing took effect is true: its rows are not there, now or later. A write
 *   that was acknowledged is there. One whose outcome is unknown is there once or not at all;
 * - once storage answers again the database opens, in the same place or another, sound and
 *   writable, and what it holds does not change when a transaction of the old owner ends late;
 * - storage that is only slow fails nothing;
 * - `close()` that succeeds has stored every acknowledged row. It waits for storage while relaxed
 *   commits are not stored yet, and otherwise for `STEP_DOWN_BOUND_MS` at most;
 * - an owner that closes on slow storage inside that time is not ended early.
 */
import { afterAll, afterEach, beforeEach, expect, it, vi } from "vitest";
import { createReach, SILENT_STORAGE_REACH } from "../../testing/reach.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import { classifyError } from "../owner/classify-error.js";
import type { MinnowDatabaseClient } from "../owner/database-client.js";
import { ImportPublishedError } from "../owner/errors.js";
import { createIndexedDbBackend } from "../storage/indexeddb.js";
import { StorageUnresponsiveError } from "../storage-errors.js";
import { silenceTiming } from "../silence.js";
import { STEP_DOWN_BOUND_MS } from "../owner/election.js";
import { SilentIdb, type Step } from "../storage/silent-idb.test-support.js";
import { FullStorageWorld } from "./full-storage.test-support.js";

vi.setConfig({ testTimeout: 60_000 });
const SEEDS = seedsFor(
  "next-silent-storage-generated",
  Array.from({ length: 72 }, (_, k) => 1 + k),
);
const reach = createReach("next-silent-storage-generated", SILENT_STORAGE_REACH);
afterAll(() => {
  reach.assertReached();
});

const TIMING = { ...silenceTiming };
const SILENT_MS = 150;
/** Far above what a history needs, and far below a hang. */
const BOUND_MS = 10_000;
beforeEach(() => {
  Object.assign(silenceTiming, { tickMs: 10, silentMs: SILENT_MS });
  vi.spyOn(console, "error").mockImplementation(() => undefined);
});
afterEach(() => {
  Object.assign(silenceTiming, TIMING);
  vi.restoreAllMocks();
});

const pause = (ms: number) => new Promise<void>((resolve) => setTimeout(resolve, ms));

/** The operations of an open database that storage may stop answering for. */
const KINDS = {
  "log append": ({ mode, stores }: Step) =>
    mode === "readwrite" && stores.includes("log") && !stores.includes("roots"),
  "data write": ({ mode, stores }: Step) =>
    mode === "readwrite" && stores.includes("data") && !stores.includes("roots"),
  publish: ({ mode, stores }: Step) => mode === "readwrite" && stores.includes("roots"),
  "data read": ({ mode, stores }: Step) => mode === "readonly" && stores.includes("data"),
  "every operation": () => true,
} as const;
type Kind = keyof typeof KINDS;

type Outcome =
  | { readonly state: "done"; readonly value: unknown }
  | { readonly state: "failed"; readonly error: unknown };
/** How `work` ends; fails the test if it does not end. */
async function outcome(
  what: string,
  work: Promise<unknown>,
  boundMs: number = BOUND_MS,
): Promise<Outcome> {
  const ended = await Promise.race([
    work.then(
      (value): Outcome => ({ state: "done", value }),
      (error: unknown): Outcome => ({ state: "failed", error }),
    ),
    pause(boundMs).then(() => null),
  ]);
  if (ended === null) throw new Error(`${what} never ended`);
  return ended;
}

const ids = async (db: MinnowDatabaseClient): Promise<number[]> =>
  (await db.query<{ id: number }>("SELECT id FROM t ORDER BY id")).rows().map((row) => row.id);
const insert = (from: number, count = 1) =>
  `INSERT INTO t SELECT g, repeat('x', 400) FROM generate_series(${String(from)}, ${String(from + count - 1)}) s(g)`;

/** A browser profile whose IndexedDB a test silences, and databases opened in it. */
function silentWorld(durability: "strict" | "relaxed") {
  const idb = new SilentIdb();
  const world = new FullStorageWorld({ store: "IndexedDB", durability });
  world.wrap = (_, terminated) =>
    createIndexedDbBackend({
      name: "db",
      locks: world.locks,
      database: () => idb.open("db", terminated),
      releaseSettleMs: 40,
    });
  const open = async (place: "page" | "worker"): Promise<MinnowDatabaseClient> => {
    const db = place === "page" ? await world.page() : world.tab().db;
    await db.ready();
    return db;
  };
  return { idb, world, open };
}

for (const seed of SEEDS)
  it(`ends what waits for storage that stops answering, and tells the truth (seed ${String(seed)})`, async () => {
    reach.beginHistory();
    const random = mulberry32(seed);
    const int = (below: number) => Math.floor(random() * below);
    const durability = random() < 0.7 ? "strict" : "relaxed";
    const where = random() < 0.6 ? "page" : "worker";
    reach.reach(durability);
    reach.reach(`opened in the ${where}`);
    const { idb, open } = silentWorld(durability);

    // Stored rows, and an owner that has read none of them yet.
    let db = await open(where);
    await db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, pad TEXT)");
    await db.execute("CREATE TABLE seen (id INTEGER PRIMARY KEY)");
    const known = new Set<number>();
    for (let batch = 0; batch < 1 + int(3); batch++) {
      await db.execute(insert(1 + batch * 200, 200));
      for (let id = 1 + batch * 200; id <= (batch + 1) * 200; id++) known.add(id);
    }
    await db.compact();
    await db.close();
    db = await open(where);
    const told: unknown[] = [];
    const live = db.liveQuery("SELECT count(*) AS n FROM seen");
    const unsubscribe = live.subscribe(() => {
      const shown = live.getSnapshot();
      if (shown.status === "error") told.push(shown.error);
    });

    const kind = (Object.keys(KINDS) as Kind[])[int(5)] ?? "log append";
    const point = random() < 0.5 ? "as it commits" : "before a request";
    const slow = random() < 0.25;
    let skip = int(3);
    const storage = { stopped: false };
    let late = 40;
    idb.answer = (step) => {
      if (storage.stopped && !slow) return KINDS[kind](step) ? "never" : "now";
      if (!KINDS[kind](step) || step.commits !== (point === "as it commits")) return "now";
      if (slow) return late-- > 0 ? 1 + int(40) : "now";
      if (skip-- > 0) return "now";
      storage.stopped = true;
      return "never";
    };

    /** Rows whose fate the answers decide. */
    const acked: number[] = [];
    const none: number[] = [];
    const unknown: number[] = [];
    const failures: unknown[] = [];
    const judge = (rows: readonly number[], ended: Outcome) => {
      if (ended.state === "done") {
        acked.push(...rows);
        return;
      }
      failures.push(ended.error);
      const { mayHavePublished, kind: said } = classifyError(ended.error);
      expect(said, String(ended.error)).not.toBe("unknown");
      (mayHavePublished ? unknown : none).push(...rows);
    };
    const reads = (ended: Outcome) => {
      if (ended.state === "done") return;
      failures.push(ended.error);
      expect(classifyError(ended.error), String(ended.error)).toMatchObject({
        mayHavePublished: false,
      });
    };
    let next = 10_000;
    const write = async () => {
      const count = random() < 0.3 ? 2_000 : 1 + int(20);
      const rows = Array.from({ length: count }, (_, k) => next + k);
      next += count;
      judge(rows, await outcome("a write", db.execute(insert(rows[0] ?? 0, count))));
    };
    const commit = async () => {
      const row = next++;
      judge(
        [row],
        await outcome(
          "a transaction",
          db.transaction(async (tx) => {
            await tx.execute(insert(row));
            await tx.query("SELECT count(*) AS n FROM t");
          }),
        ),
      );
    };
    /** Tables a statement may have made, by what its answer said. */
    const tables = new Map<string, "there" | "absent" | "either">();
    const createTable = async () => {
      const name = `made_${String(next++)}`;
      const ended = await outcome("CREATE TABLE", db.execute(`CREATE TABLE ${name} (id INTEGER)`));
      if (ended.state === "failed") failures.push(ended.error);
      const sure = ended.state === "done" && durability === "strict";
      tables.set(
        name,
        sure
          ? "there"
          : ended.state === "done" || classifyError(ended.error).mayHavePublished
            ? "either"
            : "absent",
      );
    };
    const cursor = async () => {
      for await (const batch of db.cursor("SELECT id, pad FROM t")) void batch;
    };
    const work = [
      write,
      write,
      commit,
      createTable,
      async () => reads(await outcome("a read", db.query("SELECT sum(length(pad)) AS n FROM t"))),
      async () => reads(await outcome("a cursor", cursor())),
      async () => reads(await outcome("a point read", db.query("SELECT pad FROM t WHERE id = 7"))),
      async () => {
        const ended = await outcome("compact()", db.compact());
        if (ended.state === "failed") failures.push(ended.error);
      },
      async () => void (await outcome("a live write", db.execute("INSERT INTO seen VALUES (1)"))),
    ];
    for (let round = 0; round < 3 && !storage.stopped; round++)
      await Promise.all(work.map((one) => pause(int(4)).then(one)));

    if (slow) {
      expect(failures).toEqual([]);
      reach.reach("storage that is only slow");
    }
    if (storage.stopped) {
      reach.reach(`${kind} ${point}`);
      if (where === "page")
        // Whoever asks next is told too, and not left waiting.
        reads(await outcome("a later read", db.query("SELECT count(*) AS n FROM t")));
      else if (random() < 0.5) {
        // The client finds or starts another owner by itself; the old one may still answer first.
        idb.recover();
        const until = performance.now() + BOUND_MS;
        for (;;) {
          const ended = await outcome("a read after recovery", ids(db));
          if (ended.state === "done") break;
          if (performance.now() > until) throw ended.error;
          await pause(5);
        }
        reach.reach("the same client again");
      }
      for (const error of failures)
        if (error instanceof StorageUnresponsiveError) reach.reach(`effect ${error.effect}`);
      expect(
        failures.some((error) => error instanceof StorageUnresponsiveError),
        String(failures[0]),
      ).toBe(true);
      if (told[0] instanceof StorageUnresponsiveError) reach.reach("told a live query");
    }
    unsubscribe();
    const closed = await outcome("close()", db.close());
    if (closed.state === "failed") {
      expect(closed.error).toBeInstanceOf(StorageUnresponsiveError);
      reach.reach("close() reported it");
    }
    // A relaxed commit is sure only once a close stored it.
    if (durability === "relaxed" && storage.stopped) unknown.push(...acked.splice(0));

    // Storage answers again before the next owner asks, or while it already waits.
    const place = random() < 0.5 ? "page" : "worker";
    reach.reach(place === where ? "opened again in the same place" : "opened again elsewhere");
    let opening: Promise<MinnowDatabaseClient>;
    if (random() < 0.5) {
      idb.recover();
      opening = open(place);
    } else {
      opening = open(place);
      await pause(5);
      if (storage.stopped) reach.reach("recovered under the next owner");
      idb.recover();
    }
    db = await opening;
    const held = new Set(await ids(db));
    for (const row of [...known, ...acked]) expect(held.has(row), `row ${String(row)}`).toBe(true);
    for (const row of none) expect(held.has(row), `row ${String(row)} took no effect`).toBe(false);
    const maybe = new Set(unknown);
    for (const row of held)
      expect(known.has(row) || maybe.has(row) || acked.includes(row), `row ${String(row)}`).toBe(
        true,
      );
    if (unknown.length > 0)
      reach.reach(unknown.some((row) => held.has(row)) ? "unknown and stored" : "unknown and lost");
    for (const [name, fate] of tables) {
      const found = await db.query(`SELECT count(*) AS n FROM ${name}`).then(
        () => "there",
        () => "absent",
      );
      if (fate !== "either") expect(found, `table ${name}`).toBe(fate);
    }
    // Writable, sound, and the same after another open.
    await db.execute(insert(5_000_000));
    held.add(5_000_000);
    expect((await db.checkIntegrity()).ok).toBe(true);
    await db.close();
    db = await open("page");
    expect(await ids(db)).toEqual([...held].sort((a, b) => a - b));
    await db.close();
  });

it("ends a transaction with its owner, not with an answer of the next one", async () => {
  const { idb, world } = silentWorld("strict");
  const { db, hosts } = world.tab();
  await db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, pad TEXT)");
  let lostAt = 0;
  const ended = await outcome(
    "a transaction",
    db.transaction(async (tx) => {
      await tx.execute(insert(1));
      idb.answer = () => "never"; // The next owner cannot open.
      lostAt = performance.now();
      const stopped = hosts[0]?.stop("closing", true);
      await tx.execute(insert(2));
      await stopped;
    }),
  );
  expect(ended).toMatchObject({ state: "failed", error: { name: "SessionLostError" } });
  expect(performance.now() - lostAt).toBeLessThan(2_000);
  idb.recover();
  expect(await ids(db)).toEqual([]);
  await db.execute(insert(3));
  expect(await ids(db)).toEqual([3]);
  await db.close();
});

/** Far above a give-up, and below one try to open silent storage (5 s): an import waits for none. */
const IMPORT_BOUND_MS = 4_000;
for (const seed of SEEDS.slice(0, 16))
  it(`ends an import that storage stops answering, and tells the truth (seed ${String(seed)})`, async () => {
    reach.beginHistory();
    const random = mulberry32(seed);
    const where = random() < 0.5 ? "page" : "worker";
    const { idb, open } = silentWorld("strict");
    let db = await open(where);
    await db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, pad TEXT)");
    await db.execute(insert(1, 5));
    const snapshot = await db.exportSnapshot();
    await db.execute(insert(6, 3));
    let left = Math.floor(random() * 30);
    const publishes = random() < 0.5;
    let stopped = false;
    idb.answer = (step) => {
      stopped ||= publishes ? KINDS.publish(step) && step.commits : left-- <= 0;
      return stopped ? "never" : "now";
    };
    const began = performance.now();
    const ended = await outcome("an import", db.importSnapshot(snapshot));
    expect(performance.now() - began).toBeLessThan(IMPORT_BOUND_MS);
    if (ended.state === "failed" && where === "page" && random() < 0.7) {
      // The page opens the database again by itself. Storage takes the new owner, then stops again.
      idb.recover();
      idb.answer = ({ mode, stores }) =>
        mode === "readonly" && stores === "roots" ? "never" : "now";
      const asked = performance.now();
      const read = await outcome("a read while the page reopens", db.query("SELECT 1 AS n"));
      expect(performance.now() - asked).toBeLessThan(IMPORT_BOUND_MS);
      expect(read).toMatchObject({ state: "failed", error: { effect: "none" } });
      reach.reach("a page that cannot open again");
    }
    await outcome("close()", db.close());
    idb.recover();
    db = await open("page");
    const imported = (await ids(db)).length === 5;
    if (ended.state === "done") expect(imported).toBe(true);
    else {
      const { mayHavePublished } = classifyError(ended.error);
      if (!mayHavePublished) expect(imported, String(ended.error)).toBe(false);
      if (ended.error instanceof ImportPublishedError) expect(imported).toBe(true);
      reach.reach(
        `an import in the ${where} that ${mayHavePublished ? "may be" : "is not"} stored`,
      );
    }
    expect((await db.checkIntegrity()).ok).toBe(true);
    await db.close();
  });

/** What the console says when a page ends an owner that closes, or the owner cuts itself short. */
const endedEarly = () =>
  vi
    .mocked(console.error)
    .mock.calls.map(([message]) => String(message))
    .filter((message) =>
      /did not finish closing|before it released|release failed/iu.test(message),
    );
/** Slow storage takes about 20 steps for the most that a close below waits for. */
const SLOW_CLOSE_BOUND_MS = 30_000;
for (const seed of SEEDS.slice(0, 16))
  it(`closes without losing an acknowledged row in silence (seed ${String(seed)})`, async () => {
    reach.beginHistory();
    // Slow storage answers each step inside this.
    silenceTiming.silentMs = 1_500;
    const random = mulberry32(seed);
    // 16 seeds in a row have each combination once.
    const durability = seed & 1 ? "relaxed" : "strict";
    const where = seed & 2 ? "page" : "worker";
    const storage = seed & 4 ? "slow" : "silent";
    const closesLater = (seed & 8) !== 0;
    const { idb, world, open } = silentWorld(durability);
    let db = await open(where);
    await db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, pad TEXT)");
    await db.close();
    db = await open(where);
    const other = where === "worker" && random() < 0.5 ? world.tab().db : null;
    await other?.ready();
    const stall = () => {
      // Six steps store one commit, and a relaxed close has to store it and one that is under way:
      // longer than a close with nothing to store may take.
      const each = 1_000 + Math.floor(random() * 100);
      idb.answer = ({ mode, stores }) =>
        storage === "silent"
          ? "never"
          : mode === "readwrite" && (durability === "strict" || stores.includes("log"))
            ? each
            : "now";
    };
    if (durability === "relaxed") stall();
    const acked: number[] = [];
    const rows = 1 + Math.floor(random() * 4);
    for (let id = 1; id <= rows; id++) {
      await (random() < 0.5 ? (other ?? db) : db).execute(insert(id));
      acked.push(id);
    }
    if (durability === "strict") stall();

    if (other !== null && random() < 0.5) {
      // The owner lives on in the first tab: this one has nothing to wait for.
      const began = performance.now();
      expect(await outcome("close() of a tab", other.close())).toMatchObject({ state: "done" });
      expect(performance.now() - began).toBeLessThan(500);
      reach.reach("a tab closed beside the owner");
    }
    if (closesLater) {
      await pause(silenceTiming.silentMs + Math.floor(random() * 1_000));
      if (where === "worker" && durability === "relaxed" && db.status !== "ready")
        reach.reach("closed while the next owner starts");
    }
    const began = performance.now();
    const closed = await outcome("close()", db.close(), SLOW_CLOSE_BOUND_MS);
    const took = performance.now() - began;
    if (closed.state === "failed") {
      expect(closed.error).toBeInstanceOf(StorageUnresponsiveError);
      expect(closed.error).toMatchObject({ effect: "unknown" });
      expect(storage).toBe("silent");
    }
    if (where === "worker" && durability === "strict") {
      expect(closed.state).toBe("done");
      expect(took).toBeLessThan(STEP_DOWN_BOUND_MS + 1_000);
      if (storage === "silent") reach.reach("a strict close on silent storage");
      else {
        expect(endedEarly()).toEqual([]);
        if (took > 3_000) reach.reach("a strict close waited for slow storage");
      }
    }
    if (storage === "silent") idb.recover();
    else idb.answer = () => "now";
    db = await open("page");
    const held = await ids(db);
    if (closed.state === "done") expect(held).toEqual(acked);
    else expect(acked).toEqual(expect.arrayContaining(held));
    if (durability === "relaxed")
      if (closed.state === "failed") reach.reach("close() said that rows may be lost");
      else if (storage === "slow" && took > 3_000)
        reach.reach("close() waited until the rows were stored");
    await db.close();
    await other?.close();
  });
