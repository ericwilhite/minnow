/**
 * Tabs that stop answering, beside one that goes on. Browsers stop the tabs in the background.
 *
 * Law (site docs, live queries, "How many fit"): what one tab does not take keeps no room from the
 * others for long. A tab that answers is current within five seconds of a commit, or its query says
 * what it waits for. A tab that was stopped is current once it goes on. Whatever it missed, it
 * shows no older rows after newer ones, and it is told of each key that moved, or that all may have.
 *
 * The oracle keeps the table at each commit. The clock moves only when nothing is at work: five
 * seconds are five seconds of waiting, however slow the machine is.
 */
import { afterAll, expect, it, vi } from "vitest";
import { createReach } from "../../testing/reach.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import { LIVE_HELD_MS, LIVE_PROBE_MS, LIVE_UNACKED_DROP_MS } from "../live/constants.js";
import { MemoryAdmissionError } from "../memory/governor.js";
import { deterministicAdmissionError } from "../memory-values.js";
import { ProtocolClient } from "../owner/client.js";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import type { LiveStore } from "../owner/live-store.js";
import { yieldTask } from "../task.js";
import { publicOwner } from "./public-owner.test.fixture.js";

vi.setConfig({ testTimeout: 180_000 });

const STOPS = {
  "takes no messages": { in: true, out: false },
  "its answers do not arrive": { in: false, out: true },
  "neither takes nor sends": { in: true, out: true },
  "decodes a result": { in: false, out: false },
} as const;
type Stop = keyof typeof STOPS;
const reach = createReach("tabs that stop answering", [
  ...(Object.keys(STOPS) as Stop[]),
  "before its first results",
  "two at a time",
  "its results fill the live share",
  "a commit, then it goes on",
  "it goes on, then a commit",
  "stopped until its subscriptions ended",
  "closed while stopped",
  "a result larger than half of the live share",
  "a key moved while it was stopped",
  "told of the key that moved",
  "a reset",
]);
afterAll(() => reach.assertReached());

interface Row extends Record<string, string | number> {
  readonly id: number;
  /** Which row it is, whatever its key. */
  readonly who: number;
  readonly v: number;
  readonly pad: string;
}
type Owner = Awaited<ReturnType<typeof publicOwner>>;
const MIB = 1 << 20;
const turn = (ms = 0) => new Promise<void>((resolve) => setTimeout(resolve, ms));

/** `performance.now()` with time that passes only here. */
function movingClock() {
  const real = performance.now.bind(performance);
  let ahead = 0;
  const spy = vi.spyOn(performance, "now").mockImplementation(() => real() + ahead);
  return {
    pass: (ms: number) => void (ahead += ms),
    restore: () => {
      spy.mockRestore();
    },
  };
}

/** Another page on the owner. Its messages go through here, where they can be held up. */
async function openTab(owner: Owner) {
  const client = new ProtocolClient({ liveMemoryBytes: 1 << 30 });
  const page = new MessageChannel(),
    server = new MessageChannel();
  const held: { in: unknown[]; out: unknown[] } = { in: [], out: [] };
  let stop: Stop | null = null;
  let goesOn: () => void = () => undefined;
  let decoding = Promise.resolve();
  let received = 0;
  server.port1.onmessage = ({ data }: MessageEvent<unknown>) => {
    if ((data as { readonly t: string }).t === "live") received++;
    if (stop !== null && STOPS[stop].in) held.in.push(data);
    else page.port1.postMessage(data);
  };
  page.port1.onmessage = ({ data }: MessageEvent<unknown>) => {
    if (stop !== null && STOPS[stop].out) held.out.push(data);
    else server.port1.postMessage(data);
  };
  owner.server.accept(server.port2);
  await client.connect(page.port2);
  const db = new MinnowDatabaseClient(client, { ready: Promise.resolve() });
  const resume = () => {
    stop = null;
    goesOn();
    for (const data of held.in.splice(0)) page.port1.postMessage(data);
    for (const data of held.out.splice(0)) server.port1.postMessage(data);
  };
  return {
    db,
    get stopped() {
      return stop;
    },
    /** Results the owner sent so far, held up or not. */
    get received() {
      return received;
    },
    decoding: () => decoding,
    stop(how: Stop) {
      stop = how;
      if (how === "decodes a result")
        decoding = new Promise((resolve) => {
          goesOn = resolve;
        });
    },
    resume,
    async close() {
      // The owner hears of a page that is gone from its lock, whatever its messages do.
      stop = null;
      goesOn();
      held.in.length = held.out.length = 0;
      await db.close();
      client.close();
      await turn(5);
      for (const port of [page.port1, page.port2, server.port1, server.port2]) port.close();
    },
  };
}
type Tab = Awaited<ReturnType<typeof openTab>>;

interface Watched {
  readonly tab: Tab;
  readonly store: LiveStore<Row>;
  readonly limit: number;
}

/** A table of `rows` rows, the tabs that watch it, and what every commit left in it. */
async function world(capBytes: number, rows: number, padBytes: number) {
  const clock = movingClock();
  const owner = await publicOwner({ capBytes });
  const writer = await openTab(owner);
  const table: Row[] = Array.from({ length: rows }, (_, at) => ({
    id: at + 1,
    who: at + 1,
    v: 0,
    pad: String(at).padEnd(padBytes, "p"),
  }));
  await writer.db.execute(
    "CREATE TABLE t (id INTEGER PRIMARY KEY, who INTEGER, v INTEGER, pad TEXT)",
  );
  for (let at = 0; at < rows; at += 250) await writer.db.insert("t", table.slice(at, at + 250));
  const live = owner.engine.live;
  if (live === undefined) throw new Error("Missing live runtime");
  let model = table;
  const commits: Array<{ readonly lsn: number; readonly rows: readonly Row[] }> = [
    { lsn: 0, rows: model },
  ];
  const at = (version: number) => commits.filter(({ lsn }) => lsn <= version).at(-1)?.rows ?? [];
  const wrong: string[] = [];
  const watched: Watched[] = [];

  /** Whether a store shows the last commit. */
  const current = ({ store, limit }: Watched) => {
    const now = store.getSnapshot();
    if (now.status !== "ready" || now.rows.length !== Math.min(limit, model.length)) return false;
    return now.rows.every((row, index) => {
      const of = model[index];
      return row.id === of?.id && row.v === of.v && row.who === of.who && row.pad === of.pad;
    });
  };
  /** Waits until nothing moves: no run, no result on its way, no commit unheard of. */
  const quiet = async () => {
    for (let same = 0, last = ""; same < 5;) {
      await turn(4);
      const { runs, results, running, waiting, bytes } = live.stats;
      const now = [runs, results, waiting, bytes, live.seenLsn].join();
      same = running === 0 && live.seenLsn === live.feed.probe() && now === last ? same + 1 : 0;
      last = now;
    }
  };
  return {
    owner,
    live,
    watched,
    current,
    /** Fails on what a store showed that it must not have. */
    right: () => {
      expect(wrong).toEqual([]);
    },
    watch(tab: Tab, limit: number): Watched {
      const store: LiveStore<Row> = tab.db.liveQuery<Row>(
        `SELECT * FROM t ORDER BY id LIMIT ${String(limit)}`,
        [],
        {
          key: "id",
          table: "t",
          decode: async (result) => {
            await tab.decoding();
            return result.rows();
          },
        },
      );
      const one = { tab, store, limit };
      watched.push(one);
      let version = -1,
        before: readonly Row[] = [];
      store.subscribe(() => {
        const now = store.getSnapshot();
        if (now.status !== "ready") return;
        const { patch, changes, rows: shown } = now;
        const of = `limit ${String(limit)}, version ${String(now.version)} after ${String(version)}`;
        if (now.version < version) wrong.push(`${of}: older`);
        const expected = at(now.version).slice(0, limit);
        if (
          shown.length !== expected.length ||
          shown.some((row, i) => row.id !== expected[i]?.id || row.v !== expected[i].v)
        )
          wrong.push(`${of}: not the rows of its version`);
        if (patch?.type === "patch") {
          const next: Row[] = [];
          for (const [place, from] of patch.retained.entries()) {
            const row = before[from];
            if (row !== undefined) next[place] = row;
          }
          for (const { index, row } of patch.changedRows) next[index] = row;
          if (next.length !== shown.length || next.some((row, i) => row !== shown[i]))
            wrong.push(`${of}: the patch does not lead there`);
        }
        if (now.reset) reach.reach("a reset");
        else {
          const told = new Map(
            changes?.flatMap((change) =>
              change.type === "rekey" ? [[change.from, change.key]] : [],
            ),
          );
          const places = new Map(before.map(({ who, id }) => [who, id]));
          for (const { who, id } of shown) {
            const old = places.get(who);
            if (old === undefined || old === id) continue;
            if (told.get(old) === id) reach.reach("told of the key that moved");
            else wrong.push(`${of}: not told that ${String(old)} became ${String(id)}`);
          }
        }
        version = now.version;
        before = shown;
      });
      return one;
    },
    async update(v: number, last: number, first = 1) {
      await writer.db.execute(
        `UPDATE t SET v = ${String(v)} WHERE who BETWEEN ${String(first)} AND ${String(last)}`,
      );
      model = model.map((row) => (row.who >= first && row.who <= last ? { ...row, v } : row));
      commits.push({ lsn: live.feed.probe(), rows: model });
    },
    /** Every text is twice as long from here on. */
    async grow() {
      await writer.db.execute("UPDATE t SET pad = pad || pad");
      model = model.map((row) => ({ ...row, pad: row.pad + row.pad }));
      commits.push({ lsn: live.feed.probe(), rows: model });
    },
    async move(who: number, id: number) {
      await writer.db.execute(`UPDATE t SET id = ${String(id)} WHERE who = ${String(who)}`);
      model = model
        .map((row) => (row.who === who ? { ...row, id } : row))
        .sort((a, b) => a.id - b.id);
      commits.push({ lsn: live.feed.probe(), rows: model });
    },
    /** All of `which` become current while no more than `ms` pass without anything at work. */
    async within(ms: number, which: readonly Watched[], after: string) {
      for (let waited = 0; ; waited += 1_000) {
        await quiet();
        const late = which.filter((one) => !current(one));
        if (late.length === 0) return;
        const states = late.map(({ store, limit }) => {
          const now = store.getSnapshot();
          return `limit ${String(limit)} ${now.status} ${now.status === "error" ? String(now.error) : ""}`;
        });
        expect(
          waited,
          `${after}: ${states.join("; ")}; ${JSON.stringify(live.stats)}`,
        ).toBeLessThan(ms);
        await this.pass(1_000);
      }
    },
    /** Time passes before the owner can look at its clock. */
    skip: (ms: number) => {
      clock.pass(ms);
    },
    /** Lets time pass, and the owner look at its clock, which it does once a second. */
    async pass(ms: number) {
      clock.pass(ms);
      await turn(1_050);
    },
    async close(tabs: readonly Tab[]) {
      try {
        for (const tab of tabs) await tab.close();
        await writer.close();
        await owner.close();
      } finally {
        clock.restore();
      }
    },
  };
}

for (const seed of seedsFor(
  "next-live-frozen-tab",
  [0x7ab01, 0x7ab02, 0x7ab03, 0x7ab04, 0x7ab05, 0x7ab06, 0x7ab07, 0x7ab08],
))
  it(`a tab that answers stays current beside others that do not (seed ${String(seed)})`, async () => {
    reach.beginHistory();
    const random = mulberry32(seed);
    const int = (n: number) => Math.floor(random() * n);
    const capBytes = (32 + 16 * int(3)) * MIB;
    // The live share is about a fifth of it. A few whole results fill that.
    const share = capBytes / 5,
      rows = 600,
      padBytes = Math.floor((share * (0.15 + 0.3 * random())) / rows);
    const w = await world(capBytes, rows, padBytes);
    const here = await openTab(w.owner);
    const tabs = new Set<Tab>([here]);
    try {
      const mine = [w.watch(here, 5), w.watch(here, rows - 1)];
      if (random() < 0.5) mine.push(w.watch(here, rows));
      const others: Array<{ readonly tab: Tab; readonly stores: Watched[] }> = [];
      const join = (how: Stop | null) => async () => {
        const tab = await openTab(w.owner);
        tabs.add(tab);
        if (how !== null) tab.stop(how);
        const count = 1 + int(8);
        others.push({
          tab,
          stores: Array.from({ length: count }, (_, i) => w.watch(tab, i === 1 ? 7 : rows - i)),
        });
        if (how === null) return;
        reach.reach("before its first results");
        reach.reach(how);
      };
      const anyStop = () => (Object.keys(STOPS) as Stop[])[int(4)] ?? "takes no messages";
      await join(null)();
      await join(random() < 0.3 ? anyStop() : null)();
      const answering = () => [
        ...mine,
        ...others.flatMap(({ tab, stores }) => (tab.stopped === null ? stores : [])),
      ];
      // First loads take turns.
      await w.within(20_000, answering(), "loading");

      let v = 0,
        id = 10_000;
      const commit = async () => {
        if (random() < 0.3) {
          await w.move(1 + int(rows), ++id);
          if (others.some(({ tab }) => tab.stopped !== null))
            reach.reach("a key moved while it was stopped");
        } else await w.update(++v, random() < 0.3 ? 6 : rows);
      };
      for (let step = 0; step < 7; step++) {
        const stopped = others.filter(({ tab }) => tab.stopped !== null),
          going = others.filter(({ tab }) => tab.stopped === null);
        const one = going[int(going.length)],
          other = stopped[int(stopped.length)];
        let done = "a commit";
        if (one !== undefined && random() < 0.6) {
          const how = anyStop();
          one.tab.stop(how);
          reach.reach(how);
          if (stopped.length > 0) reach.reach("two at a time");
          await commit();
          done = `one that ${how}`;
        } else if (other !== undefined && random() < 0.8) {
          const { tab } = other;
          const kind = int(4);
          if (kind === 0) {
            await tab.close();
            tabs.delete(tab);
            others.splice(others.indexOf(other), 1);
            reach.reach("closed while stopped");
            await commit();
            done = "closing a stopped one";
          } else {
            if (kind === 1) {
              await w.pass(LIVE_UNACKED_DROP_MS);
              reach.reach("stopped until its subscriptions ended");
            }
            if (random() < 0.5) {
              await commit();
              tab.resume();
              reach.reach("a commit, then it goes on");
            } else {
              tab.resume();
              await commit();
              reach.reach("it goes on, then a commit");
            }
            done = "one that goes on";
          }
        } else await commit();
        await turn(int(30));
        if (w.live.stats.bytes > share * 0.8) reach.reach("its results fill the live share");
        if (padBytes * rows > share / 2.5)
          reach.reach("a result larger than half of the live share");
        await w.within(5_000, answering(), `step ${String(step)}, ${done}`);
        w.right();
      }
      for (const { tab } of others) if (tab.stopped !== null) tab.resume();
      await commit();
      await w.within(
        5_000,
        w.watched.filter(({ tab }) => tabs.has(tab)),
        "all go on",
      );
      w.right();
      // Nothing is left of what was taken back.
      expect(w.live.stats).toMatchObject({ dirty: 0, waiting: 0, short: 0 });
      for (const { store } of w.watched) await store.close();
    } finally {
      await w.close([...tabs]);
    }
    expect(w.owner.core.harness.governor.usedBytes).toBe(0);
  });

// The results of each stopped tab fill the live share by themselves.
for (const [capMib, tabs] of [
  [128, 4],
  [256, 4],
  [512, 2],
] as const)
  it(`${String(capMib)} MiB: large results of ${String(tabs)} stopped tabs fill the live share`, async () => {
    reach.beginHistory();
    const share = (capMib * MIB) / 5,
      rows = 1_000;
    const w = await world(capMib * MIB, rows, Math.floor(share / 8 / rows));
    const here = await openTab(w.owner),
      stopped: Tab[] = [];
    while (stopped.length < tabs) stopped.push(await openTab(w.owner));
    const sent = () => stopped.map(({ received }) => received);
    try {
      const mine = [w.watch(here, rows - 1), w.watch(here, 10)];
      for (const tab of stopped) for (let at = 0; at < 8; at++) w.watch(tab, rows - at);
      const small = 12;
      for (const tab of stopped) for (let at = 0; at < small; at++) w.watch(tab, 20 + at);
      await w.within(20_000, w.watched, "loading");
      for (const tab of stopped) tab.stop("takes no messages");
      const atStop = sent();
      // Only the large ones change.
      await w.update(1, rows, 100);
      await turn(50);
      mine.push(w.watch(here, rows));
      await w.within(5_000, mine, "a commit beside the stopped tabs");
      // Each is known not to answer once it left a result for a while. The share has room for the
      // results of one of them, so the last may get its first ones only after the others were found.
      let before = sent();
      for (let looks = 0, found = false; !found; looks++) {
        expect(looks, `found: ${sent().join()} of ${atStop.join()}`).toBeLessThan(3 * tabs);
        const last = sent();
        await w.pass(LIVE_HELD_MS);
        before = sent();
        found = before.every((now, at) => now === last[at] && now > (atStop[at] ?? 0));
      }
      // They get nothing more, but one result now and then that finds out whether they answer.
      const since = performance.now(),
        steps = 5;
      for (let step = 2; step < 2 + steps; step++) {
        await w.update(step, 5);
        await w.within(5_000, mine, "a later commit");
        await w.pass(LIVE_PROBE_MS / 2);
      }
      const probes = Math.floor((performance.now() - since) / LIVE_PROBE_MS) + 1;
      for (const [at, now] of sent().entries())
        expect(now - (before[at] ?? 0)).toBeLessThanOrEqual(probes);
      for (const tab of stopped) tab.resume();
      await w.within(5_000, w.watched, "the tabs go on");
      w.right();
      for (const { store } of w.watched) await store.close();
    } finally {
      await w.close([here, ...stopped]);
    }
  });

it("a query that waits for the room of another says so after five seconds", async () => {
  reach.beginHistory();
  const capBytes = 32 * MIB,
    rows = 600;
  // Two such results have no room at once.
  const w = await world(capBytes, rows, Math.floor((capBytes / 5 / rows) * 0.6));
  const here = await openTab(w.owner);
  let goOn: () => void = () => undefined;
  try {
    const large = [w.watch(here, rows), w.watch(here, rows - 1)],
      small = w.watch(here, 5);
    await w.within(20_000, w.watched, "loading");
    // The first run with a large result keeps its room and does not end.
    const gate = new Promise<void>((resolve) => {
      goOn = resolve;
    });
    const { engine } = w.owner;
    const durable = engine.durable.bind(engine);
    let gated = false;
    vi.spyOn(engine, "durable").mockImplementation((lsn) => {
      if (gated || w.live.stats.bytes < capBytes / 10) return durable(lsn);
      gated = true;
      return gate;
    });
    await w.update(1, rows);
    const failed = () => large.filter(({ store }) => store.getSnapshot().status === "error");
    // The second that a look at the clock takes counts too.
    await w.pass(2_000);
    expect(failed()).toEqual([]);
    expect(w.current(small)).toBe(true);
    await w.pass(4_000);
    await vi.waitFor(() => expect(failed()).toHaveLength(1));
    const now = failed()[0]?.store.getSnapshot();
    expect(now?.rows.length).toBeGreaterThan(rows - 2);
    expect(now?.status === "error" ? String(now.error) : "").toMatch(/other live queries hold/u);
    goOn();
    await w.within(5_000, w.watched, "the first run ended");
    w.right();
    for (const { store } of w.watched) await store.close();
  } finally {
    goOn();
    vi.restoreAllMocks();
    await w.close([here]);
  }
});

for (const [grows, computes] of [
  [false, false],
  [true, false],
  [false, true],
  [true, true],
] as const)
  it(`shown queries whose results ${grows ? "grow and " : ""}go out one after the other do not say that memory is missing${computes ? ", on a slow machine" : ""}`, async () => {
    reach.beginHistory();
    const capBytes = 32 * MIB,
      rows = 600;
    // Two such results have no room at once. Those that grow have it before, so their runs start
    // together and are refused, some of them after they waited for a place.
    const w = await world(capBytes, rows, Math.floor((capBytes / 5 / rows) * (grows ? 0.45 : 0.6)));
    const here = await openTab(w.owner);
    try {
      const large = Array.from({ length: grows ? 6 : 5 }, (_, at) => w.watch(here, rows - at));
      await w.within(20_000, w.watched, "loading");
      const failed: string[] = [];
      for (const { store } of large)
        store.subscribe(() => {
          const now = store.getSnapshot();
          if (now.status === "error") failed.push(String(now.error));
        });
      // Each run with a large result takes seconds: until a commit is stored, or by itself. The
      // slow machine needs a minute or more for all of them.
      const { engine } = w.owner;
      const durable = engine.durable.bind(engine),
        openSession = engine.openSession.bind(engine);
      let slow = 0,
        last = -1;
      const isNext = () => {
        const { runs, bytes } = w.live.stats;
        if (runs === last || bytes < capBytes / 10) return false;
        last = runs;
        slow++;
        return true;
      };
      if (computes)
        vi.spyOn(engine, "openSession").mockImplementation((...of) => {
          const session = openSession(...of);
          if (of[0] === "live" && isNext()) {
            const begin = session.begin.bind(session);
            session.begin = async (...how) => {
              await begin(...how);
              await w.pass(12_000);
            };
          }
          return session;
        });
      else
        vi.spyOn(engine, "durable").mockImplementation((lsn) =>
          isNext() ? w.pass(grows ? 1_500 : 3_000) : durable(lsn),
        );
      await (grows ? w.grow() : w.update(1, rows));
      await vi.waitFor(() => expect(large.every((one) => w.current(one))).toBe(true), 30_000);
      expect(slow).toBeGreaterThanOrEqual(large.length);
      expect(failed).toEqual([]);
      w.right();
      for (const { store } of w.watched) await store.close();
    } finally {
      vi.restoreAllMocks();
      await w.close([here]);
    }
  });

for (const [front, tells] of [
  ["works for minutes before its first frame", false],
  ["has its memory while the whole worker stands still", true],
  ["has no memory yet while other work goes on", true],
] as const)
  it(`the queries behind a run that ${front} ${tells ? "say" : "do not say"} that they wait`, async () => {
    reach.beginHistory();
    const capBytes = 32 * MIB,
      rows = 600;
    // Two such results have no room at once.
    const w = await world(capBytes, rows, Math.floor((capBytes / 5 / rows) * 0.6));
    const here = await openTab(w.owner);
    try {
      const large = Array.from({ length: 3 }, (_, at) => w.watch(here, rows - at));
      await w.within(20_000, w.watched, "loading");
      const failed: string[] = [];
      for (const { store } of large)
        store.subscribe(() => {
          const now = store.getSnapshot();
          if (now.status === "error") failed.push(String(now.error));
        });
      /** Two minutes, and what the worker does meanwhile. */
      let begun = false,
        ended = false;
      const minutes = async () => {
        begun = true;
        for (let at = 0; at < 12; at++) {
          if (!front.includes("stands still")) await yieldTask();
          await w.pass(10_000);
        }
        ended = true;
      };
      const { engine } = w.owner;
      const openSession = engine.openSession.bind(engine);
      vi.spyOn(engine, "openSession").mockImplementation((...of) => {
        const session = openSession(...of);
        if (of[0] !== "live") return session;
        const begin = session.begin.bind(session),
          run = session.run.bind(session);
        if (front.includes("no memory"))
          session.begin = async (...how) => {
            await begin(...how);
            if (!begun) await minutes();
          };
        else
          session.run = (...how) => {
            const made = run(...how),
              next = made.results.next.bind(made.results);
            made.results.next = async () => {
              const frame = await next();
              if (!begun) await minutes();
              return frame;
            };
            return made;
          };
        return session;
      });
      await w.update(1, rows);
      await vi.waitFor(() => expect(ended).toBe(true), 30_000);
      if (tells) expect(failed.join()).toMatch(/other live queries hold for their results/u);
      await vi.waitFor(() => expect(large.every((one) => w.current(one))).toBe(true), 30_000);
      if (!tells) expect(failed).toEqual([]);
      w.right();
      for (const { store } of w.watched) await store.close();
    } finally {
      vi.restoreAllMocks();
      await w.close([here]);
    }
  });

it("a result that is on its way to its page counts as moving", async () => {
  reach.beginHistory();
  const capBytes = 32 * MIB,
    rows = 600;
  // Two such results have no room at once.
  const w = await world(capBytes, rows, Math.floor((capBytes / 5 / rows) * 0.6));
  const here = await openTab(w.owner);
  try {
    const large = [w.watch(here, rows), w.watch(here, rows - 1)];
    await w.within(20_000, w.watched, "loading");
    // Long after its last frame the first one is ready and sent. Its page has not answered yet.
    const { engine } = w.owner;
    const openSession = engine.openSession.bind(engine);
    let late = 0;
    vi.spyOn(engine, "openSession").mockImplementation((...of) => {
      const session = openSession(...of);
      const last = session.lastKeyChange?.bind(session);
      if (of[0] === "live" && last !== undefined && late++ === 0) {
        here.stop("its answers do not arrive");
        session.lastKeyChange = async () => {
          const key = await last();
          w.skip(8_000);
          return key;
        };
      }
      return session;
    });
    const { results } = w.live.stats;
    await w.update(1, rows);
    await vi.waitFor(() => expect(w.live.stats.results).toBe(results + 1), 10_000);
    // One look at the clock.
    await w.pass(0);
    expect(w.live.stats.waiting).toBe(1);
    expect(large.map(({ store }) => store.getSnapshot().status)).toEqual(["ready", "ready"]);
    here.resume();
    await w.within(5_000, large, "the page answers");
    w.right();
    for (const { store } of w.watched) await store.close();
  } finally {
    vi.restoreAllMocks();
    await w.close([here]);
  }
});

for (const fails of ["for another reason", "for good, but only once"] as const)
  it(`a query that others pass again and again says so, however fast their results are taken, and then its turn fails ${fails}`, async () => {
    reach.beginHistory();
    const capBytes = 32 * MIB,
      rows = 600;
    // Its result has room beside none of the small ones.
    const w = await world(capBytes, rows, Math.floor((capBytes / 5 / rows) * 0.85));
    const here = await openTab(w.owner);
    const taken: Array<() => void> = [];
    try {
      const large = w.watch(here, rows);
      const small = Array.from({ length: 2 }, (_, at) => {
        const one: { sent: number | null; ack: () => void } = { sent: null, ack: () => undefined };
        const handle = w.live.subscribe(
          `SELECT * FROM t ORDER BY id LIMIT ${String(rows / 3 - at)}`,
          [],
          ({ version }) => void (one.sent = version),
          () => expect.unreachable("a small one has room"),
          () => undefined,
          {},
        );
        one.ack = () => {
          const { sent } = one;
          one.sent = null;
          if (sent !== null) handle.ack(sent);
        };
        taken.push(() => {
          handle.close();
        });
        return one;
      });
      const [first, second] = small;
      if (first === undefined || second === undefined) throw new Error("Two small ones");
      const sent = (one: typeof first) =>
        vi.waitFor(() => expect(one.sent).not.toBeNull(), { timeout: 20_000, interval: 2 });
      await sent(first);
      first.ack();
      await sent(second);
      second.ack();
      await w.within(20_000, [large], "loading");
      await w.update(1, rows);
      // One of the small results is always on its way, none of them for long.
      const { runs } = w.live.stats;
      let one = first,
        other = second,
        passed = 0;
      await sent(one);
      for (let v = 2; v < 40 && large.store.getSnapshot().status === "ready"; v++) {
        one.ack();
        await w.update(v, rows);
        [one, other] = [other, one];
        await sent(one);
        await w.pass(500);
        passed = w.live.stats.runs - runs;
      }
      const said = () => {
        const now = large.store.getSnapshot();
        return now.status === "error" ? String(now.error) : now.status;
      };
      expect(said()).toMatch(/other live queries hold for their results/u);
      // Each of the three may run four times before that.
      expect(passed).toBeGreaterThan(8);
      expect(passed).toBeLessThan(24);
      const { engine } = w.owner;
      const heard: string[] = [];
      large.store.subscribe(() => heard.push(said()));
      if (fails === "for another reason") {
        // It says that one.
        const planted = vi.spyOn(engine, "readSet").mockImplementation(() => {
          throw new MemoryAdmissionError("plan", 2, 1, "needs memory other statements hold");
        });
        for (const end of taken.splice(0)) end();
        for (let at = 0; at < 10 && !said().includes("other statements"); at++) await w.pass(1_000);
        expect(said()).toMatch(/needs memory other statements hold/u);
        planted.mockRestore();
      } else {
        // What it was refused for may have been the room beside its plan: it has one more try first.
        const planted = vi.spyOn(engine, "readSet").mockImplementationOnce(() => {
          throw deterministicAdmissionError("plan", 2, 1, "never fits");
        });
        for (const end of taken.splice(0)) end();
        await vi.waitFor(() => expect(planted).toHaveBeenCalled(), 10_000);
      }
      await w.within(10_000, [large], "the others are closed");
      expect(heard.join()).not.toContain("never fits");
      w.right();
      await large.store.close();
    } finally {
      vi.restoreAllMocks();
      for (const end of taken) end();
      await w.close([here]);
    }
  });
