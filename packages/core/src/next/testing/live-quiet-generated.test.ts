/**
 * Live queries when nothing happens.
 *
 * Law:
 * - site docs, live queries: a query runs again after a commit that touches its tables, when memory
 *   it waits for comes back, and after a rest. So after the last write, with nothing running, the
 *   live runtime looks for something to do only when a timer says so, whatever its queries wait for.
 * - memory/governor.ts, `watchFreed`: a listener hears of memory that was given back.
 *
 * The clock moves only here. After each second the runtime must come to rest by itself: a stretch of
 * turns of the event loop in which it does nothing.
 */
import { afterAll, expect, it, vi } from "vitest";
import { until as pollUntil } from "../async.test-support.js";
import { createReach } from "../../testing/reach.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import { heavyTestTimeout } from "./heavy-test-timeout.js";
import { publicOwner } from "./public-owner.test.fixture.js";

vi.setConfig({ testTimeout: heavyTestTimeout(120_000) });

const MIB = 1 << 20;
const ROWS = 200;
/** More turns than any history needs to come to rest (at most 66); a slow machine needs no more. */
const TOO_MANY_TURNS = 1_000;
const LARGE = `SELECT a.id, b.id AS other, a.v FROM t a CROSS JOIN t b`;
/** What a live query waits for at the end of a history, and the SQL that brings it there. */
const STATES = {
  "shows its rows": "SELECT id, m FROM t WHERE id < 10",
  "is too large": `${LARGE} ORDER BY a.v DESC, a.id, b.id`,
  "is too large without an order": LARGE,
  "is refused memory that another statement holds":
    "SELECT id, repeat(v, 20) AS w FROM t ORDER BY md5(v), id",
  "never acknowledges its result": "SELECT id, m FROM t WHERE id < 20",
  "never acknowledges its error": "SELECT id FROM missing",
  "acknowledges, but cannot take its result": "SELECT id, m FROM t WHERE id < 30",
  "fails as it runs": "SELECT 1 / (m - m) AS x FROM t",
  "is closed": "SELECT id, m FROM t WHERE id < 40",
} as const;
type State = keyof typeof STATES;
const REFUSED = "is refused memory that another statement holds";
const NAMES = Object.keys(STATES) as State[];
const reach = createReach("live queries when nothing happens", [
  ...NAMES,
  "its tab counts as stopped",
  "several that wait at a time",
  "a rest ended meanwhile",
]);
afterAll(() => reach.assertReached());

for (const seed of seedsFor(
  "next-live-quiet",
  Array.from({ length: 18 }, (_, at) => 0x901e7 + at),
))
  it(`nothing happens without a cause (seed ${String(seed)})`, async () => {
    reach.beginHistory();
    const random = mulberry32(seed);
    const int = (n: number) => Math.floor(random() * n);
    const real = performance.now.bind(performance);
    let ahead = 0;
    const clock = vi.spyOn(performance, "now").mockImplementation(() => real() + ahead);
    vi.useFakeTimers({ toFake: ["setInterval", "clearInterval"] });
    const owner = await publicOwner({ capBytes: ([32, 48, 64][int(3)] ?? 32) * MIB });
    const { client, engine } = owner;
    const { live } = engine;
    if (live === undefined) throw new Error("Missing live runtime");
    const { governor } = owner.core.harness;
    /** Releases that give nothing back: each has every waiting request looked at again. */
    let empty = 0;
    const give = governor.give.bind(governor);
    vi.spyOn(governor, "give").mockImplementation((bytes) => {
      if (bytes === 0) empty++;
      give(bytes);
    });
    /** Turns of the event loop until the runtime has done nothing in 50 of them. */
    const comesToRest = async (what: string) => {
      let { turns } = live.stats;
      const end = turns + TOO_MANY_TURNS;
      for (let still = 0; still < 50; still++) {
        await new Promise((resolve) => setImmediate(resolve));
        const { stats } = live;
        if (stats.turns !== turns || stats.running > 0) still = 0;
        ({ turns } = stats);
        if (turns > end)
          throw new Error(`${what}: it goes on without a cause: ${JSON.stringify(stats)}`);
      }
    };
    const pass = async (seconds: number, what: string) => {
      for (let second = 1; second <= seconds; second++) {
        const { runs } = live.stats;
        const { seenLsn } = live;
        empty = 0;
        ahead += 1_000;
        vi.advanceTimersByTime(1_000);
        await comesToRest(`${what}, second ${String(second)}`);
        if (live.stats.runs === runs && live.seenLsn === seenLsn) expect(empty, what).toBe(0);
      }
    };
    let held: ReadonlyArray<{ close(): void }> = [];
    try {
      await client.query("CREATE TABLE t (id INTEGER PRIMARY KEY, m INTEGER, v TEXT)");
      await client.query(
        `INSERT INTO t SELECT i, 0, repeat('x', 2000) || i FROM generate_series(1, ${String(ROWS)}) g(i)`,
      );
      // One of each kind first, and then any others beside it.
      const first = NAMES[seed % NAMES.length] ?? "shows its rows";
      const states = [
        first,
        ...Array.from({ length: int(5) }, () => NAMES[int(NAMES.length)] ?? first),
      ];
      if (states.length > 2) reach.reach("several that wait at a time");
      if (states.includes(REFUSED))
        held = await governor.admitGroup({
          label: "another statement",
          includesProgress: false,
          grants: [
            {
              label: "another statement",
              minimumBytes: governor.usableCapacity(false) - governor.usedBytes - MIB,
              spillable: false,
            },
          ],
          holdings: () => ({ grants: [] }),
        });
      const heard = new Map<number, unknown>();
      for (const [at, state] of states.entries()) {
        if (state !== REFUSED) reach.reach(state);
        const handle = live.subscribe(
          STATES[state],
          [],
          ({ version }) => {
            heard.set(at, null);
            if (state === "never acknowledges its result") return;
            handle.ack(version, state !== "acknowledges, but cannot take its result");
          },
          (error, version) => {
            heard.set(at, error);
            if (state !== "never acknowledges its error") handle.ack(version);
          },
          () => undefined,
          int(2) === 0 ? null : { tab: at },
        );
        if (state === "is closed") handle.close();
      }
      await comesToRest("at first");
      for (let write = 0; write < 1 + int(3); write++) {
        await client.query("UPDATE t SET m = m + 1 WHERE id = $1", [1 + int(ROWS)]);
        if (int(2) === 0) await pass(int(4), "between writes");
      }
      await pollUntil(() => live.seenLsn === live.feed.probe(), 10_000, 1).catch(() => undefined);
      await comesToRest("after the last write");
      // Past the five seconds after which an error is told, and the first rests of all kinds.
      const before = live.stats;
      await pass(30, "after the last write");
      const after = live.stats;
      const refusal = heard.get(states.indexOf(REFUSED));
      if (refusal !== undefined && refusal !== null) {
        expect(refusal).toMatchObject({ name: "MemoryAdmissionError" });
        reach.reach(REFUSED);
      }
      if (after.runs > before.runs) reach.reach("a rest ended meanwhile");
      // A look at the clock, and the few turns that a run takes.
      expect(after.turns - before.turns).toBeLessThan(30 * 6 + 12 * (after.runs - before.runs));
      if (states.includes("never acknowledges its result")) {
        await pass(65, "a tab that does not answer");
        reach.reach("its tab counts as stopped");
      }
    } finally {
      for (const grant of held) grant.close();
      await owner.close();
      vi.useRealTimers();
      clock.mockRestore();
    }
  });
