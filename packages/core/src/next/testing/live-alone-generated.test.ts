/**
 * A live query that is alone in its database, with a result or parameters near the most it can have.
 *
 * Law (site docs, live queries, "When a result is too large"): it shows its rows, or its error says
 * what to change about the query. It never waits for the memory of others, for there are none, and
 * without a change of its tables it hardly runs again.
 *
 * The clock of the owner is moved here to see what it does in the next two minutes.
 */
import { afterAll, expect, it, vi } from "vitest";
import { until as pollUntil } from "../async.test-support.js";
import { createReach } from "../../testing/reach.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import { MemoryAdmissionError } from "../memory/governor.js";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import { publicOwner } from "./public-owner.test.fixture.js";

vi.setConfig({ testTimeout: 120_000 });

const reach = createReach("a live query alone", [
  "shows its rows",
  "a row is larger than a frame",
  "too large for the live share",
  "too large beside its plan",
  "its plan is too large beside its parameters",
]);
afterAll(() => reach.assertReached());

const MIB = 1 << 20;
const CAPS_MIB = [24, 32, 40, 48];
const PARAMETERS = [1, 100_000, 900_000, 3_000_000];
const WIDE = 180 * 1024;
/** Of the live share, about: the text in the result. */
const PARTS = [0.02, 0.3, 0.45, 0.6, 0.7, 0.8, 0.95, 1.05, 1.5, 4];

for (const seed of seedsFor(
  "next-live-alone",
  Array.from({ length: 48 }, (_, at) => 0xa10e1 + at),
))
  it(`shows its rows or says what to change (seed ${String(seed)})`, async () => {
    reach.beginHistory();
    const random = mulberry32(seed);
    const one = <T>(from: readonly T[]): T =>
      from[Math.floor(random() * from.length)] ?? expect.unreachable("nothing to choose from");
    const real = performance.now.bind(performance);
    let ahead = 0;
    const clock = vi.spyOn(performance, "now").mockImplementation(() => real() + ahead);
    vi.useFakeTimers({ toFake: ["setInterval", "clearInterval"] });
    // A plan that takes nearly all the memory there is, and a result that needs some of it.
    const tight = random() < 0.4;
    const cap = tight ? 24 : one(CAPS_MIB),
      parameter = tight ? 900_000 : one(PARAMETERS),
      part = tight ? one([0.45, 0.6, 0.7]) : one(PARTS);
    const share = (cap * MIB * 7) / 8 / 4;
    // Many small rows, or some that are each larger than a frame.
    const wide = random() < 0.4,
      rows = wide ? Math.max(1, Math.ceil((share * part) / WIDE)) : one([130, 300]),
      each = wide ? WIDE : Math.ceil((share * part) / rows);
    const joins = Array.from({ length: Math.floor(random() * 6) }, (_, at) =>
      tight || random() < 0.5
        ? ` JOIN (SELECT id, s || k AS c FROM b) j${String(at)} ON j${String(at)}.id = x.id AND j${String(at)}.c <> x.w`
        : ` JOIN b j${String(at)} ON j${String(at)}.id = x.id`,
    );
    const terms = Array.from(
      { length: Math.floor(random() * 5) },
      () =>
        ` AND ${one([
          "x.k IN (SELECT k FROM m)",
          "x.k NOT IN (SELECT k FROM b WHERE id < 0)",
          "x.k <> (SELECT count(*) FROM (SELECT l.id FROM b l JOIN a r ON l.k = r.k) q)",
        ])}`,
    );
    const sql = `WITH m AS (SELECT k, row_number() OVER (ORDER BY id)::int AS v FROM b)
      SELECT x.id, repeat(x.s, ${String(each)}) AS big FROM a x${joins.join("")}
      WHERE x.w <> $1::text AND x.id <= ${String(rows)}${terms.join("")}${random() < 0.7 ? " ORDER BY x.w, x.id" : ""}`;
    if (wide) reach.reach("a row is larger than a frame");

    const owner = await publicOwner({ capBytes: cap * MIB });
    const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
    const live = owner.engine.live ?? expect.unreachable("no live runtime");
    const idle = () => live.stats.running + live.stats.waiting === 0;
    try {
      for (const table of ["a", "b"]) {
        await db.execute(
          `CREATE TABLE ${table} (id INTEGER PRIMARY KEY, k INTEGER, s TEXT, w TEXT)`,
        );
        await db.execute(
          `INSERT INTO ${table} SELECT i, i % 19, chr(97 + i % 7), repeat('x', i % 90)
           FROM generate_series(1, 300) g(i)`,
        );
      }
      const store = db.liveQuery<{ id: number; big: string }>(sql, ["p".repeat(parameter)]);
      store.subscribe(() => undefined);
      const status = () => store.getSnapshot().status;
      /** It is shown, or says that it never fits. Until then a flush may have been in its way. */
      const settled = () => {
        const now = store.getSnapshot();
        return (
          now.status === "ready" ||
          (now.status === "error" && (now.error as { overCap?: boolean }).overCap === true)
        );
      };
      // Two seconds of rest at most are between two tries before it says so.
      const tell = async () => {
        for (let second = 0; second < 12 && !settled(); second++) {
          await pollUntil(() => settled() || idle(), 60_000, 1);
          if (settled()) return;
          ahead += 1_000;
          vi.advanceTimersByTime(1_000);
          await new Promise((resolve) => setTimeout(resolve, 5));
        }
      };
      await tell();
      const now = store.getSnapshot();
      if (now.status === "ready") {
        reach.reach("shows its rows");
        expect(now.rows).toHaveLength(rows);
        expect(now.rows.every(({ big }) => big.length === each)).toBe(true);
      } else {
        const error = now.status === "error" ? now.error : null;
        if (!(error instanceof MemoryAdmissionError))
          throw new Error("still loading, or another error", { cause: error });
        expect(error.message).toContain("select fewer rows or columns");
        expect(error.overCap).toBe(true);
        // What it asks for is not little.
        expect(part >= 0.45 || parameter >= 900_000, error.message).toBe(true);
        reach.reach(
          error.message.includes("more than the database worker keeps for live queries")
            ? "too large for the live share"
            : error.label === "live query result"
              ? "too large beside its plan"
              : "its plan is too large beside its parameters",
        );
        await pollUntil(idle, 60_000, 1);
        const before = live.stats.runs;
        for (let second = 0; second < 120; second++) {
          ahead += 1_000;
          vi.advanceTimersByTime(1_000);
          await new Promise((resolve) => setTimeout(resolve, 0));
          await pollUntil(idle, 60_000, 1);
        }
        expect(status()).toBe("error");
        // After 2, 4, 8, 16, 32 and 60 seconds at most.
        expect(live.stats.runs - before).toBeLessThanOrEqual(6);
      }
      await store.close();
    } finally {
      vi.useRealTimers();
      await db.close();
      await owner.close();
      clock.mockRestore();
    }
    expect(owner.core.harness.governor.usedBytes).toBe(0);
  });
