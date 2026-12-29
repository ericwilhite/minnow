/**
 * Live queries that load while a large one runs.
 *
 * Law (site docs, live queries, "Results of one commit appear together": the others go on
 * meanwhile): what a run holds counts once, and only for as long as it holds it. While a third of
 * the memory is left, others load beside it, before and after its first rows.
 *
 * The large one here holds a part of the memory of its own, as a sort does.
 */
import { afterAll, expect, it, vi } from "vitest";
import { until as pollUntil } from "../async.test-support.js";
import { createReach } from "../../testing/reach.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import { publicOwner } from "./public-owner.test.fixture.js";

vi.setConfig({ testTimeout: 60_000 });

const reach = createReach("live queries beside a large one", [
  "it holds more than a third of the memory",
  "it holds less",
  "before its first rows",
  "after its first rows",
]);
afterAll(() => reach.assertReached());

const MIB = 1 << 20;

for (const seed of seedsFor(
  "next-live-beside",
  Array.from({ length: 12 }, (_, at) => 0xbe51d + at),
))
  it(`others load beside it (seed ${String(seed)})`, async () => {
    reach.beginHistory();
    const random = mulberry32(seed);
    const cap = 128 * MIB;
    const owner = await publicOwner({ capBytes: cap });
    const { governor } = owner.core.harness;
    const usable = cap - governor.reserveBytes;
    const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
    const sql = "SELECT id, m FROM t ORDER BY m, id";
    // Afterwards it holds nothing, so it may have been more.
    const after = seed % 2 === 0,
      part = 0.2 + (after ? 0.5 : 0.35) * random();
    let waiting: (() => void) | null = null,
      parks = false;
    const openSession = owner.engine.openSession.bind(owner.engine);
    vi.spyOn(owner.engine, "openSession").mockImplementation((...args) => {
      const session = openSession(...args);
      const plan = session.plan.bind(session),
        run = session.run.bind(session);
      let mine = false;
      vi.spyOn(session, "plan").mockImplementation((text) => {
        mine = text === sql;
        return plan(text);
      });
      vi.spyOn(session, "run").mockImplementation((...input) => {
        const execution = run(...input);
        if (!mine) return execution;
        const next = execution.results.next.bind(execution.results);
        let frames = 0,
          sort: ReturnType<typeof governor.tryAdmit> = null;
        const park = async () => {
          if (parks)
            await new Promise<void>((resolve) => {
              waiting = resolve;
            });
        };
        vi.spyOn(execution.results, "next").mockImplementation(async () => {
          if (++frames === 1) {
            sort = governor.tryAdmit({
              label: "the sort of the large one",
              minimumBytes: Math.floor(usable * part),
              spillable: false,
            });
            if (!after) await park();
          } else {
            sort?.close();
            sort = null;
            if (after && frames === 2) await park();
          }
          return next();
        });
        return execution;
      });
      return session;
    });
    const go = () => {
      waiting?.();
      waiting = null;
    };
    try {
      await db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, m INTEGER)");
      await db.execute("INSERT INTO t SELECT i, 0 FROM generate_series(1, 50) g(i)");
      const large = db.liveQuery<{ m: number }>(sql, []);
      large.subscribe(() => undefined);
      await pollUntil(() => large.getSnapshot().status === "ready", 20_000, 1);
      for (let round = 1; round <= 3; round++) {
        parks = true;
        await db.execute("UPDATE t SET m = $1 WHERE id = 1", [round]);
        await pollUntil(() => waiting !== null, 20_000, 1);
        reach.reach(part > 1 / 3 ? "it holds more than a third of the memory" : "it holds less");
        reach.reach(after ? "after its first rows" : "before its first rows");
        // Nobody knows yet that they are quick.
        const others = Array.from({ length: 1 + Math.floor(random() * 3) }, (_, at) =>
          db.liveQuery<{ m: number }>("SELECT max(m) AS m FROM t WHERE id > $1", [-at - 9 * round]),
        );
        for (const store of others) store.subscribe(() => undefined);
        await pollUntil(
          () => others.every((store) => store.getSnapshot().rows[0]?.m === round),
          5_000,
          1,
        );
        parks = false;
        go();
        await pollUntil(() => large.getSnapshot().rows.some(({ m }) => m === round), 20_000, 1);
        for (const store of others) await store.close();
      }
      await large.close();
    } finally {
      parks = false;
      go();
      await db.close();
      await owner.close();
    }
    expect(governor.usedBytes).toBe(0);
  });
