/**
 * A page with many live queries that join wide tables, on little memory: each run takes a good part
 * of what there is, and all their results together are more than the owner keeps for live queries.
 *
 * Law (site docs, live queries, "How many fit"): every one of them loads and follows each commit,
 * without an error once it shows rows, for as long as each result fits by itself; statements beside
 * them are served. And engine/memory, "Memory of live queries": one that shows rows says that it waits
 * when other work keeps the memory for more than five seconds. On a slow machine two large SELECTs do.
 */
import { afterAll, expect, it, vi } from "vitest";
import { createReach } from "../../testing/reach.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import { MemoryAdmissionError } from "../memory/governor.js";
import { ProtocolClient } from "../owner/client.js";
import { heavyTestTimeout } from "./heavy-test-timeout.js";
import { publicOwner } from "./public-owner.test.fixture.js";
import { until as pollUntil } from "../async.test-support.js";

vi.setConfig({ testTimeout: heavyTestTimeout(240_000) });

const TABLES = 6;
const ROWS = 12_000;
const QUERIES = 42;
const TEXTS = Array.from({ length: 24 }, (_, at) => `c${String(at)}`);
const CAPS_MIB = [32, 40, 48];

const reach = createReach("a page of live joins on little memory", [
  ...CAPS_MIB.map((cap) => `${String(cap)} MiB`),
  "several runs at once",
  "a statement waits for memory while live queries run",
  "a slow machine",
]);
afterAll(() => reach.assertReached());

const row = (at: number) => ({
  id: at + 1,
  // The row of the next table it belongs to: each has one.
  other: ((at * 7) % ROWS) + 1,
  n: at % 97,
  v: 0,
  ...Object.fromEntries(TEXTS.map((name, text) => [name, `v${String(at * (text + 1))}-${name}`])),
});

/** The `at`th query: many wide rows in an order of its own, groups, or a few very wide rows. */
function query(at: number): string {
  const [a, b, c] = [at, at + 1, at + 2].map((table) => `t${String(table % TABLES)}`);
  const text = TEXTS[at % TEXTS.length] ?? "c0";
  if (at % 3 === 0)
    return `SELECT x.*, y.c0 AS y0, y.c1 AS y1, z.c2 AS z2, y.v AS yv, z.v AS zv
      FROM ${String(a)} x LEFT JOIN ${String(b)} y ON y.id = x.other
      LEFT JOIN ${String(c)} z ON z.id = y.other WHERE x.n < ${String(10 + at)} ORDER BY x.${text}, x.id`;
  if (at % 3 === 1)
    return `SELECT x.n, count(*) AS k, max(y.c3) AS m, sum(y.v) AS s
      FROM ${String(a)} x JOIN ${String(b)} y ON y.id = x.other GROUP BY x.n ORDER BY x.n`;
  return `SELECT x.*, y.* FROM ${String(a)} x JOIN ${String(b)} y ON y.other = x.id
    WHERE x.n = ${String(at)} ORDER BY y.c5, y.id`;
}

const seeds = seedsFor("next-live-page-joins", [0x3a101, 0x3a102, 0x3a103]);
const cases = [
  ...seeds.map((seed) => ({ seed, slow: 1 })),
  // So many times as slow is the machine by the clock of the live queries. The least memory makes
  // the longest line.
  ...seeds.filter((seed) => seed % CAPS_MIB.length === 0).map((seed) => ({ seed, slow: 12 })),
];
for (const { seed, slow } of cases)
  it(`42 live joins load and follow every commit (seed ${String(seed)}${slow > 1 ? `, a machine ${String(slow)} times as slow` : ""})`, async () => {
    reach.beginHistory();
    if (slow > 1) reach.reach("a slow machine");
    const real = performance.now.bind(performance);
    // V8 coverage already slows execution ~3x, so cap the synthetic clock multiplier under
    // coverage to avoid amplifying real GC/instrumentation pauses into ~36x stalls.
    const clockScale =
      slow > 1 && process.env.MINNOW_COVERAGE_RUN === "1" ? Math.min(slow, 4) : slow;
    const clock = vi.spyOn(performance, "now").mockImplementation(() => real() * clockScale);
    const random = mulberry32(seed);
    const cap = CAPS_MIB[seed % CAPS_MIB.length] ?? 40;
    reach.reach(`${String(cap)} MiB`);
    const owner = await publicOwner({ capBytes: cap << 20 });
    const { governor } = owner.core.harness;
    const pages: Array<() => void> = [];
    // The page itself has room for everything: this is about the owner.
    const page = async () => {
      const client = new ProtocolClient({ liveMemoryBytes: 1 << 30 });
      const channel = new MessageChannel();
      owner.server.accept(channel.port2);
      await client.connect(channel.port1);
      pages.push(() => {
        client.close();
        channel.port1.close();
        channel.port2.close();
      });
      return new MinnowDatabaseClient(client, { ready: Promise.resolve() });
    };
    try {
      const writer = await page();
      for (let table = 0; table < TABLES; table++) {
        await writer.execute(
          `CREATE TABLE t${String(table)} (id INTEGER PRIMARY KEY, other INTEGER, n INTEGER, v INTEGER,
            ${TEXTS.map((name) => `${name} TEXT`).join(", ")})`,
        );
        for (let from = 0; from < ROWS; from += 1_000)
          await writer.insert(
            `t${String(table)}`,
            Array.from({ length: 1_000 }, (_, at) => row(from + at)),
          );
      }
      const errors = new Set<string>();
      /**
       * Concurrent statements (`UPDATE`s + large `SELECT`s) are running beside the live queries, or
       * already-emitted MessagePort updates from that window have not drained yet.
       */
      let kept: () => boolean = () => false;
      const reader = await page();
      const stores = Array.from({ length: QUERIES }, (_, at) => {
        const store = reader.liveQuery<Record<string, unknown>>(query(at), []);
        let shown = false;
        store.subscribe(() => {
          const now = store.getSnapshot();
          shown ||= now.status === "ready";
          if (now.status !== "error") return;
          // One without rows may say after five seconds that it waits.
          const waits =
            (!shown || (slow > 1 && kept())) &&
            now.error instanceof MemoryAdmissionError &&
            !now.error.overCap;
          if (!waits) errors.add(String(now.error));
        });
        return store;
      });
      const results = () => owner.engine.live?.stats.results ?? 0;
      const rest = async (what: string) => {
        const idle = () => {
          const stats = owner.engine.live?.stats;
          if ((stats?.running ?? 0) > 2) reach.reach("several runs at once");
          if ((stats?.running ?? 0) > 0 && governor.queued)
            reach.reach("a statement waits for memory while live queries run");
          return (
            errors.size > 0 ||
            (stats?.running === 0 &&
              stats.dirty === 0 &&
              stats.waiting === 0 &&
              stores.every((store) => store.getSnapshot().status === "ready"))
          );
        };
        // Slow is not stuck: for as long as results come, it goes on.
        for (let before = results(); ; before = results()) {
          const rests = await pollUntil(idle, 60_000, 5).then(
            () => true,
            () => false,
          );
          if (rests) break;
          if (results() === before) throw new Error(`${what}: no result in a minute`);
        }
        expect([...errors], what).toEqual([]);
      };
      await rest("loading");
      for (let commit = 1; commit <= 2; commit++) {
        let ended = Infinity;
        kept = () => results() <= ended;
        const beside: Array<Promise<unknown>> = [];
        for (let table = 0; table < TABLES; table++)
          beside.push(
            writer.execute(`UPDATE t${String(table)} SET v = $1 WHERE id % 40 = $2`, [
              commit,
              Math.floor(random() * 40),
            ]),
          );
        await new Promise((resolve) => setTimeout(resolve, random() * 300));
        for (let table = 0; table < 2; table++)
          beside.push(
            writer.query(
              `SELECT x.*, y.c1 AS q FROM t${String(table)} x JOIN t${String(table + 2)} y
                ON y.id = x.other ORDER BY x.c${String(Math.floor(random() * 24))}, x.id LIMIT 500`,
            ),
          );
        await Promise.all(beside);
        // Drain any already-emitted client MessagePort updates before closing the `kept` window.
        await reader.query("SELECT 1");
        ended = results();
        await rest(`commit ${String(commit)}`);
      }
      for (const [at, store] of stores.entries())
        expect(store.getSnapshot().rows, query(at)).toEqual((await writer.query(query(at))).rows());
      for (const store of stores) await store.close();
    } finally {
      for (const close of pages) close();
      await owner.close();
      clock.mockRestore();
    }
  });
