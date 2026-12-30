/**
 * A query with plans inside plans that runs short of memory again and again.
 *
 * Law (memory/README.md, "The backstop"; `WaitingHoldings`; the memory guide): a statement
 * finishes, or is refused with 53200. While it waits it names every grant it keeps: the governor
 * counts memory that nobody names as memory of work that runs and will end, so one unnamed grant
 * makes it wait for good. And nothing it waits for waits for it. Seen: a reader whose scalar
 * subqueries had answered kept 1 MB for them under a wrapper the governor does not know, and it
 * and an upsert beside it waited for each other; and a subquery that a page's search had asked for
 * waited for all reads of the statement to end, that search among them.
 *
 * Every request may be refused as if others used the memory, whatever the cap. A wait is told from
 * slow work by what moves, not by a time limit.
 */
import { afterAll, afterEach, beforeEach, expect, it, vi } from "vitest";
import { createReach, STATEMENT_NAMES_MEMORY_REACH } from "../../testing/reach.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import { Governor, QUIET_TICK_MS, QUIET_TICKS, type Grant } from "../memory/governor.js";
import { MinnowDatabaseClient as DatabaseClient } from "../owner/database-client.js";
import { taskClock } from "../task.js";
import { publicOwner } from "./public-owner.test.fixture.js";

vi.setConfig({ testTimeout: 120_000 });

const SUITE = "statement names memory";
const reach = createReach(SUITE, STATEMENT_NAMES_MEMORY_REACH);
/** Timer turns in a row without any movement after which nobody can move. */
const STILL_TURNS = 10 * QUIET_TICKS;
/** More than an ordered page scans instead (exec/ordered-page.ts `SMALL_TABLE_ROWS`). */
const ROWS = 5_000;

const SCALARS = [
  "(SELECT count(*) FROM t)",
  "(SELECT max(pad) FROM t)",
  "(SELECT sum(v) FROM t WHERE g = 5)",
  "(SELECT count(DISTINCT g) FROM t)",
  "(SELECT v FROM t ORDER BY u DESC, id LIMIT 1)",
  "(SELECT count(*) FROM t a JOIN t b ON a.id = b.id WHERE a.g = 1)",
  // A plan inside a plan inside a plan.
  "(SELECT count(*) FROM t WHERE v > (SELECT avg(v) FROM t WHERE g < (SELECT max(g) FROM t)))",
] as const;
const PREDICATES = [
  "v > (SELECT avg(v) FROM t)",
  "u > (SELECT min(u) FROM t)",
  "g IN (SELECT v FROM t WHERE id < 50)",
  "id IN (SELECT v FROM t WHERE id < 50)",
  "id = ANY (ARRAY[3, 700, (SELECT max(v) FROM t)])",
  "id > (SELECT max(v) FROM t) AND id < 3000",
  "pad = (SELECT min(pad) FROM t)",
  "pad > (SELECT min(pad) FROM t)",
  "EXISTS (SELECT 1 FROM t x WHERE x.id = t.id)",
  "EXISTS (SELECT 1 FROM t y WHERE y.pad = t.pad AND y.v > (SELECT avg(v) FROM t))",
  "u IN (SELECT y.u FROM t y JOIN t z ON y.pad = z.pad WHERE z.g < (SELECT avg(g) FROM t))",
] as const;
const ORDERS = ["id", "pad, id", "v, id", "g, v, id"] as const;

/** Every grant made while the query runs short, and what it holds. */
const held = new Map<Grant, number>();
let short = false;
beforeEach(() => {
  held.clear();
  short = false;
  Governor.observeHoldings = (grant, delta) => {
    const bytes = (held.get(grant) ?? 0) + delta;
    if (short && bytes > 0) held.set(grant, bytes);
    else held.delete(grant);
  };
});
afterEach(() => {
  Governor.observeHoldings = null;
});

/** `work`, or an error once nothing has moved for `STILL_TURNS`. */
async function unlessStill<T>(governor: Governor, label: string, work: Promise<T>): Promise<T> {
  let timer: ReturnType<typeof setInterval> | undefined;
  const still = new Promise<never>((_, reject) => {
    let seen = -1,
      turns = 0;
    timer = setInterval(() => {
      const now = governor.progressStamp + taskClock.epoch;
      turns = now === seen ? turns + 1 : 0;
      seen = now;
      if (turns >= STILL_TURNS)
        reject(new Error(`nobody can move ${JSON.stringify(governor.queueLengths)}: ${label}`));
    }, QUIET_TICK_MS);
  });
  try {
    return await Promise.race([work, still]);
  } finally {
    clearInterval(timer);
  }
}

it.each(seedsFor(SUITE, [1, 2, 3, 4, 5, 6]))("answers or is refused (seed %i)", async (seed) => {
  reach.beginHistory();
  const random = mulberry32(seed * 6_007);
  const some = <T>(values: readonly T[], most: number): T[] =>
    values.filter(() => random() < most / values.length);
  const owner = await publicOwner({ capBytes: 64 * 1024 * 1024 });
  const db = new DatabaseClient(owner.client, { ready: Promise.resolve() });
  const state = { stuck: false };
  try {
    await db.execute("CREATE TABLE t (id INT PRIMARY KEY, v INT, g INT, u INT, pad TEXT)");
    await db.execute("CREATE INDEX t_pad ON t (pad)");
    await db.execute("CREATE INDEX t_g ON t (g, v)");
    await db.execute(
      "INSERT INTO t SELECT i, i % 101, (i * 7919) % 97, i * 2, md5(i::text) " +
        `FROM generate_series(1, ${String(ROWS)}) s(i)`,
    );
    const { governor } = owner.core.harness;
    const unnamed = new Set<string>();
    /** Whether the request that comes was told that it fits now: it will not wait. */
    let fits = false;
    const refuses = () => short && random() < 0.3;
    const admitGroup = governor.admitGroup.bind(governor),
      tryAdmit = governor.tryAdmit.bind(governor),
      canAdmitNow = governor.canAdmitNow.bind(governor);
    // Plain wrappers: a spy keeps every request it saw.
    governor.tryAdmit = (options) => {
      if (!refuses()) return tryAdmit(options);
      reach.reach("a request refused as if others used the memory");
      return null;
    };
    governor.canAdmitNow = (bytes, progress) => (fits = !refuses() && canAdmitNow(bytes, progress));
    governor.admitGroup = (options) => {
      const waits = !fits && options.grants.some(({ minimumBytes }) => minimumBytes > 0);
      fits = false;
      // Growth of the write path's own metadata for a read never waits: it is refused at once.
      if (short && waits && options.holdsCredit === undefined) {
        const named = new Set(options.holdings?.().grants);
        for (const [grant, bytes] of held) {
          if (named.has(grant)) reach.reach("a wait beside memory the query keeps");
          else if (grant.label !== "write path metadata")
            unnamed.add(`${grant.label} (${String(bytes)} B) while ${options.label} waits`);
        }
      }
      return admitGroup(options);
    };
    for (let k = 0; k < 30; k++) {
      const items = some(SCALARS, 4),
        where = some(PREDICATES, 2),
        rows = items.length === 0 || where.length > 0 || random() < 0.5;
      const order = ORDERS[Math.floor(random() * ORDERS.length)] ?? "id";
      const sql = rows
        ? `SELECT ${[...items, "id"].join(", ")} FROM t` +
          (where.length > 0 ? ` WHERE ${where.join(" AND ")}` : "") +
          ` ORDER BY ${order} LIMIT 20`
        : `SELECT ${items.join(", ")}`;
      const answer = (await db.query(sql)).rows();
      short = true;
      try {
        expect((await unlessStill(governor, sql, db.query(sql))).rows(), sql).toEqual(answer);
        reach.reach("answered while short of memory");
      } catch (error) {
        if ((error as { sqlState?: string }).sqlState !== "53200") {
          state.stuck = true;
          throw error;
        }
      } finally {
        short = false;
        held.clear();
      }
      expect([...unnamed], sql).toEqual([]);
    }
  } finally {
    // A stuck owner cannot close; the failure is the report.
    if (state.stuck) void owner.close().catch(() => undefined);
    else await owner.close();
  }
});

afterAll(() => {
  reach.assertReached();
});
