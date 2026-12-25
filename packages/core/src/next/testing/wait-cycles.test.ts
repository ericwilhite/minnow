/**
 * A statement that writes at the smallest caps, alone, beside a client that reads over and over,
 * and beside a parked cursor.
 *
 * Law (memory/README.md, "The backstop"; the memory guide): a statement finishes, or is refused
 * with 53200 and gives everything back. No two statements wait for each other, and none waits for
 * what it holds itself, whatever the wait is for: a wait for the writer's own work or for rows
 * somebody borrows is no request for memory, and counts all the same. Seen at 22 MB: an UPDATE
 * waited for its own query to give back the rows it read, and a reader beside it for memory the
 * UPDATE kept. A wait is told from slow work by what moves, not by a time limit.
 */
import { afterAll, expect, it, vi } from "vitest";
import { createReach, WAIT_CYCLES_REACH } from "../../testing/reach.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import { ProtocolClient } from "../owner/client.js";
import { MinnowDatabaseClient as DatabaseClient } from "../owner/database-client.js";
import { QUIET_TICK_MS, QUIET_TICKS } from "../memory/governor.js";
import { taskClock } from "../task.js";
import { publicOwner } from "./public-owner.test.fixture.js";

vi.setConfig({ testTimeout: 120_000 });

const SUITE = "wait cycles";
const reach = createReach(SUITE, WAIT_CYCLES_REACH);
const MIB = 1024 * 1024;
/** Timer turns in a row without any movement after which nobody can move: many times what the
 * engine's own watch takes, on the same event loop. */
const STILL_TURNS = 10 * QUIET_TICKS;
const GROUPS = 97;

type Beside = "nobody" | "a reader" | "a reader of subqueries" | "a parked cursor";
/** What a reader beside the statement asks over and over; five rows each. */
const READS: Partial<Record<Beside, string>> = {
  "a reader": "SELECT pad, count(*)::int AS c FROM b GROUP BY pad ORDER BY c, pad LIMIT 5",
  // Asks for more than there is beside the statement, at these caps.
  "a reader of subqueries":
    "SELECT id, (SELECT count(*) FROM b x WHERE x.id < 100) AS a, (SELECT max(x.v) FROM b x) AS b, " +
    "(SELECT min(x.u) FROM b x) AS c, (SELECT count(*) FROM b x WHERE x.g = 7) AS d " +
    "FROM b ORDER BY pad, id LIMIT 5",
};
interface Shape {
  readonly cap: number;
  readonly rows: number;
  readonly trigger: boolean;
  /** Secondary indexes of the written table: 0 to 2. */
  readonly indexes: number;
  /** Other tables, each with two indexes: what the writer's metadata keeps. */
  readonly tables: number;
  readonly beside: Beside;
  readonly statement: "from a grouping" | "from a join" | "plain";
}

const SQL: Readonly<Record<Shape["statement"], string>> = {
  "from a grouping":
    "UPDATE a SET v = v + s.c FROM (SELECT g, count(*)::int AS c FROM a GROUP BY g) s " +
    "WHERE s.g = a.g",
  "from a join": "UPDATE a SET v = a.v + 1 FROM a b JOIN a c ON c.id = b.id WHERE b.id = a.id",
  plain: "UPDATE a SET v = v + 1",
};
const sizeOf = (rows: number, group: number) =>
  Math.floor(rows / GROUPS) + (group !== 0 && group <= rows % GROUPS ? 1 : 0);
/** The sum of `v` after one run of the statement; every `v` is 0 before. */
const added = ({ statement, rows }: Shape) =>
  statement === "from a grouping"
    ? Array.from({ length: GROUPS }, (_, g) => sizeOf(rows, g) ** 2).reduce((a, b) => a + b, 0)
    : rows;

/** Runs `shape` and checks the law; the statement's refusal, or null when it finished. */
async function run(shape: Shape): Promise<(Error & { sqlState?: string }) | null> {
  const label = JSON.stringify(shape);
  const { cap, rows, trigger, indexes, tables, beside, statement } = shape;
  const owner = await publicOwner({ capBytes: cap * MIB });
  const { path, governor } = owner.core.harness;
  const connect = async () => {
    const { port1, port2 } = new MessageChannel();
    owner.server.accept(port2);
    const client = new ProtocolClient();
    await client.connect(port1);
    return new DatabaseClient(client, { ready: Promise.resolve() });
  };
  const state = { stuck: false };
  const db = new DatabaseClient(owner.client, { ready: Promise.resolve() }),
    other = await connect();
  try {
    const names = ["a", "b", ...Array.from({ length: tables }, (_, k) => `e${String(k)}`)];
    for (const name of names) {
      const count = name.length > 1 ? 1_000 : rows;
      await db.execute(
        `CREATE TABLE ${name} (id INT PRIMARY KEY, u INT, g INT, v INT NOT NULL, pad TEXT)`,
      );
      if (name !== "a" || indexes > 0)
        await db.execute(`CREATE UNIQUE INDEX ${name}_u ON ${name} (u)`);
      if (name !== "a" || indexes > 1) await db.execute(`CREATE INDEX ${name}_g ON ${name} (g, v)`);
      await db.execute(
        `INSERT INTO ${name} SELECT i, i * 2, i % ${String(GROUPS)}, 0, ` +
          `md5(i::text) || repeat('p', i % 300) FROM generate_series(1, ${String(count)}) s(i)`,
      );
    }
    await db.execute("CREATE TABLE l (n INT)");
    if (trigger)
      await db.execute(
        "CREATE TRIGGER tr AFTER UPDATE ON a FOR EACH ROW BEGIN INSERT INTO l VALUES (NEW.id); END",
      );
    await path.quiesce();
    const cursor =
      beside === "a parked cursor"
        ? db.cursor("SELECT * FROM b", [], { frameRows: 100 })[Symbol.asyncIterator]()
        : null;
    await cursor?.next();

    const progress = { running: true, reads: 0 };
    const writer = db
      .execute(SQL[statement])
      .then(
        () => null,
        (error: unknown) => error as Error & { sqlState?: string },
      )
      .finally(() => {
        progress.running = false;
      });
    const reader = (async () => {
      const sql = READS[beside];
      while (progress.running && sql !== undefined) {
        try {
          const result = await other.query(sql);
          expect(result.rows(), label).toHaveLength(5);
          progress.reads++;
          reach.reach("a reader finished beside the statement");
        } catch (error) {
          if ((error as { sqlState?: string }).sqlState !== "53200") throw error;
          reach.reach("a reader refused beside the statement");
        }
        await new Promise((resolve) => setTimeout(resolve, 1));
      }
    })();
    let timer: ReturnType<typeof setInterval> | undefined;
    const still = new Promise<never>((_, reject) => {
      let seen = -1,
        turns = 0;
      timer = setInterval(() => {
        const now = governor.progressStamp + taskClock.epoch + progress.reads;
        turns = now === seen ? turns + 1 : 0;
        seen = now;
        if (turns < STILL_TURNS) return;
        state.stuck = true;
        reject(new Error(`${label}: nobody can move ${JSON.stringify(governor.queueLengths)}`));
      }, QUIET_TICK_MS);
    });
    let refused: Awaited<typeof writer>;
    try {
      [refused] = await Promise.race([Promise.all([writer, reader]), still]);
    } finally {
      clearInterval(timer);
    }
    if (refused !== null && refused.sqlState !== "53200")
      throw new Error(`${label} failed`, { cause: refused });
    await cursor?.return?.();
    await path.quiesce();
    const read = async (sql: string) => (await db.query(sql)).rows()[0];
    expect(await read("SELECT count(*)::int AS n, sum(v)::int AS v FROM a"), label).toEqual({
      n: rows,
      v: refused === null ? added(shape) : 0,
    });
    expect(await read("SELECT count(*)::int AS n FROM l"), label).toEqual({
      n: refused === null && trigger ? rows : 0,
    });
    expect(path.failure, label).toBeNull();
    expect(await db.checkIntegrity(), label).toMatchObject({ ok: true });
    reach.reach(refused === null ? `finished beside ${beside}` : "refused with 53200");
    return refused;
  } finally {
    // A stuck owner cannot close; the failure is the report.
    if (state.stuck) void owner.close().catch(() => undefined);
    else await owner.close();
  }
}

const REPORTED: Shape = {
  cap: 22,
  rows: 6_000,
  trigger: true,
  indexes: 2,
  tables: 0,
  beside: "nobody",
  statement: "from a grouping",
};
it.each(
  [0, 3].flatMap((tables) =>
    (["nobody", "a reader", "a parked cursor"] as const).map((beside) => ({ tables, beside })),
  ),
)("ends the reported UPDATE beside $beside, $tables other tables", async (part) => {
  reach.beginHistory();
  const refused = await run({ ...REPORTED, ...part });
  // Only a cursor's caller may keep memory it needs.
  if (part.beside !== "a parked cursor") expect(refused).toBeNull();
});

it.each([23, 24, 26])("ends an UPDATE and a reader of subqueries at %i MiB", async (cap) => {
  reach.beginHistory();
  const beside = "a reader of subqueries";
  await run({ ...REPORTED, cap, trigger: false, beside, statement: "plain" });
});

it.each(seedsFor(SUITE, [1, 2, 3, 4]))("ends every statement (seed %i)", async (seed) => {
  reach.beginHistory();
  const random = mulberry32(seed * 7_919);
  const one = <T>(values: readonly [T, ...T[]]): T =>
    values[Math.floor(random() * values.length)] ?? values[0];
  for (let k = 0; k < 6; k++) {
    const trigger = random() < 0.6,
      beside = one<Beside>(["nobody", "a reader", "a parked cursor"]);
    await run({
      cap: one([22, 22, 23, 24, 26]),
      // Trigger bodies may run row by row beside others, about 6 ms each.
      rows: trigger && beside !== "nobody" ? one([500, 1_000]) : one([2_000, 6_000, 12_000]),
      trigger,
      indexes: Math.floor(random() * 3),
      tables: Math.floor(random() * 4),
      beside,
      statement: one<Shape["statement"]>(["from a grouping", "from a join", "plain"]),
    });
  }
});

afterAll(() => {
  reach.assertReached();
});
