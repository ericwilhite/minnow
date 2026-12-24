/**
 * CREATE INDEX and then a statement that writes the same table, in one transaction, at the
 * smallest caps.
 *
 * Law (memory/README.md, the memory guide): a statement finishes, or is refused with 53200 and
 * gives everything back. An index this small fits at every supported cap, so here all of them
 * finish. Reported at 22 MB: after CREATE INDEX, an UPDATE of the primary key that matched no row,
 * on a table with ON UPDATE CASCADE children, waited for ever. The transaction's DDL kept the
 * writer's memory, and the UPDATE asked for more behind it.
 *
 * Generated: 1 to 3 statements after the index over 300 to 2,000 rows, with 0 to 2 older indexes,
 * with and without child rows, on their own or beside a client that reads; then COMMIT or ROLLBACK.
 */
import { afterAll, expect, it, vi } from "vitest";
import { createReach, INDEX_THEN_WRITE_REACH } from "../../testing/reach.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import { ProtocolClient } from "../owner/client.js";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import { publicOwner } from "./public-owner.test.fixture.js";
import { orStuck } from "./still-watch.test.fixture.js";

vi.setConfig({ testTimeout: 120_000 });
const SUITE = "index then write";
const reach = createReach(SUITE, INDEX_THEN_WRITE_REACH);
const MIB = 1024 * 1024;
/** Children of `t`: each has a parent among the first `PARENTS` ids. */
const PARENTS = 50;

interface Shape {
  readonly cap: number;
  readonly rows: number;
  readonly children: number;
  readonly olderIndexes: number;
  /** Each moves the ids in [from, to] far past every other id. */
  readonly moves: ReadonlyArray<readonly [from: number, to: number]>;
  readonly reader: boolean;
  readonly rollback: boolean;
}

async function run(shape: Shape): Promise<void> {
  const { cap, rows, children, olderIndexes, moves, reader, rollback } = shape;
  const label = JSON.stringify(shape);
  const owner = await publicOwner({ capBytes: cap * MIB });
  const { governor, path } = owner.core.harness;
  const state = { stuck: false };
  const ends = <T>(work: Promise<T>) =>
    orStuck(governor, label, work, () => {
      state.stuck = true;
    });
  try {
    const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
    await db.execute("CREATE TABLE t (id INT PRIMARY KEY, a INT, b TEXT, c INT)");
    if (olderIndexes > 0) await db.execute("CREATE INDEX t_b ON t (b)");
    if (olderIndexes > 1) await db.execute("CREATE INDEX t_c ON t (c, a)");
    await db.execute(
      "CREATE TABLE child (id INT PRIMARY KEY, t_id INT REFERENCES t (id) ON UPDATE CASCADE)",
    );
    // No row has the id 97 or 98.
    await db.execute(
      "INSERT INTO t SELECT g, g % 7, g::text, g % 11 " +
        `FROM generate_series(1, ${String(rows)}) s(g) WHERE g NOT IN (97, 98)`,
    );
    const parents = new Map<number, number>();
    for (let id = 1; id <= children; id++) parents.set(id, 1 + (id % PARENTS));
    if (children > 0)
      await db.execute(
        `INSERT INTO child SELECT g, 1 + g % ${String(PARENTS)} ` +
          `FROM generate_series(1, ${String(children)}) s(g)`,
      );
    const stored = Array.from({ length: rows }, (_, at) => at + 1).filter(
      (id) => id !== 97 && id !== 98,
    );
    /** The id after the moves; each adds more than every id before it. */
    const moved = new Map(stored.map((id) => [id, id]));

    const { port1, port2 } = new MessageChannel();
    owner.server.accept(port2);
    const second = new ProtocolClient();
    await second.connect(port1);
    const other = new MinnowDatabaseClient(second, { ready: Promise.resolve() });

    const STOP = new Error("stop here");
    const progress = { running: true };
    const work = db
      .transaction(async (tx) => {
        await tx.execute("CREATE INDEX late ON t (a)");
        for (const [k, [from, to]] of moves.entries()) {
          const by = (k + 1) * 20_000;
          await tx.execute("UPDATE t SET id = id + $1 WHERE id BETWEEN $2 AND $3", [by, from, to]);
          const hit = stored.filter((id) => {
            const now = moved.get(id) ?? 0;
            return now >= from && now <= to;
          });
          for (const id of hit) moved.set(id, id + by);
          if (hit.length === 0) reach.reach("a statement that matches no row");
          else reach.reach("keys moved");
          if (k > 0) reach.reach("a second statement after the first");
          if (hit.some((id) => id <= PARENTS) && children > 0) reach.reach("child rows follow");
        }
        if (rollback) throw STOP;
      })
      .catch((error: unknown) => {
        if (error !== STOP) throw error;
      })
      .finally(() => {
        progress.running = false;
      });
    const reading = (async () => {
      while (reader && progress.running) {
        // It sees the committed rows, never the transaction's.
        const seen = await other.query<{ n: number }>("SELECT count(*)::int AS n FROM t");
        expect(seen.rows(), label).toEqual([{ n: stored.length }]);
        reach.reach("another client reads beside it");
        await new Promise((resolve) => setTimeout(resolve, 1));
      }
    })();
    await ends(Promise.all([work, reading]));
    if (rollback) reach.reach("rolled back");
    if (cap === 22) reach.reach("at the smallest cap");

    const now = (id: number) => (rollback ? id : (moved.get(id) ?? 0));
    const ids = await ends(
      db.query<{ id: number; b: string }>("SELECT id, b FROM t ORDER BY b::int"),
    );
    expect(ids.rows(), label).toEqual(stored.map((id) => ({ id: now(id), b: String(id) })));
    const links = await ends(
      db.query<{ id: number; t_id: number }>("SELECT id, t_id FROM child ORDER BY id"),
    );
    expect(links.rows(), label).toEqual(
      [...parents].map(([id, parent]) => ({ id, t_id: now(parent) })),
    );
    expect(await ends(db.checkIntegrity()), label).toMatchObject({ ok: true });
    expect(path.failure, label).toBeNull();
  } finally {
    // A stuck owner cannot close; the failure is the report.
    if (state.stuck) void owner.close().catch(() => undefined);
    else await owner.close();
  }
}

it.each([22, 24, 32].flatMap((cap) => [0, 300].map((children) => ({ cap, children }))))(
  "ends the reported UPDATE at $cap MB with $children child rows",
  async ({ cap, children }) => {
    reach.beginHistory();
    await run({
      cap,
      rows: 300,
      children,
      olderIndexes: 1,
      moves: [[97, 98]],
      reader: false,
      rollback: false,
    });
  },
);

it.each(seedsFor(SUITE, [1, 2, 3, 4, 5, 6]))("ends every transaction (seed %i)", async (seed) => {
  reach.beginHistory();
  const random = mulberry32(seed * 7_919);
  const int = (n: number) => Math.floor(random() * n);
  for (let k = 0; k < 4; k++) {
    const rows = 300 + int(1_700);
    await run({
      cap: [22, 22, 24, 28, 32][int(5)] ?? 22,
      rows,
      children: random() < 0.6 ? 1 + int(600) : 0,
      olderIndexes: int(3),
      moves: Array.from({ length: 1 + int(3) }, () => {
        if (random() < 0.3) return [97, 98] as const;
        const from = 1 + int(rows);
        return [from, from + int(200)] as const;
      }),
      reader: random() < 0.4,
      rollback: random() < 0.25,
    });
  }
});

afterAll(() => {
  reach.assertReached();
});
