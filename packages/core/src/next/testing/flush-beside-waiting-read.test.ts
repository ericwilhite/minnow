/**
 * A flush of many small memtables that is short of memory, beside a read that waits for more than
 * is free.
 *
 * Law (memory/README.md, "The backstop"; the memory guide): a statement finishes, or is refused
 * with 53200. What a read waits for must end, so the flush in front of it may not start over once
 * for every small piece of memory it lacks: the attempts are few, whatever the memtables.
 */
import fc from "fast-check";
import { afterAll, expect, it, vi } from "vitest";
import { createReach, FLUSH_BESIDE_READ_REACH } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import { publicOwner } from "./public-owner.test.fixture.js";

vi.setConfig({ testTimeout: 120_000 });
const reach = createReach("flush beside a waiting read", FLUSH_BESIDE_READ_REACH);
const MIB = 1 << 20;
/** The growth doubles from under 100 bytes to under 4 MiB. */
const ATTEMPTS = 18;

const shapes = fc.record({
  cap: fc.constantFrom(48 * MIB, 64 * MIB, 96 * MIB),
  memtableRows: fc.integer({ min: 1, max: 3 }),
  statements: fc.integer({ min: 2, max: 5 }),
  memtables: fc.integer({ min: 40, max: 200 }),
  indexes: fc.integer({ min: 0, max: 2 }),
  /** What the read asks for, in % of the memory for ordinary work. */
  read: fc.integer({ min: 70, max: 85 }),
});

it.each(seedsFor("next-flush-beside-waiting-read", [0xf1a0, 0xf1a1, 0xf1a2]))(
  "ends after a few attempts, and the read goes on (seed %i)",
  async (seed) => {
    for (const shape of fc.sample(shapes, { seed, numRuns: 6 })) {
      const label = JSON.stringify({ seed, ...shape });
      reach.beginHistory();
      const seen = { attempts: 0, flushed: 0 };
      const owner = await publicOwner({
        capBytes: shape.cap,
        memtableRows: shape.memtableRows,
        tuning: {
          publicationSwitch: (phase, kind) => {
            if (kind !== "flush") return;
            if (phase === "started") seen.attempts += 1;
            else if (phase === "switched") seen.flushed += 1;
          },
        },
      });
      const db = new MinnowDatabaseClient(owner.client, {
        ready: Promise.resolve(),
        status: () => "ready",
        subscribeStatus: () => () => undefined,
        close: () => owner.close(),
      });
      const stop = new AbortController();
      try {
        await db.execute("CREATE TABLE t (id INT PRIMARY KEY, v INT NOT NULL, g INT, pad TEXT)");
        if (shape.indexes > 0) await db.execute("CREATE INDEX t_g ON t(g, v)");
        if (shape.indexes > 1) await db.execute("CREATE INDEX t_p ON t(pad)");
        const rows = shape.memtables * shape.memtableRows;
        await db.transaction(async (tx) => {
          for (let k = 0; k < shape.statements; k++)
            await tx.execute(
              `INSERT INTO t SELECT i, i % 7, i % 11, md5(i::text)
                 FROM generate_series(${String(k * rows + 1)}, ${String((k + 1) * rows)}) s(i)`,
            );
        });
        const { governor } = owner.core.harness;
        const before = seen.flushed;
        const started = seen.attempts;
        const read = governor
          .admit({
            label: "read",
            minimumBytes: Math.floor(
              ((governor.capBytes - governor.reserveBytes) * shape.read) / 100,
            ),
            spillable: false,
            signal: stop.signal,
          })
          .then((grant) => {
            grant.close();
            return "served";
          })
          .catch((error: unknown) => (error as { sqlState?: string }).sqlState ?? String(error));
        expect(["served", "53200"], label).toContain(await read);
        const attempts = seen.attempts - started;
        expect(attempts, `${label}: attempts`).toBeLessThanOrEqual(
          ATTEMPTS * Math.max(1, seen.flushed - before),
        );
        if (attempts > 2) reach.reach("the flush started over, and the read waited for it");
        if (shape.memtables * shape.statements >= 300) reach.reach("hundreds of memtables");
        const [found] = (
          await db.query<{ n: bigint; s: bigint }>("SELECT count(*) AS n, sum(id) AS s FROM t")
        ).rows();
        const total = rows * shape.statements;
        expect(Number(found?.n), label).toBe(total);
        expect(Number(found?.s), label).toBe((total * (total + 1)) / 2);
        expect((await db.checkIntegrity()).ok, label).toBe(true);
      } finally {
        stop.abort(new Error("the case ended"));
        await db.close();
      }
    }
  },
);

afterAll(() => {
  reach.assertReached();
});
