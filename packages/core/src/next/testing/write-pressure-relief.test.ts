/**
 * An upsert under a tight memory limit settles: it is applied, or refused with 53200 and undone.
 * It never repeats the same failed relief.
 *
 * Law (GOVERNOR-WAIT-POLICY point 5, next/memory/README.md): a request that no finite holder's
 * release can serve is refused with 53200, never left waiting. A refused statement changes nothing.
 *
 * The defect (release review of `eric/neon-write-browser-speed`): a frozen memtable's stage was
 * refused, because its residual delta asks for its bytes in one allocation. The refusal was
 * swallowed, one row was funded, and the next row staged the same memtable again: hundreds of
 * thrown-away stages, about 2 MB of storage writes each. The loop is older than that branch, but its
 * new pressure paths (`WritePathImpl.#freezeOversizedLive`, `#admitAfterMinimum`) reach it at sizes
 * that worked before: the upsert took minutes at 32 MiB (seconds before), and in a transaction at
 * 23 MiB it never ended (refused in about a second before).
 *
 * The test counts bytes written, not time: relief that makes progress writes each row a few times.
 *
 * Limits: two sizes of one table shape. The deadlock seen at 22 MiB (about one fresh process in
 * five, `mem:tx 22` in the review) depends on timing and is not covered here.
 */
import { describe, expect, it, vi } from "vitest";
import { MinnowDatabase } from "../owner/database.js";
import { MemoryBackend } from "../storage/memory-store.js";
import type { StorageBackend } from "../storage/contract.js";

vi.setConfig({ testTimeout: 300_000 });

const MiB = 1 << 20;
const ROWS = 40_000;

const UPDATE = "UPDATE t SET v = v + 1";
const DELETE = "DELETE FROM t WHERE id % 3 = 0";
const UPSERT = `INSERT INTO t SELECT id + ${String(ROWS / 2)}, v, g, u + ${String(2 * ROWS)}, pad FROM t ON CONFLICT (id) DO UPDATE SET v = t.v + excluded.v, pad = excluded.pad || 'x'`;

/** A memory store that counts the bytes written to its data space. */
function countingBackend(onWrite: (bytes: number) => void): StorageBackend {
  const backend = new MemoryBackend();
  const open = backend.open.bind(backend);
  backend.open = async (lease) => {
    const session = await open(lease);
    const write = session.writeData.bind(session);
    session.writeData = (offset, bytes, options) => {
      onWrite(bytes.byteLength);
      return write(offset, bytes, options);
    };
    return session;
  };
  return backend;
}

async function load(db: MinnowDatabase): Promise<void> {
  await db.execute("CREATE TABLE t (id INT PRIMARY KEY, v INT NOT NULL, g INT, u INT, pad TEXT)");
  await db.execute("CREATE UNIQUE INDEX t_u ON t(u)");
  await db.execute("CREATE INDEX t_g ON t(g, v)");
  for (let from = 1; from <= ROWS; from += 20_000)
    await db.execute(
      `INSERT INTO t SELECT i, i % 101, (i * 7919) % 997, i * 2, md5(i::text) FROM generate_series(${String(from)}, ${String(from + 19_999)}) s(i)`,
    );
}

describe("writes under memory pressure settle", () => {
  /** More than 20 times the table's stored size: only relief that makes no progress writes it. */
  const WRITE_LIMIT = 96 * MiB;

  for (const { name, capMiB, inTransaction } of [
    { name: "in a transaction at 23 MiB", capMiB: 23, inTransaction: true },
    { name: "on its own at 32 MiB", capMiB: 32, inTransaction: false },
  ])
    it(`an upsert ${name} does not repeat a refused stage`, async () => {
      let written = 0;
      let counting = false;
      const stop = new AbortController();
      const db = await MinnowDatabase.open({
        backend: countingBackend((bytes) => {
          if (!counting) return;
          written += bytes;
          if (written > WRITE_LIMIT) stop.abort(new Error("The upsert keeps writing"));
        }),
        memoryLimitBytes: capMiB * MiB,
        durability: "strict",
      });
      try {
        await load(db);
        if (!inTransaction) await db.execute(UPDATE);
        const outcome = async (run: () => Promise<unknown>): Promise<string> => {
          counting = true;
          try {
            await run();
            return "applied";
          } catch (error) {
            return (error as { sqlState?: string }).sqlState ?? String(error);
          } finally {
            counting = false;
          }
        };
        const upsert = { signal: stop.signal };
        let settled = "";
        if (inTransaction)
          await db.transaction(async (tx) => {
            await tx.execute(DELETE);
            await tx.execute("SAVEPOINT a");
            settled = await outcome(() => tx.execute(UPSERT, [], upsert));
            if (settled !== "applied") await tx.execute("ROLLBACK TO SAVEPOINT a");
          });
        else {
          await db.execute(DELETE);
          settled = await outcome(() => db.execute(UPSERT, [], upsert));
        }
        expect(written, `bytes written, upsert ${settled}`).toBeLessThanOrEqual(WRITE_LIMIT);
        expect(["applied", "53200"]).toContain(settled);
        const kept = ROWS - Math.floor(ROWS / 3);
        const rows = (await db.query("SELECT count(*)::int FROM t")).tuples();
        // 26,667 rows are left; 6,667 of the ids 20,000 higher are taken, so 20,000 rows are new.
        expect(rows).toEqual([[settled === "applied" ? 46_667 : kept]]);
        expect((await db.checkIntegrity()).ok).toBe(true);
      } finally {
        await db.close();
      }
    });
});
