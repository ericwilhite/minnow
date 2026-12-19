/**
 * A value a write acknowledged at a memory cap is readable, updatable and deletable at that cap.
 *
 * Law: an acknowledged row is readable (GOVERNOR-WAIT-POLICY: a read whose need fits the usable cap
 * is served). A stored scan decoding an out-of-line value holds two copies of it at once: the value
 * assembled from its parts and its decoded output (exec/table-scan.ts `#workingSet`), plus one read
 * step (page/read-bounds.ts `LARGE_VALUE_COPIES`). Its bound counted four, so a legal 64 MiB value
 * inserted at the default 256 MiB cap was refused (53200, 275–342 MB asked) by `length(body)`,
 * `SELECT body` and `LIKE` once its row flushed: the database could write a row it could not read.
 * A statement whose four-copy minimum passes the cap is now sized again at two copies
 * (`compactValues`, exec/plan.ts) before it is refused.
 *
 * At the default 256 MiB cap a value of exactly `MAX_VALUE_BYTES` (text and bytea), and at a 64 MiB
 * cap a 16 MiB one, is inserted with `db.insert` and read (length, the value by key and by scan,
 * a LIKE filter; text also by `length()`) from the memtable, after a flush, after an UPDATE of another column, and after a
 * reopen at the same cap; then it is deleted. One byte past the limit is refused with 54000 at
 * the default cap (at 64 MiB its input batch alone passes the cap: a typed 53200) and the database
 * goes on writing and reading.
 *
 * Limits: ORDER BY over a 64 MiB value asks more than the default cap (its sort keeps the
 * four-copy envelope; testing/wide-row-read-need.test.ts). At a 64 MiB cap a `db.insert` of a
 * 20 MiB value already waits for memory its own statement holds (the write's admission, not a
 * read), so 16 MiB is the value used there.
 */
import { expect, it, vi } from "vitest";
import { column, schema, table } from "../../engine/schema.js";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import { MAX_VALUE_BYTES } from "../page/large-value.js";
import { publicOwner } from "./public-owner.test.fixture.js";

vi.setConfig({ testTimeout: 600_000 });

const MiB = 1 << 20;
const values = table(
  "v",
  {
    id: column.integer(),
    n: column.integer(),
    body: column.text().nullable(),
    bin: column.bytea().nullable(),
  },
  { primaryKey: ["id"] },
);

const cases = [
  { cap: 256, kind: "text", size: MAX_VALUE_BYTES },
  { cap: 256, kind: "bytea", size: MAX_VALUE_BYTES },
  { cap: 64, kind: "text", size: 16 * MiB },
  { cap: 64, kind: "bytea", size: 16 * MiB },
] as const;

it.each(cases)(
  "a $kind value of $size bytes written at a $cap MiB cap reads, updates, reopens and deletes there",
  async ({ cap, kind, size }) => {
    const name = kind === "text" ? "body" : "bin";
    const value = kind === "text" ? "w".repeat(size) : new Uint8Array(size).fill(0x77);
    const length = (read: unknown): number =>
      kind === "text" ? (read as string).length : (read as Uint8Array).byteLength;
    // The default cap is the harness governor's own (256 MiB); a smaller one replaces it.
    const options = cap === 256 ? {} : { capBytes: cap * MiB };
    let owner = await publicOwner(options);
    expect(owner.core.harness.governor.capBytes).toBe(cap * MiB);
    let db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
    try {
      await db.migrate(schema([values]));
      await db.insert("v", [{ id: 1, n: 1, body: "x" }]);
      await db.insert("v", [{ id: 2, n: 2, [name]: value }]);

      const reads = async (stage: string): Promise<void> => {
        if (kind === "text") {
          // (bytea has no length function here; its reads below measure the value itself.)
          const by = await db.query<{ n: number }>("SELECT length(body) AS n FROM v WHERE id = 2");
          expect(by.rows(), `${stage}: length by key`).toEqual([{ n: size }]);
          const all = await db.query<{ id: number; n: number | null }>(
            "SELECT id, length(body) AS n FROM v",
          );
          expect(all.rows().find((row) => row.id === 2)?.n, `${stage}: length by scan`).toBe(size);
        }
        const one = await db.query<Record<string, unknown>>(
          `SELECT ${name} AS v FROM v WHERE id = 2`,
        );
        expect(length(one.rows()[0]?.v), `${stage}: the value by key`).toBe(size);
        const scan = await db.query<{ id: number; v: unknown }>(`SELECT id, ${name} AS v FROM v`);
        const row = scan.rows().find((candidate) => candidate.id === 2);
        expect(length(row?.v), `${stage}: the value by scan`).toBe(size);
        if (kind === "text") {
          const like = await db.query<{ id: number }>("SELECT id FROM v WHERE body LIKE 'w%'");
          expect(like.rows(), `${stage}: LIKE`).toEqual([{ id: 2 }]);
        }
      };
      const flush = async (): Promise<void> => {
        await owner.core.harness.path.flush();
        await owner.core.harness.path.quiesce();
      };

      await reads("memtable");
      await flush();
      await reads("flushed");
      await db.execute("UPDATE v SET n = 20 WHERE id = 2");
      await flush();
      await reads("updated and flushed");

      await owner.close();
      owner = await publicOwner({ ...options, core: owner.core });
      db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
      await reads("reopened");
      expect((await db.query("SELECT n FROM v WHERE id = 2")).rows()).toEqual([{ n: 20 }]);

      await db.execute("DELETE FROM v WHERE id = 2");
      await flush();
      expect((await db.query("SELECT id FROM v ORDER BY id")).rows()).toEqual([{ id: 1 }]);

      // One byte past the limit: refused before its row exists, and the database goes on.
      const over =
        kind === "text" ? "w".repeat(MAX_VALUE_BYTES + 1) : new Uint8Array(MAX_VALUE_BYTES + 1);
      const refused = await db.insert("v", [{ id: 3, n: 3, [name]: over }]).then(
        () => null,
        (error: unknown) => error,
      );
      if (cap === 256)
        expect(refused).toMatchObject({
          name: "ExecutionError",
          code: "MINNOW_VALUE_TOO_LARGE",
          sqlState: "54000",
        });
      // At 64 MiB the input batch alone passes the cap: refused for memory before the value check.
      else
        expect(["53200", "54000"]).toContain((refused as { sqlState?: string } | null)?.sqlState);
      await db.insert("v", [{ id: 4, n: 4, body: "after" }]);
      await flush();
      expect((await db.query("SELECT id, n FROM v ORDER BY id")).rows()).toEqual([
        { id: 1, n: 1 },
        { id: 4, n: 4 },
      ]);
    } finally {
      await owner.close();
    }
  },
);

/**
 * The compact recipe is sound for values that grow from row to row. Its bound counts two copies
 * of the value being decoded and none of the last one, which holds only because the scan's output
 * buffer gives its old bytes back before it grows, and grows to the need, not to twice the old
 * buffer (exec/column-target.ts `#varlen`). Before that, a 12 MiB buffer growing for a 16 MiB value
 * held 12 + 24 MiB beside the assembled 16 MiB: past the recipe's minimum, with no progress room.
 */
it("reads values that grow from row to row under the compact recipe", async () => {
  const sizes = [4 * MiB, 12 * MiB, 16 * MiB];
  const owner = await publicOwner({ capBytes: 64 * MiB });
  const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
  try {
    await db.migrate(schema([values]));
    for (const [at, size] of sizes.entries())
      await db.insert("v", [{ id: at + 1, n: at + 1, body: "w".repeat(size) }]);
    await owner.core.harness.path.flush();
    await owner.core.harness.path.quiesce();
    const want = sizes.map((size, at) => ({ id: at + 1, n: size }));
    for (let round = 0; round < 2; round++) {
      const lengths = await db.query<{ id: number; n: number }>(
        "SELECT id, length(body) AS n FROM v",
      );
      expect(
        [...lengths.rows()].sort((a, b) => a.id - b.id),
        `round ${String(round)}`,
      ).toEqual(want);
      const like = await db.query<{ id: number }>("SELECT id FROM v WHERE body LIKE 'w%'");
      expect(
        like
          .rows()
          .map((row) => row.id)
          .sort(),
      ).toEqual([1, 2, 3]);
    }
  } finally {
    await owner.close();
  }
});

/**
 * At a 64 MiB mobile cap, an insert whose own `spillable: true` input-growth grant has no async
 * reclaimer (e.g. a 20 MiB single-row insert needing ~28.5 MiB memtable headroom beside its own
 * 20 MiB input grant) must fail fast with 53200 (`MemoryAdmissionError`) rather than waiting
 * forever as `unasked`, and leave the database usable for subsequent writes.
 */
it("refuses an unservable 20 MiB insert at a 64 MiB cap with 53200 instead of hanging", async () => {
  const owner = await publicOwner({ capBytes: 64 * MiB });
  const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
  try {
    await db.migrate(schema([values]));
    let caught: unknown = null;
    try {
      await db.insert("v", [{ id: 1, n: 1, body: "x".repeat(20 * MiB) }]);
    } catch (error) {
      caught = error;
    }
    expect(caught).toMatchObject({
      name: "MemoryAdmissionError",
      code: "MINNOW_MEMORY_ADMISSION",
      sqlState: "53200",
    });
    await db.insert("v", [{ id: 2, n: 2, body: "healthy" }]);
    expect((await db.query("SELECT id, body FROM v ORDER BY id")).rows()).toEqual([
      { id: 2, body: "healthy" },
    ]);
  } finally {
    await owner.close();
  }
});
