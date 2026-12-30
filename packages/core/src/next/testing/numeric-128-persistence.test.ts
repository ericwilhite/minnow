/**
 * A stored NUMERIC's coefficient is at most 128 bits (39 digits): pages (`dec128`), page
 * statistics and portable snapshot columns (19-byte lanes) have no wider form. A wider value is
 * refused by every statement that would store one, before its row exists (write/columns.ts
 * `pastInt128`, lower/ddl.ts `storableMissingValue`; the memtable column itself has no wider
 * lane), so no committed row can make a flush or `exportSnapshot` fail. The refusal is
 * `UnsupportedPlanError` (0A000, "numeric-past-128-bits"), not PostgreSQL's 22003: PostgreSQL
 * stores these values, so the limit is Minnow's, not the type's.
 *
 * Every write form that can produce a NUMERIC is tried with a 50-digit value, and the exact
 * int128 bounds are stored, flushed into pages (one-row memtable), exported and read back.
 */
import { expect, it } from "vitest";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import { readSnapshotSummary } from "../format/snapshot.js";
import { exportSnapshot } from "../write/snapshot-capture.js";
import { publicOwner } from "./public-owner.test.fixture.js";

const WIDE = "1234567890".repeat(5); // 50 digits
const INT128_MAX = (2n ** 127n - 1n).toString(); // 39 digits
const AT_MAX = `${INT128_MAX.slice(0, -2)}.${INT128_MAX.slice(-2)}`;
const AT_MIN = `-${(2n ** 127n).toString().slice(0, -2)}.${(2n ** 127n).toString().slice(-2)}`;
const PAST_MAX = `${(2n ** 127n).toString().slice(0, -2)}.${(2n ** 127n).toString().slice(-2)}`;

const WRITES: ReadonlyArray<readonly [string, readonly string[], string]> = [
  ["INSERT literal", [], `INSERT INTO t VALUES (9, ${WIDE}.25)`],
  ["INSERT text cast", [], `INSERT INTO t VALUES (9, '${WIDE}.25'::numeric)`],
  ["INSERT one past int128", [], `INSERT INTO t VALUES (9, ${PAST_MAX})`],
  ["INSERT SELECT", [], "INSERT INTO t SELECT 9, power(10::numeric, 45)"],
  ["UPDATE that grows a value", [], `UPDATE t SET n = n * 1${"0".repeat(45)} WHERE id = 1`],
  [
    "upsert",
    [],
    `INSERT INTO t VALUES (1, 2) ON CONFLICT (id) DO UPDATE SET n = excluded.n * 1${"0".repeat(45)}`,
  ],
  [
    "column DEFAULT",
    [`ALTER TABLE t ALTER COLUMN n SET DEFAULT ${WIDE}`],
    "INSERT INTO t (id) VALUES (9)",
  ],
  ["ADD COLUMN DEFAULT", [], `ALTER TABLE t ADD COLUMN m NUMERIC(100, 2) DEFAULT ${WIDE}`],
  [
    "unconstrained NUMERIC",
    ["CREATE TABLE u (id INT PRIMARY KEY, n NUMERIC)"],
    `INSERT INTO u VALUES (9, ${WIDE})`,
  ],
];

async function exported(owner: Awaited<ReturnType<typeof publicOwner>>): Promise<Uint8Array> {
  const chunks: Uint8Array[] = [];
  await exportSnapshot(
    owner.core.harness.path,
    new Uint8Array(16).fill(1),
    {
      write(bytes) {
        chunks.push(bytes.slice());
      },
    },
    {
      allocate: () => true,
      free: () => undefined,
    },
  );
  const out = new Uint8Array(chunks.reduce((sum, chunk) => sum + chunk.length, 0));
  let at = 0;
  for (const chunk of chunks) {
    out.set(chunk, at);
    at += chunk.length;
  }
  return out;
}

for (const [what, setup, write] of WRITES)
  it(`refuses a NUMERIC past 128 bits before storing it (${what}); flush and export stay whole`, async () => {
    const owner = await publicOwner({ capBytes: 64 << 20, memtableRows: 1 }),
      db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
    try {
      await db.execute("CREATE TABLE t (id INT PRIMARY KEY, n NUMERIC(100, 2))");
      await db.execute(`INSERT INTO t VALUES (1, 1), (2, ${AT_MAX}), (3, ${AT_MIN})`);
      for (const sql of setup) await db.execute(sql);
      await expect(db.execute(write)).rejects.toMatchObject({
        name: "UnsupportedPlanError",
        code: "MINNOW_UNSUPPORTED_PLAN",
        construct: "numeric-past-128-bits",
      });
      await owner.core.harness.path.flush();
      await owner.core.harness.path.quiesce();
      const summary = readSnapshotSummary(await exported(owner));
      expect(summary.rowCount).toBe(3);
      const rows = await db.query<{ id: number; n: string }>(
        "SELECT id, n::text AS n FROM t ORDER BY id",
      );
      expect(rows.rows().map((row) => [row.id, row.n])).toEqual([
        [1, "1.00"],
        [2, AT_MAX],
        [3, AT_MIN],
      ]);
    } finally {
      await owner.close();
    }
  }, 60_000);

// A default past int64 is kept as one bigint (lower/literals.ts). Compaction writes it into the rows
// that were stored before the column, and refused it as past 128 bits: every compact() of the table
// failed, and its automatic maintenance with it.
it.each(["9999999999999999999999.25", AT_MAX, AT_MIN])(
  "compacts rows stored before a NUMERIC column with the default %s",
  async (value) => {
    const owner = await publicOwner({ capBytes: 64 << 20 }),
      db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
    try {
      await db.execute("CREATE TABLE t (id INT PRIMARY KEY)");
      await db.execute("INSERT INTO t SELECT n FROM generate_series(1, 200) x(n)");
      await owner.core.harness.path.flush();
      await db.execute(`ALTER TABLE t ADD COLUMN n NUMERIC(100, 2) DEFAULT ${value}`);
      await db.execute("DELETE FROM t WHERE id > 5");
      expect((await db.compact()).groupsRewritten).toBe(1);
      const rows = await db.query("SELECT id, n::text AS n FROM t ORDER BY id");
      expect(rows.rows()).toEqual([1, 2, 3, 4, 5].map((id) => ({ id, n: value })));
      expect(await db.checkIntegrity()).toMatchObject({ ok: true, issues: [] });
    } finally {
      await owner.close();
    }
  },
  60_000,
);
