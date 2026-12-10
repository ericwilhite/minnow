/**
 * A statement under the memory cap returns PostgreSQL's result, or is refused with SQLSTATE 53200
 * (`MINNOW_MEMORY_ADMISSION`, next/memory/README.md) when the memory cannot be found: never an
 * untyped internal error, and never a refusal while the memory is there. The shapes come from
 * the adversarial reviews of #154 and #177: a grouped, sorted read of wide memtable rows failed
 * with an untyped `PageBudgetError` from the planner's optional dictionary probe; upserts of wide rows (memtable, group segment, RETURNING)
 * failed with a bare "second progress loan" `RangeError`, or were refused with 53200 while the
 * statement's admitted progress, or ~40 MiB of the cap, was free.
 */
import { expect, it } from "vitest";
import { Governor } from "../memory/governor.js";
import { oracleRows, type NextRows } from "./differential-adapter.js";
import { StorageCore } from "./storage-core.js";

const KiB = 1024;
const MiB = 1 << 20;

async function withCore(
  cap: number,
  body: (core: StorageCore) => Promise<void>,
  memtableRows?: number,
): Promise<void> {
  const core = new StorageCore(memtableRows);
  Object.defineProperty(core.harness, "governor", { value: new Governor(cap) });
  await core.open();
  try {
    await body(core);
  } finally {
    await core.close();
  }
}

/** Each row's id and the first character and length of its `v` (rows or RETURNING). */
async function shapesOf(pending: Promise<unknown>): Promise<string[]> {
  const result = (await pending) as { returning?: NextRows } & NextRows;
  return oracleRows(result.returning ?? result).map(
    (row) => `${String(row.id)}:${String(row.v).slice(0, 1)}${String(String(row.v).length)}`,
  );
}

const shapes = (core: StorageCore, sql: string) => shapesOf(core.execute(sql));

/** Waits until the table's rows sit in a group segment, then reopens from storage. */
async function persist(core: StorageCore): Promise<void> {
  const path = () => core.harness.path;
  const id = path().catalog.tableByName("s")?.id ?? -1;
  for (let tries = 0; tries < 40; tries++) {
    const pin = path().pin();
    const table = pin.table(id, { budget: { allocate: () => true, free: () => undefined } });
    const grouped = table.segments.some((segment) => segment.kind === "group");
    pin.release();
    if (grouped) break;
    await new Promise((resolve) => setTimeout(resolve, 25));
  }
  await path().flush();
  await core.harness.close();
  await core.harness.open();
}

it("GROUP BY … ORDER BY over 150 KiB memtable values at 24 MiB returns every group", async () => {
  await withCore(24 * MiB, async (core) => {
    await core.execute("CREATE TABLE s (id INT PRIMARY KEY, v TEXT)");
    const values = Array.from(
      { length: 8 },
      (_, i) => `r${String(i + 1)}:` + "A".repeat(150 * KiB),
    );
    for (const [i, v] of values.entries())
      await core.execute("INSERT INTO s VALUES ($1, $2)", [i + 1, v]);
    const rows = oracleRows(
      (await core.execute("SELECT v, COUNT(*) AS n FROM s GROUP BY v ORDER BY v")) as NextRows,
    );
    // The planner's optional dictionary probe was refused its read and failed the statement.
    expect(
      rows.map((row) => [String(row.v).slice(0, 3), String(row.v).length, Number(row.n)]),
    ).toEqual(values.map((v) => [v.slice(0, 3), v.length, 1]));
  });
}, 60_000);

// The memory is there for each upsert below: a refusal, or an internal error, is wrong.

it("an upsert with RETURNING of a 1,500 KiB memtable row at 30 MiB returns the new row", async () => {
  await withCore(30 * MiB, async (core) => {
    await core.execute("CREATE TABLE s (id INT PRIMARY KEY, v TEXT)");
    await core.execute("INSERT INTO s VALUES (1, $1)", ["A".repeat(1500 * KiB)]);
    const returned = await shapesOf(
      core.execute(
        "INSERT INTO s VALUES (1, $1) ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v RETURNING id, v",
        ["B".repeat(1500 * KiB)],
      ),
    );
    expect(returned).toEqual([`1:B${String(1500 * KiB)}`]);
    expect(await shapes(core, "SELECT id, v FROM s")).toEqual([`1:B${String(1500 * KiB)}`]);
  });
}, 60_000);

it("an upsert with RETURNING beside another 1,000 KiB row at 27 MiB returns the new row", async () => {
  await withCore(27 * MiB, async (core) => {
    await core.execute("CREATE TABLE s (id INT PRIMARY KEY, k INT, v TEXT)");
    await core.execute("INSERT INTO s VALUES (1, 10, $1)", ["A".repeat(1000 * KiB)]);
    await core.execute("INSERT INTO s VALUES (2, 20, $1)", ["B".repeat(1000 * KiB)]);
    const returned = await shapesOf(
      core.execute(
        "INSERT INTO s VALUES (1, 10, $1) ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v RETURNING id, v",
        ["C".repeat(1000 * KiB)],
      ),
    );
    expect(returned).toEqual([`1:C${String(1000 * KiB)}`]);
    expect(await shapes(core, "SELECT id, v FROM s ORDER BY id")).toEqual([
      `1:C${String(1000 * KiB)}`,
      `2:B${String(1000 * KiB)}`,
    ]);
  });
}, 60_000);

it("an upsert of a 1,500 KiB row stored in a group segment at 30 MiB updates it", async () => {
  await withCore(
    30 * MiB,
    async (core) => {
      await core.execute("CREATE TABLE s (id INT PRIMARY KEY, k INT, v TEXT)");
      await core.execute("INSERT INTO s VALUES (1, 10, $1)", ["A".repeat(1500 * KiB)]);
      await core.execute("INSERT INTO s VALUES (2, 20, $1)", ["B".repeat(1500 * KiB)]);
      await persist(core);
      await core.execute(
        "INSERT INTO s VALUES (1, 10, $1) ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v",
        ["C".repeat(1500 * KiB)],
      );
      expect(await shapes(core, "SELECT id, v FROM s ORDER BY id")).toEqual([
        `1:C${String(1500 * KiB)}`,
        `2:B${String(1500 * KiB)}`,
      ]);
    },
    1,
  );
}, 60_000);

it("an upsert of a flushed 500 KiB row at 64 MiB updates it", async () => {
  await withCore(64 * MiB, async (core) => {
    await core.execute("CREATE TABLE s (id INT PRIMARY KEY, v TEXT)");
    await core.execute("INSERT INTO s VALUES (1, $1)", ["A".repeat(500 * KiB)]);
    await core.harness.path.flush();
    await core.execute(
      "INSERT INTO s VALUES (1, $1) ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v",
      ["B".repeat(500 * KiB)],
    );
    expect(await shapes(core, "SELECT id, v FROM s")).toEqual([`1:B${String(500 * KiB)}`]);
  });
}, 60_000);

it("an upsert of a flushed 1,000 KiB row at 25 MiB updates it", async () => {
  await withCore(25 * MiB, async (core) => {
    await core.execute("CREATE TABLE s (id INT PRIMARY KEY, v TEXT)");
    await core.execute("INSERT INTO s VALUES (1, $1)", ["A".repeat(1000 * KiB)]);
    await core.harness.path.flush();
    // The read's outputs, refused beside it, move into its step: room for them, not double.
    await core.execute(
      "INSERT INTO s VALUES (1, $1) ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v",
      ["B".repeat(1000 * KiB)],
    );
    expect(await shapes(core, "SELECT id, v FROM s")).toEqual([`1:B${String(1000 * KiB)}`]);
  });
}, 60_000);

it("an upsert of a flushed 800 KiB row at 23 MiB is refused 53200 and keeps the row", async () => {
  await withCore(23 * MiB, async (core) => {
    await core.execute("CREATE TABLE s (id INT PRIMARY KEY, v TEXT)");
    await core.execute("INSERT INTO s VALUES (1, $1)", ["A".repeat(800 * KiB)]);
    await core.harness.path.flush();
    // Its outputs (822,380 bytes) are more than the 624,788 its progress lane has left.
    await expect(
      core.execute("INSERT INTO s VALUES (1, $1) ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v", [
        "B".repeat(800 * KiB),
      ]),
    ).rejects.toMatchObject({ name: "MemoryAdmissionError", sqlState: "53200" });
    expect(await shapes(core, "SELECT id, v FROM s")).toEqual([`1:A${String(800 * KiB)}`]);
  });
}, 60_000);

it("a 5-row upsert with RETURNING of 1,000 KiB rows at 32 MiB serves every repeat", async () => {
  await withCore(32 * MiB, async (core) => {
    await core.execute("CREATE TABLE s (id INT PRIMARY KEY, v TEXT)");
    for (let i = 1; i <= 4; i++)
      await core.execute("INSERT INTO s VALUES ($1, $2)", [i, "A".repeat(1000 * KiB)]);
    await core.harness.path.flush();
    await core.execute("INSERT INTO s VALUES (5, $1)", ["A".repeat(1000 * KiB)]);
    // The second run's conflict reads were refused by a page read and a metadata parse, which
    // escaped the read's retry, and its doubled room then passed the progress lane.
    for (const c of ["B", "C", "D", "E"]) {
      const returned = await shapesOf(
        core.execute(
          "INSERT INTO s VALUES (1, $1), (2, $1), (3, $1), (4, $1), (5, $1) ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v RETURNING id, v",
          [c.repeat(1000 * KiB)],
        ),
      );
      expect(returned).toEqual(
        [1, 2, 3, 4, 5].map((id) => `${String(id)}:${c}${String(1000 * KiB)}`),
      );
    }
  });
}, 60_000);
