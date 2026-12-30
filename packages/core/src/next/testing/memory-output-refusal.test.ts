/**
 * A read of unflushed rows whose output buffers are refused (exec/memory-output.ts).
 *
 * Law: docs/engine/memory.mdx. A refused step gives memory back and goes on, or the statement ends
 * with SQLSTATE 53200 and holds nothing; it never ends with an untyped error. A refused output is
 * a refused read, so the readers that recover from one (an upsert's fetch of the old row, an index
 * lookup) recover from this too.
 */
import { afterEach, expect, it, vi } from "vitest";
import { MemoryOutputs } from "../exec/memory-output.js";
import { Governor } from "../memory/governor.js";
import { oracleRows } from "./differential-adapter.js";
import { StorageCore } from "./storage-core.js";

afterEach(() => vi.restoreAllMocks());

const ROWS = 600;

async function database() {
  const core = await new StorageCore(4096).open();
  const prepare = core.executor.prepare.bind(core.executor);
  const governor = new Governor(64 * 1024 * 1024);
  core.executor.prepare = (plan) => {
    const prepared = prepare(plan);
    return { ...prepared, execute: (request) => prepared.execute({ ...request, governor }) };
  };
  for (const sql of [
    "CREATE TABLE r(id INTEGER PRIMARY KEY, i INTEGER, w TEXT, j JSONB)",
    "CREATE INDEX ri ON r(i)",
    `INSERT INTO r SELECT g, g % 5, repeat('x', g % 100 * 20), to_jsonb(g) FROM generate_series(1, ${String(ROWS)}) x(g)`,
    // A large insert is stored as a group: the rows read below are the memtable's.
    "UPDATE r SET i = i WHERE id <= 100",
  ])
    await core.execute(sql);
  return { core, governor };
}

/** Refuses the outputs' charges that `refuse` picks, by their order in the statement. */
function refuseOutputs(refuse: (index: number) => boolean) {
  const seen = { charges: 0, refused: 0 };
  // eslint-disable-next-line @typescript-eslint/unbound-method -- called with its receiver
  const { prepare } = MemoryOutputs.prototype;
  vi.spyOn(MemoryOutputs.prototype, "prepare").mockImplementation(function (
    this: MemoryOutputs,
    needs,
  ) {
    const { budget } = this;
    const allocate = budget.allocate.bind(budget);
    const spy = vi.spyOn(budget, "allocate").mockImplementation((bytes) => {
      if (!refuse(seen.charges++)) return allocate(bytes);
      seen.refused += 1;
      return false;
    });
    try {
      return prepare.call(this, needs);
    } finally {
      spy.mockRestore();
    }
  });
  return seen;
}

const wide = (id: number): string => "x".repeat((id % 100) * 20);

const RECOVERS = [
  {
    what: "a primary key lookup",
    sql: "SELECT id, w, j FROM r WHERE id = 7",
    check: null,
    rows: [{ id: 7, w: wide(7), j: "7" }],
  },
  {
    what: "a lookup of several keys",
    sql: "SELECT id, w, j FROM r WHERE id IN (3, 41, 60) ORDER BY id",
    check: null,
    rows: [3, 41, 60].map((id) => ({ id, w: wide(id), j: String(id) })),
  },
  {
    // With RETURNING it reads them one at a time.
    what: "an upsert that reads the old row",
    sql: "INSERT INTO r (id, i, w) VALUES (2, 0, 'a'), (50, 0, 'b') ON CONFLICT (id) DO UPDATE SET w = r.w || excluded.w RETURNING id",
    check: "SELECT id, w FROM r WHERE id IN (2, 50) ORDER BY id",
    rows: [
      { id: 2, w: `${wide(2)}a` },
      { id: 50, w: `${wide(50)}b` },
    ],
  },
];

for (const { what, sql, check, rows } of RECOVERS)
  it(`${what} goes on after its output buffers are refused`, async () => {
    const { core, governor } = await database();
    const seen = refuseOutputs((index) => index === 0);
    const result = await core.execute(sql);
    vi.restoreAllMocks();
    expect(seen.refused).toBe(1);
    const read = check === null ? result : await core.execute(check);
    if (!("batches" in read)) throw new Error("Expected rows");
    expect(oracleRows(read)).toEqual(rows);
    expect(governor.usedBytes).toBe(0);
  });

for (const sql of [
  ...RECOVERS.map((entry) => entry.sql),
  "SELECT id, w FROM r",
  "UPDATE r SET w = w || 'y'",
])
  it(`ends typed and holds nothing when every output is refused: ${sql}`, async () => {
    const { core, governor } = await database();
    const seen = refuseOutputs(() => true);
    await expect(core.execute(sql)).rejects.toMatchObject({ sqlState: "53200" });
    vi.restoreAllMocks();
    expect(seen.refused).toBeGreaterThan(0);
    expect(governor.usedBytes).toBe(0);
  });
