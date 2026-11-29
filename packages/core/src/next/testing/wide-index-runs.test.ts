/**
 * Pinned: the review's repros of an index run whose fences passed the blob cap (#70 round 5's
 * review, on main a9c42dd6). One INSERT of 5,000 rows with 1.2 KB index keys failed at staging,
 * and 500-row INSERTs of 2 KB distinct keys wedged the write path after about 2,500 rows: every
 * later write failed with "An index run has more blocks than one run can index". The generated
 * cases are in wide-index-keys-generated.test.ts.
 */
import { expect, it } from "vitest";
import { StorageCore } from "./storage-core.js";

const x = (c: StorageCore, sql: string) => {
  const params: string[] = [];
  const q = sql.replace(/repeat\('([^']*)', (\d+)\)/g, (_m, ch: string, n: string) => {
    params.push(ch.repeat(Number(n)));
    return "$" + String(params.length);
  });
  return c.execute(q, params);
};
for (const [rows, bytes, unique] of [
  [5000, 1200, false],
  [5000, 1200, true],
  [3000, 1200, false],
  [20000, 100, false],
  [5000, 400, false],
] as const)
  it(`one INSERT of ${String(rows)} rows, ${String(bytes)} B index keys, ${unique ? "unique" : "non-unique"}`, async () => {
    const core = new StorageCore();
    await core.open();
    await x(core, "CREATE TABLE q(id INT PRIMARY KEY, t TEXT)");
    await x(core, `CREATE ${unique ? "UNIQUE " : ""}INDEX q_t ON q(t)`);
    let error: unknown = null;
    try {
      await x(
        core,
        `INSERT INTO q SELECT g, ${unique ? "g::text" : "(g % 100)::text"} || repeat('q', ${String(bytes)}) FROM generate_series(1, ${String(rows)}) AS s(g)`,
      );
    } catch (e) {
      error = e;
    }
    await core.close();
    expect(error).toBeNull();
  }, 120_000);

it("500-row INSERTs of 2 KB distinct index keys until a memtable flushes, then one more write", async () => {
  const core = new StorageCore();
  await core.open();
  await x(core, "CREATE TABLE r(id INT PRIMARY KEY, t TEXT)");
  await x(core, "CREATE INDEX r_t ON r(t)");
  const errors: string[] = [];
  for (let from = 1; from <= 6000; from += 500)
    try {
      await x(
        core,
        `INSERT INTO r SELECT g, g::text || repeat('r', 2000) FROM generate_series(${String(from)}, ${String(from + 499)}) AS s(g)`,
      );
    } catch (e) {
      errors.push(
        `insert ${String(from)}: ${(e as Error).constructor.name}: ${(e as Error).message.slice(0, 70)}`,
      );
    }
  try {
    await core.harness.path.quiesce();
  } catch (e) {
    errors.push(`quiesce: ${(e as Error).constructor.name}: ${(e as Error).message.slice(0, 70)}`);
  }
  try {
    await x(core, "INSERT INTO r VALUES (99999, 'z')");
  } catch (e) {
    errors.push(`after: ${(e as Error).constructor.name}: ${(e as Error).message.slice(0, 70)}`);
  }
  console.log(JSON.stringify(errors));
  await core.close().catch(() => undefined);
  expect(errors).toEqual([]);
}, 120_000);
