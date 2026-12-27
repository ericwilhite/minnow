/**
 * A rekey is one commit with its references and its forward, whatever ends the owner, and it runs
 * once however often its answer is lost. Bulk writes do not look up forwards row by row.
 */
import { expect, it, vi } from "vitest";
import { MinnowDatabase } from "../owner/database.js";
import { MemoryBackend } from "../storage/memory-store.js";
import { SimBackend, SimDisk } from "../storage/sim-disk.js";
import type { MinnowClient } from "../owner/api.js";
import { World } from "./mutable-keys-world.test-support.js";

vi.setConfig({ testTimeout: 60_000 });

const SETUP = [
  "CREATE TABLE orders (order_id INTEGER PRIMARY KEY, status TEXT)",
  "CREATE TABLE items (id INTEGER PRIMARY KEY, order_id INTEGER REFERENCES orders (order_id) NOT ENFORCED)",
  "INSERT INTO orders VALUES (-1, 'temporary'), (5, 'server')",
  "INSERT INTO items VALUES (1, -1), (2, -1), (3, 5)",
];
/** The stored keys, and where the old key leads: a computed column follows nothing. */
const state = async (db: MinnowClient): Promise<string> => {
  const list = async (sql: string): Promise<string> =>
    (await db.query(sql)).tuples().flat().join(",");
  return [
    await list("SELECT order_id FROM orders ORDER BY 1"),
    await list("SELECT order_id FROM items ORDER BY id"),
    String(await db.resolveKey("orders", -1)),
  ].join(" | ");
};
const BEFORE = "-1,5 | -1,-1,5 | -1";

it.each([
  [
    "a rekey",
    (db: MinnowClient) => db.execute("UPDATE orders SET order_id = 9 WHERE order_id = -1"),
    "5,9 | 9,9,5 | 9",
  ],
  ["mergeKey", (db: MinnowClient) => db.mergeKey("orders", -1, 5), "5 | 5,5,5 | 5"],
  [
    "a bulk rekey",
    (db: MinnowClient) => db.update("orders", { keys: [-1, 5], changes: { order_id: [5, 6] } }),
    "5,6 | 5,5,6 | 5",
  ],
] as const)("%s is whole or absent after a crash at any write", async (_, work, after) => {
  /** How many writes `work` makes, and the state that a crash at its write `at` leaves. */
  const attempt = async (
    crash: "killAtStep" | "crashAtStep" | null,
    at = 0,
    seed = 1,
  ): Promise<{ readonly writes: number; readonly left: string }> => {
    // The disk reads the step of the crash at each write. It is set when `work` starts, as the
    // statements before it do not make the same number of writes every time.
    const options: { seed: number; killAtStep?: number; crashAtStep?: number } = { seed };
    const disk = new SimDisk(options);
    const backend = new SimBackend(disk);
    const db = await MinnowDatabase.open({ backend });
    for (const sql of SETUP) await db.execute(sql);
    const from = disk.steps;
    if (crash !== null) options[crash] = from + at;
    const answer = await work(db).then(
      () => "done",
      () => "failed",
    );
    const writes = disk.steps - from;
    // What was answered is stored.
    if (disk.crashes === 0) disk.powerLoss();
    await db.close().catch(() => undefined);
    backend.restart();
    const again = await MinnowDatabase.open({ backend });
    const left = await state(again);
    expect(await again.checkIntegrity()).toMatchObject({ ok: true, brokenKeyForwards: [] });
    await again.close();
    if (answer === "done") expect(left).toBe(after);
    return { writes, left };
  };
  const whole = await attempt(null);
  expect(whole.left).toBe(after);
  expect(whole.writes).toBeGreaterThan(0);
  const left = new Set<string>();
  for (let at = 0; at < whole.writes; at++) {
    left.add((await attempt("killAtStep", at)).left);
    // Chance decides how much of a write outlives a power loss.
    for (let seed = 1; seed <= 6; seed++) left.add((await attempt("crashAtStep", at, seed)).left);
  }
  expect([...left].sort()).toEqual([BEFORE, after].sort());
});

it("mergeKey and a bulk rekey whose answers were lost are not run twice", async () => {
  const world = await World.open([]);
  try {
    const [first, second] = world.tabs.map(({ db }): MinnowClient => db) as [
      MinnowClient,
      MinnowClient,
    ];
    for (const sql of SETUP) await first.execute(sql);
    world.loseAnswers(1);
    const merged = second.mergeKey("orders", -1, 5);
    merged.catch(() => undefined); // Awaited below, once the next owner has answered.
    await vi.waitFor(async () => {
      expect(await first.resolveKey("orders", -1)).toBe(5);
    });
    // A second run would find no target.
    await first.execute("DELETE FROM orders WHERE order_id = 5");
    await world.reopen("kill");
    await merged;

    await first.execute("INSERT INTO orders VALUES (1, 'one'), (2, 'two')");
    world.loseAnswers(1);
    const swapped = second.update("orders", { keys: [1, 2], changes: { order_id: [2, 1] } });
    const now = async (): Promise<unknown> =>
      (await first.query("SELECT order_id, status FROM orders ORDER BY 1")).tuples();
    const SWAPPED = [
      [1, "two"],
      [2, "one"],
    ];
    await vi.waitFor(async () => {
      expect(await now()).toEqual(SWAPPED);
    });
    await world.reopen("close");
    expect((await swapped).affectedRows).toBe(2);
    expect(await now()).toEqual(SWAPPED);
  } finally {
    await world.close();
  }
});

it("many rows into a table with a few forwards cost about what they cost without", async () => {
  const ROWS = 50_000;
  const ids = Int32Array.from({ length: ROWS }, (_, k) => k + 1);
  const time = async (forwards: boolean): Promise<number> => {
    const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
    try {
      await db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER)");
      await db.execute("INSERT INTO t SELECT -i, 0 FROM generate_series(1, 10) AS i");
      // Without forwards the same rows are written, and no key is retired.
      await db.execute(forwards ? "UPDATE t SET id = id - 100" : "UPDATE t SET v = 1");
      const start = process.cpuUsage();
      await db.insert("t", { columns: { id: ids, v: ids } });
      const { user, system } = process.cpuUsage(start);
      expect((await db.query("SELECT count(*) FROM t")).tuples()).toEqual([[ROWS + 10]]);
      return user + system;
    } finally {
      await db.close();
    }
  };
  const times: Record<"plain" | "forwards", number[]> = { plain: [], forwards: [] };
  for (let round = 0; round < 4; round++) {
    times.plain.push(await time(false));
    times.forwards.push(await time(true));
  }
  // The quickest of each: what else the machine does only adds.
  expect(Math.min(...times.forwards) / Math.min(...times.plain)).toBeLessThan(1.6);
});
