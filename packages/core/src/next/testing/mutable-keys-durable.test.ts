/**
 * A rekey is one commit with its references and its forward, whatever ends the owner, and it runs
 * once however often its answer is lost. Bulk writes do not look up forwards row by row.
 */
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { UniqueViolationError } from "../access/modify.js";
import { MinnowDatabase } from "../owner/database.js";
import { MemoryBackend } from "../storage/memory-store.js";
import { SimBackend, SimDisk } from "../storage/sim-disk.js";
import type { MinnowClient } from "../owner/api.js";
import { ForwardView } from "../write/key-forwards.js";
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

describe("what a statement reads of the stored forwards", () => {
  let db: MinnowDatabase;
  /** Forwards read, the most at once, and keys looked up one by one. */
  const work = { read: 0, most: 0, probed: 0 };
  beforeEach(async () => {
    db = await MinnowDatabase.open({ backend: new MemoryBackend() });
    // eslint-disable-next-line @typescript-eslint/unbound-method -- called with its receiver
    const { rows, from } = ForwardView.prototype;
    vi.spyOn(ForwardView.prototype, "rows").mockImplementation(async function (
      this: ForwardView,
      ...args
    ) {
      const found = await rows.apply(this, args);
      work.read += found.length;
      work.most = Math.max(work.most, found.length);
      return found;
    });
    vi.spyOn(ForwardView.prototype, "from").mockImplementation(function (
      this: ForwardView,
      table,
      keys,
    ) {
      work.probed += keys.length;
      return from.call(this, table, keys);
    });
  });
  afterEach(async () => {
    vi.restoreAllMocks();
    await db.close();
  });
  const worked = async (statement: Promise<unknown>) => {
    Object.assign(work, { read: 0, most: 0, probed: 0 });
    await statement;
    return { ...work };
  };
  /** A table of `rows` rows 2,000 keys apart, of which every `n`th left its key. */
  const filled = async (name: string, rows: number, n: number): Promise<void> => {
    await db.execute(`CREATE TABLE ${name} (id INTEGER PRIMARY KEY, v INTEGER)`);
    const ids = Int32Array.from({ length: rows }, (_, k) => -2_000 * k);
    await db.insert(name, { columns: { id: ids, v: ids } });
    await db.execute(`UPDATE ${name} SET id = id - 1 WHERE id % ${String(2_000 * n)} = 0`);
  };

  it.each([
    ["apart from the retired keys", (k: number) => k + 1],
    ["between them", (k: number) => -4 * k - 2],
  ])("many rows with keys %s look none up", async (_, key) => {
    await filled("t", 100, 10);
    const ids = Int32Array.from({ length: 50_000 }, (_, k) => key(k));
    expect(await worked(db.insert("t", { columns: { id: ids, v: ids } }))).toEqual({
      read: 0,
      most: 0,
      probed: 0,
    });
    await expect(db.insert("t", [{ id: -20_000, v: 0 }])).rejects.toThrow(UniqueViolationError);
  });

  it("long keys are held a few at a time, short ones by the hundred", async () => {
    const rekeyed = async (name: string, length: number) => {
      await db.execute(`CREATE TABLE ${name} (id TEXT PRIMARY KEY)`);
      const ids = Array.from({ length: 300 }, (_, k) => "k".repeat(length) + String(k));
      await db.insert(name, { columns: { id: ids } });
      await db.execute(`UPDATE ${name} SET id = id || 'a'`);
      return [
        await worked(db.execute(`UPDATE ${name} SET id = id || 'b'`)),
        await worked(db.execute(`DROP TABLE ${name}`)),
      ].map(({ most }) => most);
    };
    expect(Math.max(...(await rekeyed("long", 7_000)))).toBeLessThanOrEqual(32);
    expect(Math.min(...(await rekeyed("short", 7)))).toBeGreaterThan(200);
    expect(await db.checkIntegrity()).toMatchObject({ ok: true });
  });

  it("DROP TABLE reads the forwards of its own table alone", async () => {
    await filled("big", 2_000, 1);
    await filled("small", 1_200, 2);
    await db.execute("CREATE TABLE plain (id INTEGER)");
    await db.execute("CREATE TABLE fresh (id INTEGER PRIMARY KEY)");
    // Besides them the record of how many there were, twice, and 64 that may have expired.
    const others = 66;
    expect((await worked(db.execute("DROP TABLE plain"))).read).toBeLessThanOrEqual(1);
    expect((await worked(db.execute("DROP TABLE fresh"))).read).toBeLessThanOrEqual(1);
    const small = await worked(db.execute("DROP TABLE small"));
    expect(small.read).toBeLessThanOrEqual(600 + others);
    const big = await worked(db.execute("DROP TABLE big"));
    expect(big.read).toBeLessThanOrEqual(2_000 + others);
    expect(await db.checkIntegrity()).toMatchObject({ ok: true });
    await db.execute("CREATE TABLE big (id INTEGER PRIMARY KEY)");
    await db.execute("INSERT INTO big VALUES (0), (-2000)");
  });
});
