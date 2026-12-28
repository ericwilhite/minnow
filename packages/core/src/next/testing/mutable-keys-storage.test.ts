/**
 * What a store holds of changed keys: rows, references and old keys are the same after a reload, a
 * crash, a power loss, compaction and a snapshot, with whole numbers and long text as keys, in a key
 * of two columns, and with little memory.
 *
 * Law: docs, sql/changing-keys: every old key finds its row for the retention, a reference holds the
 * current key, with 24 MiB the keys of 1,000 rows change at a time. A snapshot is the database.
 *
 * Every expected key is computed from its number, and nothing is read from the engine first.
 */
import { afterEach, beforeEach, expect, it, vi } from "vitest";
import type { KeyValue, MinnowClient } from "../owner/api.js";
import { MinnowDatabase } from "../owner/database.js";
import { SimBackend, SimDisk } from "../storage/sim-disk.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import { heavyTestTimeout } from "./heavy-test-timeout.js";

vi.setConfig({ testTimeout: heavyTestTimeout(120_000) });

const MiB = 1024 * 1024;
const DAY = 86_400_000;
let days = 0;
beforeEach(() => {
  const real = Date.now.bind(Date);
  days = 0;
  vi.spyOn(Date, "now").mockImplementation(() => real() + days * DAY);
});
afterEach(() => {
  vi.restoreAllMocks();
});

interface Shape {
  readonly type: string;
  readonly orders: number;
  /** How many keys one statement changes. */
  readonly batch: number;
  /** The key that order `n` has after `round` changes. */
  readonly key: (n: number, round: number) => string | number;
}
const LONG = "k".repeat(400);
const NUMBERS: Shape = {
  type: "INTEGER",
  orders: 1_500,
  batch: 1_000,
  key: (n, round) => (round === 0 ? -n : round * 100_000 + n),
};
/** Keys that differ in their last characters only. */
const TEXT: Shape = {
  type: "TEXT",
  orders: 300,
  batch: 100,
  key: (n, round) => `${LONG}${String(round)}-${String(n)}`,
};

const numbers = (count: number): number[] => Array.from({ length: count }, (_, k) => k + 1);
/** Two lines for each order, and a note about each line: a key in a key, and a reference to it. */
const fill = async (db: MinnowClient, { type, orders, key }: Shape): Promise<void> => {
  await db.execute(`CREATE TABLE orders (id ${type} PRIMARY KEY, n INTEGER)`);
  await db.execute(
    `CREATE TABLE lines (order_id ${type} REFERENCES orders (id) ON DELETE CASCADE, line INTEGER, n INTEGER,
       PRIMARY KEY (order_id, line))`,
  );
  await db.execute(
    `CREATE TABLE notes (n INTEGER PRIMARY KEY, order_id ${type}, line INTEGER,
       FOREIGN KEY (order_id, line) REFERENCES lines (order_id, line) NOT ENFORCED)`,
  );
  const all = numbers(orders);
  const lines = all.flatMap((n) => [1, 2].map((line) => ({ order_id: key(n, 0), line, n })));
  for (let at = 0; at < orders; at += 500)
    await db.insert(
      "orders",
      all.slice(at, at + 500).map((n) => ({ id: key(n, 0), n })),
    );
  for (let at = 0; at < lines.length; at += 500) {
    const part = lines.slice(at, at + 500);
    await db.insert("lines", part);
    await db.insert(
      "notes",
      part.map(({ order_id, line, n }) => ({ n: n * 2 + line, order_id, line })),
    );
  }
};
const rekey = async (db: MinnowClient, shape: Shape, round: number): Promise<void> => {
  const all = numbers(shape.orders);
  for (let at = 0; at < all.length; at += shape.batch) {
    const part = all.slice(at, at + shape.batch);
    const { affectedRows } = await db.update("orders", {
      keys: part.map((n) => shape.key(n, round - 1)),
      changes: { id: part.map((n) => shape.key(n, round)) },
    });
    expect(affectedRows).toBe(part.length);
  }
};
/** Every row, every reference and every key that any row had, in `round`. */
const check = async (db: MinnowClient, shape: Shape, round: number, isOld = true) => {
  const { orders, key } = shape;
  const one = async (sql: string, params: readonly KeyValue[] = []): Promise<unknown> =>
    (await db.query(sql, params)).tuples()[0];
  const all = numbers(orders);
  for (let from = 0; from < all.length; from += 500) {
    const part = all.slice(from, from + 500);
    const current = part.map((n) => key(n, round));
    for (let was = 0; was <= round; was++) {
      const old = part.map((n) => key(n, was));
      const gone = !isOld && was < round;
      expect(await db.resolveKeys("orders", old)).toEqual(gone ? old : current);
      const pairs = part.map((n) => [key(n, was), (n % 2) + 1]);
      expect(await db.resolveKeys("lines", pairs)).toEqual(
        gone ? pairs : part.map((n) => [key(n, round), (n % 2) + 1]),
      );
    }
  }
  const some = [1, Math.ceil(orders / 2), orders];
  for (const n of some)
    for (let was = 0; was <= round; was++) {
      const found = isOld || was === round;
      const old = key(n, was);
      expect(await one("SELECT max(n), count(*) FROM orders WHERE id = $1", [old])).toEqual(
        found ? [n, 1] : [null, 0],
      );
      expect(
        await one("SELECT max(n), count(*) FROM lines WHERE order_id = $1 AND line = 2", [old]),
      ).toEqual(found ? [n, 1] : [null, 0]);
      // One column of a key follows nothing.
      const notes = "SELECT count(*) FROM notes WHERE order_id = $1";
      expect(await one(`${notes} AND line = 2`, [old])).toEqual([found ? 1 : 0]);
      expect(await one(notes, [old])).toEqual([was === round ? 2 : 0]);
    }
  expect(
    await one(`SELECT count(*), sum(o.n), sum(l.n) FROM notes
      JOIN lines l ON l.order_id = notes.order_id AND l.line = notes.line AND l.n * 2 + l.line = notes.n
      JOIN orders o ON o.id = l.order_id AND o.n = l.n`),
  ).toEqual([orders * 2, orders * (orders + 1), orders * (orders + 1)]);
  expect(await one("SELECT count(*) FROM orders")).toEqual([orders]);
  expect(await db.checkIntegrity()).toMatchObject({ ok: true, brokenKeyForwards: [] });
};

/** One store and the ways its owner may end. */
class Store {
  readonly disk: SimDisk;
  readonly backend: SimBackend;
  db!: MinnowDatabase;
  constructor(
    seed: number,
    readonly options: { readonly memoryLimitBytes?: number } = {},
  ) {
    this.disk = new SimDisk({ seed });
    this.backend = new SimBackend(this.disk);
  }
  async open(): Promise<this> {
    this.db = await MinnowDatabase.open({ backend: this.backend, ...this.options });
    return this;
  }
  async again(end: "close" | "kill" | "power loss"): Promise<void> {
    if (end === "kill") this.disk.kill();
    if (end === "power loss") this.disk.powerLoss();
    await this.db.close().catch(() => undefined);
    this.backend.restart();
    await this.open();
  }
}

it.each(
  [
    ["whole numbers", NUMBERS],
    ["long text", TEXT],
  ].flatMap(([name, shape]) => [24, 64].map((limit) => [name, limit, shape] as const)) as Array<
    [string, number, Shape]
  >,
)("%s as keys, with %i MiB", async (_, limit, shape) => {
  const options = { memoryLimitBytes: limit * MiB };
  const store = await new Store(limit, options).open();
  const other = await new Store(limit + 1, options).open();
  try {
    await fill(store.db, shape);
    await rekey(store.db, shape, 1);
    await store.again("kill");
    await check(store.db, shape, 1);
    // The older keys move along.
    await rekey(store.db, shape, 2);
    await check(store.db, shape, 2);
    await store.db.compact();
    await store.again("power loss");
    await check(store.db, shape, 2);

    const snapshot = await store.db.exportSnapshot();
    await other.db.execute("CREATE TABLE orders (id INTEGER PRIMARY KEY)");
    await other.db.execute("INSERT INTO orders VALUES (1)");
    await other.db.execute("UPDATE orders SET id = 2");
    await other.db.importSnapshot(snapshot);
    await other.again("close");
    await check(other.db, shape, 2);
    await rekey(other.db, shape, 3);
    await check(other.db, shape, 3);

    days = 11;
    await store.db.compact();
    await store.again("close");
    await check(store.db, shape, 2, false);
    // A free key takes a new row again.
    await store.db.insert("orders", [{ id: shape.key(1, 0), n: 0 }]);
  } finally {
    await store.db.close();
    await other.db.close();
  }
});

/** What is stored: the keys of the rows, in words, and where each key ever used leads. */
const story = async (db: MinnowClient, keys: readonly string[]): Promise<string> => {
  const name = (key: unknown): string => String(key).slice(LONG.length);
  const list = async (sql: string): Promise<string> =>
    (await db.query(sql))
      .tuples()
      .map((row) => row.map(name).join("."))
      .join(",");
  const pairs = keys.map((key) => [key, 1]);
  return [
    await list("SELECT id FROM orders ORDER BY id"),
    await list("SELECT order_id FROM lines ORDER BY n, order_id"),
    await list("SELECT order_id FROM notes ORDER BY n"),
    (await db.resolveKeys("orders", keys)).map(name).join(","),
    (await db.resolveKeys("lines", pairs))
      .map((key) => name((key as readonly unknown[])[0]))
      .join(","),
  ].join(" | ");
};
const [A, B, C] = ["a", "b", "c"].map((end) => LONG + end) as [string, string, string];
const start = async (db: MinnowClient): Promise<void> => {
  await fill(db, { ...TEXT, orders: 0 });
  await db.insert("orders", [
    { id: A, n: 1 },
    { id: B, n: 2 },
  ]);
  await db.insert("lines", [
    { order_id: A, line: 1, n: 1 },
    { order_id: B, line: 2, n: 2 },
  ]);
  await db.insert("notes", [
    { n: 1, order_id: A, line: 1 },
    { n: 2, order_id: B, line: 2 },
  ]);
};
const BEGIN = "a,b | a,b | a,b | a,b,c | a,b,c";
const MOVED = "b,c | c,b | c,b | c,b,c | c,b,c";

it.each([
  [
    "a key inside a key",
    start,
    (db: MinnowClient) => db.update("orders", { keys: [A], changes: { id: [C] } }),
    [BEGIN, MOVED],
  ],
  [
    "mergeKey",
    start,
    (db: MinnowClient) => db.mergeKey("orders", A, B),
    [BEGIN, "b | b,b | b,b | b,b,c | b,b,c"],
  ],
  [
    "compact()",
    async (db: MinnowClient) => {
      await start(db);
      await db.update("orders", { keys: [A], changes: { id: [C] } });
    },
    (db: MinnowClient) => db.compact(),
    [MOVED],
  ],
  [
    "compact() that removes old keys",
    async (db: MinnowClient) => {
      await start(db);
      await db.update("orders", { keys: [A], changes: { id: [C] } });
      days += 11;
    },
    (db: MinnowClient) => db.compact(),
    ["b,c | c,b | c,b | a,b,c | a,b,c"],
  ],
  [
    "importSnapshot()",
    start,
    async (db: MinnowClient) => {
      const from = await new Store(1).open();
      await start(from.db);
      await from.db.update("orders", { keys: [A], changes: { id: [C] } });
      const snapshot = await from.db.exportSnapshot();
      await from.db.close();
      await db.importSnapshot(snapshot);
    },
    [BEGIN, MOVED],
  ],
] as const)("%s is whole or absent when the owner ends in it", async (_, before, work, states) => {
  const attempt = async (end: "killAtStep" | "crashAtStep" | null, at = 0, seed = 1) => {
    const options: { seed: number; killAtStep?: number; crashAtStep?: number } = { seed };
    const disk = new SimDisk(options);
    const backend = new SimBackend(disk);
    const db = await MinnowDatabase.open({ backend });
    await before(db);
    const from = disk.steps;
    if (end !== null) options[end] = from + at;
    const done = await work(db).then(
      () => true,
      () => false,
    );
    const writes = disk.steps - from;
    if (disk.crashes === 0) disk.powerLoss();
    await db.close().catch(() => undefined);
    backend.restart();
    const again = await MinnowDatabase.open({ backend });
    const left = await story(again, [A, B, C]);
    expect(await again.checkIntegrity()).toMatchObject({ ok: true, brokenKeyForwards: [] });
    // It goes on: a key that is in use nowhere, for the row that is always there.
    await again.update("orders", { keys: [B], changes: { id: [`${LONG}d`] } });
    expect(await again.resolveKey("orders", B)).toBe(`${LONG}d`);
    await again.close();
    if (done) expect(left).toBe(states.at(-1));
    return { writes, left };
  };
  const { writes } = await attempt(null);
  expect(writes).toBeGreaterThan(0);
  const left = new Set<string>();
  for (const seed of seedsFor("next-mutable-keys-storage", [0x4d01, 0x4d02])) {
    const random = mulberry32(seed);
    // Every write when there are few, and some drawn ones when there are many.
    const steps = new Set(
      writes <= 24
        ? Array.from({ length: writes }, (_, at) => at)
        : Array.from({ length: 6 }, () => Math.floor(random() * writes)),
    );
    for (const at of steps) {
      left.add((await attempt("killAtStep", at, seed)).left);
      left.add((await attempt("crashAtStep", at, seed)).left);
    }
  }
  expect([...left].sort()).toEqual([...states].sort());
});
