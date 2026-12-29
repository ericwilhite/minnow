/**
 * Live queries over NUMERIC values of every width: columns, aggregates, and arrays of them.
 *
 * Law: extensions/live-queries.mdx: a live result equals the same statement run afresh after each
 * commit, and a result the page has room for is shown. The contract comment of owner/live-bytes.ts:
 * its counts are bytes, so they are whole numbers. A result that does not fit ends in
 * `MemoryAdmissionError`, never in a page that does nothing else any more.
 */
import { afterAll, expect, it, vi } from "vitest";
import { createReach } from "../../testing/reach.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import { ProtocolClient } from "../owner/client.js";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import type { LiveStore } from "../owner/live-store.js";
import type { OwnerMessage } from "../owner/protocol.js";
import { publicOwner } from "./public-owner.test.fixture.js";
import { guardTurns } from "./live-spin.test-support.js";

vi.setConfig({ testTimeout: 120_000 });

/** Digits before and after the point. A column stores 38; `factor()` makes values of any width. */
const WIDTHS = {
  "up to 9 digits": [6, 2],
  "up to 18 digits": [12, 6],
  "up to 38 digits": [27, 10],
} as const;
type Width = keyof typeof WIDTHS;
/** `$f` is a factor of 1 to 300 digits. */
const SHAPES: Readonly<Record<string, string>> = {
  columns: "SELECT id, price, quantity FROM t ORDER BY id",
  "average of products": "SELECT avg(price * quantity) AS v FROM t",
  "sum of products": "SELECT sum(price * quantity) AS v, sum(price) AS p FROM t",
  "smallest and largest": "SELECT min(price) AS a, max(price * price) AS b FROM t",
  "deviation and variance": "SELECT stddev(price) AS a, variance(quantity) AS b FROM t",
  "grouped averages":
    "SELECT id % 3 AS id, avg(price) AS v, avg(quantity) AS q FROM t GROUP BY id % 3 ORDER BY 1",
  "computed column": "SELECT id, price * quantity * quantity AS v FROM t ORDER BY id",
  "column of any width": "SELECT id, price * $f AS v FROM t ORDER BY id",
  "sum of any width": "SELECT sum(price * $f) AS v, avg(quantity * $f) AS a FROM t",
  "one value for every row": "SELECT id, $f AS v FROM t ORDER BY id",
  "array of any width": "SELECT id, ARRAY[price * $f, quantity, $f] AS v FROM t ORDER BY id",
  quotient: "SELECT id, price / 7 AS v FROM t ORDER BY id",
  "array column": "SELECT id, prices FROM t ORDER BY id",
  "array of an aggregate": "SELECT array_agg(price * quantity ORDER BY id) AS v FROM t",
};
const reach = createReach("live queries of NUMERIC values", [
  ...(Object.keys(WIDTHS) as Width[]),
  ...Object.keys(SHAPES),
  "keyed",
  "own decoder",
  "a value of 39 digits or more",
  "a value of 200 digits or more",
  "a value beside others of another width",
  "NULL",
  "NaN",
  "negative",
]);
afterAll(() => reach.assertReached());

interface NumericRow {
  readonly id: number;
}

for (const seed of seedsFor("next-live-numeric", [122801, 122802, 122803, 122804]))
  it(`shows every NUMERIC result after every commit (seed ${String(seed)})`, async () => {
    reach.beginHistory();
    const random = mulberry32(seed);
    const int = (n: number) => Math.floor(random() * n);
    const turns = guardTurns();
    const owner = await publicOwner();
    const client = new ProtocolClient();
    const channel = new MessageChannel();
    const sizes: number[] = [];
    channel.port1.addEventListener("message", ({ data }: MessageEvent<OwnerMessage>) => {
      if (data.t === "live") sizes.push(...(Object.values(data.size) as number[]));
    });
    owner.server.accept(channel.port2);
    await client.connect(channel.port1);
    const db = new MinnowDatabaseClient(client, { ready: Promise.resolve() });
    const stores: Array<{ name: string; sql: string; store: LiveStore<NumericRow> }> = [];
    const names = Object.keys(WIDTHS) as Width[];
    const own = names[int(names.length)] ?? "up to 9 digits";
    const digits = (many: number) => Array.from({ length: many }, () => String(int(10))).join("");
    const value = (): string => {
      if (random() < 0.1) {
        reach.reach("NULL");
        return "NULL";
      }
      if (random() < 0.02) {
        reach.reach("NaN");
        return "'NaN'";
      }
      const width = random() < 0.2 ? (names[int(names.length)] ?? own) : own;
      reach.reach(width);
      if (width !== own) reach.reach("a value beside others of another width");
      const [before, after] = WIDTHS[width];
      const minus = random() < 0.3;
      if (minus) reach.reach("negative");
      return `${minus ? "-" : ""}${digits(1 + int(before))}.${digits(1 + int(after))}`;
    };
    const factor = () => `${digits(1 + int(random() < 0.5 ? 30 : 300))}.${digits(1 + int(60))}`;
    const row = (id: number) =>
      `(${String(id)}, ${value()}, ${value()}, ARRAY[${value()}, ${value()}]::numeric[])`;
    try {
      await db.execute(
        "CREATE TABLE t (id INTEGER PRIMARY KEY, price NUMERIC, quantity NUMERIC, prices NUMERIC[])",
      );
      let next = 1;
      for (const many = 1 + int(30); next <= many; next++)
        await db.execute(`INSERT INTO t VALUES ${row(next)}`);
      for (const [name, shape] of Object.entries(SHAPES)) {
        const sql = shape.replaceAll("$f", factor);
        const keyed = sql.startsWith("SELECT id") && random() < 0.5;
        const decodes = random() < 0.2;
        if (keyed) reach.reach("keyed");
        if (decodes) reach.reach("own decoder");
        const store: LiveStore<NumericRow> = db.liveQuery<NumericRow>(sql, [], {
          ...(keyed ? { key: "id" as const } : {}),
          ...(decodes ? { decode: (result) => result.rows() } : {}),
        });
        store.subscribe(() => undefined);
        stores.push({ name, sql, store });
        reach.reach(name);
      }
      for (let step = 0; step < 6; step++) {
        for (const { name, sql, store } of stores) {
          const fresh = (await db.query<NumericRow>(sql)).rows();
          for (const [text] of JSON.stringify(fresh).matchAll(/[\d.]{39,}/gu)) {
            if (text.length >= 40) reach.reach("a value of 39 digits or more");
            if (text.length >= 201) reach.reach("a value of 200 digits or more");
          }
          await vi.waitFor(
            () => {
              const now = store.getSnapshot();
              if (now.status === "error") throw now.error;
              expect(now, `${name} after ${String(step)} commits`).toMatchObject({
                status: "ready",
                rows: fresh,
              });
            },
            { timeout: 15_000, interval: 2 },
          );
        }
        const id = 1 + int(next);
        await db.execute(
          random() < 0.4
            ? `INSERT INTO t VALUES ${row(++next)}`
            : random() < 0.7
              ? `UPDATE t SET price = ${value()}, quantity = ${value()} WHERE id = ${String(id)}`
              : `DELETE FROM t WHERE id = ${String(id)}`,
        );
      }
      expect(sizes.length).toBeGreaterThan(0);
      expect(sizes.filter((size) => !Number.isSafeInteger(size) || size < 0)).toEqual([]);
    } finally {
      await Promise.all(stores.map(({ store }) => store.close()));
      await db.close();
      await owner.close();
      turns.ended();
    }
  });
