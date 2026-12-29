/**
 * What a page counts for its live results beside what they really keep.
 *
 * Law: the contract comment of owner/live-bytes.ts. The count is an upper bound of the heap in V8
 * with 8-byte pointers, for every value type and row width, for the first result and after any
 * number of patches; and it is close enough to the heap that the page's limit is a limit of
 * memory, not of a multiple of it.
 */
// eslint-disable-next-line no-restricted-imports -- Test-only GC access for the heap measurement.
import { setFlagsFromString } from "node:v8";
// eslint-disable-next-line no-restricted-imports -- Test-only GC access for the heap measurement.
import { runInNewContext } from "node:vm";
import { afterAll, expect, it, vi } from "vitest";
import { createReach } from "../../testing/reach.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import { ProtocolClient, type ClientLiveOptions } from "../owner/client.js";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import { LiveStore } from "../owner/live-store.js";
import { column, INT, tableInput } from "../write/test-support.js";
import { until } from "./live-runtime.test-support.js";
import { heavyTestTimeout } from "./heavy-test-timeout.js";
import { publicOwner } from "./public-owner.test.fixture.js";

setFlagsFromString("--expose-gc");
const gc = runInNewContext("gc") as () => void;
vi.setConfig({ testTimeout: heavyTestTimeout(120_000) });

/** A column type, and SQL that gives a different value for each row `i` and patch `$1`. */
const VALUES = {
  "one character": ["TEXT", "chr(97 + (i + $1) % 26)"],
  "short text": ["TEXT", "'k' || (i + $1)"],
  "long text": ["TEXT", "'row ' || (i + $1) || repeat(' some words', 20)"],
  "repeated text": ["TEXT", "'the same text again ' || ((i + $1) % 5)"],
  "two-byte text": ["TEXT", "'ů' || repeat('a', 90) || (i + $1)"],
  integer: ["INTEGER", "i + $1"],
  bigint: ["BIGINT", "9007199254740993 + i + $1"],
  double: ["DOUBLE PRECISION", "(i + $1) / 3.0::double precision"],
  "short numeric": ["NUMERIC(12, 2)", "((i + $1) * 1.37)::numeric(12, 2)"],
  "long numeric": [
    "NUMERIC(38, 10)",
    "(12345678901234567890.0123456789 + i + $1)::numeric(38, 10)",
  ],
  timestamp: [
    "TIMESTAMPTZ",
    "TIMESTAMPTZ '2026-01-02 03:04:05.678901Z' + (i + $1) * INTERVAL '1 second'",
  ],
  date: ["DATE", "DATE '2026-01-02' + ((i + $1) % 9000)"],
  boolean: ["BOOLEAN", "(i + $1) % 2 = 0"],
  json: ["JSONB", `('{"id": ' || (i + $1) || ', "tags": ["a", "b"], "at": {"x": 1}}')::jsonb`],
  uuid: ["UUID", "('00000000-0000-4000-8000-' || lpad((i + $1)::text, 12, '0'))::uuid"],
  interval: ["INTERVAL", "(i + $1) * INTERVAL '1 day 2 hours'"],
  array: ["INTEGER[]", "ARRAY[i, i + $1, 7]"],
} as const;
type Kind = keyof typeof VALUES;
const KINDS = Object.keys(VALUES) as Kind[];
/** From one value to rows wider than V8's in-object fields and than the widest real tables. */
const WIDTHS = {
  "1 to 3 columns": [1, 3],
  "text columns alone": [2, 6],
  "17 to 40 columns": [17, 40],
  "100 or more columns": [100, 108],
} as const;
/** Text whose rows can share the storage of a whole column. */
const TEXTS: readonly Kind[] = ["long text", "repeated text", "json"];
type Width = keyof typeof WIDTHS;

const reach = createReach("live memory", [
  ...KINDS,
  ...(Object.keys(WIDTHS) as Width[]),
  "mostly NULL",
  "no NULL",
  "keyed",
  "unkeyed",
  "bytes",
  "patched",
  "patched by resets",
  "text of a joined row",
  "columns named by integers",
  "a column named __proto__",
  "NUMERIC of 300 digits",
]);
afterAll(() => reach.assertReached());

type Delivered = Parameters<ClientLiveOptions["onResult"]>;

/** A client that hands its one live query the deliveries it is given. */
class ReplayClient extends ProtocolClient {
  options: ClientLiveOptions | null = null;
  override subscribeLive(...args: Parameters<ProtocolClient["subscribeLive"]>) {
    this.options = args[2];
    return { refresh: () => undefined, close: () => undefined };
  }
}

/** What the owner sends for `sql`: its first result, then one for each patch. */
async function delivered(
  owner: Awaited<ReturnType<typeof publicOwner>>,
  sql: string,
  patches: number,
  patch: (patch: number) => Promise<void>,
): Promise<Delivered[]> {
  const deliveries: Delivered[] = [];
  const handle = owner.client.subscribeLive(sql, [], {
    onResult: (...delivery) => void deliveries.push(delivery),
    onError: (error) => {
      throw error;
    },
  });
  await until(() => deliveries.length === 1);
  for (let at = 1; at <= patches; at++) {
    await patch(at);
    await until(() => deliveries.length === at + 1);
  }
  handle.close();
  return deliveries;
}

/** Counted bytes that one measurement compares, so that what else the process keeps is small. */
const MEASURED = 3 * 1024 * 1024;

/** Heap and buffers in use, collected until two readings agree: V8 frees some of it later. */
const heap = async () => {
  let last = Infinity;
  for (let tries = 0; ; tries++) {
    gc();
    await new Promise((resolve) => setTimeout(resolve, 2));
    gc();
    const { heapUsed, arrayBuffers } = process.memoryUsage();
    const now = heapUsed + arrayBuffers;
    if (Math.abs(last - now) <= 4096 || tries === 50) return now;
    last = now;
  }
};

/** Stores that get the same deliveries: what they count beside what the heap grew by. */
async function compareWithHeap(deliveries: readonly Delivered[]) {
  for (const keyed of [false, true])
    for (const history of ["first result", "patched", "patched by resets"] as const) {
      const resets = history === "patched by resets";
      reach.reach(keyed ? "keyed" : "unkeyed");
      if (history !== "first result") reach.reach(history);
      const build = async (count: number) => {
        const stores: Array<{ usedBytes: number; close(): Promise<void> | void }> = [];
        for (let i = 0; i < count; i++) {
          const client = new ReplayClient();
          const store = new LiveStore(
            client,
            "SELECT * FROM t ORDER BY id",
            [],
            keyed ? { key: "id" } : {},
          );
          store.subscribe(() => undefined);
          for (const [at, [result, version, generation, delivery]] of deliveries
            .slice(0, history === "first result" ? 1 : undefined)
            .entries()) {
            const { columns: meta, frames, summary, ...methods } = result;
            await client.options?.onResult(
              { ...methods, summary, ...structuredClone({ columns: meta, frames }) },
              version,
              generation,
              { ...delivery, reset: at === 0 || resets },
            );
          }
          expect(store.getSnapshot().status).toBe("ready");
          stores.push(store);
        }
        return stores;
      };
      const [first] = await build(1);
      const copies = Math.max(6, Math.ceil(MEASURED / (first?.usedBytes ?? 1)));
      await first?.close();
      const measure = async () => {
        const before = await heap();
        const stores = await build(copies);
        const real = (await heap()) - before;
        const counted = stores.reduce((sum, store) => sum + store.usedBytes, 0);
        for (const store of stores) await store.close();
        return { real, counted };
      };
      let { real, counted } = await measure();
      // No store keeps this little: something from before the first reading was freed meanwhile.
      for (let again = 0; again < 3 && real < counted / 20; again++)
        ({ real, counted } = await measure());
      const what = `${keyed ? "keyed" : "unkeyed"}, ${history}: ${String(real)} real`;
      expect(counted, what).toBeGreaterThanOrEqual(real);
      expect(counted, what).toBeLessThan(5 * real);
    }
}

for (const seed of seedsFor("next-live-memory", [0x31e01, 0x31e02]))
  for (const width of Object.keys(WIDTHS) as Width[])
    for (const nulls of ["no NULL", "mostly NULL"] as const)
      it(`counts at least the heap and less than five times it: ${width}, ${nulls} (seed ${String(seed)})`, async () => {
        reach.beginHistory();
        reach.reach(width);
        reach.reach(nulls);
        const [least, most] = WIDTHS[width];
        const random = mulberry32(seed + most * 2 + (nulls === "no NULL" ? 0 : 1));
        const int = (n: number) => Math.floor(random() * n);
        const kinds = width === "text columns alone" ? TEXTS : KINDS;
        const columns = Array.from({ length: least + int(most - least + 1) }, (_, at) => ({
          // A row with room for every kind has every kind.
          kind:
            kinds[least >= kinds.length && at < kinds.length ? at : int(kinds.length)] ?? "json",
          empty: nulls === "mostly NULL" && random() < 0.8,
        }));
        for (const { kind } of columns) reach.reach(kind);
        const rows = Math.ceil(9000 / (columns.length + 20));
        const owner = await publicOwner();
        const deliveries: Delivered[] = [];
        try {
          await owner.client.query(
            `CREATE TABLE t (id INTEGER, ${columns
              .map(({ kind }, at) => `a_column_${String(at)} ${VALUES[kind][0]}`)
              .join(", ")})`,
          );
          await owner.client.query(
            `INSERT INTO t SELECT i, ${columns
              .map(({ kind, empty }) =>
                empty ? `CASE WHEN i % 50 = 0 THEN ${VALUES[kind][1]} END` : VALUES[kind][1],
              )
              .join(", ")
              .replaceAll("$1", "0")} FROM generate_series(1, ${String(rows)}) i`,
          );
          const handle = owner.client.subscribeLive("SELECT * FROM t ORDER BY id", [], {
            onResult: (...delivered) => void deliveries.push(delivered),
            onError: (error) => {
              throw error;
            },
          });
          await until(() => deliveries.length === 1);
          for (let patch = 1; patch <= 6; patch++) {
            const set = columns.flatMap(({ kind, empty }, at) =>
              empty ? [] : [`a_column_${String(at)} = ${VALUES[kind][1]}`],
            );
            await owner.client.query(
              `UPDATE t SET ${(set.length > 0 ? set : ["id = i"])
                .join(", ")
                .replaceAll("$1", String(patch * 1009))
                .replace(/\bi\b/gu, "id")} WHERE id % 6 = ${String(patch - 1)}`,
            );
            if (set.length > 0) await until(() => deliveries.length === patch + 1);
          }
          handle.close();
        } finally {
          await owner.close();
        }

        await compareWithHeap(deliveries);
      });

/** Shapes whose memory does not follow from the types of their columns. */
const SHAPES = {
  // Every row of a parent shares its text, and one-row updates must not give each row a copy.
  "text of a joined row": {
    sql: `SELECT t.id, t.n, p.s FROM t JOIN p ON p.id = t.id % 4 ORDER BY t.id`,
    patches: 60,
  },
  // V8 keeps such fields in an array as long as the largest name, or in a hash table.
  "columns named by integers": {
    sql: `SELECT id, n AS "10", n AS "300", n AS "1200", n AS "2020", n AS "2021" FROM t ORDER BY id`,
    patches: 6,
  },
  "NUMERIC of 300 digits": {
    sql: `SELECT id, n * 1${"234567890".repeat(33)}.5 AS v, ARRAY[n / 7.0, n * 1${"234567890".repeat(33)}] AS a
      FROM t ORDER BY id`,
    patches: 6,
  },
  "a column named __proto__": {
    sql: `SELECT id, n AS "__proto__", ${Array.from({ length: 28 }, (_, at) => `n AS c${String(at)}`).join(", ")}
      FROM t ORDER BY id`,
    patches: 6,
  },
} as const;
for (const [name, { sql, patches }] of Object.entries(SHAPES))
  it(`counts at least the heap and less than five times it: ${name}`, async () => {
    reach.beginHistory();
    reach.reach(name as keyof typeof SHAPES);
    const owner = await publicOwner();
    let deliveries: Delivered[];
    try {
      for (const statement of [
        "CREATE TABLE t (id INTEGER PRIMARY KEY, n INTEGER)",
        "CREATE TABLE p (id INTEGER PRIMARY KEY, s TEXT)",
        "INSERT INTO p SELECT i, i || repeat(' a long text', 340) FROM generate_series(0, 3) i",
        "INSERT INTO t SELECT i, i FROM generate_series(1, 300) i",
      ])
        await owner.client.query(statement);
      deliveries = await delivered(owner, sql, patches, async (patch) => {
        await owner.client.query(`UPDATE t SET n = n + 1000 WHERE id = ${String(patch * 5)}`);
      });
    } finally {
      await owner.close();
    }
    await compareWithHeap(deliveries);
  });

it("counts at least the heap and less than five times it: binary values", async () => {
  reach.beginHistory();
  reach.reach("bytes");
  const owner = await publicOwner();
  const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
  let deliveries: Delivered[];
  try {
    // SQL has no BYTEA columns yet; the storage and the batch API do.
    await owner.core.write((session) =>
      session.changeCatalog({
        kind: "createTable",
        table: tableInput("t", [column("id", INT, false), column("bin", { kind: "bytes" }, true)], {
          primaryKey: [0],
        }),
      }),
    );
    const rows = (from: number, to: number, fill: number) =>
      Array.from({ length: to - from }, (_, at) => ({
        id: from + at,
        bin: at % 7 === 0 ? null : new Uint8Array((at % 4) * 20).fill(fill + at),
      }));
    await db.insert("t", rows(0, 300, 0));
    deliveries = await delivered(owner, "SELECT * FROM t ORDER BY id", 6, async (patch) => {
      await db.update("t", rows(patch * 50 - 50, patch * 50, patch));
    });
  } finally {
    await owner.close();
  }
  await compareWithHeap(deliveries);
});
