/**
 * Every supported SQL feature works as the first thing a new engine is asked to do, exactly as it
 * works in one that has run for a while. An application chooses its own first statement, so no
 * feature may depend on another one having run before it, whatever the engine puts off until it is
 * needed. Each family runs in its own worker thread, which loads the engine's modules afresh.
 */
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath, pathToFileURL } from "node:url";
import { Worker } from "node:worker_threads";
import { build } from "esbuild";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import rawMatrix from "../../../sql-feature-matrix.json";
import type { Param } from "./api.js";
import { MinnowDatabase } from "./entries/index.js";
import { MemoryBackend } from "./entries/storage/memory.js";

interface Feature {
  readonly id: string;
  readonly status: string;
  readonly example: string;
  readonly setup?: readonly string[];
  readonly params?: readonly Param[];
}

const WRITES = ["mutation", "ddl", "trigger", "transaction"];
const familyOf = (id: string): string => id.slice(0, id.indexOf("."));
const supported = (rawMatrix as { features: Feature[] }).features.filter(
  ({ status }) => status === "supported",
);
const families = [...new Set(supported.map(({ id }) => familyOf(id)))];

const READ_SEED = [
  "CREATE TABLE rows (region TEXT, amount DOUBLE PRECISION NOT NULL, active BOOLEAN NOT NULL, joined TIMESTAMPTZ)",
  "INSERT INTO rows VALUES ('west', 10, TRUE, TIMESTAMP '2026-01-02T00:00:00Z'), ('west', 6, FALSE, TIMESTAMP '2025-12-30T00:00:00Z'), ('east', 3, TRUE, TIMESTAMP '2026-02-01T00:00:00Z'), (NULL, 8, TRUE, NULL)",
  "CREATE TABLE dims (region TEXT, label TEXT, amount DOUBLE PRECISION NOT NULL)",
  "INSERT INTO dims VALUES ('west', 'West Coast', 1), ('north', 'North', 2)",
];
const WRITE_SEED = [
  "CREATE TABLE keyed (name TEXT PRIMARY KEY, score DOUBLE PRECISION NOT NULL, bonus DOUBLE PRECISION)",
  "INSERT INTO keyed VALUES ('x', 1, NULL), ('y', -1, NULL)",
  "CREATE TABLE rows (region TEXT, amount DOUBLE PRECISION)",
  "INSERT INTO rows VALUES ('west', 1), ('east', 2)",
  "CREATE TABLE dims (region TEXT, label TEXT, amount DOUBLE PRECISION)",
  "INSERT INTO dims VALUES ('west', 'West Coast', 1), ('north', 'North', 2)",
];

/** What one statement answered. `rows` holds text, so bigint, dates and NaN compare exactly. */
interface Answer {
  readonly columns: readonly string[];
  readonly command: string;
  readonly affected: number | null;
  readonly rows: readonly string[];
}
type Engine = Pick<typeof MinnowDatabase, "open">;
type Store = typeof MemoryBackend;

/**
 * Runs one family. It is also sent to the worker as source text, so it uses only its arguments.
 * Reads are all sent at once, as the parts of a first screen are; each write example gets its own
 * database, because it changes it.
 */
async function runFamily(
  engine: Engine,
  store: Store,
  features: readonly Feature[],
  seed: readonly string[],
  writes: boolean,
): Promise<Record<string, Answer>> {
  const show = (value: unknown): string =>
    typeof value === "bigint"
      ? `${String(value)}n`
      : value instanceof Date
        ? value.toISOString()
        : typeof value === "object" && value !== null
          ? JSON.stringify(value, (_key, inner: unknown) =>
              typeof inner === "bigint" ? `${String(inner)}n` : inner,
            )
          : Object.is(value, -0)
            ? "-0"
            : `${typeof value} ${String(value)}`;
  const answers: Record<string, Answer> = {};
  const keep = (id: string, result: Awaited<ReturnType<MinnowDatabase["execute"]>>): void => {
    answers[id] = {
      columns: result.columns.map((column) => `${column.name} ${column.sqlType}`),
      command: result.command,
      affected: result.affectedRows,
      rows: result.tuples().map((tuple) => tuple.map(show).join(" | ")),
    };
  };
  const seeded = async (statements: readonly string[]): Promise<MemoryBackend> => {
    const backend = new store();
    const database = await engine.open({ backend });
    for (const sql of statements) await database.execute(sql);
    await database.close();
    return backend;
  };
  if (!writes) {
    const database = await engine.open({ backend: await seeded(seed) });
    await Promise.all(
      features.map(async ({ id, example, params }) => {
        keep(id, await database.query(example, params));
      }),
    );
    await database.close();
    return answers;
  }
  for (const { id, example, setup, params } of features) {
    const database = await engine.open({ backend: await seeded(seed) });
    for (const sql of setup ?? []) await database.execute(sql);
    keep(id, await database.execute(example, params));
    await database.execute("ROLLBACK").catch(() => undefined);
    await database.close();
  }
  return answers;
}

const WORKER = `
const { parentPort, workerData } = require("node:worker_threads");
(async () => {
  const { MinnowDatabase, MemoryBackend } = await import(workerData.engine);
  const run = (0, eval)("(" + workerData.run + ")");
  parentPort.postMessage(await run(MinnowDatabase, MemoryBackend, workerData.features, workerData.seed, workerData.writes));
})();`;

let directory = "";
let engineUrl = "";
beforeAll(async () => {
  directory = await mkdtemp(join(tmpdir(), "minnow-availability-"));
  const from = (entry: string) =>
    JSON.stringify(fileURLToPath(new URL(`./entries/${entry}.ts`, import.meta.url)));
  await build({
    stdin: {
      contents: `export { MinnowDatabase } from ${from("index")}; export { MemoryBackend } from ${from("storage/memory")};`,
      resolveDir: directory,
    },
    bundle: true,
    splitting: true,
    minify: true,
    platform: "browser",
    target: "es2022",
    format: "esm",
    outdir: directory,
    outExtension: { ".js": ".mjs" },
    entryNames: "engine",
    chunkNames: "[name]-[hash]",
  });
  engineUrl = pathToFileURL(join(directory, "engine.mjs")).href;
});
afterAll(async () => {
  await rm(directory, { recursive: true, force: true });
});

function inFreshEngine(features: readonly Feature[], seed: readonly string[], writes: boolean) {
  return new Promise<Record<string, Answer>>((resolve, reject) => {
    const worker = new Worker(WORKER, {
      eval: true,
      workerData: { engine: engineUrl, run: runFamily.toString(), features, seed, writes },
    });
    worker.once("message", (answers: Record<string, Answer>) => {
      resolve(answers);
      void worker.terminate();
    });
    worker.once("error", reject);
  });
}

describe("every SQL feature as the first statement", () => {
  it.concurrent.each(families)("answers %s in a new engine as in a running one", async (family) => {
    const features = supported.filter(({ id }) => familyOf(id) === family);
    const writes = WRITES.includes(family);
    const seed = writes ? WRITE_SEED : READ_SEED;
    const running = await runFamily(MinnowDatabase, MemoryBackend, features, seed, writes);
    await new Promise((resolve) => setTimeout(resolve, 5));
    const again = await runFamily(MinnowDatabase, MemoryBackend, features, seed, writes);
    const fresh = await inFreshEngine(features, seed, writes);
    expect(Object.keys(fresh).sort()).toEqual(features.map(({ id }) => id).sort());
    for (const { id } of features) {
      const expected = running[id];
      // The clock and random functions answer anew each time: compare the shape alone.
      const stable = JSON.stringify(expected) === JSON.stringify(again[id]);
      if (stable) expect(fresh[id], id).toEqual(expected);
      else {
        expect(fresh[id]?.columns, id).toEqual(expected?.columns);
        expect(fresh[id]?.rows.length, id).toBe(expected?.rows.length);
      }
    }
  });
});

/** Statements whose code few applications reach, one per part of the engine. */
const RARE = {
  window:
    "SELECT id, NTILE(3) OVER (ORDER BY id) AS n, SUM(total) OVER (ORDER BY id ROWS BETWEEN 2 PRECEDING AND CURRENT ROW) AS s FROM items ORDER BY id",
  regex:
    "SELECT id, REGEXP_REPLACE(label, '[0-9]+', '#') AS r FROM items WHERE label ~ '^item [1-3]$' ORDER BY id",
  recursive:
    "WITH RECURSIVE t(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM t WHERE n < 5) SELECT SUM(n) AS s FROM t",
  percentile: "SELECT PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY total) AS p FROM items",
  json: "SELECT id, (doc -> 'tags' ->> 0) AS tag FROM items WHERE doc @> '{\"kind\":\"a\"}' ORDER BY id",
} as const;

async function openItems(): Promise<MinnowDatabase> {
  const backend = new MemoryBackend();
  const first = await MinnowDatabase.open({ backend });
  await first.execute(
    "CREATE TABLE items (id INTEGER PRIMARY KEY, label TEXT, total DOUBLE PRECISION, doc JSONB)",
  );
  await first.execute(
    `INSERT INTO items SELECT i, 'item ' || i, i * 1.5, CASE WHEN i % 2 = 0 THEN '{"kind":"a","tags":["even"]}'::jsonb ELSE '{"kind":"b"}'::jsonb END FROM generate_series(1, 10) AS g(i)`,
  );
  await first.close();
  return MinnowDatabase.open({ backend });
}

describe("rarely used features at awkward moments", () => {
  it.each(Object.entries(RARE))(
    "keeps a transaction's own view when %s runs first inside it",
    async (_name, sql) => {
      const database = await openItems();
      const before = (await database.query(sql)).rows();
      await database.close();
      const other = await openItems();
      await expect(
        other.transaction(async (tx) => {
          const pending = tx.execute("DELETE FROM items WHERE id > 2");
          const inside = tx.query(sql);
          await pending;
          const changed = (await inside).rows();
          if (!sql.includes("RECURSIVE")) expect(changed).not.toEqual(before);
          // Readers outside see the committed rows for as long as the transaction is open.
          expect((await other.query(sql)).rows()).toEqual(before);
          throw new Error("undo");
        }),
      ).rejects.toThrow("undo");
      expect((await other.query(sql)).rows()).toEqual(before);
      await other.close();
    },
  );

  it.each(Object.entries(RARE))(
    "stops %s with the caller's reason when it is aborted, and answers it afterwards",
    async (_name, sql) => {
      const database = await openItems();
      const reason = new Error("left the screen");
      const early = new AbortController();
      early.abort(reason);
      await expect(database.query(sql, [], { signal: early.signal })).rejects.toBe(reason);
      const late = new AbortController();
      const flying = database.query(sql, [], { signal: late.signal }).then(
        (result) => result.rows().length,
        (error: unknown) => error,
      );
      late.abort(reason);
      const outcome = await flying;
      if (typeof outcome !== "number") expect(outcome).toBe(reason);
      expect((await database.query(sql)).rows().length).toBeGreaterThan(0);
      await database.close();
    },
  );

  it("closes while rarely used statements are on their way, and loses no acknowledged write", async () => {
    const backend = new MemoryBackend();
    const database = await MinnowDatabase.open({ backend });
    await database.execute(
      "CREATE TABLE items (id INTEGER PRIMARY KEY, label TEXT, total REAL, doc JSONB)",
    );
    await database.execute("INSERT INTO items VALUES (1, 'item 1', 1, '{}')");
    const flying = Promise.allSettled(Object.values(RARE).map((sql) => database.query(sql)));
    await database.close();
    await flying;
    const again = await MinnowDatabase.open({ backend });
    expect((await again.query("SELECT id, label FROM items")).rows()).toEqual([
      { id: 1, label: "item 1" },
    ]);
    await again.close();
  });

  it.each(Object.entries(RARE).filter(([name]) => name !== "recursive"))(
    "keeps a live query over %s current from its first answer on",
    async (_name, sql) => {
      const database = await openItems();
      const store = database.liveQuery(sql);
      const settled = async (check: () => boolean): Promise<void> => {
        for (let turn = 0; turn < 400 && !check(); turn += 1)
          await new Promise((resolve) => setTimeout(resolve, 5));
        expect(check()).toBe(true);
      };
      const stop = store.subscribe(() => undefined);
      await settled(() => store.getSnapshot().status === "ready");
      expect(store.getSnapshot().rows).toEqual((await database.query(sql)).rows());
      await database.execute("DELETE FROM items WHERE id IN (2, 3, 4, 9)");
      const expected = JSON.stringify((await database.query(sql)).rows());
      await settled(() => JSON.stringify(store.getSnapshot().rows) === expected);
      stop();
      await store.close();
      await database.close();
    },
  );

  it("reports a rare statement's own error, not one about loading it", async () => {
    const database = await openItems();
    for (const [sql, says] of [
      ["SELECT 'a' ~ '('", /regular expression|regex|parenthes/iu],
      ["SELECT NTILE(0) OVER (ORDER BY id) FROM items", /ntile/iu],
      ["SELECT PERCENTILE_CONT(2) WITHIN GROUP (ORDER BY total) FROM items", /percentile/iu],
    ] as const) {
      await expect(database.query(sql)).rejects.toThrow(says);
      await expect(database.query(sql)).rejects.toThrow(says);
    }
    expect((await database.query("SELECT COUNT(*) AS n FROM items")).rows()).toEqual([{ n: 10 }]);
    await database.close();
  });
});
