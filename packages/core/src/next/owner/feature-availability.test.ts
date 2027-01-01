/**
 * Every supported SQL feature works right after a new engine has started, exactly as it works in one
 * that has run for a while. An application chooses its own first statements, so no family of features
 * may depend on another one having run before it, whatever the engine puts off until it is needed.
 * Each family runs in its own worker thread, which loads the engine's modules afresh and has run
 * only the statements that make the tables.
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

describe("every SQL feature right after the start", () => {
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
