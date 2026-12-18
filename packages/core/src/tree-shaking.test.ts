/**
 * Pins the 1.0 package download budgets and the promise that an application ships only what it
 * uses: the storage backend it opens, and on a page that hosts the engine in a worker, none of
 * the SQL compiler or executor. Each can regress silently through a barrel export, a re-export
 * routed through a heavy module, a stray side effect, or a static adapter import.
 *
 * Bundles the built package the way an application's bundler would — so like the playground
 * declaration suite, it reads `dist/` and expects it to be current (`tsc -b`, which every
 * checked pipeline runs before vitest).
 */
import { readFileSync } from "node:fs";
import { join } from "node:path";
import { constants, gzipSync } from "node:zlib";
import { build } from "esbuild";
import { describe, expect, it } from "vitest";

const OPFS_MARKER = "OPFS refused to grow a file";
const IDB_MARKER = "Native fence read did not complete";
const CLIENT_MARKER = "The database client is closed";
const SQL_COMPILER_MARKER = "Unterminated dollar-quoted string";
// The client's error registry rebuilds SQL execution errors from exec/errors.js, an error-only
// module that carries no executor code.
const EXECUTOR_MODULES =
  /\/dist\/next\/(?:exec\/(?!frame-buffers\.js|errors\.js)|lower\/|write\/)/u;
const LEGACY_RUNTIME_MODULES =
  /\/dist\/(?:engine\/(?:database|client|worker|worker-host|live|typed-live)|storage\/(?:opfs|indexeddb|memory))\.js$/u;
const LEGACY_EVAL_MODULES =
  /\/dist\/engine\/(?:vector|sql-functions|sql-semantics|sql-regex)\.js$/u;

// Honest 1.0 download budgets (measured size + ~3% headroom).
const COMPLETE_ENTRY_RAW_BUDGET = 4080 * 1024;
const COMPLETE_ENTRY_GZIP_BUDGET = 1245 * 1024;
const ENGINE_WITH_OPFS_RAW_BUDGET = 4070 * 1024;
const ENGINE_WITH_OPFS_GZIP_BUDGET = 1240 * 1024;
const INDEXEDDB_WORKER_RAW_BUDGET = 3990 * 1024;
const INDEXEDDB_WORKER_GZIP_BUDGET = 1235 * 1024;
const MAIN_THREAD_RAW_BUDGET = 260 * 1024;
const MAIN_THREAD_GZIP_BUDGET = 80 * 1024;
const SCHEMA_DSL_RAW_BUDGET = 60 * 1024;
const SCHEMA_DSL_GZIP_BUDGET = 20 * 1024;
// The live entry carries the client error registry, which rebuilds every SQL and constraint error
// class across the port (measured 29,843 bytes gzip with them).
const LIVE_ENTRY_GZIP_BUDGET = 30 * 1024;

/** A worker-hosted 1.0 application's main-thread imports: connect, declare, catch, and query. */
const MAIN_THREAD_APPLICATION = `
  import {
    connectWorkerClient,
    MinnowDatabaseClient,
    MemoryAdmissionError,
    SessionLostError,
    DatabaseReplacedError,
    LegacyDataError,
  } from "@minnowdb/core/client";
  import { column, schema, table } from "@minnowdb/core/schema";
  import {
    MinnowDialect, createKyselyLiveQueries, jsonArrayFrom, jsonBuildObject, jsonObjectFrom,
  } from "@minnowdb/kysely";
  import { useLiveQuery, useSuspenseLiveQuery } from "@minnowdb/react";
  console.log(
    connectWorkerClient, MinnowDatabaseClient, MemoryAdmissionError, SessionLostError,
    DatabaseReplacedError, LegacyDataError, column, schema, table,
    MinnowDialect, createKyselyLiveQueries, jsonArrayFrom, jsonBuildObject, jsonObjectFrom,
    useLiveQuery, useSuspenseLiveQuery,
  );
`;

const SCHEMA_DSL = `
  export { column, schema, table, view } from "@minnowdb/core/schema";
`;

const repoRoot = join(import.meta.dirname, "..", "..", "..");

async function bundle(contents: string): Promise<string> {
  const result = await build({
    stdin: { contents, resolveDir: repoRoot },
    bundle: true,
    write: false,
    format: "esm",
    platform: "browser",
    target: "es2022",
    logLevel: "silent",
  });
  const output = result.outputFiles[0];
  if (output === undefined) throw new Error("esbuild produced no output");
  return output.text;
}

/**
 * A production build the way an application ships it: minified, without code splitting. Peer
 * dependencies named in `external` stay the application's own.
 */
async function measure(
  label: string,
  source: { entryPoint: string } | { contents: string },
  external: readonly string[] = [],
): Promise<{ rawBytes: number; gzipBytes: number; text: string; inputs: readonly string[] }> {
  const result = await build({
    ...("entryPoint" in source
      ? { entryPoints: [source.entryPoint], absWorkingDir: repoRoot }
      : { stdin: { contents: source.contents, resolveDir: repoRoot } }),
    bundle: true,
    write: false,
    minify: true,
    format: "esm",
    platform: "browser",
    target: "es2022",
    define: { "process.env.NODE_ENV": '"production"' },
    external: [...external],
    metafile: true,
    logLevel: "silent",
  });
  const output = result.outputFiles[0];
  if (output === undefined) throw new Error(`esbuild produced no ${label} output`);
  const inputs = Object.values(result.metafile.outputs).flatMap((meta) =>
    Object.entries(meta.inputs).flatMap(([path, input]) => (input.bytesInOutput > 0 ? [path] : [])),
  );
  return {
    rawBytes: output.contents.byteLength,
    gzipBytes: gzipSync(output.contents, { level: constants.Z_BEST_COMPRESSION }).byteLength,
    text: output.text,
    inputs,
  };
}

describe("core 1.0 packaging", () => {
  it("keeps the complete main entry below its download budget", async () => {
    const { rawBytes, gzipBytes } = await measure("main-entry", { entryPoint: "@minnowdb/core" });

    expect(rawBytes, "complete main entry raw bytes").toBeLessThanOrEqual(
      COMPLETE_ENTRY_RAW_BUDGET,
    );
    expect(gzipBytes, "complete main entry gzip bytes").toBeLessThanOrEqual(
      COMPLETE_ENTRY_GZIP_BUDGET,
    );
  });

  it("keeps a usable engine with the OPFS backend below its download budget", async () => {
    const { rawBytes, gzipBytes } = await measure("durable-engine", {
      contents:
        'export { MinnowDatabase } from "@minnowdb/core"; ' +
        'export { createOpfsBackend } from "@minnowdb/core/storage/opfs";',
    });

    expect(rawBytes, "engine plus OPFS raw bytes").toBeLessThanOrEqual(ENGINE_WITH_OPFS_RAW_BUDGET);
    expect(gzipBytes, "engine plus OPFS gzip bytes").toBeLessThanOrEqual(
      ENGINE_WITH_OPFS_GZIP_BUDGET,
    );
  });

  it("keeps the IndexedDB-only worker entry below its download budget", async () => {
    const { rawBytes, gzipBytes } = await measure("IndexedDB worker", {
      entryPoint: "@minnowdb/core/worker/indexeddb",
    });

    expect(rawBytes, "IndexedDB-only worker raw bytes").toBeLessThanOrEqual(
      INDEXEDDB_WORKER_RAW_BUDGET,
    );
    expect(gzipBytes, "IndexedDB-only worker gzip bytes").toBeLessThanOrEqual(
      INDEXEDDB_WORKER_GZIP_BUDGET,
    );
  });

  it("keeps a worker-hosted application's main thread free of the SQL engine", async () => {
    const { rawBytes, gzipBytes, text, inputs } = await measure(
      "main thread",
      { contents: MAIN_THREAD_APPLICATION },
      ["kysely", "react"],
    );

    expect(inputs.filter((path) => EXECUTOR_MODULES.test(path))).toEqual([]);
    expect(text).not.toContain(SQL_COMPILER_MARKER);
    expect(text).not.toContain(OPFS_MARKER);
    expect(text).not.toContain(IDB_MARKER);
    expect(rawBytes, "main-thread raw bytes").toBeLessThanOrEqual(MAIN_THREAD_RAW_BUDGET);
    expect(gzipBytes, "main-thread gzip bytes").toBeLessThanOrEqual(MAIN_THREAD_GZIP_BUDGET);
  });

  it("the schema DSL carries no SQL compiler or executor", async () => {
    const subpath = await measure("schema subpath", { contents: SCHEMA_DSL });
    expect(subpath.inputs.filter((path) => EXECUTOR_MODULES.test(path))).toEqual([]);
    expect(subpath.text).not.toContain(SQL_COMPILER_MARKER);
    expect(subpath.text).not.toContain(CLIENT_MARKER);
    expect(subpath.text).not.toContain(OPFS_MARKER);
    expect(subpath.text).not.toContain(IDB_MARKER);
    expect(subpath.rawBytes, "schema DSL raw bytes").toBeLessThanOrEqual(SCHEMA_DSL_RAW_BUDGET);
    expect(subpath.gzipBytes, "schema DSL gzip bytes").toBeLessThanOrEqual(SCHEMA_DSL_GZIP_BUDGET);

    // The probe itself: the engine does carry the tokenizer's refusal.
    const engine = await bundle(
      `import { MinnowDatabase } from "@minnowdb/core"; console.log(MinnowDatabase);`,
    );
    expect(engine).toContain(SQL_COMPILER_MARKER);
  });

  it("the engine alone carries no durable storage backend", async () => {
    const output = await bundle(
      `import { MinnowDatabase } from "@minnowdb/core"; console.log(MinnowDatabase);`,
    );
    expect(output).not.toContain(OPFS_MARKER);
    expect(output).not.toContain(IDB_MARKER);
  });

  it("keeps SQL evaluators out of the complete standalone live entry", async () => {
    const { gzipBytes, inputs, text } = await measure("live", {
      entryPoint: "@minnowdb/core/live",
    });
    expect(inputs.filter((path) => EXECUTOR_MODULES.test(path))).toEqual([]);
    expect(text).not.toContain(SQL_COMPILER_MARKER);
    expect(gzipBytes).toBeLessThanOrEqual(LIVE_ENTRY_GZIP_BUDGET);
  });

  it("the standalone query parser carries no executor or durable backend", async () => {
    const { text, inputs } = await measure("query", {
      contents: 'export { compileStatement } from "@minnowdb/core/query";',
    });
    expect(inputs.filter((path) => EXECUTOR_MODULES.test(path))).toEqual([]);
    expect(text).not.toContain(CLIENT_MARKER);
    expect(text).not.toContain(OPFS_MARKER);
    expect(text).not.toContain(IDB_MARKER);
  });

  it("each per-store worker entry bundles only its own storage backend", async () => {
    const auto = await bundle('import * as w from "@minnowdb/core/worker/auto"; console.log(w);');
    expect(auto).toContain(IDB_MARKER);
    expect(auto).toContain(OPFS_MARKER);

    const indexedDb = await bundle(
      'import * as w from "@minnowdb/core/worker/indexeddb"; console.log(w);',
    );
    expect(indexedDb).toContain(IDB_MARKER);
    expect(indexedDb).not.toContain(OPFS_MARKER);

    const opfs = await bundle('import * as w from "@minnowdb/core/worker/opfs"; console.log(w);');
    expect(opfs).toContain(OPFS_MARKER);
    expect(opfs).not.toContain(IDB_MARKER);

    const memory = await bundle(
      'import * as w from "@minnowdb/core/worker/memory"; console.log(w);',
    );
    expect(memory).not.toContain(IDB_MARKER);
    expect(memory).not.toContain(OPFS_MARKER);
  });

  it("an IndexedDB-only storage subpath does not pull the OPFS backend", async () => {
    const output = await bundle(
      'import { createIndexedDbBackend } from "@minnowdb/core/storage/indexeddb"; console.log(createIndexedDbBackend);',
    );
    expect(output).toContain(IDB_MARKER);
    expect(output).not.toContain(OPFS_MARKER);
  });

  it("an OPFS-only storage subpath does not pull the IndexedDB backend", async () => {
    const output = await bundle(
      'import { createOpfsBackend } from "@minnowdb/core/storage/opfs"; console.log(createOpfsBackend);',
    );
    expect(output).toContain(OPFS_MARKER);
    expect(output).not.toContain(IDB_MARKER);
  });

  it("no published 1.0 entry point pulls dead 0.x runtime or 0.x storage adapters", async () => {
    const manifest = JSON.parse(
      readFileSync(join(repoRoot, "packages", "core", "package.json"), "utf8"),
    ) as { exports: Record<string, string | { default?: string }> };
    const entries = Object.keys(manifest.exports)
      .filter((subpath) => {
        const target = manifest.exports[subpath];
        return typeof target === "object" && target.default?.endsWith(".js") === true;
      })
      .map((subpath) => `@minnowdb/core${subpath.slice(1)}`);
    expect(entries.length).toBeGreaterThanOrEqual(18);
    const result = await build({
      entryPoints: entries,
      absWorkingDir: repoRoot,
      bundle: true,
      write: false,
      splitting: true,
      format: "esm",
      platform: "browser",
      target: "es2022",
      outdir: "v1-runtime-isolation-virtual-out",
      metafile: true,
      logLevel: "silent",
    });
    const inputs = Object.keys(result.metafile.inputs);
    expect(inputs.some((path) => path.includes("/dist/next/"))).toBe(true);
    expect(inputs.filter((path) => LEGACY_RUNTIME_MODULES.test(path))).toEqual([]);

    // Non-`./query` 1.0 entries also stay free of 0.x scalar/vector evaluators.
    const runtimeEntries = entries.filter((entry) => entry !== "@minnowdb/core/query");
    const runtimeBuild = await build({
      entryPoints: runtimeEntries,
      absWorkingDir: repoRoot,
      bundle: true,
      write: false,
      splitting: true,
      format: "esm",
      platform: "browser",
      target: "es2022",
      outdir: "v1-eval-isolation-virtual-out",
      metafile: true,
      logLevel: "silent",
    });
    const shippedRuntimeInputs = Object.values(runtimeBuild.metafile.outputs).flatMap((meta) =>
      Object.entries(meta.inputs).flatMap(([path, input]) =>
        input.bytesInOutput > 0 ? [path] : [],
      ),
    );
    expect(shippedRuntimeInputs.filter((path) => LEGACY_EVAL_MODULES.test(path))).toEqual([]);
  });
});
