/**
 * Pins the package download budget and the promise that an application ships only what it uses:
 * the store it opens, and on a page that hosts the engine in a worker, none of the engine. Each can
 * regress silently through a barrel export, a re-export routed through a heavy module, a stray
 * side effect, or a static adapter import.
 *
 * Bundles the built package the way an application's bundler would — so like the playground
 * declaration suite, it reads `dist/` and expects it to be current (`tsc -b`, which every
 * checked pipeline runs before vitest).
 *
 * The probes are string literals that survive bundling: the OPFS store's BroadcastChannel
 * prefix and the IndexedDB store's key-partition prefix, each found nowhere else in the
 * package, and the SQL tokenizer's own refusal for an unterminated dollar-quoted string.
 */
import { readFileSync } from "node:fs";
import { join } from "node:path";
import { constants, gzipSync } from "node:zlib";
import { build } from "esbuild";
import { describe, expect, it } from "vitest";

const OPFS_MARKER = "minnowdb-store:";
const IDB_MARKER = "unique-key-base-part";
const CLIENT_MARKER = "Database client is closed";
const KEYED_LIVE_MARKER = "Live query window maxRows must be a positive whole number";
const TYPED_TABLE_MARKER = "Upsert requires a unique key:";
const DATABASE_MARKER = "A database cannot queue more than";
const SQL_COMPILER_MARKER = "Unterminated dollar-quoted string";
/** The parser, planner, optimizer, function tables, executors, and engine. */
const SQL_ENGINE_MODULES =
  /\/engine\/(query|optimizer|sql-functions|sql-semantics|sql-regex|vector|database|schema-expressions)\.js$/u;

// Each budget is the current measurement plus a little headroom; a change that moves one updates
// the measurement beside it, and the history lives in git.

// Against main f452eb82, the shared frame parser adds 3,353 raw bytes per engine entry:
// query.js +3,149, frame-offsets.js +158, query-identity.js +46. No next/ or test input is
// reachable (library-size-audit.mts). Exact literals, signed/rounded offsets and bound
// validation share the R19 parser with typed compilation; client output is unchanged.
// Explicit caps over main: raw +3.25 KiB, gzip +1.25 KiB; isolation assertions stay unchanged.
// Everything the main entry exports, bundled: the in-thread engine.
// JSON_TABLE declared-column metadata: 1,172,659 raw / 351,184 gzip bytes. An exact
// query.js-only counterfactual against 9692edb3 is 1,172,208 / 351,066 (+451 / +118).
// Raise this raw cap once by 512 bytes; keep the gzip cap and isolation checks.
// Timestamp source/precision admission adds 326 raw / 148 gzip bytes: 1,172,985 / 351,332.
// Only typed compilation records source; normal shipped SQL precision is unchanged. Caps stay.
// Native-only interval/series provenance over eef0ee76: 1,173,499 raw / 351,512 gzip
// (+514 / +180). Raise raw once by 512 and gzip by 256; isolation assertions stay.
// Native DATE_PART provenance over cb0d82a6: 1,173,747 raw / 351,607 gzip (+248 / +95).
// Raise raw once by 256 bytes; gzip and every isolation assertion still fit.
// Native JSON call provenance over d0562725: 1,174,365 raw / 351,800 gzip (+618 / +193).
// Raise raw once by 768 and gzip by 128; private rebuild/test inputs remain unreachable.
// Native JSON aggregate/record provenance: 1,175,197 raw / 352,090 gzip bytes.
// Raise raw once by 1,024 and gzip by 256; private rebuild/test inputs stay excluded.
// Reviewed field identity/provenance: 1,176,394 raw / 352,610 gzip (+1,197 / +520).
// Raise raw once by 1,280 and gzip by 640; all added bytes are shared parser/optimizer.
// Catalog/type/identifier/CTE provenance over b091f51d: 1,178,390 raw / 353,405 gzip.
// Audit attributes +2,062 raw to shared query/identifier/catalog source modules only.
// Raise raw once by 2KiB, gzip by 768 bytes; all private-input/isolation checks stay.
// Native ALWAYS identity / DEFAULT provenance: 1,179,056 raw bytes. Raise raw cap once
// by 512 bytes and gzip by 128 (353,621 gzip); private-input/isolation caps stay.
// Exact native FK provenance / schema-action comparison: 1,179,776 raw / 353,876 gzip.
// Raise raw once by 512 and gzip by 256; client/private-input isolation stays unchanged.
// Native display-label provenance (PostgreSQL duplicate labels): 1,179,975 raw / 353,974 gzip.
// Raise raw once by 512 and gzip by 128; private-input isolation stays unchanged.
// Copy-meter hooks for metered native trigger preparation (inert in this engine), including
// grouping-set metering and linear-time integer and datetime typing: 1,182,025 raw / 354,678 gzip. Raise raw
// once by 1.75 KiB and gzip by 768.
// #63 PostgreSQL SQLSTATE parity in the shared front end (rewrite and negation side tables, NOT
// BETWEEN as PostgreSQL writes it): rebased on 6e73cd77 its round 4 measured 1,182,347 raw (139
// over), round 5 1,182,427. Raise raw once by 512; gzip and isolation caps stay. Round 7 (the
// EXISTS probe mark, numeric rewrite marks, one fold copy fewer): 1,182,404 raw / 354,812 gzip,
// within both caps. Round 8 (the probe mark copied through a derived table, and the variable
// mark on a pushed-down definition): 1,182,482 raw / 354,814 gzip, within both caps. Round 9
// (one mark-preserving substitute helper, scope marks apart from forms, every rebuild keeping
// side-table data): 1,182,329 raw / 354,816 gzip, at the gzip cap; no cap changes. Round 10
// (the outer/variable scope marks removed, IN lists over columns back to main's rule):
// 1,182,386 raw / 354,803 gzip.
// #99 PostgreSQL's prefix minus and trailing point (next/-only branches in the shared parser
// and tokenizer, one shared prefix-minus predicate): 1,182,782 raw / 354,937 gzip, +379 / +129
// over main 30caa9b6, all of it query.js. Raise raw once by 512 and gzip by 256; isolation stays.
// #109 one seam for engine-made names (minted-names.js keeps 0.x's spellings in one table; query.js
// and optimizer.js route through it; next/'s tokenizer refuses NUL): 1,185,026 raw / 355,654 gzip,
// +2,244 / +717 over main 4b4e6462. Raise raw once by 2.25 KiB and gzip by 768; isolation stays.
// #110 escape strings read as PostgreSQL does under next/ (engine/escape-strings.js, the one
// decoder, and its tokenizer branches in query.js): 1,189,835 raw / 357,544 gzip, +4,473 / +1,733
// over main 20db82c5. Raise raw once by 4.25 KiB and gzip by 1.75 KiB; isolation stays.
// #118 string constants continued across a newline under next/ (quoteContinuation in
// escape-strings.js and its tokenizer calls in query.js, then the quote-continuation.js leaf),
// measured at each of its commits on main ea9ab8b6: at most 1,190,298 raw (the head, +429) /
// 357,706 gzip (after the UESCAPE-clause fix, +168). Raise raw once by 512 and gzip by 256;
// isolation stays.
// DEFAULT_OUTPUT_NAMES (PostgreSQL's FigureColname for unlabelled outputs under next/: the parser's
// figures in query.js, the scalar-subquery-of-* name and its minted alias): 1,194,302 raw /
// 358,954 gzip, +4,004 / +1,262 over main 3e38d59c. Raise raw once by 4 KiB and gzip by 1.25 KiB;
// isolation stays.
// #132 review fixes, +1.26 KB raw / +0.49 KB gzip in query.js (NATURAL over a `*`'s name,
// `t.b` vs "t.b", DISTINCT ON's dotted labels): 1,195,558 raw / 359,444 gzip. Second raise, lead ruling.
const COMPLETE_ENTRY_RAW_BUDGET = 1167.75 * 1024;
const COMPLETE_ENTRY_GZIP_BUDGET = 351.25 * 1024;
// The engine with the larger durable adapter, OPFS.
// JSON_TABLE metadata: 1,585,069 raw / 458,168 gzip bytes; counterfactual
// 1,584,618 / 458,049 (+451 / +119). Raw cap +512 once, gzip cap unchanged.
// Timestamp source/precision admission: 1,585,395 / 458,305 (+326 raw / +137 gzip); caps stay.
// Interval/series provenance: 1,585,909 raw / 458,456 gzip (+514 / +151).
// Raise raw once by 512; the gzip cap still fits.
// DATE_PART provenance: 1,586,157 raw / 458,542 gzip (+248 / +86).
// Raise raw once by 256 and gzip by 128; no private rebuild/test input is reachable.
// Native JSON call provenance: 1,586,775 raw / 458,753 gzip (+618 / +211).
// Raise raw once by 768 and gzip by 256; isolation assertions stay unchanged.
// Aggregate/record provenance: 1,587,607 raw / 459,089 gzip. Raw +1,024, gzip +256 once.
// Reviewed record identity: 1,588,804 raw / 459,592 gzip (+1,197 / +503).
// Raise raw once by 1,280 and gzip by 640; private rebuild/test inputs remain excluded.
// Final catalog provenance: 1,590,805 raw / 460,396 gzip bytes.
// Raise raw once by 2KiB and gzip by 768; no next/ or test input ships.
// Native ALWAYS identity / DEFAULT provenance: 1,591,482 raw bytes. Raw cap +512 once;
// gzip cap +128 once (460,583 gzip); private-input/isolation checks stay.
// Exact native FK provenance / schema-action comparison: 1,592,207 raw / 460,862 gzip.
// Raise raw once by 512 and gzip by 256; no next/ or test input is reachable.
// Native display-label provenance (PostgreSQL duplicate labels): 1,592,412 raw / 460,959 gzip.
// Raise raw once by 512 and gzip by 128; no next/ or test input is reachable.
// Copy-meter hooks and linear typing: 1,594,462 raw / 461,614 gzip. Raise raw once by 1.75 KiB, gzip by 768.
// #63 SQLSTATE parity: round 4 rebased on 6e73cd77 1,594,786 raw (162 over), round 5
// 1,594,866. Raise raw once by 512; gzip stays.
// #99 prefix minus and trailing point: 1,595,225 raw / 461,837 gzip (+382 / +109 over 30caa9b6).
// Raise raw once by 512 and gzip by 256; no next/ or test input is reachable.
// #109 one seam for engine-made names: 1,597,469 raw / 462,558 gzip (+2,244 / +721 over
// 4b4e6462). Raise raw once by 2.25 KiB and gzip by 768; no next/ or test input is reachable.
// #110 escape strings: 1,602,278 raw / 464,449 gzip (+4,473 / +1,784 over 20db82c5). Raise raw
// once by 4.25 KiB and gzip by 1.75 KiB; no next/ or test input is reachable.
// #111 foreign-key support kinds in the shared name leaf: 1,602,312 raw / 464,482 gzip (+34 / +33
// over a1068192). Raise raw once by 256; gzip stays; no next/ or test input is reachable.
// #118 constants continued across a newline: at most 1,602,741 raw (the head, +429 over ea9ab8b6)
// / 464,647 gzip (after the UESCAPE-clause fix, +165; the head's 464,619 fits). Raise raw once by
// 256 and gzip by 256; no next/ or test input is reachable.
// DEFAULT_OUTPUT_NAMES: 1,606,730 raw / 465,930 gzip (+3,989 / +1,311 over 3e38d59c). Raise raw
// once by 4 KiB and gzip by 1.25 KiB; no next/ or test input is reachable.
// #132 review fixes, +1.26 KB raw / +0.49 KB gzip in query.js (NATURAL over a `*`'s name,
// `t.b` vs "t.b", DISTINCT ON's dotted labels): 1,607,986 raw / 466,416 gzip. Second raise, lead ruling.
const ENGINE_WITH_OPFS_RAW_BUDGET = 1570.5 * 1024;
const ENGINE_WITH_OPFS_GZIP_BUDGET = 455.75 * 1024;
// The IndexedDB-only worker entry: the whole engine, the host, and one adapter, bundled without
// code splitting the way Vite's default iife worker format does.
// JSON_TABLE metadata: 1,581,102 raw / 455,735 gzip bytes; counterfactual
// 1,580,651 / 455,607 (+451 / +128). Raw cap +512 once, gzip cap unchanged.
// Timestamp source/precision admission: 1,581,428 / 455,871 (+326 raw / +136 gzip).
// This exceeds the old raw cap by 116 bytes: raise it once by 512; keep the gzip cap.
// Interval/series provenance: 1,581,942 raw / 456,043 gzip (+514 / +172).
// Raise raw once by 512 and gzip by 256; worker/client isolation stays.
// Native JSON call provenance: 1,582,808 raw / 456,328 gzip (+618 / +174).
// Raise raw once by 512 and gzip by 256; the client entry changes by zero bytes.
// Aggregate/record provenance: 1,583,642 raw / 456,615 gzip. Raw +1,024, gzip +256 once.
// The standalone client is byte-identical; isolation assertions stay unchanged.
// Reviewed record identity: 1,584,839 raw / 457,039 gzip (+1,197 / +424).
// Raise raw once by 1,280 and gzip by 512; standalone client and isolation checks stay.
// Final catalog provenance: 1,586,840 raw / 457,772 gzip bytes.
// Raise raw once by 2KiB, gzip by 768; standalone client stays byte-identical.
// Native ALWAYS identity / DEFAULT provenance: 1,587,517 raw bytes. Raw cap +512 once;
// gzip, standalone client and all isolation assertions stay unchanged.
// Exact native FK provenance / schema-action comparison: 1,588,242 raw / 458,212 gzip.
// Raise raw once by 768 and gzip by 128; standalone client and isolation caps stay.
// Copy-meter hooks and linear typing: 1,590,462 raw bytes. Raise raw once by 2 KiB.
// Set-operation ordinals resolve against the first leaf query (shared front end): 1,590,599 raw
// bytes. Raise raw once by 512; gzip, standalone client and isolation caps stay.
// #99 prefix minus and trailing point: 1,591,226 raw (+383 over 30caa9b6). Raise raw once by 512.
// #109 one seam for engine-made names: 1,593,478 raw (+2,252 over 4b4e6462). Raise raw once by
// 2.25 KiB.
// #110 escape strings: 1,598,287 raw (+4,473 over 20db82c5, which had 42 bytes left). Raise raw
// once by 4.5 KiB.
// #118 constants continued across a newline: at most 1,598,750 raw (the head, +429 over
// ea9ab8b6). Raise raw once by 512.
// DEFAULT_OUTPUT_NAMES: 1,602,759 raw (+4,009 over 3e38d59c). Raise raw once by 4 KiB.
// #132 review fixes, +1.26 KB raw / +0.49 KB gzip in query.js (NATURAL over a `*`'s name,
// `t.b` vs "t.b", DISTINCT ON's dotted labels): 1,604,021 raw / 463,864 gzip. Second raise, lead ruling.
const INDEXEDDB_WORKER_RAW_BUDGET = 1566.75 * 1024;
// Native trigger-name folding: 1,587,617 raw / 457,994 gzip bytes (+100 / +28).
// The old gzip cap is exceeded by 10 bytes. Raise once by 128; raw and isolation caps stay.
// Bounded boolean regex (3dc95943): 1,588,261 raw / 458,253 gzip bytes with the
// official Node 24.22.2 compressor, matching CI 44044406507 (13 bytes over the old cap).
// Raise once by the existing 128-byte budget step; raw, sibling and isolation caps stay.
// Copy-meter hooks and linear typing: 459,029 gzip bytes (the test's own build). Raise gzip once by 896 bytes.
// #99 prefix minus and trailing point: 459,295 gzip (+113 over 30caa9b6). Raise gzip once by 256.
// #109 one seam for engine-made names: 460,080 gzip (+785 over 4b4e6462). Raise gzip once by 768.
// #110 escape strings: 461,897 gzip (+1,689 over 20db82c5). Raise gzip once by 1.75 KiB.
// #118 constants continued across a newline: at most 462,104 gzip (after the UESCAPE-clause fix,
// +149 over ea9ab8b6; the head's 462,080 is exactly the old cap). Raise gzip once by 256.
// DEFAULT_OUTPUT_NAMES: 463,385 gzip (+1,305 over 3e38d59c). Raise gzip once by 1.25 KiB.
const INDEXEDDB_WORKER_GZIP_BUDGET = 453.25 * 1024;
// What a page that hosts the engine in a worker ships on the main thread: the client, the schema
// DSL and error classes, the Kysely dialect and live queries, and the React hooks, with `kysely`
// and `react` left to the application. 105.9 KiB raw / 31.6 KiB gzip.
const MAIN_THREAD_RAW_BUDGET = 107 * 1024;
const MAIN_THREAD_GZIP_BUDGET = 32 * 1024;
// The schema DSL and the error classes, taken from the main entry. 32.5 KiB raw / 10.3 KiB gzip.
const SCHEMA_DSL_RAW_BUDGET = 33 * 1024;
const SCHEMA_DSL_GZIP_BUDGET = 11 * 1024;
// The standalone live entry. 9.0 KiB gzip.
const LIVE_ENTRY_GZIP_BUDGET = 10 * 1024;

/** A worker-hosted application's main-thread imports: declare, catch, and query. */
const MAIN_THREAD_APPLICATION = `
  import { MinnowDatabaseClient } from "@minnowdb/core/client";
  import {
    column, schema, table, DatabaseReadBacklogError, LiveQueryLimitError,
    MaintenanceBacklogError, SqlCompileError, UniqueConstraintError, UnknownTableError,
  } from "@minnowdb/core";
  import {
    MinnowDialect, createKyselyLiveQueries, jsonArrayFrom, jsonBuildObject, jsonObjectFrom,
  } from "@minnowdb/kysely";
  import { useLiveQuery, useSuspenseLiveQuery } from "@minnowdb/react";
  console.log(
    MinnowDatabaseClient, column, schema, table, DatabaseReadBacklogError, LiveQueryLimitError,
    MaintenanceBacklogError, SqlCompileError, UniqueConstraintError, UnknownTableError,
    MinnowDialect, createKyselyLiveQueries, jsonArrayFrom, jsonBuildObject, jsonObjectFrom,
    useLiveQuery, useSuspenseLiveQuery,
  );
`;
const SCHEMA_DSL_AND_ERRORS = `
  export {
    column, schema, table, view, DatabaseReadBacklogError, LiveQueryLimitError,
    MaintenanceBacklogError, SqlCompileError, UniqueConstraintError, UnknownTableError,
  } from "@minnowdb/core";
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
  // Inputs that contribute bytes; a module whose every statement was shaken away is not shipped.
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

describe("core packaging", () => {
  it("keeps the complete main entry below its download budget", async () => {
    const { rawBytes, gzipBytes } = await measure("main-entry", { entryPoint: "@minnowdb/core" });

    expect(rawBytes, "complete main entry raw bytes").toBeLessThanOrEqual(
      COMPLETE_ENTRY_RAW_BUDGET,
    );
    expect(gzipBytes, "complete main entry gzip bytes").toBeLessThanOrEqual(
      COMPLETE_ENTRY_GZIP_BUDGET,
    );
  });

  it("keeps a usable engine with the larger durable adapter below its download budget", async () => {
    const { rawBytes, gzipBytes } = await measure("durable-engine", {
      contents:
        'export { MinnowDatabase } from "@minnowdb/core"; ' +
        'export { OpfsBlockStore } from "@minnowdb/core/storage/opfs";',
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

    expect(inputs.filter((path) => SQL_ENGINE_MODULES.test(path))).toEqual([]);
    expect(text).not.toContain(SQL_COMPILER_MARKER);
    expect(text).not.toContain(DATABASE_MARKER);
    expect(rawBytes, "main-thread raw bytes").toBeLessThanOrEqual(MAIN_THREAD_RAW_BUDGET);
    expect(gzipBytes, "main-thread gzip bytes").toBeLessThanOrEqual(MAIN_THREAD_GZIP_BUDGET);
  });

  it("the schema DSL and error classes carry no SQL compiler, from either entry", async () => {
    const main = await measure("schema DSL", { contents: SCHEMA_DSL_AND_ERRORS });
    expect(main.inputs.filter((path) => SQL_ENGINE_MODULES.test(path))).toEqual([]);
    expect(main.text).not.toContain(SQL_COMPILER_MARKER);
    expect(main.rawBytes, "schema DSL raw bytes").toBeLessThanOrEqual(SCHEMA_DSL_RAW_BUDGET);
    expect(main.gzipBytes, "schema DSL gzip bytes").toBeLessThanOrEqual(SCHEMA_DSL_GZIP_BUDGET);

    const subpath = await measure("schema subpath", {
      contents: 'export { column, schema, table, view } from "@minnowdb/core/schema";',
    });
    expect(subpath.inputs.filter((path) => SQL_ENGINE_MODULES.test(path))).toEqual([]);
    expect(subpath.text).not.toContain(SQL_COMPILER_MARKER);

    // The probe itself: the engine does carry the tokenizer's refusal.
    const engine = await bundle(
      `import { MinnowDatabase } from "@minnowdb/core"; console.log(MinnowDatabase);`,
    );
    expect(engine).toContain(SQL_COMPILER_MARKER);
  });

  it("the engine alone carries no adapter", async () => {
    const output = await bundle(
      `import { MinnowDatabase } from "@minnowdb/core"; console.log(MinnowDatabase);`,
    );
    expect(output).not.toContain(OPFS_MARKER);
    expect(output).not.toContain(IDB_MARKER);
  });

  it("keeps optional client and typed-live APIs out of the complete main surface", async () => {
    const output = await bundle(`import * as core from "@minnowdb/core"; console.log(core);`);
    expect(output).not.toContain(CLIENT_MARKER);
    expect(output).not.toContain(KEYED_LIVE_MARKER);

    const live = await bundle(
      `import { KeyedLiveQuery } from "@minnowdb/core/live"; console.log(KeyedLiveQuery);`,
    );
    expect(live).toContain(KEYED_LIVE_MARKER);
  });

  it("keeps SQL evaluators out of the complete standalone live entry", async () => {
    const result = await build({
      entryPoints: ["@minnowdb/core/live"],
      absWorkingDir: repoRoot,
      bundle: true,
      write: false,
      minify: true,
      format: "esm",
      platform: "browser",
      target: "es2022",
      metafile: true,
    });
    const inputs = Object.keys(result.metafile.inputs);
    expect(
      inputs.some((file) => /engine\/(query|sql-functions|vector|database)\.js$/u.test(file)),
    ).toBe(false);
    const output = result.outputFiles[0];
    expect(output).toBeDefined();
    if (output === undefined) throw new Error("Missing live bundle");
    expect(
      gzipSync(output.contents, { level: constants.Z_BEST_COMPRESSION }).byteLength,
    ).toBeLessThanOrEqual(LIVE_ENTRY_GZIP_BUDGET);
  });

  it("keeps the optional typed-table renderer on the schema entry", async () => {
    const main = await bundle(`import * as core from "@minnowdb/core"; console.log(core);`);
    expect(main).not.toContain(TYPED_TABLE_MARKER);

    const schema = await bundle(
      `import { typedTable } from "@minnowdb/core/schema"; console.log(typedTable);`,
    );
    expect(schema).toContain(TYPED_TABLE_MARKER);
  });

  it("the standalone query tools carry no engine or adapter", async () => {
    const output = await bundle(
      `import { compileStatement } from "@minnowdb/core/query"; console.log(compileStatement);`,
    );
    expect(output).not.toContain(CLIENT_MARKER);
    expect(output).not.toContain(OPFS_MARKER);
    expect(output).not.toContain(IDB_MARKER);
  });

  it("the standalone schema DSL carries no database engine or adapter", async () => {
    const output = await bundle(
      `import { column, table } from "@minnowdb/core/schema"; console.log(column, table);`,
    );
    expect(output).not.toContain(DATABASE_MARKER);
    expect(output).not.toContain(CLIENT_MARKER);
    expect(output).not.toContain(OPFS_MARKER);
    expect(output).not.toContain(IDB_MARKER);
  });

  it("retains the worker's side-effect attachment through a bare package import", async () => {
    const output = await bundle('import "@minnowdb/core/worker";');

    // This protocol refusal is emitted by the attached host before initialization. An entry-point
    // build would survive even if package.json accidentally stopped marking worker.js as a side
    // effect; a consumer's bare import would not.
    expect(output).toContain("Database is not initialized: send init first");
  });

  it("retains each per-store worker's side-effect attachment through a bare import", async () => {
    for (const kind of ["indexeddb", "opfs", "memory"]) {
      const output = await bundle(`import "@minnowdb/core/worker/${kind}";`);
      expect(output, `@minnowdb/core/worker/${kind}`).toContain(
        "Database is not initialized: send init first",
      );
    }
  });

  it("each per-store worker entry bundles exactly its own adapter", async () => {
    // Bundled without splitting, as Vite's default iife worker format does: the dynamic imports
    // in the generic entry's store factory are inlined, so it carries every adapter …
    const generic = await bundle('import "@minnowdb/core/worker";');
    expect(generic).toContain(IDB_MARKER);
    expect(generic).toContain(OPFS_MARKER);

    // … and the per-store entries are the way to carry one.
    const indexedDb = await bundle('import "@minnowdb/core/worker/indexeddb";');
    expect(indexedDb).toContain(IDB_MARKER);
    expect(indexedDb).not.toContain(OPFS_MARKER);

    const opfs = await bundle('import "@minnowdb/core/worker/opfs";');
    expect(opfs).toContain(OPFS_MARKER);
    expect(opfs).not.toContain(IDB_MARKER);

    const memory = await bundle('import "@minnowdb/core/worker/memory";');
    expect(memory).not.toContain(IDB_MARKER);
    expect(memory).not.toContain(OPFS_MARKER);
  });

  it("an IndexedDB-only subpath does not pull the OPFS store", async () => {
    const output = await bundle(
      `import { IndexedDbBlockStore } from "@minnowdb/core/storage/indexeddb"; console.log(IndexedDbBlockStore);`,
    );
    expect(output).toContain(IDB_MARKER);
    expect(output).not.toContain(OPFS_MARKER);
  });

  it("an OPFS-only subpath does not pull the IndexedDB store", async () => {
    const output = await bundle(
      `import { OpfsBlockStore } from "@minnowdb/core/storage/opfs"; console.log(OpfsBlockStore);`,
    );
    expect(output).toContain(OPFS_MARKER);
    expect(output).not.toContain(IDB_MARKER);
  });

  it("keeps named imports from the complete storage barrel tree-shakable", async () => {
    const indexedDb = await bundle(
      `import { IndexedDbBlockStore } from "@minnowdb/core/storage"; console.log(IndexedDbBlockStore);`,
    );
    expect(indexedDb).toContain(IDB_MARKER);
    expect(indexedDb).not.toContain(OPFS_MARKER);

    const opfs = await bundle(
      `import { OpfsBlockStore } from "@minnowdb/core/storage"; console.log(OpfsBlockStore);`,
    );
    expect(opfs).toContain(OPFS_MARKER);
    expect(opfs).not.toContain(IDB_MARKER);
  });

  it("the worker entry splits every adapter into its own lazy chunk", async () => {
    const result = await build({
      entryPoints: ["@minnowdb/core/worker"],
      absWorkingDir: repoRoot,
      bundle: true,
      write: false,
      splitting: true,
      format: "esm",
      platform: "browser",
      target: "es2022",
      outdir: "tree-shaking-virtual-out",
      metafile: true,
      logLevel: "silent",
    });
    // The metafile marks dynamic-import targets as entry points too; the worker's own chunk is
    // the one whose entryPoint is the worker module.
    const outputs = result.metafile.outputs;
    const workerPath = Object.keys(outputs).find((path) =>
      outputs[path]?.entryPoint?.endsWith("dist/engine/worker.js"),
    );
    expect(workerPath).toBeDefined();
    // What the worker loads at startup is the transitive closure of its static import edges;
    // a fused adapter would appear there whether inlined or split into an eager chunk.
    const eager = new Set<string>();
    const walk = (path: string): void => {
      if (eager.has(path)) return;
      eager.add(path);
      for (const edge of outputs[path]?.imports ?? []) {
        if (edge.kind === "import-statement") walk(edge.path);
      }
    };
    walk(workerPath ?? "");
    const textOf = new Map(
      result.outputFiles.map((file) => {
        const relative = Object.keys(outputs).find((path) =>
          file.path.endsWith(path.replace(/^.*\//, "")),
        );
        return [relative ?? file.path, file.text] as const;
      }),
    );
    for (const path of eager) {
      expect(textOf.get(path), `an adapter loads eagerly with the worker (${path})`).not.toContain(
        OPFS_MARKER,
      );
      expect(textOf.get(path), `an adapter loads eagerly with the worker (${path})`).not.toContain(
        IDB_MARKER,
      );
    }
    // And every adapter still arrives — as its own lazily loaded chunk.
    const lazyText = [...textOf.entries()]
      .filter(([path]) => !eager.has(path))
      .map(([, text]) => text)
      .join("\n");
    expect(lazyText).toContain(OPFS_MARKER);
    expect(lazyText).toContain(IDB_MARKER);
  });

  it("no published entry point reaches the unreleased rebuild core (src/next)", async () => {
    const manifest = JSON.parse(
      readFileSync(join(repoRoot, "packages", "core", "package.json"), "utf8"),
    ) as { exports: Record<string, string | { default?: string }> };
    const entries = Object.keys(manifest.exports)
      .filter((subpath) => {
        const target = manifest.exports[subpath];
        return typeof target === "object" && target.default?.endsWith(".js") === true;
      })
      .map((subpath) => `@minnowdb/core${subpath.slice(1)}`);
    expect(entries.length).toBeGreaterThan(20);
    const result = await build({
      entryPoints: entries,
      absWorkingDir: repoRoot,
      bundle: true,
      write: false,
      splitting: true,
      format: "esm",
      platform: "browser",
      target: "es2022",
      outdir: "next-not-shipped-virtual-out",
      metafile: true,
      logLevel: "silent",
    });
    const inputs = Object.keys(result.metafile.inputs);
    expect(inputs.some((path) => path.includes("/dist/engine/"))).toBe(true);
    expect(inputs.filter((path) => path.includes("/dist/next/"))).toEqual([]);
  });
});
