/** On-disk PostgreSQL evidence shared by all engines and all samples of a cell. */
import { createHash } from "node:crypto";
import { closeSync, openSync, readSync, readFileSync, statSync } from "node:fs";
import path from "node:path";
import { DatabaseSync } from "node:sqlite";
import { fileURLToPath } from "node:url";
import {
  analyticsCells,
  analyticsDataset,
  principalRows,
  sqlFor,
} from "../browser-perf/catalogue.ts";
import type { PostgresField, PostgresRow } from "../browser-perf/postgres-reference.mts";

export const REFERENCE_DATASETS = ["S01", "W50K"] as const;
export const REFERENCE_PG_VERSION = "180003";

/** Qualify only the unfiltered full projection whose values the wide generator can prove. */
export function generatedReferenceLimit(sql: string): number | undefined {
  const limit = /^SELECT \* FROM events_wide LIMIT (\d+)$/i.exec(sql)?.[1];
  return limit === undefined ? undefined : Number(limit);
}

const fileHash = (file: string): string => {
  const buffer = Buffer.allocUnsafe(1 << 20);
  const sha = createHash("sha256");
  const fd = openSync(file, "r");
  try {
    for (let n = readSync(fd, buffer); n > 0; n = readSync(fd, buffer))
      sha.update(buffer.subarray(0, n));
    return sha.digest("hex");
  } finally {
    closeSync(fd);
  }
};

const hash = (value: unknown): string =>
  createHash("sha256").update(JSON.stringify(value)).digest("hex");
const sourceHash = (paths: readonly string[]): string =>
  hash(paths.map((file) => fileHash(fileURLToPath(new URL(`../../${file}`, import.meta.url)))));

export function referenceQueries(id: string): Map<string, { sql: string; ordered: boolean }> {
  if (!REFERENCE_DATASETS.some((name) => name === id))
    throw new Error(`${id}: no qualified PostgreSQL reference`);
  const dataset = analyticsDataset(id);
  return new Map(
    analyticsCells(dataset).map(({ query }) => [
      query.id,
      { sql: sqlFor(query, "minnow", principalRows(dataset)), ordered: query.ordered === true },
    ]),
  );
}

export function referenceKey(id: string): string {
  const queries = referenceQueries(id);
  const dataset = sourceHash([
    "apps/site/bench/benchmark.ts",
    "scripts/browser-perf/catalogue.ts",
    "scripts/browser-perf/dataset-counts.ts",
    "scripts/browser-perf/page/canonical.ts",
    "scripts/browser-perf/star-types.ts",
    "scripts/browser-perf/page/wide-data.ts",
  ]);
  const generator = sourceHash([
    "package-lock.json",
    "scripts/browser-perf/postgres-reference.mts",
    "scripts/lib/browser-perf-float.mts",
    "scripts/lib/browser-perf-reference-order.mts",
    "scripts/lib/browser-perf-reference-store.mts",
    "scripts/browser-perf-reference.mts",
  ]);
  return `${id}-pg${REFERENCE_PG_VERSION}-${hash({ dataset, queries: [...queries], generator })}`;
}

interface Manifest {
  readonly key: string;
  readonly bytes: number;
  readonly sha256: string;
}

export interface ReferenceOrder {
  readonly column: number;
  readonly descending: boolean;
  readonly nullsFirst: boolean;
}

export interface ReferenceQuery {
  readonly fields: readonly PostgresField[];
  readonly rows: number;
  readonly storedRows: number;
  readonly order: readonly ReferenceOrder[];
  readonly identity: readonly number[];
  readonly subset?: number;
}

export interface ReferenceRow {
  readonly values: PostgresRow;
  /** PG non-null input count, sum of absolute inputs, and (for nested windows) inherited error. */
  readonly float?: Readonly<
    Record<number, readonly [n: number, sum: string, inherited?: number, avg?: boolean]>
  >;
}

export const referenceSchema = `
  CREATE TABLE queries (id TEXT PRIMARY KEY, metadata TEXT NOT NULL) WITHOUT ROWID;
  CREATE TABLE answers (
    query TEXT NOT NULL, ordinal INTEGER NOT NULL, identity TEXT NOT NULL, payload TEXT NOT NULL,
    PRIMARY KEY (query, ordinal)
  ) WITHOUT ROWID;
  CREATE INDEX answer_identity ON answers (query, identity, ordinal);
`;

export function referenceManifest(directory: string, id: string): Manifest {
  const file = path.join(directory, `${id}.sqlite`);
  return { key: referenceKey(id), bytes: statSync(file).size, sha256: fileHash(file) };
}

export function openReferenceStore(directory: string, id: string): DatabaseSync {
  const expected = referenceKey(id);
  const manifest = JSON.parse(
    readFileSync(path.join(directory, `${id}.json`), "utf8"),
  ) as Partial<Manifest>;
  if (manifest.key !== expected) throw new Error(`${id}: stale PostgreSQL reference key`);
  const actual = referenceManifest(directory, id);
  if (actual.bytes !== manifest.bytes || actual.sha256 !== manifest.sha256)
    throw new Error(`${id}: incomplete or corrupt PostgreSQL reference`);
  const db = new DatabaseSync(path.join(directory, `${id}.sqlite`), { readOnly: true });
  db.exec("PRAGMA temp_store = FILE");
  return db;
}
