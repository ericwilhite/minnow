import { createHash } from "node:crypto";
import type { DatabaseSync } from "node:sqlite";
import type { AnalyticsCell } from "../browser-perf/catalogue.ts";
import { canonicalValue, WrongResult } from "../browser-perf/page/canonical.ts";
import { wideSpec, wideValue } from "../browser-perf/page/wide-data.ts";
import type { MeasuredSample, MeasuredValue } from "../browser-perf/protocol.ts";
import { referenceValueCheck } from "./browser-perf-comparison.mts";
import { floatBound } from "./browser-perf-float.mts";
import type { ReferenceQuery, ReferenceRow } from "./browser-perf-reference-store.mts";

const floatLimit = (row: ReferenceRow, column: number): number => {
  const input = row.float?.[column];
  return input === undefined
    ? 0
    : floatBound(input[0], Number(input[1]), input[3]) + (input[2] ?? 0);
};

type Endpoint = readonly [rounded: number, residual: number];

function endpoint(center: number, change: number): Endpoint {
  // TwoSum: keep the bits lost by adding a small radius to a large key. Otherwise two
  // disjoint intervals can round to the same endpoint and incorrectly permit an exchange.
  const rounded = center + change;
  if (!Number.isFinite(rounded)) throw new Error("Nonfinite float8 order endpoint");
  const virtual = rounded - center;
  return [rounded, center - (rounded - virtual) + (change - virtual)];
}

const above = ([a, da]: Endpoint, [b, db]: Endpoint): boolean => a > b || (a === b && da > db);

function compare<T extends number | bigint>(a: T, b: T): number {
  return a < b ? -1 : a > b ? 1 : 0;
}

function decimalOrder(a: string, b: string): number {
  const left = /^.:(-?\d+)(?:e(-?\d+))?$/.exec(a);
  const right = /^.:(-?\d+)(?:e(-?\d+))?$/.exec(b);
  if (left?.[1] === undefined || right?.[1] === undefined)
    throw new WrongResult("unsupported exact PostgreSQL order value");
  const ae = Number(left[2] ?? 0);
  const be = Number(right[2] ?? 0);
  const scale = Math.min(ae, be);
  return compare(
    BigInt(left[1]) * 10n ** BigInt(ae - scale),
    BigInt(right[1]) * 10n ** BigInt(be - scale),
  );
}

function compareOrder(
  meta: ReferenceQuery,
  a: readonly MeasuredValue[],
  b: readonly MeasuredValue[],
  omitted?: ReferenceRow,
): number {
  for (const { column, descending, nullsFirst } of meta.order) {
    const x = a[column];
    const y = b[column];
    if (x === undefined || y === undefined) throw new WrongResult("missing PostgreSQL order value");
    if (x === null || y === null) {
      if (x === y) continue;
      return (x === null) === (nullsFirst ?? descending) ? -1 : 1;
    }
    const direction = descending ? -1 : 1;
    let order: number;
    switch (meta.fields[column]?.oid) {
      case 20:
      case 21:
      case 23:
        order = compare(BigInt(String(x)), BigInt(String(y)));
        break;
      case 25:
        order = Buffer.compare(Buffer.from(String(x)), Buffer.from(String(y)));
        break;
      case 16:
        order = compare(Number(x === true || x === "t"), Number(y === true || y === "t"));
        break;
      case 701: {
        // For cutoff membership, compare the omitted row's worst legal key with the
        // measured boundary. Keep sub-ULP differences when an endpoint rounds to it.
        const left = endpoint(
          Number(x) * direction,
          omitted === undefined ? 0 : floatLimit(omitted, column),
        );
        const right = endpoint(Number(y) * direction, 0);
        order = above(left, right) ? 1 : above(right, left) ? -1 : 0;
        if (order !== 0) return order;
        continue;
      }
      case 1700:
        order = decimalOrder(canonicalValue(x, "decimal"), canonicalValue(y, "decimal"));
        break;
      case 1082:
      case 1114:
      case 1184:
        order = decimalOrder(canonicalValue(x, "timestamp"), canonicalValue(y, "timestamp"));
        break;
      default:
        throw new Error(`unsupported PostgreSQL sort type ${meta.fields[column]?.type}`);
    }
    if (order !== 0) return order * direction;
  }
  return 0;
}

// Remove these entries in the corresponding engine fixes, not in a baseline calibration.
export const knownReferenceFailures = new Map<
  string,
  { issue: number; fields: readonly string[]; actual: string }
>([
  ["W50K/scan_proj3_agg", { issue: 105, fields: ["a"], actual: "double precision" }],
  ["W50K/agg_3dims_20aggs", { issue: 105, fields: ["a_i18"], actual: "double precision" }],
  ["W50K/agg_numeric_grouped", { issue: 87, fields: ["m7", "x8"], actual: "numeric(12,2)" }],
]);

export class KnownReferenceFailure extends WrongResult {
  constructor(
    message: string,
    readonly issue: number,
  ) {
    super(message);
  }
}

export async function checkReferenceSample(
  db: DatabaseSync,
  cell: AnalyticsCell,
  engine: "minnow" | "duckdb",
  sample: MeasuredSample,
  chunks: AsyncIterable<ReadonlyArray<readonly MeasuredValue[]>>,
): Promise<string> {
  const query = cell.query.id;
  const entry = db.prepare("SELECT metadata FROM queries WHERE id = ?").get(query);
  if (entry === undefined) throw new Error(`${cell.id}: missing PostgreSQL query reference`);
  const meta = JSON.parse(String(entry.metadata)) as ReferenceQuery;
  if (meta.fields.length !== sample.fields.length || sample.rows !== meta.rows)
    throw new WrongResult(
      `${cell.id}: reference shape ${meta.rows}×${meta.fields.length}, measured ${sample.rows}×${sample.fields.length}`,
    );
  const known = engine === "minnow" ? knownReferenceFailures.get(cell.id) : undefined;
  let knownFailure: KnownReferenceFailure | undefined;
  const checks = meta.fields.map((field, c) => {
    const actual = sample.fields[c];
    const check =
      actual?.name === field.name && referenceValueCheck(engine, actual.type, field.type);
    if (!check) {
      const message = `${cell.id}/${field.name}: PG type ${field.type}, measured ${actual?.name ?? "?"}:${actual?.type ?? "?"}`;
      if (
        known !== undefined &&
        field.type === "numeric" &&
        known.fields.includes(field.name) &&
        actual?.name === field.name &&
        actual.type === known.actual
      ) {
        knownFailure ??= new KnownReferenceFailure(`${message} (#${known.issue})`, known.issue);
        return undefined;
      }
      throw new WrongResult(message);
    }
    return check;
  });
  if (knownFailure !== undefined) throw knownFailure;
  const digest = createHash("sha256").update(JSON.stringify(sample.fields));
  let count = 0;
  if (meta.subset !== undefined) {
    const dataset = cell.dataset;
    if (dataset.kind !== "W") throw new Error("generated subset requires a wide dataset");
    const spec = wideSpec(dataset.columns);
    if (
      spec.length !== meta.fields.length ||
      spec.some((col, c) => col.name !== meta.fields[c]?.name)
    )
      throw new Error("generated subset does not project the wide dataset schema");
    const seen = new Set<number>();
    for await (const batch of chunks) {
      count += batch.length;
      for (const row of batch) {
        if (count > meta.rows || row.length !== spec.length)
          throw new WrongResult("extra or malformed subset rows");
        const id = Number(row[0]);
        if (!Number.isSafeInteger(id) || id < 1 || id > dataset.rows || seen.has(id))
          throw new WrongResult(`${cell.id}: unexpected or repeated generated id ${id}`);
        for (const [c, column] of spec.entries()) {
          const value = wideValue(column, id - 1, dataset.rows);
          const pg =
            value === null
              ? null
              : column.family === "ts"
                ? new Date(Number(value)).toISOString().slice(0, -1)
                : typeof value === "boolean"
                  ? value
                    ? "t"
                    : "f"
                  : String(value);
          if (!checks[c]?.(row[c], pg, 0))
            throw new WrongResult(`${cell.id}: generated id ${id}/${column.name} differs`);
        }
        seen.add(id);
        digest.update(JSON.stringify(row)).update("\n");
      }
    }
    if (count !== meta.rows)
      throw new WrongResult(`${cell.id}: only ${count} of ${meta.rows} measured rows`);
    return digest.digest("hex");
  }

  db.exec("CREATE TEMP TABLE IF NOT EXISTS seen (ordinal INTEGER PRIMARY KEY); DELETE FROM seen;");
  const mark = db.prepare("INSERT INTO seen VALUES (?)");
  // Without statistics SQLite can prefer the ordinal primary key to satisfy ORDER BY,
  // turning an unordered export into a full query scan per returned row.
  const candidates =
    db.prepare(`SELECT ordinal, payload FROM answers INDEXED BY answer_identity WHERE query = ? AND identity = ?
    AND ordinal NOT IN (SELECT ordinal FROM seen) ORDER BY ordinal`);
  const unused = db.prepare(`SELECT ordinal, payload FROM answers WHERE query = ?
    AND ordinal NOT IN (SELECT ordinal FROM seen) ORDER BY ordinal`);
  let last: readonly MeasuredValue[] | undefined;
  const parseRow = (payload: unknown): ReferenceRow => JSON.parse(String(payload)) as ReferenceRow;
  for await (const batch of chunks) {
    for (const actual of batch) {
      if (actual.length !== checks.length || count >= meta.rows)
        throw new WrongResult("extra or malformed measured rows");
      const matches = (reference: ReferenceRow) =>
        checks.every((check, c) => {
          const value = reference.values[c];
          return (
            value !== undefined && check?.(actual[c], value, floatLimit(reference, c)) === true
          );
        });
      const key = JSON.stringify(
        meta.identity.map((c) => (actual[c] === null ? null : String(actual[c]))),
      );
      let found = false;
      for (const candidate of candidates.iterate(query, key)) {
        if (!matches(parseRow(candidate.payload))) continue;
        mark.run(Number(candidate.ordinal));
        found = true;
        break;
      }
      if (!found)
        throw new WrongResult(`${cell.id}: measured row ${count} absent from PostgreSQL reference`);
      if (last !== undefined && compareOrder(meta, last, actual) > 0)
        throw new WrongResult(`${cell.id}: PG ORDER BY inversion at measured row ${count}`);
      last = actual;
      digest.update(JSON.stringify(actual)).update("\n");
      count++;
    }
  }
  if (count !== meta.rows)
    throw new WrongResult(`${cell.id}: only ${count} of ${meta.rows} measured rows`);
  if (last !== undefined && meta.storedRows > meta.rows) {
    for (const row of unused.iterate(query)) {
      const omitted = parseRow(row.payload);
      if (compareOrder(meta, omitted.values, last, omitted) < 0)
        throw new WrongResult(
          `${cell.id}: mandatory PostgreSQL top-k row omitted (rank ${Number(row.ordinal) + 1})`,
        );
    }
  }
  return digest.digest("hex");
}
