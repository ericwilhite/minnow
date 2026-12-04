import { createHash } from "node:crypto";
import type { DatabaseSync } from "node:sqlite";
import type { AnalyticsCell } from "../browser-perf/catalogue.ts";
import { WrongResult } from "../browser-perf/page/canonical.ts";
import type { MeasuredSample, MeasuredValue } from "../browser-perf/protocol.ts";
import { referenceValueCheck, wideVerification } from "./browser-perf-comparison.mts";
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

/** In increasing orientation, one prefix maximum detects disjoint inversions with any prior row. */
export function orderPrefix() {
  let largest: Endpoint = [-Infinity, 0];
  return {
    add(center: number, radius: number): boolean {
      if (above(largest, endpoint(center, radius))) return false;
      const lower = endpoint(center, -radius);
      if (above(lower, largest)) largest = lower;
      return true;
    },
    before(center: number, radius: number): boolean {
      return above(largest, endpoint(center, radius));
    },
  };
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
  if (
    meta.fields.length !== sample.fields.length ||
    (sample.rows !== null && sample.rows !== meta.rows)
  )
    throw new WrongResult(
      `${cell.id}: reference shape ${meta.rows}×${meta.fields.length}, measured ${sample.rows}×${sample.fields.length}`,
    );
  const checks = meta.fields.map((field, c) => {
    const actual = sample.fields[c];
    const check =
      actual?.name === field.name && referenceValueCheck(engine, actual.type, field.type);
    if (!check) {
      const bug =
        engine !== "minnow"
          ? ""
          : query === "agg_numeric_grouped" &&
              ["m7", "x8"].includes(field.name) &&
              field.type === "numeric" &&
              actual?.type === "numeric(12,2)"
            ? " (MINMAX_RESULT_TYPMOD; #87)"
            : ((query === "scan_proj3_agg" && field.name === "a") ||
                  (query === "agg_3dims_20aggs" && field.name === "a_i18")) &&
                field.type === "numeric" &&
                actual?.type === "double precision"
              ? " (AVG_INTEGER_RESULT_TYPE)"
              : "";
      throw new WrongResult(
        `${cell.id}/${field.name}: PG type ${field.type}, measured ${actual?.name ?? "?"}:${actual?.type ?? "?"}${bug}`,
      );
    }
    return check;
  });
  const digest = createHash("sha256").update(JSON.stringify(sample.fields));
  let count = 0;
  if (meta.subset !== undefined) {
    if (cell.dataset.kind !== "W") throw new Error("generated subset requires a wide dataset");
    const verifier = wideVerification(cell.dataset, engine === "minnow" ? "next" : "duckdb");
    const names = meta.fields.map(({ name }) => name);
    for await (const batch of chunks) {
      count += batch.length;
      if (count > meta.rows || batch.some((row) => row.length !== names.length))
        throw new WrongResult("extra or malformed subset rows");
      const wrong = verifier.add({
        columns: names.length,
        rows: batch.length,
        names,
        sqlType: (c) => sample.fields[c]?.type,
        get: (r, c) => {
          const value = batch[r]?.[c];
          return c === 0 && typeof value === "string" && /^\d+$/.test(value)
            ? BigInt(value)
            : value;
        },
      });
      if (wrong !== undefined) throw new WrongResult(wrong);
      for (const row of batch) digest.update(JSON.stringify(row)).update("\n");
    }
    if (count !== meta.rows)
      throw new WrongResult(`${cell.id}: only ${count} of ${meta.rows} measured rows`);
    return digest.digest("hex");
  }

  const primary = meta.order[0];
  const floatingOrder = primary !== undefined && meta.fields[primary.column]?.oid === 701;
  if (meta.order.slice(1).some(({ column }) => meta.fields[column]?.oid === 701))
    throw new Error(`${cell.id}: unsupported float8 secondary order`);
  const unordered = primary === undefined;
  const membership = unordered || floatingOrder;
  const top = floatingOrder && meta.storedRows > meta.rows;
  db.exec("CREATE TEMP TABLE IF NOT EXISTS seen (ordinal INTEGER PRIMARY KEY); DELETE FROM seen;");
  const mark = db.prepare("INSERT INTO seen VALUES (?)");
  const at = db.prepare("SELECT payload FROM answers WHERE query = ? AND ordinal = ?");
  // Without statistics SQLite can prefer the ordinal primary key to satisfy ORDER BY,
  // turning an unordered export into a full query scan per returned row.
  const candidates =
    db.prepare(`SELECT ordinal, payload FROM answers INDEXED BY answer_identity WHERE query = ? AND identity = ?
    AND ordinal NOT IN (SELECT ordinal FROM seen) ORDER BY ordinal`);
  const unused = db.prepare(`SELECT ordinal, payload FROM answers WHERE query = ? AND ordinal < ?
    AND ordinal NOT IN (SELECT ordinal FROM seen) ORDER BY ordinal`);
  db.exec(
    "CREATE TEMP TABLE IF NOT EXISTS ties (score REAL PRIMARY KEY, ordinal INTEGER NOT NULL); DELETE FROM ties;",
  );
  const tie =
    db.prepare(`INSERT INTO ties VALUES (?, ?) ON CONFLICT(score) DO UPDATE SET ordinal = excluded.ordinal
    WHERE ordinal < excluded.ordinal`);
  const lastTie = db.prepare("SELECT ordinal FROM ties WHERE score = ?");
  const prefix = orderPrefix();
  let choseMarginRow = false;
  function interval(reference: ReferenceRow): [center: number, radius: number] {
    if (primary === undefined) throw new Error("Missing primary order");
    const value = reference.values[primary.column];
    if (value === null || value === undefined)
      throw new Error("Nullable float8 ORDER BY is not qualified");
    const rank = Number(value) * (primary.descending ? -1 : 1);
    const bound = floatLimit(reference, primary.column);
    if (!Number.isFinite(rank) || !Number.isFinite(bound))
      throw new Error("Nonfinite float8 order key");
    return [rank, bound];
  }
  const parseRow = (payload: unknown): ReferenceRow => JSON.parse(String(payload)) as ReferenceRow;
  for await (const batch of chunks) {
    for (const actual of batch) {
      if (actual.length !== checks.length || count >= meta.rows)
        throw new WrongResult("extra or malformed measured rows");
      const matches = (reference: ReferenceRow) =>
        checks.every((check, c) => {
          const value = reference.values[c];
          return value !== undefined && check(actual[c], value, floatLimit(reference, c));
        });
      if (membership) {
        const key = JSON.stringify(
          meta.identity.map((c) => (actual[c] === null ? null : String(actual[c]))),
        );
        let found = false;
        for (const candidate of candidates.iterate(query, key)) {
          const reference = parseRow(candidate.payload);
          if (!matches(reference)) continue;
          const ordinal = Number(candidate.ordinal);
          if (floatingOrder) {
            const [center, radius] = interval(reference);
            if (
              !prefix.add(center, radius) ||
              (meta.order.length > 1 && tie.run(center, ordinal).changes !== 1)
            )
              throw new WrongResult(`${cell.id}: PG ORDER BY inversion at measured row ${count}`);
            choseMarginRow ||= ordinal >= meta.rows;
          }
          mark.run(ordinal);
          found = true;
          break;
        }
        if (!found)
          throw new WrongResult(
            `${cell.id}: measured row ${count} absent from PostgreSQL reference`,
          );
      } else {
        const row = at.get(query, count);
        if (row === undefined || !matches(parseRow(row.payload)))
          throw new WrongResult(
            `${cell.id}: measured row ${count} differs from ordered PostgreSQL answer`,
          );
      }
      digest.update(JSON.stringify(actual)).update("\n");
      count++;
    }
  }
  if (count !== meta.rows)
    throw new WrongResult(`${cell.id}: only ${count} of ${meta.rows} measured rows`);
  if (top && choseMarginRow) {
    for (const row of unused.iterate(query, meta.rows)) {
      const [center, radius] = interval(parseRow(row.payload));
      if (
        prefix.before(center, radius) ||
        (meta.order.length > 1 && Number(lastTie.get(center)?.ordinal) > Number(row.ordinal))
      )
        throw new WrongResult(
          `${cell.id}: mandatory PostgreSQL top-k row omitted (rank ${Number(row.ordinal) + 1})`,
        );
    }
  }
  return digest.digest("hex");
}
