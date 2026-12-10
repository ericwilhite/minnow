import { createHash } from "node:crypto";
import type { DatabaseSync } from "node:sqlite";
import type { AnalyticsCell } from "../browser-perf/catalogue.ts";
import { WrongResult } from "../browser-perf/page/canonical.ts";
import { wideSpec, wideValue } from "../browser-perf/page/wide-data.ts";
import type { MeasuredSample, MeasuredValue } from "../browser-perf/protocol.ts";
import {
  knownMismatchValueCheck,
  referenceValueCheck,
  sqliteMeasuredValue,
} from "./browser-perf-comparison.mts";
import {
  compareFloatEndpoints,
  compareOrder,
  floatLimit,
} from "./browser-perf-reference-order.mts";
import type { ReferenceQuery, ReferenceRow } from "./browser-perf-reference-store.mts";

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

export class UnexpectedReferencePass extends WrongResult {
  override readonly name = "UnexpectedReferencePass";
}

export async function checkReferenceSample(
  db: DatabaseSync,
  cell: AnalyticsCell,
  engine: "minnow" | "duckdb" | "pglite" | "sqlite",
  sample: MeasuredSample,
  measured: AsyncIterable<ReadonlyArray<readonly MeasuredValue[]>>,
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
  const reproduced = new Map<string, string>();
  const checks = meta.fields.map((field, c) => {
    const actual = sample.fields[c];
    // PGlite reports each measured column's OID; it must be the reference's own type.
    const check =
      actual?.name === field.name &&
      (engine !== "pglite" || actual.oid === field.oid) &&
      referenceValueCheck(engine, actual.type, field.type);
    if (!check) {
      const message = `${cell.id}/${field.name}: PG type ${field.type} (oid ${String(field.oid)}), measured ${actual?.name ?? "?"}:${actual?.type ?? "?"} (oid ${String(actual?.oid ?? "?")})`;
      if (
        known !== undefined &&
        field.type === "numeric" &&
        known.fields.includes(field.name) &&
        actual?.name === field.name &&
        actual.type === known.actual
      ) {
        reproduced.set(field.name, message);
        // The type is the known defect; every value, the order and the cutoff are still judged.
        return knownMismatchValueCheck(actual.type, field.type);
      }
      throw new WrongResult(message);
    }
    return check;
  });
  function checkKnownFields() {
    if (known === undefined) return;
    const missing = known.fields.filter((field) => !reproduced.has(field));
    if (missing.length > 0)
      throw new UnexpectedReferencePass(
        `${cell.id}: PostgreSQL type mismatches no longer reproduced for ${missing.join(", ")}; update the expected failure for #${known.issue}`,
      );
    throw new KnownReferenceFailure(
      `${[...reproduced.values()].join("; ")} (#${known.issue})`,
      known.issue,
    );
  }
  const chunks =
    engine === "sqlite"
      ? (async function* () {
          for await (const batch of measured)
            yield batch.map((row) =>
              row.map(
                (value, c) =>
                  sqliteMeasuredValue(value, meta.fields[c]?.type ?? "") as MeasuredValue,
              ),
            );
        })()
      : measured;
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
    checkKnownFields();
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
      // A row is mandatory if even its worst legal key is before the measured boundary.
      if (
        compareOrder(meta, omitted.values, last, (x, y, column) =>
          compareFloatEndpoints(x, y, floatLimit(omitted, column), 0),
        ) < 0
      )
        throw new WrongResult(
          `${cell.id}: mandatory PostgreSQL top-k row omitted (rank ${Number(row.ordinal) + 1})`,
        );
    }
  }
  checkKnownFields();
  return digest.digest("hex");
}
