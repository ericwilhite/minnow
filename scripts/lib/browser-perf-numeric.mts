/** Untimed exact verification for the two cells where DuckDB returns a DOUBLE for NUMERIC. */
import type { PGlite } from "@electric-sql/pglite";
import { canonicalValue } from "../browser-perf/page/canonical.ts";
import {
  compareResults,
  type ComparableResult,
  type ResultCheck,
} from "./browser-perf-results.mts";

export async function compareNumericRatio(
  pg: PGlite,
  query: "agg_numeric_sum" | "S_q10",
  reference: ComparableResult & { readonly numericAverageInputs?: readonly [string, string] },
  candidate: ComparableResult,
  legacy = false,
): Promise<ResultCheck> {
  const rate = query === "S_q10";
  const legacyDouble = rate && legacy;
  const names = reference.names;
  const rows = reference.dump;
  const ratio = names?.indexOf(rate ? "return_rate" : "a4") ?? -1;
  if (ratio < 0 || rows === undefined) return "mismatch-unverifiable";
  const numerator = names?.indexOf("returns") ?? -1;
  const denominator = names?.indexOf("items") ?? -1;
  const inputs = rate
    ? rows.map((row) =>
        [row[numerator], row[denominator]].map((value) =>
          typeof value === "string" && value.startsWith("n:") ? value.slice(2) : null,
        ),
      )
    : [reference.numericAverageInputs];
  if (
    inputs.length !== rows.length ||
    inputs.some((pair) => pair === undefined || pair.some((value) => value === null))
  )
    return "mismatch-unverifiable";

  // PostgreSQL supplies the exact result from DuckDB's exact inputs. Check DuckDB within
  // roundoff; compare next/ against the exact decimal. LEGACY_S_Q10_DOUBLE must instead equal
  // the nearest double to PostgreSQL's quotient, not whatever value DuckDB returned.
  const expected = await pg.query<{ value: string }>(
    `SELECT ((pair->>0)::numeric * ${rate ? "1.0" : "1"} / (pair->>1)::numeric)::text AS value
       FROM jsonb_array_elements($1::jsonb) WITH ORDINALITY AS parts(pair, position)
      ORDER BY position`,
    [JSON.stringify(inputs)],
  );
  const dump: Array<Array<number | string>> = [];
  for (const [index, row] of rows.entries()) {
    const actual = row[ratio];
    const exact = expected.rows[index]?.value;
    if (exact === undefined || typeof actual !== "number") return "mismatch-unverifiable";
    const rounded = Number(exact);
    if (!(Math.abs(actual - rounded) <= 8 * Number.EPSILON * Math.abs(rounded))) return "mismatch";
    const copy = [...row];
    copy[ratio] = legacyDouble ? rounded : canonicalValue(exact, "decimal");
    dump.push(copy);
  }
  const kinds = reference.kinds?.map((kind, c) =>
    c === ratio ? (legacyDouble ? "float" : "decimal") : kind,
  );
  const verdict = compareResults({ ...reference, hash: undefined, dump, kinds }, candidate, rate);
  return verdict === "tolerance" ? "match" : verdict;
}
