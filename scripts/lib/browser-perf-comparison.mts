/** Untimed comparison contract for analytics. The wire digest is evidence, not a verdict. */
import {
  canonicalValue,
  WrongResult,
  type ResultView,
  type ValueKind,
} from "../browser-perf/page/canonical.ts";
import { wideSpec, wideValue, type WideColumn } from "../browser-perf/page/wide-data.ts";
import type { QueryAnswer } from "../browser-perf/protocol.ts";

export type ResultCheck = "match" | "tolerance" | "ties" | "mismatch" | "mismatch-unverifiable";
type Row = ReadonlyArray<number | string>;

export function isMismatch(check: ResultCheck | undefined): boolean {
  return check === "mismatch" || check === "mismatch-unverifiable";
}

/** Frozen #100 verdict for published 0.x, including its approximate dump fallback. */
export function compareLegacyResults(
  reference: QueryAnswer,
  candidate: QueryAnswer,
  ordered: boolean,
): ResultCheck {
  if (reference.hash !== undefined && reference.hash === candidate.hash) return "match";
  if (reference.dump === undefined || candidate.dump === undefined) return "mismatch-unverifiable";
  const a = reference.dump;
  const b = candidate.dump;
  if (a.length !== b.length) return "mismatch";
  const agree = (x: Row, y: Row): boolean =>
    x.length === y.length &&
    x.every((v, i) => {
      const w = y[i];
      return (
        v === w ||
        (typeof v === "number" &&
          typeof w === "number" &&
          Math.abs(v - w) <= Math.max(1e-6, 1e-9 * Math.max(Math.abs(v), Math.abs(w))))
      );
    });
  if (ordered && a.every((row, i) => agree(row, b[i] ?? []))) return "tolerance";
  const sortKey = (row: Row): string =>
    row.map((v) => (typeof v === "number" ? v.toPrecision(8) : v)).join("\u001f");
  const sortedA = [...a].sort((x, y) => (sortKey(x) < sortKey(y) ? -1 : 1));
  const sortedB = [...b].sort((x, y) => (sortKey(x) < sortKey(y) ? -1 : 1));
  if (sortedA.every((row, i) => agree(row, sortedB[i] ?? [])))
    return ordered ? "ties" : "tolerance";
  return "mismatch";
}

function wideSqlType(column: WideColumn, engine: "next" | "duckdb"): string {
  const type = column[engine === "next" ? "minnow" : "duckdb"]
    .toLowerCase()
    .replace(/ (primary key|not null)$/, "");
  return engine === "next" && type === "timestamp" ? "timestamp without time zone" : type;
}

function schemaMatches(
  evidence: { columns: number; names: readonly string[]; types: ReadonlyArray<string | null> },
  schema: ReadonlyArray<readonly [name: string, types: string]>,
  engine: "duckdb" | "next" | "untyped",
) {
  return (
    evidence.columns === schema.length &&
    evidence.names?.length === schema.length &&
    (engine === "untyped" || evidence.types?.length === schema.length) &&
    schema.every(([name, types], column) => {
      const [pg, duck] = types.split("|");
      return (
        evidence.names?.[column] === name &&
        // Optional SQLite diagnostics do not expose result SQL types.
        (engine === "untyped" ||
          evidence.types?.[column] === (engine === "duckdb" ? (duck ?? pg) : pg))
      );
    })
  );
}

const binary64 = new DataView(new ArrayBuffer(8));
const abs = (n: bigint) => (n < 0n ? -n : n);

function withinOneUlp(actual: number, expected: number): boolean {
  if (!Number.isFinite(actual) || !Number.isFinite(expected)) return false;
  const rank = (v: number) => {
    binary64.setFloat64(0, Math.abs(v));
    const bits = binary64.getBigUint64(0);
    return v < 0 ? -bits : bits;
  };
  return abs(rank(actual) - rank(expected)) <= 1n;
}

type ReferenceValueCheck = (actual: unknown, reference: string, floatLimit?: number) => boolean;

const integerValue = (value: unknown): bigint | undefined => {
  if (typeof value === "bigint") return value;
  if (typeof value === "number" && Number.isSafeInteger(value)) return BigInt(value);
  if (typeof value === "string" && /^[+-]?\d+$/.test(value)) return BigInt(value);
  return undefined;
};

const integerMatches: ReferenceValueCheck = (actual, reference) => {
  const value = integerValue(actual);
  return value !== undefined && value === integerValue(reference);
};

const decimalPattern = /^[+-]?\d+(?:\.\d+)?$/;
const decimalMatches: ReferenceValueCheck = (actual, reference) => {
  const value = typeof actual === "bigint" ? String(actual) : actual;
  return (
    typeof value === "string" &&
    decimalPattern.test(value) &&
    decimalPattern.test(reference) &&
    canonicalValue(value, "decimal") === canonicalValue(reference, "decimal")
  );
};

const dateMatches: ReferenceValueCheck = (actual, reference) => {
  // The reference session is UTC. Canonical timestamps preserve fractional seconds, so
  // 00:00:00.000001 or a non-midnight UTC offset must not match a DATE.
  const value = actual instanceof Date ? actual.getTime() : actual;
  return (
    ((typeof value === "string" && /^\d{4}-\d{2}-\d{2}$/.test(value)) ||
      (typeof value === "number" && Number.isSafeInteger(value) && value % 86_400_000 === 0)) &&
    canonicalValue(value, "date") === canonicalValue(reference, "timestamp")
  );
};

const floatMatches: ReferenceValueCheck = (actual, reference, limit) => {
  const expected = Number(reference);
  return (
    typeof actual === "number" &&
    Number.isFinite(actual) &&
    Number.isFinite(expected) &&
    limit !== undefined &&
    Number.isFinite(limit) &&
    limit >= 0 &&
    Math.abs(actual - expected) <= limit
  );
};

const textMatches: ReferenceValueCheck = (actual, reference) => actual === reference;
const booleanMatches: ReferenceValueCheck = (actual, reference) =>
  (actual === true && reference === "t") || (actual === false && reference === "f");
const timestampMatches: ReferenceValueCheck = (actual, reference) =>
  canonicalValue(actual, "timestamp") === canonicalValue(reference, "timestamp");

// Only spelling/width families are flattened here. Minnow's complete PG type (including
// typmod) is checked before selecting a value comparator.
function referenceType(type: string): string {
  if (/^(smallint|integer|bigint)$/.test(type)) return "integer";
  if (/^numeric(?:\(\d+,-?\d+\))?$/.test(type)) return "numeric";
  return type;
}

const minnowValueChecks = new Map<string, ReferenceValueCheck>([
  ["integer", integerMatches],
  ["numeric", (actual, reference) => typeof actual === "string" && actual === reference],
  ["double precision", floatMatches],
  ["date", dateMatches],
  ["timestamp without time zone", timestampMatches],
  ["timestamp with time zone", timestampMatches],
  ["text", textMatches],
  ["boolean", booleanMatches],
]);

// One directional table: [DuckDB SQL type, PostgreSQL reference type, comparison law].
// In particular neither the Arrow physical representation nor a query id grants a pairing.
const duckdbTypePairs: ReadonlyArray<readonly [string | RegExp, string, ReferenceValueCheck]> = [
  ["hugeint", "integer", integerMatches],
  ["bigint", "integer", integerMatches],
  ["integer", "integer", integerMatches],
  [/^decimal\(\d+,\d+\)$/, "numeric", decimalMatches],
  ["date", "date", dateMatches],
  ["date", "timestamp without time zone", dateMatches],
  ["date", "timestamp with time zone", dateMatches],
  [
    "double",
    "numeric",
    (actual, reference) =>
      typeof actual === "number" &&
      decimalPattern.test(reference) &&
      withinOneUlp(actual, Number(reference)),
  ],
  ["double", "double precision", floatMatches],
  ["timestamp", "timestamp without time zone", timestampMatches],
  ["timestamp with time zone", "timestamp with time zone", timestampMatches],
  ["varchar", "text", textMatches],
  ["boolean", "boolean", booleanMatches],
];

/** Bind a measured column to PG's type once, then check each raw value without lossy coercion.
 * A float8 limit can only come from the PG reference's metadata, never the measured value. */
export function referenceValueCheck(
  engine: "minnow" | "duckdb",
  actualType: string,
  pgType: string,
): ((actual: unknown, reference: string | null, floatLimit?: number) => boolean) | undefined {
  const type = referenceType(pgType);
  const check =
    engine === "minnow"
      ? actualType === pgType
        ? minnowValueChecks.get(type)
        : undefined
      : duckdbTypePairs.find(
          ([duck, pg]) =>
            pg === type && (typeof duck === "string" ? duck === actualType : duck.test(actualType)),
        )?.[2];
  if (check === undefined) return undefined;
  return (actual, reference, limit) => {
    if (reference === null || actual === null) return reference === actual;
    try {
      return check(actual, reference, limit);
    } catch (error) {
      if (error instanceof WrongResult) return false;
      throw error;
    }
  };
}

export interface WideShape {
  readonly columns: 200 | 500;
  readonly rows: number;
}

type WideVerifierEngine = "next" | "duckdb" | "untyped";

function wideFields(wide: readonly WideColumn[]) {
  return wide.map(
    (col) => [col.name, `${wideSqlType(col, "next")}|${wideSqlType(col, "duckdb")}`] as const,
  );
}

export function generatedRowMismatch(
  result: ResultView,
  columns: 200 | 500,
  rows: number,
  expectedRows = Math.min(100, rows),
  engine: WideVerifierEngine = "untyped",
): string | undefined {
  if (result.rows !== expectedRows)
    return `expected ${String(expectedRows)} rows, got ${String(result.rows)}`;
  return wideVerification({ columns, rows }, engine).add(result);
}

function wideKind(column: WideColumn): ValueKind {
  switch (column.family) {
    case "id":
    case "i":
      return "integer";
    case "ts":
      return "timestamp";
    case "day":
      return "date";
    case "n":
      return "decimal";
    case "f":
      return "float";
    case "b":
      return "boolean";
    case "x":
      return (["integer", "float", "text", "boolean"] as const)[column.mixed] ?? "text";
    default:
      return "text";
  }
}

/** Validate each batch against the generator; the bitset proves the key set across boundaries. */
export function wideVerification(
  { columns, rows }: WideShape,
  engine: WideVerifierEngine = "untyped",
) {
  const columnsSpec = wideSpec(columns);
  const schema = wideFields(columnsSpec);
  const values = columnsSpec.slice(1).map((column) => ({ column, kind: wideKind(column) }));
  const seen = new Uint8Array(Math.ceil(rows / 8));
  return {
    add(result: ResultView): string | undefined {
      const names = result.names;
      const types = engine === "untyped" ? [] : names.map((_, c) => result.sqlType?.(c) ?? null);
      if (!schemaMatches({ columns: result.columns, names, types }, schema, engine))
        return "wrong wide schema";
      for (let r = 0; r < result.rows; r++) {
        const key = result.get(r, 0);
        const id = Number(key);
        if (
          (typeof key !== "number" && typeof key !== "bigint") ||
          !Number.isInteger(id) ||
          id < 1 ||
          id > rows
        )
          return `row ${String(r)}: id ${String(id)}`;
        const byte = (id - 1) >>> 3;
        const mask = 1 << ((id - 1) & 7);
        const bits = seen[byte] ?? 0;
        if ((bits & mask) !== 0) return `id ${String(id)} twice`;
        seen[byte] = bits | mask;
        let c = 1;
        for (const { column, kind } of values) {
          const value = result.get(r, c++);
          const fromGenerator = wideValue(column, id - 1, rows);
          if (value === fromGenerator) continue;
          if (engine === "next" && kind === "decimal")
            return `id ${String(id)} ${column.name}: ${String(value)}, expected ${String(fromGenerator)}`;
          const got = canonicalValue(value, kind);
          const expected = canonicalValue(fromGenerator, kind);
          if (got !== expected)
            return `id ${String(id)} ${column.name}: ${got.slice(0, 40)}, expected ${expected.slice(0, 40)}`;
        }
      }
      return undefined;
    },
  };
}

export async function consumeWideExport(
  batches: AsyncIterable<ResultView>,
  wide?: WideShape,
  engine: WideVerifierEngine = "untyped",
): Promise<{ rows: number; verificationMs: number }> {
  const started = performance.now();
  const verifier = wide === undefined ? undefined : wideVerification(wide, engine);
  let verificationMs = verifier === undefined ? 0 : performance.now() - started;
  let rows = 0;
  for await (const batch of batches) {
    if (verifier !== undefined) {
      const start = performance.now();
      const wrong = verifier.add(batch);
      verificationMs += performance.now() - start;
      if (wrong !== undefined) throw new WrongResult(wrong);
    }
    rows += batch.rows;
  }
  if (wide !== undefined && rows !== wide.rows)
    throw new WrongResult(`expected ${String(wide.rows)} exported rows, got ${String(rows)}`);
  return { rows, verificationMs };
}
