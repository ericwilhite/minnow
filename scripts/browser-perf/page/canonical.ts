/**
 * One canonical form for a result value from any engine, so results can be hashed and compared.
 *
 * Compare SQL values, not JavaScript encodings. In particular, never pass a NUMERIC coefficient
 * or an integer through Number. A textual decimal or date is only interpreted in that domain.
 */
const ISO_DATE = /^\d{4}-\d{2}-\d{2}$/;
const ISO_TIMESTAMP = /^\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}:\d{2}(\.\d+)?(Z|[+-]\d{2}(:?\d{2})?)?$/;
export type ValueKind =
  "integer" | "decimal" | "float" | "boolean" | "date" | "timestamp" | "timestamptz" | "text";

export class WrongResult extends Error {
  override readonly name = "WrongResult";
}

/**
 * Epoch milliseconds of ISO timestamp text. A TIMESTAMP without a zone is UTC wall time, as
 * DuckDB's Date and the generators mean it; `Date.parse` would read zone-less text in the host's
 * local zone.
 */
function instant(value: unknown): string | undefined {
  if (value instanceof Date) value = value.getTime();
  if (typeof value === "number") return normalizedNumber(String(value));
  if (typeof value !== "string") return undefined;
  if (ISO_DATE.test(value)) return normalizedNumber(String(Date.parse(`${value}T00:00:00Z`)));
  const match = ISO_TIMESTAMP.exec(value);
  if (match === null) return undefined;
  const zone = match[2] ?? "Z";
  const ms = Date.parse(
    `${value.slice(0, 19).replace(" ", "T")}${zone.length === 3 ? `${zone}:00` : zone}`,
  );
  if (!Number.isFinite(ms)) return undefined;
  const fraction = (match[1]?.slice(1) ?? "").padEnd(3, "0");
  const fractionalPlaces = fraction.length - 3;
  const coefficient = BigInt(ms) * 10n ** BigInt(fractionalPlaces) + BigInt(fraction);
  return normalizedNumber(`${String(coefficient)}e-${String(fractionalPlaces)}`);
}

/** Exact decimal text from an Arrow coefficient. */
export function decimalText(coefficient: string, scale: number): string {
  if (scale === 0) return coefficient;
  const negative = coefficient.startsWith("-");
  const digits = (negative ? coefficient.slice(1) : coefficient).padStart(scale + 1, "0");
  return `${negative ? "-" : ""}${digits.slice(0, -scale)}.${digits.slice(-scale)}`;
}

function normalizedNumber(value: string): string | undefined {
  const parts = /^([+-]?)(\d+)(?:\.(\d+))?(?:[eE]([+-]?\d+))?$/.exec(value);
  if (parts === null) return undefined;
  const fraction = parts[3] ?? "";
  const digits = `${parts[2] ?? ""}${fraction}`.replace(/^0+/, "");
  if (digits === "") return "0";
  const coefficient = digits.replace(/0+$/, "");
  const exponent = Number(parts[4] ?? 0) - fraction.length + digits.length - coefficient.length;
  return `${parts[1] === "-" ? "-" : ""}${coefficient}e${String(exponent)}`;
}

export function canonicalValue(value: unknown, kind?: ValueKind): string {
  return String(comparableValue(value, kind));
}

/** Only typed floats leave a JS number in the dump, so no exact value can take the tolerance path. */
export function comparableValue(value: unknown, kind?: ValueKind): number | string {
  if (value === null) return "null";
  if (
    kind === "date" ||
    kind === "timestamp" ||
    kind === "timestamptz" ||
    (kind === undefined && value instanceof Date)
  ) {
    const ms = instant(value);
    if (ms !== undefined) return `t:${ms}`;
  }
  if (kind === "float" && typeof value === "number")
    return Number.isFinite(value) ? value : `float:${String(value)}`;
  if (kind === "boolean" || (kind === undefined && typeof value === "boolean")) {
    if (value === true || value === 1) return "b:1";
    if (value === false || value === 0) return "b:0";
  }
  if (
    (kind === "integer" || kind === "decimal" || kind === undefined) &&
    (typeof value === "number" ||
      typeof value === "bigint" ||
      (kind === "decimal" && typeof value === "string"))
  ) {
    const number = normalizedNumber(String(value));
    if (
      number !== undefined &&
      (kind !== "integer" || typeof value === "bigint" || Number.isSafeInteger(value))
    )
      return `n:${number}`;
    if (kind === "decimal" && (value === "NaN" || value === "Infinity" || value === "-Infinity"))
      return `n:${value}`;
  }
  if ((kind === undefined || kind === "text") && typeof value === "string") return `s:${value}`;
  throw new WrongResult(`Invalid ${kind ?? "SQL"} value: ${String(value)}`);
}

export interface ResultView {
  /** Column names, in order. */
  readonly names: readonly string[];
  readonly rows: number;
  readonly columns: number;
  kind?(column: number): ValueKind | undefined;
  sqlType?(column: number): string | undefined;
  get(row: number, column: number): unknown;
}

/** Larger exact answers travel as canonical lines rather than nested DevTools arrays. */
export const DUMP_ROW_LIMIT = 2_000;
const CHUNK_ROWS = 8_192;

export interface ResultDigest {
  readonly hash?: string;
  readonly rows: number;
  readonly columns: number;
  readonly names: readonly string[];
  readonly kinds: ReadonlyArray<ValueKind | null>;
  readonly types: ReadonlyArray<string | null>;
  readonly dump?: Array<Array<number | string>>;
  readonly canonical?: string[];
}

/** A common exact representation for typed floats and the frozen untyped 0.x wire. */
export function exactValue(value: number | string): string {
  return typeof value === "number" ? `n:${normalizedNumber(String(value))}` : value;
}

export async function digestResult(result: ResultView, ordered: boolean): Promise<ResultDigest> {
  const names = result.names;
  if (names.length !== result.columns || new Set(names).size !== names.length)
    throw new WrongResult("missing or repeated result column name");
  const dump: Array<Array<number | string>> | undefined =
    result.rows > DUMP_ROW_LIMIT ? undefined : [];
  const kinds = names.map((_, column) => result.kind?.(column) ?? null);
  const types = names.map((_, column) => result.sqlType?.(column) ?? null);
  const lines: string[] = [];
  const canonical: string[] = [];
  const flush = () => {
    canonical.push(lines.join(""));
    lines.length = 0;
  };
  for (let r = 0; r < result.rows; r++) {
    const row = kinds.map((kind, c) => comparableValue(result.get(r, c), kind ?? undefined));
    dump?.push(row);
    lines.push(`${JSON.stringify(row.map(exactValue))}\n`);
    if (ordered && lines.length === CHUNK_ROWS) flush();
  }
  if (!ordered) lines.sort();
  // JSON escapes embedded newlines; row boundaries are unambiguous and duplicates are retained.
  for (let start = 0; start < lines.length; start += CHUNK_ROWS)
    canonical.push(lines.slice(start, start + CHUNK_ROWS).join(""));
  const digest =
    dump === undefined
      ? undefined
      : await crypto.subtle.digest("SHA-256", new TextEncoder().encode(canonical[0] ?? ""));
  const hash =
    digest === undefined
      ? undefined
      : [...new Uint8Array(digest)].map((n) => n.toString(16).padStart(2, "0")).join("");
  return {
    rows: result.rows,
    columns: result.columns,
    names,
    kinds,
    types,
    ...(dump === undefined ? { canonical } : { dump }),
    ...(hash === undefined ? {} : { hash }),
  };
}
