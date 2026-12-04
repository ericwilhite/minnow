import { jsonCallSource } from "./json-call-sources.js";
import { isDatePart } from "./date-part-sources.js";
import { seriesArgumentCount } from "./series-sources.js";
import { intervalArithmeticSource } from "./interval-arithmetic-sources.js";
import { frameOffsetMetadata } from "./frame-offsets.js";
import { dateMilliseconds, timestampLiteralSources } from "../date-value.js";

/** Type-tagged, length-delimited structural identity. Unlike JSON, it preserves Date vs string,
 * -0, non-finite numbers, and undefined fields, so deduplication cannot merge distinct plans. */
export function encodeQueryIdentity(
  value: unknown,
  metadata?: (node: object) => unknown,
  resolve?: (node: object) => string | object | undefined,
): string {
  const ancestors = new Set<object>();
  function encode(value: unknown): string {
    if (value === null) return "z";
    if (typeof value === "undefined") return "u";
    if (typeof value === "boolean") return value ? "b1" : "b0";
    if (typeof value === "number") {
      if (Number.isNaN(value)) return "nNaN;";
      if (Object.is(value, -0)) return "n-0;";
      return `n${String(value)};`;
    }
    if (typeof value === "bigint") return `i${String(value)};`;
    if (typeof value === "string") return `s${String(value.length)}:${value}`;
    if (value instanceof Date) {
      const source = timestampLiteralSources.get(value);
      return source === undefined ? `d${String(dateMilliseconds(value))};` : `t${encode(source)}`;
    }
    if (typeof value !== "object") {
      throw new TypeError(`Unsupported query identity value: ${typeof value}`);
    }
    const resolved = resolve?.(value);
    if (typeof resolved === "string") return `r${encode(resolved)}`;
    // An object replaces an execution-only wrapper with its analysed operand.
    if (resolved !== undefined) return encode(resolved);
    if (ancestors.has(value)) throw new TypeError("Query identity contains a cycle");
    ancestors.add(value);
    let encoded: string;
    if (Array.isArray(value)) {
      encoded = `a${String(value.length)}[${Array.from(value, encode).join("")}]`;
    } else {
      const record = value as Record<string, unknown>;
      const keys = Object.keys(record).sort();
      encoded = `o${String(keys.length)}{${keys
        .map((key) => `${encode(key)}${encode(record[key])}`)
        .join("")}}`;
    }
    // Exact frame literals participate even when their public double offsets are identical.
    const json = jsonCallSource(value);
    if (json !== undefined) encoded = `j${encode(json)}${encoded}`;
    if (isDatePart(value)) encoded = `p${encoded}`;
    const interval = intervalArithmeticSource(value);
    if (interval !== undefined) encoded = `v${encode(interval)}${encoded}`;
    const count = seriesArgumentCount(value);
    if (count !== undefined) encoded = `g${String(count)};${encoded}`;
    const frame = frameOffsetMetadata(value);
    if (frame !== undefined) encoded = `f${encode(frame)}${encoded}`;
    const extra = metadata?.(value);
    if (extra !== undefined) encoded = `m${encode(extra)}${encoded}`;
    ancestors.delete(value);
    return encoded;
  }
  return encode(value);
}
