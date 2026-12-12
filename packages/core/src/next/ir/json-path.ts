/**
 * Pure SQL/JSON 2023 path parser shared by 1.0 lowering (`lower/expressions.ts`) and execution
 * (`exec/kernels/sql-json.ts`). Distinguishes invalid path syntax (`42601`), path length limits
 * (`54000`), and valid PostgreSQL jsonpath features not yet implemented (`0A000`).
 */

export const MAX_SQL_JSON_PATH_CHARS = 16_384;

export type SqlJsonPathMode = "lax" | "strict";

export type SqlJsonPathStep =
  | { readonly kind: "member"; readonly name: string }
  | { readonly kind: "index"; readonly index: number }
  | { readonly kind: "wildcardMember" }
  | { readonly kind: "wildcardIndex" }
  | { readonly kind: "nonIntIndex" };

export interface ParsedSqlJsonPath {
  readonly mode: SqlJsonPathMode;
  readonly steps: readonly SqlJsonPathStep[];
}

export type SqlJsonPathParseResult =
  | { readonly ok: true; readonly path: ParsedSqlJsonPath }
  | {
      readonly ok: false;
      readonly kind: "syntax" | "empty" | "unsupported" | "limit";
      readonly message: string;
    };

const UNSUPPORTED_METHODS = new Set([
  "type",
  "size",
  "double",
  "ceiling",
  "floor",
  "abs",
  "bigint",
  "boolean",
  "date",
  "datetime",
  "decimal",
  "integer",
  "number",
  "string",
  "time",
  "time_tz",
  "timestamp",
  "timestamp_tz",
  "keyvalue",
]);

function skipWs(text: string, pos: number): number {
  let i = pos;
  while (i < text.length) {
    const c = text.charCodeAt(i);
    if (c === 32 || c === 9 || c === 10 || c === 13) i++;
    else break;
  }
  return i;
}

export function parseSqlJsonPath(raw: string, caller: string): SqlJsonPathParseResult {
  let text = raw.trim();
  if (text.length === 0) {
    return {
      ok: false,
      kind: "empty",
      message: `invalid input syntax for type jsonpath: "${raw}"`,
    };
  }
  if (text.length > MAX_SQL_JSON_PATH_CHARS) {
    return {
      ok: false,
      kind: "limit",
      message: `${caller} path exceeds maximum length`,
    };
  }
  let mode: SqlJsonPathMode = "lax";
  const modeMatch = /^(lax|strict)(?:\s+|\s*(?=\$))(.*)$/isu.exec(text);
  if (modeMatch?.[1] !== undefined && modeMatch[2] !== undefined) {
    mode = modeMatch[1].toLowerCase() === "strict" ? "strict" : "lax";
    text = modeMatch[2].trim();
  }
  if (text.startsWith("-") || text.startsWith("+")) {
    const afterSign = skipWs(text, 1);
    if (text[afterSign] === "$") {
      return { ok: false, kind: "unsupported", message: "jsonpath unary arithmetic expressions" };
    }
  }
  if (!text.startsWith("$")) {
    return { ok: false, kind: "syntax", message: `${caller} paths must start with $` };
  }
  const steps: SqlJsonPathStep[] = [];
  let i = 1;
  while (i < text.length) {
    const beforeWs = i;
    i = skipWs(text, i);
    if (i >= text.length) break;
    const ch = text[i];
    if (ch === "?") {
      return { ok: false, kind: "unsupported", message: "jsonpath filter expressions" };
    }
    if (ch === "+" || ch === "-" || ch === "*" || ch === "/" || ch === "%") {
      const nextCh = text[i + 1] ?? "";
      if (
        i > beforeWs ||
        nextCh === " " ||
        nextCh === "\t" ||
        nextCh === "$" ||
        nextCh === "(" ||
        (nextCh >= "0" && nextCh <= "9")
      ) {
        return { ok: false, kind: "unsupported", message: "jsonpath arithmetic expressions" };
      }
      return { ok: false, kind: "syntax", message: `invalid ${caller} path: ${text}` };
    }
    if (ch === ".") {
      i += 1;
      if (text[i] === "*") {
        if (text[i + 1] === "*") {
          return { ok: false, kind: "unsupported", message: "jsonpath .** recursive wildcard" };
        }
        i += 1;
        steps.push({ kind: "wildcardMember" });
        continue;
      }
      i = skipWs(text, i);
      if (text[i] === '"') {
        const start = i;
        i += 1;
        let escaped = false;
        while (i < text.length) {
          const c = text[i];
          if (escaped) {
            escaped = false;
            i += 1;
          } else if (c === "\\") {
            escaped = true;
            i += 1;
          } else if (c === '"') {
            i += 1;
            break;
          } else {
            i += 1;
          }
        }
        let member: string;
        try {
          member = JSON.parse(text.slice(start, i)) as string;
        } catch {
          return { ok: false, kind: "syntax", message: `invalid ${caller} path` };
        }
        steps.push({ kind: "member", name: member });
        continue;
      }
      const start = i;
      while (i < text.length) {
        const cp = text.codePointAt(i) ?? 0;
        const isFirst = i === start;
        const ok =
          (cp >= 65 && cp <= 90) ||
          (cp >= 97 && cp <= 122) ||
          cp === 95 ||
          (!isFirst && cp >= 48 && cp <= 57) ||
          (cp >= 0x80 && !/\s/u.test(String.fromCodePoint(cp)));
        if (!ok) break;
        i += cp > 0xffff ? 2 : 1;
      }
      if (i === start) {
        return {
          ok: false,
          kind: "syntax",
          message: `${caller} path expects a member name after .`,
        };
      }
      const ident = text.slice(start, i);
      const afterIdent = skipWs(text, i);
      if (text[afterIdent] === "(") {
        if (UNSUPPORTED_METHODS.has(ident.toLowerCase())) {
          return { ok: false, kind: "unsupported", message: `jsonpath .${ident}() method` };
        }
        return {
          ok: false,
          kind: "syntax",
          message: `unknown jsonpath method .${ident}()`,
        };
      }
      steps.push({ kind: "member", name: ident });
      continue;
    }
    if (ch === "[") {
      const close = text.indexOf("]", i);
      if (close === -1) {
        return { ok: false, kind: "syntax", message: `${caller} path has an unclosed subscript` };
      }
      const inner = text.slice(i + 1, close).trim();
      i = close + 1;
      if (inner === "*") {
        steps.push({ kind: "wildcardIndex" });
        continue;
      }
      if (/^[+-]?0[xX][0-9a-fA-F]+$/u.test(inner)) {
        const neg = inner.startsWith("-");
        const hex = inner.replace(/^[+-]?0[xX]/u, "");
        const num = Number.parseInt(hex, 16) * (neg ? -1 : 1);
        if (Number.isSafeInteger(num)) {
          steps.push({ kind: "index", index: num });
          continue;
        }
      }
      if (/^[+-]?(?:(?:0|[1-9]\d*)(?:\.\d*)?|\.\d+)(?:[eE][+-]?\d+)?$/u.test(inner)) {
        const num = Number(inner);
        if (Number.isFinite(num)) {
          steps.push({ kind: "index", index: Math.trunc(num) });
          continue;
        }
      }
      if (/^"(?:[^"\\]|\\.)*"$/u.test(inner)) {
        steps.push({ kind: "nonIntIndex" });
        continue;
      }
      // Valid PostgreSQL jsonpath subscript features not yet implemented: `last`, `a to b`, commas, expressions.
      if (
        inner === "last" ||
        /\bto\b/iu.test(inner) ||
        /\blast\b/iu.test(inner) ||
        inner.includes(",")
      ) {
        return { ok: false, kind: "unsupported", message: `jsonpath subscript [${inner}]` };
      }
      return {
        ok: false,
        kind: "syntax",
        message: `${caller} path subscript is invalid: ${inner}`,
      };
    }
    return { ok: false, kind: "syntax", message: `invalid ${caller} path: ${text}` };
  }
  return { ok: true, path: { mode, steps } };
}
