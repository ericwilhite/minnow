/**
 * Self-contained SQL/JSON 2023 scalar kernels (`json_value`, `json_query`, `json_exists`,
 * `is_json`) matching PostgreSQL 18 semantics, canonical JSONB formatting, and SQLSTATEs.
 */
import type { PhysicalType } from "../../types.js";
import type { Batch, Selection, Vector, VectorData } from "../../vector/vector.js";
import { ExecutionError } from "../errors.js";
import { MAX_TEXT_OUTPUT_BYTES, utf8ByteLength, VarlenTextOut } from "./text.js";
import {
  countIn,
  isValidSlot,
  rowsIn,
  setValidity,
  slotOf,
  type Compiled,
  type OutputArena,
} from "./vectors.js";

const MAX_PATH_CHARS = 16_384;
const UTF8_DECODER = new TextDecoder();
const UTF8_ENCODER = new TextEncoder();
const HEX = "0123456789abcdef";

type VarlenData = Extract<VectorData, { layout: "varlen" }>;

function readText(vector: Vector, row: number): string {
  const [flat, slot] = slotOf(vector, row);
  const data = flat.data as VarlenData;
  const bytes = data.bytes.subarray(data.offsets[slot] ?? 0, data.offsets[slot + 1] ?? 0);
  return bytes.length === 0 ? "" : UTF8_DECODER.decode(bytes);
}

type JsonNode =
  | { readonly kind: "null" }
  | { readonly kind: "bool"; readonly value: boolean }
  | { readonly kind: "number"; readonly raw: string }
  | { readonly kind: "string"; readonly value: string }
  | { readonly kind: "array"; readonly items: JsonNode[] }
  | { readonly kind: "object"; readonly entries: Map<string, JsonNode> };

class JsonSyntaxError extends Error {}

/**
 * Normalizes a validated RFC 8259 JSON number token to PostgreSQL JSONB canonical numeric text
 * (exact match to `jsonb-number.ts`: `1e20` → `100000000000000000000`, `-0` → `0`, `1.0e-3` → `0.0010`).
 */
function normalizeJsonbNumber(raw: string): string {
  const negative = raw.charCodeAt(0) === 45;
  const from = negative ? 1 : 0;
  const end = raw.length;
  let dot = -1;
  let exponentAt = end;
  for (let i = from; i < end; i++) {
    const c = raw.charCodeAt(i);
    if (c === 46) dot = i;
    else if (c === 101 || c === 69) {
      exponentAt = i;
      break;
    }
  }
  let exponent = 0;
  if (exponentAt < end) {
    let at = exponentAt + 1;
    const minus = raw.charCodeAt(at) === 45;
    if (minus || raw.charCodeAt(at) === 43) at++;
    for (; at < end; at++) {
      exponent = exponent * 10 + (raw.charCodeAt(at) - 48);
      if (exponent > 1_073_741_823)
        throw new ExecutionError("value overflows numeric format", "MINNOW_JSONB_NUMERIC", "22003");
    }
    if (minus) exponent = -exponent;
  }
  const integral = (dot < 0 ? exponentAt : dot) - from;
  const digits = exponentAt - from - (dot < 0 ? 0 : 1);
  const scale = Math.max(0, digits - integral - exponent);
  const position = integral + exponent;
  let first = digits;
  for (let i = 0; i < digits; i++) {
    if (raw.charCodeAt(from + i + (dot >= 0 && i >= integral ? 1 : 0)) !== 48) {
      first = i;
      break;
    }
  }
  if (scale > 16_383 || (first < digits && position - first > 131_072))
    throw new ExecutionError("value overflows numeric format", "MINNOW_JSONB_NUMERIC", "22003");
  const digitChar = (i: number): string =>
    i < 0 || i >= digits ? "0" : (raw[from + i + (dot >= 0 && i >= integral ? 1 : 0)] ?? "0");
  let out = negative && first < digits ? "-" : "";
  if (first === digits || position <= first) {
    out += "0";
  } else {
    for (let i = first; i < position; i++) out += digitChar(i);
  }
  if (scale > 0) {
    out += ".";
    for (let i = position; i < position + scale; i++) {
      out += first === digits ? "0" : digitChar(i);
    }
  }
  return out;
}

function hex4(source: string, pos: number): number {
  if (pos + 4 > source.length) throw new JsonSyntaxError("invalid unicode escape in JSON string");
  let value = 0;
  for (let i = 0; i < 4; i++) {
    const c = source.charCodeAt(pos + i);
    const d =
      c >= 48 && c <= 57 ? c - 48 : c >= 65 && c <= 70 ? c - 55 : c >= 97 && c <= 102 ? c - 87 : -1;
    if (d < 0) throw new JsonSyntaxError("invalid unicode escape in JSON string");
    value = value * 16 + d;
  }
  return value;
}

type ParseFrame =
  | {
      readonly kind: "array";
      readonly node: { readonly kind: "array"; readonly items: JsonNode[] };
    }
  | {
      readonly kind: "object";
      readonly node: { readonly kind: "object"; readonly entries: Map<string, JsonNode> };
      key: string;
    };

/** Iterative strict RFC 8259 JSON parser (no JS recursion depth limit). */
function parseStrictJson(source: string, jsonbSemantics: boolean): JsonNode {
  if (source.length > MAX_TEXT_OUTPUT_BYTES)
    throw new ExecutionError("JSON document exceeds maximum size", "MINNOW_JSON_SIZE", "54000");
  let pos = 0;
  const len = source.length;

  const skipWs = (): void => {
    while (pos < len) {
      const c = source.charCodeAt(pos);
      if (c === 32 || c === 9 || c === 10 || c === 13) pos++;
      else break;
    }
  };

  const parseString = (): string => {
    pos++; // skip opening "
    let out = "";
    let chunkStart = pos;
    while (pos < len) {
      const c = source.charCodeAt(pos);
      if (c === 34) {
        out += source.slice(chunkStart, pos);
        pos++;
        return out;
      }
      if (c < 32) throw new JsonSyntaxError("unescaped control character in JSON string");
      if (c === 92) {
        out += source.slice(chunkStart, pos);
        pos++;
        if (pos >= len) throw new JsonSyntaxError("unterminated escape sequence");
        const esc = source.charCodeAt(pos++);
        switch (esc) {
          case 34:
            out += '"';
            break;
          case 92:
            out += "\\";
            break;
          case 47:
            out += "/";
            break;
          case 98:
            out += "\b";
            break;
          case 102:
            out += "\f";
            break;
          case 110:
            out += "\n";
            break;
          case 114:
            out += "\r";
            break;
          case 116:
            out += "\t";
            break;
          case 117: {
            const code = hex4(source, pos);
            pos += 4;
            if (jsonbSemantics) {
              if (code === 0)
                throw new ExecutionError(
                  "unsupported Unicode escape sequence",
                  "MINNOW_JSON_UNICODE",
                  "22P05",
                );
              if (code >= 0xd800 && code <= 0xdbff) {
                if (
                  pos + 6 > len ||
                  source.charCodeAt(pos) !== 92 ||
                  source.charCodeAt(pos + 1) !== 117
                )
                  throw new JsonSyntaxError("unpaired high surrogate in JSON string");
                const low = hex4(source, pos + 2);
                if (low < 0xdc00 || low > 0xdfff)
                  throw new JsonSyntaxError("unpaired high surrogate in JSON string");
                pos += 6;
                out += String.fromCharCode(code, low);
              } else if (code >= 0xdc00 && code <= 0xdfff) {
                throw new JsonSyntaxError("unpaired low surrogate in JSON string");
              } else {
                out += String.fromCharCode(code);
              }
            } else {
              out += String.fromCharCode(code);
            }
            break;
          }
          default:
            throw new JsonSyntaxError("invalid escape character in JSON string");
        }
        chunkStart = pos;
        continue;
      }
      pos++;
    }
    throw new JsonSyntaxError("unterminated JSON string");
  };

  const parseNumber = (): JsonNode => {
    const start = pos;
    if (source.charCodeAt(pos) === 45) pos++;
    if (pos >= len) throw new JsonSyntaxError("invalid JSON number");
    const first = source.charCodeAt(pos);
    if (first === 48) {
      pos++;
    } else if (first >= 49 && first <= 57) {
      pos++;
      while (pos < len) {
        const d = source.charCodeAt(pos);
        if (d >= 48 && d <= 57) pos++;
        else break;
      }
    } else {
      throw new JsonSyntaxError("invalid JSON number");
    }
    if (pos < len && source.charCodeAt(pos) === 46) {
      pos++;
      const fracStart = pos;
      while (pos < len) {
        const d = source.charCodeAt(pos);
        if (d >= 48 && d <= 57) pos++;
        else break;
      }
      if (pos === fracStart) throw new JsonSyntaxError("invalid JSON fraction");
    }
    if (pos < len && (source.charCodeAt(pos) === 101 || source.charCodeAt(pos) === 69)) {
      pos++;
      if (pos < len && (source.charCodeAt(pos) === 43 || source.charCodeAt(pos) === 45)) pos++;
      const expStart = pos;
      while (pos < len) {
        const d = source.charCodeAt(pos);
        if (d >= 48 && d <= 57) pos++;
        else break;
      }
      if (pos === expStart) throw new JsonSyntaxError("invalid JSON exponent");
    }
    const raw = source.slice(start, pos);
    return { kind: "number", raw: jsonbSemantics ? normalizeJsonbNumber(raw) : raw };
  };

  const stack: ParseFrame[] = [];
  let root: JsonNode | undefined;

  const attach = (node: JsonNode): void => {
    const top = stack[stack.length - 1];
    if (top === undefined) root = node;
    else if (top.kind === "array") top.node.items.push(node);
    else top.node.entries.set(top.key, node);
  };

  for (;;) {
    skipWs();
    if (pos >= len) throw new JsonSyntaxError("unexpected end of JSON input");
    const ch = source.charCodeAt(pos);
    if (ch === 123) {
      pos++;
      const obj: { readonly kind: "object"; readonly entries: Map<string, JsonNode> } = {
        kind: "object",
        entries: new Map(),
      };
      attach(obj);
      skipWs();
      if (pos < len && source.charCodeAt(pos) === 125) {
        pos++;
      } else {
        if (pos >= len || source.charCodeAt(pos) !== 34)
          throw new JsonSyntaxError("expected object key");
        const key = parseString();
        skipWs();
        if (pos >= len || source.charCodeAt(pos) !== 58)
          throw new JsonSyntaxError("expected ':' after object key");
        pos++;
        stack.push({ kind: "object", node: obj, key });
        continue;
      }
    } else if (ch === 91) {
      pos++;
      const arr: { readonly kind: "array"; readonly items: JsonNode[] } = {
        kind: "array",
        items: [],
      };
      attach(arr);
      skipWs();
      if (pos < len && source.charCodeAt(pos) === 93) {
        pos++;
      } else {
        stack.push({ kind: "array", node: arr });
        continue;
      }
    } else if (ch === 34) {
      attach({ kind: "string", value: parseString() });
    } else if (ch === 116 && source.startsWith("true", pos)) {
      pos += 4;
      attach({ kind: "bool", value: true });
    } else if (ch === 102 && source.startsWith("false", pos)) {
      pos += 5;
      attach({ kind: "bool", value: false });
    } else if (ch === 110 && source.startsWith("null", pos)) {
      pos += 4;
      attach({ kind: "null" });
    } else if (ch === 45 || (ch >= 48 && ch <= 57)) {
      attach(parseNumber());
    } else {
      throw new JsonSyntaxError(`unexpected token in JSON at position ${String(pos)}`);
    }

    let needNextValue = false;
    while (stack.length > 0) {
      const top = stack[stack.length - 1];
      if (top === undefined) break;
      skipWs();
      if (pos >= len)
        throw new JsonSyntaxError(
          top.kind === "object" ? "unterminated JSON object" : "unterminated JSON array",
        );
      const sep = source.charCodeAt(pos);
      if (top.kind === "array") {
        if (sep === 93) {
          pos++;
          stack.pop();
          continue;
        }
        if (sep !== 44) throw new JsonSyntaxError("expected ',' or ']' in JSON array");
        pos++;
        needNextValue = true;
        break;
      }
      if (sep === 125) {
        pos++;
        stack.pop();
        continue;
      }
      if (sep !== 44) throw new JsonSyntaxError("expected ',' or '}' in JSON object");
      pos++;
      skipWs();
      if (pos >= len || source.charCodeAt(pos) !== 34)
        throw new JsonSyntaxError("expected object key");
      top.key = parseString();
      skipWs();
      if (pos >= len || source.charCodeAt(pos) !== 58)
        throw new JsonSyntaxError("expected ':' after object key");
      pos++;
      needNextValue = true;
      break;
    }

    if (!needNextValue && stack.length === 0) break;
  }

  skipWs();
  if (pos !== len) throw new JsonSyntaxError("trailing tokens after JSON value");
  if (root === undefined) throw new JsonSyntaxError("empty JSON input");
  return root;
}

function compareJsonbKey(a: string, b: string): number {
  const al = utf8ByteLength(a);
  const bl = utf8ByteLength(b);
  if (al !== bl) return al - bl;
  const ab = UTF8_ENCODER.encode(a);
  const bb = UTF8_ENCODER.encode(b);
  for (let i = 0; i < ab.length; i++) {
    const diff = (ab[i] ?? 0) - (bb[i] ?? 0);
    if (diff !== 0) return diff;
  }
  return 0;
}

function encodeJsonString(value: string): string {
  let out = '"';
  let chunkStart = 0;
  for (let i = 0; i < value.length; i++) {
    const c = value.charCodeAt(i);
    if (c === 34 || c === 92 || c < 32) {
      out += value.slice(chunkStart, i);
      if (c === 34) out += '\\"';
      else if (c === 92) out += "\\\\";
      else if (c === 8) out += "\\b";
      else if (c === 9) out += "\\t";
      else if (c === 10) out += "\\n";
      else if (c === 12) out += "\\f";
      else if (c === 13) out += "\\r";
      else out += `\\u00${HEX[c >> 4] ?? "0"}${HEX[c & 15] ?? "0"}`;
      chunkStart = i + 1;
    }
  }
  out += value.slice(chunkStart) + '"';
  return out;
}

type SerializeTask =
  | { readonly kind: "node"; readonly node: JsonNode }
  | { readonly kind: "text"; readonly text: string };

/**
 * Iterative canonical JSONB serializer matching `jsonb-canonical.ts` byte-for-byte
 * (`": "` after object colons, `", "` after separators, keys sorted by `(utf8ByteLength, byteOrder)`).
 */
function serializeJsonb(root: JsonNode): string {
  const parts: string[] = [];
  let bytes = 0;
  const push = (s: string): void => {
    bytes += utf8ByteLength(s);
    if (bytes > MAX_TEXT_OUTPUT_BYTES)
      throw new ExecutionError(
        "JSON_QUERY result exceeds maximum size",
        "MINNOW_JSON_SIZE",
        "54000",
      );
    parts.push(s);
  };
  const stack: SerializeTask[] = [{ kind: "node", node: root }];
  while (stack.length > 0) {
    const task = stack.pop();
    if (task === undefined) break;
    if (task.kind === "text") {
      push(task.text);
      continue;
    }
    const node = task.node;
    switch (node.kind) {
      case "null":
        push("null");
        break;
      case "bool":
        push(node.value ? "true" : "false");
        break;
      case "number":
        push(node.raw);
        break;
      case "string":
        push(encodeJsonString(node.value));
        break;
      case "array":
        push("[");
        stack.push({ kind: "text", text: "]" });
        for (let i = node.items.length - 1; i >= 0; i--) {
          const item = node.items[i];
          if (item === undefined) continue;
          stack.push({ kind: "node", node: item });
          if (i > 0) stack.push({ kind: "text", text: ", " });
        }
        break;
      case "object": {
        const keys = [...node.entries.keys()].sort(compareJsonbKey);
        push("{");
        stack.push({ kind: "text", text: "}" });
        for (let i = keys.length - 1; i >= 0; i--) {
          const key = keys[i];
          if (key === undefined) continue;
          const entry = node.entries.get(key);
          if (entry === undefined) continue;
          stack.push({ kind: "node", node: entry });
          stack.push({ kind: "text", text: `${encodeJsonString(key)}: ` });
          if (i > 0) stack.push({ kind: "text", text: ", " });
        }
        break;
      }
    }
  }
  return parts.join("");
}

type PathMode = "lax" | "strict";
type PathStep =
  | { readonly kind: "member"; readonly name: string }
  | { readonly kind: "index"; readonly index: number }
  | { readonly kind: "wildcardMember" }
  | { readonly kind: "wildcardIndex" }
  | { readonly kind: "nonIntIndex" };

interface CompiledPath {
  readonly mode: PathMode;
  readonly steps: readonly PathStep[];
}

function invalidPath(message: string): never {
  throw new ExecutionError(message, "MINNOW_JSON_PATH", "42601");
}

function parsePath(raw: string, caller: string): CompiledPath {
  let text = raw.trim();
  if (text.length > MAX_PATH_CHARS)
    throw new ExecutionError(`${caller} path exceeds maximum length`, "MINNOW_JSON_PATH", "54000");
  let mode: PathMode = "lax";
  const modeMatch = /^(lax|strict)\s+(.*)$/isu.exec(text);
  if (modeMatch?.[1] !== undefined && modeMatch[2] !== undefined) {
    mode = modeMatch[1].toLowerCase() === "strict" ? "strict" : "lax";
    text = modeMatch[2].trim();
  }
  if (!text.startsWith("$")) invalidPath(`${caller} paths must start with $`);
  const steps: PathStep[] = [];
  let i = 1;
  while (i < text.length) {
    while (i < text.length && /\s/u.test(text[i] ?? "")) i += 1;
    if (i >= text.length) break;
    if (text[i] === ".") {
      i += 1;
      while (i < text.length && /\s/u.test(text[i] ?? "")) i += 1;
      if (text[i] === "*") {
        i += 1;
        steps.push({ kind: "wildcardMember" });
        continue;
      }
      if (text[i] === '"') {
        const start = i;
        i += 1;
        let escaped = false;
        while (i < text.length) {
          const ch = text[i];
          if (escaped) {
            escaped = false;
            i += 1;
          } else if (ch === "\\") {
            escaped = true;
            i += 1;
          } else if (ch === '"') {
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
          invalidPath(`invalid ${caller} path`);
        }
        steps.push({ kind: "member", name: member });
        continue;
      }
      const start = i;
      while (i < text.length && /[A-Za-z0-9_$]/u.test(text[i] ?? "")) i += 1;
      if (i === start) invalidPath(`${caller} path expects a member name after .`);
      steps.push({ kind: "member", name: text.slice(start, i) });
      continue;
    }
    if (text[i] === "[") {
      const close = text.indexOf("]", i);
      if (close === -1) invalidPath(`${caller} path has an unclosed subscript`);
      const inner = text.slice(i + 1, close).trim();
      i = close + 1;
      if (inner === "*") {
        steps.push({ kind: "wildcardIndex" });
        continue;
      }
      if (/^\d+$/u.test(inner)) {
        steps.push({ kind: "index", index: Number(inner) });
        continue;
      }
      if (/^"(?:[^"\\]|\\.)*"$/u.test(inner)) {
        // Valid jsonpath string literal inside array subscript: evaluates to non-integer index (empty in lax mode).
        steps.push({ kind: "nonIntIndex" });
        continue;
      }
      invalidPath(`${caller} path subscript is invalid: ${inner}`);
    }
    invalidPath(`invalid ${caller} path: ${text}`);
  }
  return { mode, steps };
}

/**
 * Evaluates a SQL/JSON path in `lax` (default) or `strict` mode, returning the result sequence.
 * - `lax` member access unwraps one level of array before accessing object members.
 * - `lax` subscript access wraps a non-array item as a 1-element array (`[0]` selects the item).
 */
function evalPath(root: JsonNode, path: CompiledPath): JsonNode[] {
  let current: JsonNode[] = [root];
  for (const step of path.steps) {
    if (current.length === 0) return current;
    const next: JsonNode[] = [];
    if (step.kind === "member") {
      for (const item of current) {
        if (item.kind === "object") {
          const value = item.entries.get(step.name);
          if (value !== undefined) next.push(value);
        } else if (path.mode === "lax" && item.kind === "array") {
          for (const elem of item.items) {
            if (elem.kind === "object") {
              const value = elem.entries.get(step.name);
              if (value !== undefined) next.push(value);
            }
          }
        }
      }
    } else if (step.kind === "wildcardMember") {
      for (const item of current) {
        if (item.kind === "object") {
          for (const value of item.entries.values()) next.push(value);
        } else if (path.mode === "lax" && item.kind === "array") {
          for (const elem of item.items) {
            if (elem.kind === "object") {
              for (const value of elem.entries.values()) next.push(value);
            }
          }
        }
      }
    } else if (step.kind === "index") {
      for (const item of current) {
        if (item.kind === "array") {
          const elem = item.items[step.index];
          if (elem !== undefined) next.push(elem);
        } else if (path.mode === "lax" && step.index === 0) {
          next.push(item);
        }
      }
    } else if (step.kind === "wildcardIndex") {
      for (const item of current) {
        if (item.kind === "array") {
          for (const elem of item.items) next.push(elem);
        } else if (path.mode === "lax") {
          next.push(item);
        }
      }
    } else {
      // nonIntIndex: empty sequence
    }
    current = next;
  }
  return current;
}

function parseDocumentOrThrow(source: string): JsonNode {
  try {
    return parseStrictJson(source, true);
  } catch (error) {
    if (error instanceof JsonSyntaxError)
      throw new ExecutionError(
        `invalid input syntax for type json: ${error.message}`,
        "MINNOW_INVALID_JSON",
        "22P02",
      );
    throw error;
  }
}

/** Compiles `json_value`, `json_query`, `json_exists`, and `is_json` scalar kernels. */
export function compileSqlJson(
  fn: string,
  type: PhysicalType,
  args: readonly Compiled[],
  arena: OutputArena,
): Compiled {
  const [docArg, secondArg] = args;
  if (docArg === undefined || secondArg === undefined)
    throw new TypeError(`${fn} expects 2 arguments`);

  let cachedPathText: string | undefined;
  let cachedPath: CompiledPath | undefined;
  const getPath = (path: string, caller: string): CompiledPath => {
    if (cachedPath !== undefined && cachedPathText === path) return cachedPath;
    const parsed = parsePath(path, caller);
    cachedPathText = path;
    cachedPath = parsed;
    return parsed;
  };

  if (fn === "is_json") {
    const out = arena.flat({ kind: "bool" });
    return {
      type: { kind: "bool" },
      evaluate(batch: Batch, rows: Selection | null): Vector {
        const d = docArg.evaluate(batch, rows);
        const k = secondArg.evaluate(batch, rows);
        const values = (out.vector.data as { values: Uint8Array }).values;
        let nulls = false;
        const count = countIn(rows, batch.length);
        const idx = rowsIn(rows);
        for (let i = 0; i < count; i++) {
          const row = idx[i] ?? 0;
          if (!isValidSlot(d, row) || !isValidSlot(k, row)) {
            setValidity(out.validity, row, false);
            nulls = true;
            continue;
          }
          const kind = readText(k, row);
          let parsed: JsonNode | null = null;
          try {
            parsed = parseStrictJson(readText(d, row), false);
          } catch (error) {
            if (!(error instanceof JsonSyntaxError)) throw error;
          }
          let ok = false;
          if (parsed !== null) {
            switch (kind) {
              case "object":
                ok = parsed.kind === "object";
                break;
              case "array":
                ok = parsed.kind === "array";
                break;
              case "scalar":
                ok = parsed.kind !== "object" && parsed.kind !== "array";
                break;
              default:
                ok = true;
                break;
            }
          }
          values[row] = ok ? 1 : 0;
          setValidity(out.validity, row, true);
        }
        out.vector.length = batch.length;
        out.vector.validity = nulls ? out.validity : null;
        return out.vector;
      },
    };
  }

  if (fn === "json_exists") {
    const out = arena.flat({ kind: "bool" });
    return {
      type: { kind: "bool" },
      evaluate(batch: Batch, rows: Selection | null): Vector {
        const d = docArg.evaluate(batch, rows);
        const p = secondArg.evaluate(batch, rows);
        const values = (out.vector.data as { values: Uint8Array }).values;
        let nulls = false;
        const count = countIn(rows, batch.length);
        const idx = rowsIn(rows);
        for (let i = 0; i < count; i++) {
          const row = idx[i] ?? 0;
          if (!isValidSlot(d, row) || !isValidSlot(p, row)) {
            setValidity(out.validity, row, false);
            nulls = true;
            continue;
          }
          const path = getPath(readText(p, row), "JSON_EXISTS");
          const root = parseDocumentOrThrow(readText(d, row));
          values[row] = evalPath(root, path).length > 0 ? 1 : 0;
          setValidity(out.validity, row, true);
        }
        out.vector.length = batch.length;
        out.vector.validity = nulls ? out.validity : null;
        return out.vector;
      },
    };
  }

  if (fn === "json_value") {
    const out = new VarlenTextOut(type, arena);
    return {
      type,
      evaluate(batch: Batch, rows: Selection | null): Vector {
        const d = docArg.evaluate(batch, rows);
        const p = secondArg.evaluate(batch, rows);
        return out.build(batch.length, rows, "json_value", (row) => {
          if (!isValidSlot(d, row) || !isValidSlot(p, row)) return null;
          const path = getPath(readText(p, row), "JSON_VALUE");
          const root = parseDocumentOrThrow(readText(d, row));
          const results = evalPath(root, path);
          if (results.length !== 1) return null;
          const found = results[0];
          if (found === undefined) return null;
          switch (found.kind) {
            case "string":
              return found.value;
            case "number":
              return found.raw;
            case "bool":
              return found.value ? "t" : "f";
            case "null":
            case "array":
            case "object":
              return null;
          }
        });
      },
    };
  }

  if (fn === "json_query") {
    const out = new VarlenTextOut(type, arena);
    return {
      type,
      evaluate(batch: Batch, rows: Selection | null): Vector {
        const d = docArg.evaluate(batch, rows);
        const p = secondArg.evaluate(batch, rows);
        return out.build(batch.length, rows, "json_query", (row) => {
          if (!isValidSlot(d, row) || !isValidSlot(p, row)) return null;
          const path = getPath(readText(p, row), "JSON_QUERY");
          const root = parseDocumentOrThrow(readText(d, row));
          const results = evalPath(root, path);
          if (results.length !== 1) return null;
          const found = results[0];
          if (found === undefined) return null;
          return serializeJsonb(found);
        });
      },
    };
  }

  throw new TypeError(`Unknown SQL/JSON kernel: ${fn}`);
}
