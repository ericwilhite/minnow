/**
 * Self-contained SQL/JSON 2023 scalar kernels (`json_value`, `json_query`, `json_exists`,
 * `is_json`) matching PostgreSQL 18 semantics and SQLSTATEs.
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

const MAX_JSON_DEPTH = 1000;
const MAX_PATH_CHARS = 16_384;
const UTF8_DECODER = new TextDecoder();
const UTF8_ENCODER = new TextEncoder();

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
  | { readonly kind: "array"; readonly items: readonly JsonNode[] }
  | { readonly kind: "object"; readonly entries: ReadonlyMap<string, JsonNode> };

class JsonSyntaxError extends Error {}

function parseStrictJson(source: string): JsonNode {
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
            const hex = source.slice(pos, pos + 4);
            if (!/^[0-9a-fA-F]{4}$/u.test(hex))
              throw new JsonSyntaxError("invalid unicode escape in JSON string");
            const code = parseInt(hex, 16);
            if (code === 0) throw new JsonSyntaxError("\\u0000 cannot be converted to text");
            pos += 4;
            out += String.fromCharCode(code);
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
    return { kind: "number", raw: source.slice(start, pos) };
  };

  const parseValue = (depth: number): JsonNode => {
    if (depth > MAX_JSON_DEPTH)
      throw new ExecutionError("JSON nesting depth exceeded", "MINNOW_JSON_DEPTH", "54000");
    skipWs();
    if (pos >= len) throw new JsonSyntaxError("unexpected end of JSON input");
    const ch = source.charCodeAt(pos);
    if (ch === 34) return { kind: "string", value: parseString() };
    if (ch === 123) {
      pos++;
      const entries = new Map<string, JsonNode>();
      skipWs();
      if (pos < len && source.charCodeAt(pos) === 125) {
        pos++;
        return { kind: "object", entries };
      }
      for (;;) {
        skipWs();
        if (pos >= len || source.charCodeAt(pos) !== 34)
          throw new JsonSyntaxError("expected object key");
        const key = parseString();
        skipWs();
        if (pos >= len || source.charCodeAt(pos) !== 58)
          throw new JsonSyntaxError("expected ':' after object key");
        pos++;
        const value = parseValue(depth + 1);
        entries.set(key, value);
        skipWs();
        if (pos >= len) throw new JsonSyntaxError("unterminated JSON object");
        const sep = source.charCodeAt(pos);
        if (sep === 125) {
          pos++;
          return { kind: "object", entries };
        }
        if (sep !== 44) throw new JsonSyntaxError("expected ',' or '}' in JSON object");
        pos++;
      }
    }
    if (ch === 91) {
      pos++;
      const items: JsonNode[] = [];
      skipWs();
      if (pos < len && source.charCodeAt(pos) === 93) {
        pos++;
        return { kind: "array", items };
      }
      for (;;) {
        items.push(parseValue(depth + 1));
        skipWs();
        if (pos >= len) throw new JsonSyntaxError("unterminated JSON array");
        const sep = source.charCodeAt(pos);
        if (sep === 93) {
          pos++;
          return { kind: "array", items };
        }
        if (sep !== 44) throw new JsonSyntaxError("expected ',' or ']' in JSON array");
        pos++;
      }
    }
    if (ch === 116 && source.startsWith("true", pos)) {
      pos += 4;
      return { kind: "bool", value: true };
    }
    if (ch === 102 && source.startsWith("false", pos)) {
      pos += 5;
      return { kind: "bool", value: false };
    }
    if (ch === 110 && source.startsWith("null", pos)) {
      pos += 4;
      return { kind: "null" };
    }
    if (ch === 45 || (ch >= 48 && ch <= 57)) return parseNumber();
    throw new JsonSyntaxError(`unexpected token in JSON at position ${String(pos)}`);
  };

  const root = parseValue(0);
  skipWs();
  if (pos !== len) throw new JsonSyntaxError("trailing tokens after JSON value");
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

function serializeJsonb(node: JsonNode, budget: { bytes: number }): string {
  const track = (s: string): string => {
    budget.bytes += utf8ByteLength(s);
    if (budget.bytes > MAX_TEXT_OUTPUT_BYTES)
      throw new ExecutionError(
        "JSON_QUERY result exceeds maximum size",
        "MINNOW_JSON_SIZE",
        "54000",
      );
    return s;
  };
  switch (node.kind) {
    case "null":
      return track("null");
    case "bool":
      return track(node.value ? "true" : "false");
    case "number":
      return track(node.raw);
    case "string":
      return track(JSON.stringify(node.value));
    case "array": {
      const parts: string[] = [];
      for (const item of node.items) {
        parts.push(serializeJsonb(item, budget));
      }
      return track(`[${parts.join(",")}]`);
    }
    case "object": {
      const keys = [...node.entries.keys()].sort(compareJsonbKey);
      const parts: string[] = [];
      for (const k of keys) {
        const entry = node.entries.get(k);
        if (entry === undefined) continue;
        const keyJson = JSON.stringify(k);
        const valJson = serializeJsonb(entry, budget);
        parts.push(`${keyJson}:${valJson}`);
      }
      return track(`{${parts.join(",")}}`);
    }
  }
}

type PathStep =
  | { readonly kind: "member"; readonly name: string }
  | { readonly kind: "index"; readonly index: number };

function parsePath(raw: string, caller: string): readonly PathStep[] {
  const text = raw.trim();
  if (text.length > MAX_PATH_CHARS)
    throw new ExecutionError(`${caller} path exceeds maximum length`, "MINNOW_JSON_PATH", "54000");
  if (!text.startsWith("$"))
    throw new ExecutionError(`${caller} paths must start with $`, "MINNOW_JSON_PATH", "42602");
  const steps: PathStep[] = [];
  let i = 1;
  while (i < text.length) {
    if (text[i] === ".") {
      i += 1;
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
          throw new ExecutionError(`invalid ${caller} path`, "MINNOW_JSON_PATH", "42602");
        }
        steps.push({ kind: "member", name: member });
        continue;
      }
      const start = i;
      while (i < text.length && /[A-Za-z0-9_]/u.test(text[i] ?? "")) i += 1;
      if (i === start)
        throw new ExecutionError(
          `${caller} path expects a member name after .`,
          "MINNOW_JSON_PATH",
          "42602",
        );
      steps.push({ kind: "member", name: text.slice(start, i) });
      continue;
    }
    if (text[i] === "[") {
      const close = text.indexOf("]", i);
      if (close === -1)
        throw new ExecutionError(
          `${caller} path has an unclosed subscript`,
          "MINNOW_JSON_PATH",
          "42602",
        );
      const inner = text.slice(i + 1, close).trim();
      i = close + 1;
      if (/^\d+$/u.test(inner)) {
        steps.push({ kind: "index", index: Number(inner) });
        continue;
      }
      const quoted = /^'(.*)'$/u.exec(inner) ?? /^"(.*)"$/u.exec(inner);
      if (quoted?.[1] !== undefined) {
        steps.push({ kind: "member", name: quoted[1] });
        continue;
      }
      throw new ExecutionError(
        `${caller} path subscript is invalid: ${inner}`,
        "MINNOW_JSON_PATH",
        "42602",
      );
    }
    throw new ExecutionError(`invalid ${caller} path: ${text}`, "MINNOW_JSON_PATH", "42602");
  }
  return steps;
}

function evalPath(root: JsonNode, steps: readonly PathStep[]): JsonNode | undefined {
  let current: JsonNode | undefined = root;
  for (const step of steps) {
    if (current === undefined) return undefined;
    if (step.kind === "index") {
      if (current.kind !== "array") return undefined;
      if (step.index < 0 || step.index >= current.items.length) return undefined;
      current = current.items[step.index];
    } else {
      if (current.kind !== "object") return undefined;
      current = current.entries.get(step.name);
    }
  }
  return current;
}

function parseDocumentOrThrow(source: string): JsonNode {
  try {
    return parseStrictJson(source);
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
  let cachedSteps: readonly PathStep[] | undefined;
  const getSteps = (path: string, caller: string): readonly PathStep[] => {
    if (cachedSteps !== undefined && cachedPathText === path) return cachedSteps;
    const parsed = parsePath(path, caller);
    cachedPathText = path;
    cachedSteps = parsed;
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
            parsed = parseStrictJson(readText(d, row));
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
          const steps = getSteps(readText(p, row), "JSON_EXISTS");
          const root = parseDocumentOrThrow(readText(d, row));
          values[row] = evalPath(root, steps) !== undefined ? 1 : 0;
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
          const steps = getSteps(readText(p, row), "JSON_VALUE");
          const root = parseDocumentOrThrow(readText(d, row));
          const found = evalPath(root, steps);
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
          const steps = getSteps(readText(p, row), "JSON_QUERY");
          const root = parseDocumentOrThrow(readText(d, row));
          const found = evalPath(root, steps);
          if (found === undefined) return null;
          return serializeJsonb(found, { bytes: 0 });
        });
      },
    };
  }

  throw new TypeError(`Unknown SQL/JSON kernel: ${fn}`);
}
