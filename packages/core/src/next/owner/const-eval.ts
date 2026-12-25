/**
 * Evaluates a column-free, parameter-free 1.0 IR `ScalarExpr` through the real expression kernels
 * on a 1-row empty batch so compile-time constant folding and error-ordering share one exact
 * implementation with runtime execution.
 */
import { ExecutionError } from "../exec/errors.js";
import { compileExpr, type ParameterSlots } from "../exec/kernels/compile.js";
import { ExpressionMemoryError, OutputArena, validAt } from "../exec/kernels/vectors.js";
import { RowExpressionHost } from "../exec/row-expr-host.js";
import type { ScalarExpr } from "../ir/ir.js";
import {
  CHECKED_JSON_LENGTH,
  readsJsonNow,
  type ScalarConstResult,
} from "../lower/active-const-eval.js";
import type { PhysicalType } from "../types.js";
import { decodeUtf8, type ByteCharge } from "../vector/varlen.js";
import {
  coefficientAt,
  scaleAt,
  specialAt,
  type Batch,
  type FlatVector,
  type Vector,
} from "../vector/vector.js";

const ONE_ROW_BATCH: Batch = { length: 1, columns: [], selection: null };
const EMPTY_PARAMS: ParameterSlots = { slots: [] };
const MAX_CONST_EVAL_BYTES = 16 * 1024 * 1024;
const CONST_SCALAR_CACHE_MAX = 256;
const MAX_CACHE_KEY_LEN = 16_384;
const VOLATILE_IR_FNS = new Set(["nextval", "currval", "setval", "random", "gen_random_uuid"]);
const constScalarCache = new Map<string, ScalarConstResult>();

function typeKey(type: PhysicalType): string {
  switch (type.kind) {
    case "int32":
      return `int32:${String(type.bits)}`;
    case "decimal":
      return `decimal:${String(type.precision ?? "")}:${String(type.scale ?? "")}`;
    case "text":
      return `text:${String(type.maxLength ?? "")}:${type.fixed === true ? "f" : ""}`;
    case "json":
      return type.binary ? "jsonb" : "json";
    case "timestamp":
      return type.zoned ? "timestamptz" : "timestamp";
    case "enum":
      return `enum:${type.name}`;
    case "array":
      return `array:${typeKey(type.element)}`;
    default:
      return type.kind;
  }
}

function isCacheableType(type: PhysicalType): boolean {
  if (type.kind === "enum" || type.kind === "locator") return false;
  if (type.kind === "array") return isCacheableType(type.element);
  return true;
}

function scalarExprCacheKey(expr: ScalarExpr): string | null {
  const parts: string[] = [];
  let len = 0;
  const push = (s: string): boolean => {
    len += s.length;
    if (len > MAX_CACHE_KEY_LEN) return false;
    parts.push(s);
    return true;
  };
  const visit = (node: ScalarExpr): boolean => {
    if (!isCacheableType(node.type)) return false;
    switch (node.op) {
      case "column":
      case "param":
        return false;
      case "literal": {
        if (isNullAt0(node.value)) return push(`L:null:${typeKey(node.type)}`);
        const enc = encodeValueKey(node.value, 0);
        return push(`L:${enc.key}`);
      }
      case "call": {
        if (VOLATILE_IR_FNS.has(node.fn)) return false;
        if (!push(`C:${node.fn}:${typeKey(node.type)}(`)) return false;
        for (let i = 0; i < node.args.length; i++) {
          if (i > 0 && !push(",")) return false;
          const arg = node.args[i];
          if (arg === undefined || !visit(arg)) return false;
        }
        return push(")");
      }
      case "cast":
        return (
          push(
            `K:${typeKey(node.type)}:${node.assignment === true ? "1" : "0"}:${node.implicit === true ? "1" : "0"}(`,
          ) &&
          visit(node.input) &&
          push(")")
        );
      case "compare":
        return (
          push(`P:${node.cmp}:${node.collation ?? ""}(`) &&
          visit(node.left) &&
          push(",") &&
          visit(node.right) &&
          push(")")
        );
      case "distinctFrom":
        return (
          push(`D:${node.negated ? "1" : "0"}(`) &&
          visit(node.left) &&
          push(",") &&
          visit(node.right) &&
          push(")")
        );
      case "and":
      case "or": {
        if (!push(node.op === "and" ? "A(" : "O(")) return false;
        for (let i = 0; i < node.args.length; i++) {
          if (i > 0 && !push(",")) return false;
          const arg = node.args[i];
          if (arg === undefined || !visit(arg)) return false;
        }
        return push(")");
      }
      case "not":
        return push("N(") && visit(node.arg) && push(")");
      case "isNull":
        return push(`Z:${node.negated ? "1" : "0"}(`) && visit(node.arg) && push(")");
      case "case": {
        if (!push(`S:${typeKey(node.type)}(`)) return false;
        for (let i = 0; i < node.branches.length; i++) {
          const b = node.branches[i];
          if (b === undefined) return false;
          if (i > 0 && !push(",")) return false;
          if (!visit(b.when) || !push("=>") || !visit(b.then)) return false;
        }
        if (node.otherwise !== null) {
          if (!push(";") || !visit(node.otherwise)) return false;
        }
        return push(")");
      }
      case "inList": {
        if (!push(`I:${node.negated ? "1" : "0"}:${node.collation ?? ""}(`)) return false;
        if (!visit(node.arg) || !push(";")) return false;
        for (let i = 0; i < node.list.length; i++) {
          if (i > 0 && !push(",")) return false;
          const item = node.list[i];
          if (item === undefined || !visit(item)) return false;
        }
        return push(")");
      }
      case "like":
        return (
          push(
            `M:${node.mode}:${node.collation ?? ""}:${node.negated ? "1" : "0"}:${node.escape === null ? "" : JSON.stringify(node.escape)}(`,
          ) &&
          visit(node.arg) &&
          push(",") &&
          visit(node.pattern) &&
          push(")")
        );
    }
  };
  return visit(expr) ? parts.join("") : null;
}

function flatSlot(vec: Vector): { readonly flat: FlatVector; readonly slot: number } {
  if (vec.form === "constant") return { flat: vec.value, slot: 0 };
  if (vec.form === "dictionary") {
    return { flat: vec.dictionary, slot: vec.codes[0] ?? 0 };
  }
  return { flat: vec, slot: 0 };
}

function isNullAt0(vec: Vector): boolean {
  if (vec.form === "constant") return !validAt(vec.value.validity, 0);
  if (vec.form === "dictionary") {
    if (!validAt(vec.validity, 0)) return true;
    return !validAt(vec.dictionary.validity, vec.codes[0] ?? 0);
  }
  return !validAt(vec.validity, 0);
}

function encodeValueKey(
  flat: FlatVector,
  slot: number,
): {
  readonly key: string;
  readonly bool?: boolean;
  readonly text?: string;
} {
  const tk = typeKey(flat.type);
  const data = flat.data;
  switch (data.layout) {
    case "bool": {
      const b = (data.values[slot] ?? 0) !== 0;
      return { key: `const:bool:${String(b)}`, bool: b };
    }
    case "i32":
      return { key: `const:${tk}:${String(data.values[slot] ?? 0)}` };
    case "f32":
    case "f64": {
      const v = data.values[slot] ?? 0;
      return { key: `const:${tk}:${Object.is(v, -0) ? "-0" : String(v)}` };
    }
    case "int64": {
      const v =
        data.values.repr === "safe"
          ? BigInt(data.values.values[slot] ?? 0)
          : (data.values.values[slot] ?? 0n);
      return { key: `const:${tk}:${v.toString()}` };
    }
    case "decimal": {
      const sp = specialAt(data, slot);
      if (sp !== 0) return { key: `const:${tk}:sp:${String(sp)}` };
      const c = coefficientAt(data, slot);
      const s = scaleAt(data, slot);
      return { key: `const:${tk}:${c.toString()}:${String(s)}` };
    }
    case "varlen": {
      if (flat.type.kind === "text" || flat.type.kind === "json") {
        const text = decodeUtf8(data, slot);
        return {
          key: `const:${tk}:${JSON.stringify(text)}`,
          ...(flat.type.kind === "text" ? { text } : {}),
        };
      }
      const start = data.offsets[slot] ?? 0;
      const end = data.offsets[slot + 1] ?? start;
      let hex = "";
      for (let i = start; i < end; i++) {
        hex += (data.bytes[i] ?? 0).toString(16).padStart(2, "0");
      }
      return { key: `const:${tk}:${hex}` };
    }
    case "fixed16": {
      const base = slot * 16;
      let hex = "";
      for (let i = 0; i < 16; i++) {
        hex += (data.bytes[base + i] ?? 0).toString(16).padStart(2, "0");
      }
      return { key: `const:${tk}:${hex}` };
    }
    case "interval": {
      const months = data.months[slot] ?? 0;
      const days = data.days[slot] ?? 0;
      const micros =
        data.micros.repr === "safe"
          ? BigInt(data.micros.values[slot] ?? 0)
          : (data.micros.values[slot] ?? 0n);
      return { key: `const:${tk}:${String(months)}:${String(days)}:${micros.toString()}` };
    }
  }
}

/** Whether `expr` is a constant's jsonb input, `'{"a": 1}'::jsonb`, that is read here. */
function readsJsonb(expr: ScalarExpr, checksInput: boolean): boolean {
  if (expr.op !== "cast" || expr.type.kind !== "json" || !expr.type.binary) return false;
  if (expr.input.op !== "literal") return false;
  const { data } = expr.input.value;
  if (checksInput) return true;
  if (data.layout !== "varlen" || data.bytes.length > CHECKED_JSON_LENGTH) return false;
  return readsJsonNow(decodeUtf8(data, 0));
}

export function evalConstScalar(expr: ScalarExpr, checksInput = false): ScalarConstResult {
  // A jsonb input is read once, so its key, as long as itself, would be made for nothing.
  const jsonb = checksInput && readsJsonb(expr, true);
  const cacheKey = jsonb ? null : scalarExprCacheKey(expr);
  if (cacheKey !== null) {
    const cached = constScalarCache.get(cacheKey);
    if (cached !== undefined) {
      constScalarCache.delete(cacheKey);
      constScalarCache.set(cacheKey, cached);
      return cached;
    }
  }
  const storeCache = (result: ScalarConstResult): ScalarConstResult => {
    if (cacheKey !== null) {
      if (constScalarCache.size >= CONST_SCALAR_CACHE_MAX) {
        const oldest = constScalarCache.keys().next().value;
        if (oldest !== undefined) constScalarCache.delete(oldest);
      }
      constScalarCache.set(cacheKey, result);
    }
    return result;
  };
  let held = 0;
  const charge: ByteCharge = {
    allocate(bytes) {
      if (held + bytes > MAX_CONST_EVAL_BYTES) return false;
      held += bytes;
      return true;
    },
    free(bytes) {
      held -= bytes;
    },
  };
  const arena = new OutputArena(charge, 1);
  try {
    // The JSON kernels run on a host; outside a suspendable epoch it runs them to the end.
    if (readsJsonb(expr, checksInput)) new RowExpressionHost(arena);
    const compiled = compileExpr(expr, { arena, params: EMPTY_PARAMS, input: [] });
    const vec = compiled.evaluate(ONE_ROW_BATCH, null);
    if (isNullAt0(vec)) {
      return storeCache({ ok: true, isNull: true, key: `const:null:${typeKey(vec.type)}` });
    }
    const { flat, slot } = flatSlot(vec);
    if (jsonb && flat.data.layout === "varlen")
      return { ok: true, isNull: false, key: "", json: decodeUtf8(flat.data, slot) };
    const encoded = encodeValueKey(flat, slot);
    return storeCache({
      ok: true,
      isNull: false,
      ...encoded,
    });
  } catch (error) {
    if (error instanceof ExpressionMemoryError) return { ok: false, mayError: false };
    if (error instanceof ExecutionError)
      return storeCache({
        ok: false,
        mayError: true,
        error: { message: error.message, sqlState: error.sqlState },
      });
    return { ok: false, mayError: false };
  } finally {
    arena.close();
  }
}
