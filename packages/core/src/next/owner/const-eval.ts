/**
 * Evaluates a column-free, parameter-free 1.0 IR `ScalarExpr` through the real expression kernels
 * on a 1-row empty batch so compile-time constant folding and error-ordering share one exact
 * implementation with runtime execution.
 */
import { ExecutionError } from "../exec/errors.js";
import { compileExpr, type ParameterSlots } from "../exec/kernels/compile.js";
import { ExpressionMemoryError, OutputArena, validAt } from "../exec/kernels/vectors.js";
import type { ScalarExpr } from "../ir/ir.js";
import type { ScalarConstResult } from "../lower/const-eval.js";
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

function typeKey(type: PhysicalType): string {
  switch (type.kind) {
    case "int32":
      return `int32:${String(type.bits)}`;
    case "decimal":
      return `decimal:${String(type.precision ?? "")}:${String(type.scale ?? "")}`;
    case "text":
      return `text:${String(type.maxLength ?? "")}:${type.fixed === true ? "f" : ""}`;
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

export function evalConstScalar(expr: ScalarExpr): ScalarConstResult {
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
    const compiled = compileExpr(expr, { arena, params: EMPTY_PARAMS, input: [] });
    const vec = compiled.evaluate(ONE_ROW_BATCH, null);
    if (isNullAt0(vec)) {
      return { ok: true, isNull: true, key: `const:null:${typeKey(vec.type)}` };
    }
    const { flat, slot } = flatSlot(vec);
    const encoded = encodeValueKey(flat, slot);
    return {
      ok: true,
      isNull: false,
      ...encoded,
    };
  } catch (error) {
    if (error instanceof ExpressionMemoryError) return { ok: false, mayError: false };
    if (error instanceof ExecutionError) return { ok: false, mayError: true };
    return { ok: false, mayError: false };
  } finally {
    arena.close();
  }
}
