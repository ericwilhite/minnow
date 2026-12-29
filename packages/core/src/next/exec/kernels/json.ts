/** Resumable JSON kernels with prepaid workspace and borrowed variable-result lifetimes. */
import type { PhysicalType } from "../../types.js";
import type { Batch, FlatVector, Selection, Vector } from "../../vector/vector.js";
import { ExecutionError, UnsupportedPlanError } from "../errors.js";
import type { Slice, SlicedJob } from "../slices.js";
import {
  SCRATCH_POOL_MAX_BYTES,
  scratchCapacity,
  type ScratchBufferPool,
} from "../scratch-pool.js";
import { jsonValue, JSON_VALUE_KINDS } from "./json-value.js";
import {
  JsonScan,
  decodeJsonStringSync,
  extractJsonFieldSync,
  validateJsonSync,
} from "./json-scan.js";
import { JsonOutput } from "./json-output.js";
import { IS_NULL, jsonRowWriter, NO_ROOM, READ_BYTES, type JsonRowWriter } from "./json-parts.js";
import { canonicalJsonb } from "./jsonb-canonical.js";
import { fillVarlenOffsetGap } from "./text.js";
import {
  ExpressionMemoryError,
  ascendingSelection,
  countIn,
  flatOf,
  rowsIn,
  isValidSlot,
  slotIndex,
  slotOf,
  type Compiled,
  type OutputArena,
} from "./vectors.js";

const CONSTRUCTORS = new Set([
  "json_record",
  "json_record_value",
  "json_object",
  "json_build_object",
  "jsonb_build_object",
  "json_build_array",
  "jsonb_build_array",
  "json_array",
  "to_json",
  "to_jsonb",
]);

export interface JsonMemory {
  take(bytes: number): SlicedJob<void>;
  /** Takes the bytes if there is room for them now; a refusal changes nothing. Absent: never. */
  tryTake?(bytes: number): boolean;
  free(bytes: number): void;
}
/** A native byte-valued row serializer using the same admitted, cancellable runner. */
export type ByteRowWriter = (
  vectors: readonly Vector[],
  row: number,
  output: JsonOutput,
  memory: JsonMemory,
) => SlicedJob<boolean>;
/** The one-pass writer of a `ByteRowWriter`'s rows, or null when only that has one. */
type ByteBatchWriter = (
  vectors: readonly Vector[],
  rows: Uint16Array,
  count: number,
) => JsonRowWriter | null;
export interface SlicedEvalNode {
  run(batch: Batch, rows: Selection | null): SlicedJob<Vector>;
  reset(): void;
  discard(job: SlicedJob<Vector>): void;
}
export interface JsonHost {
  readonly slice: Slice;
  /**
   * Non-zero evaluation epoch while an expression may suspend and replay on the same batch.
   * Volatile scalar kernels (`random`, `gen_random_uuid`) memoize per `(epoch, selection)` so
   * replaying after a suspension never re-invokes them for the same rows.
   */
  readonly volatileEpoch?: number;
  memory(node: SlicedEvalNode): JsonMemory;
  inputsConsumed?(node: SlicedEvalNode): void;
  /** True while `RowExpressionHost` is replaying a suspended expression in the same epoch. */
  readonly replaying?: boolean;
  evaluate(node: SlicedEvalNode, batch: Batch, rows: Selection | null): Vector;
}
const hosts = new WeakMap<OutputArena, JsonHost>();
export function installJsonHost(arena: OutputArena, host: JsonHost): void {
  hosts.set(arena, host);
}
export function jsonHostOf(arena: OutputArena): JsonHost | undefined {
  return hosts.get(arena);
}

const FAST_JSON_BYTES = 4096;
const EMPTY_BYTES = new Uint8Array(0);
const EVERY_WORD = -2;
/** Rows, and output/input bytes, a batch writer runs between deadline checks. */
const CHECK_ROWS = 256;
const WIDE_CHECK_ROWS = 64;
const CHECK_BYTES = 32768;
const WIDE_READ_CHECK_BYTES = 32768;
/** Offsets are int32. */
const MAX_OUTPUT = 0x7fff_ffff;
/** A kept constant beside its bytes: two objects and its offsets. */
const CONSTANT_BYTES = 256;
const heldBytes = (constant: FlatVector): number =>
  CONSTANT_BYTES + (constant.data.layout === "varlen" ? constant.data.bytes.length : 0);

export class JsonNode implements Compiled {
  readonly #output: FlatVector;
  readonly #data: { layout: "varlen"; bytes: Uint8Array; offsets: Int32Array };
  readonly #validity: Uint32Array;
  readonly #memory: JsonMemory;
  readonly #raw: Array<Uint8Array | undefined>;
  readonly #scratch: Uint8Array | null;
  readonly #valStack: Uint8Array | null;
  readonly #span: Int32Array | null;
  /** The word of `#validity` that may hold a bit: none (-1), one, or any (`EVERY_WORD`). */
  #dirtyWord = -1;
  #fastChecks = 0;
  #fastReadBytes = 0;
  #rawBytes = 0;
  /** Whether any `#raw` slot may be set since the last reset. */
  #rawUsed = false;
  #bytes = 0;
  #pooled = false;
  #writing = false;
  readonly #scratchPool: ScratchBufferPool | null;
  /** A cast of a constant, `'{"a": 1}'::jsonb`, is parsed once: its input, and its result. */
  #constantInput: FlatVector | null = null;
  #constantResult: FlatVector | null = null;
  /** Pre-evaluated `args[0]` passed from `evaluate()` into `run()` so non-constant casts avoid evaluating `args[0]` twice. */
  #preEvalFirst: Vector | null = null;
  #preEvalBatch: Batch | null = null;
  readonly #arena: OutputArena | null;
  constructor(
    readonly type: PhysicalType,
    readonly fn: string,
    readonly args: readonly Compiled[],
    readonly host: JsonHost,
    arena: OutputArena,
    readonly rowWriter?: ByteRowWriter,
    readonly batchWriter?: ByteBatchWriter,
  ) {
    // Charge kernel wrappers, frame metadata and bounded cursor temporaries before allocation.
    const rawCapacity =
      type.kind === "json" && type.binary && CONSTRUCTORS.has(fn) ? arena.capacity : 0;
    arena.take(1024 + args.length * 32 + arena.capacity + 8 * rawCapacity + 4096);
    this.#raw = new Array<Uint8Array | undefined>(rawCapacity);
    const isGet = fn === "json_get" || fn === "json_get_text";
    this.#scratch = isGet ? new Uint8Array(FAST_JSON_BYTES) : null;
    this.#valStack = isGet ? new Uint8Array(64) : null;
    this.#span = isGet ? new Int32Array(2) : null;
    const out = arena.flat(type);
    if (out.vector.data.layout !== "varlen") throw new TypeError("Expected variable JSON output");
    this.#arena = fn === "validate_json" || fn === "validate_jsonb" ? arena : null;
    this.#data = { ...out.vector.data };
    this.#output = { ...out.vector, data: this.#data };
    this.#validity = out.validity;
    this.#memory = host.memory(this);
    this.#scratchPool = arena.scratchPool;
  }
  discard(job: SlicedJob<Vector>): void {
    job.return(this.#output);
  }
  #evaluateGetSync(batch: Batch, rows: Selection | null): Vector | null {
    const scratch = this.#scratch;
    const span = this.#span;
    const valStack = this.#valStack;
    if (scratch === null || span === null || valStack === null) return null;
    const count = countIn(rows, batch.length);
    if (count !== 1) return null;
    const firstArg = this.args[0];
    const keyArg = this.args[1];
    if (firstArg === undefined || keyArg === undefined) return null;
    const first = firstArg.evaluate(batch, rows);
    const key = keyArg.evaluate(batch, rows);
    const row = rows !== null ? (rows.rows[0] ?? 0) : 0;
    if (!isValidSlot(first, row) || !isValidSlot(key, row)) {
      this.#clearRow();
      this.#data.bytes = EMPTY_BYTES;
      this.#data.offsets[0] = 0;
      this.#data.offsets[row] = 0;
      this.#data.offsets[row + 1] = 0;
      this.#data.offsets[batch.length] = 0;
      this.#output.length = batch.length;
      this.#output.validity = this.#validity;
      return this.#output;
    }
    const firstFlat = flatOf(first);
    const firstSlot = slotIndex(first, row);
    if (firstFlat.data.layout !== "varlen") throw new TypeError("Expected JSON/text bytes");
    const docBytes = firstFlat.data.bytes;
    const docStart = firstFlat.data.offsets[firstSlot] ?? 0;
    const docEnd = firstFlat.data.offsets[firstSlot + 1] ?? 0;
    const docLen = docEnd - docStart;
    if (docLen > READ_BYTES) return null;
    if (docLen >= CHECK_BYTES && this.host.slice.due()) return null;
    this.#fastReadBytes += docLen;
    const isBinary = first.type.kind === "json" && first.type.binary;
    // Never skip validation on raw json/text inputs; stored/cast jsonb values are already canonical.
    if (!isBinary) {
      if (!validateJsonSync(docBytes, docStart, docEnd, true, valStack)) return null;
    }
    let keyBytes: Uint8Array | null = null;
    let keyStart = 0;
    let keyEnd = 0;
    let keyIndex = 0;
    const keyFlat = flatOf(key);
    const keySlot = slotIndex(key, row);
    if (key.type.kind === "text") {
      if (keyFlat.data.layout !== "varlen") throw new TypeError("Expected JSON/text bytes");
      keyBytes = keyFlat.data.bytes;
      keyStart = keyFlat.data.offsets[keySlot] ?? 0;
      keyEnd = keyFlat.data.offsets[keySlot + 1] ?? 0;
    } else {
      if (keyFlat.data.layout !== "i32") throw new TypeError("JSON index must be int4");
      keyIndex = keyFlat.data.values[keySlot] ?? 0;
    }
    const status = extractJsonFieldSync(
      docBytes,
      docStart,
      docEnd,
      keyBytes,
      keyStart,
      keyEnd,
      keyIndex,
      isBinary,
      span,
    );
    if (status < 0) return null;
    if (status === 0) {
      this.#clearRow();
      this.#data.bytes = EMPTY_BYTES;
      this.#data.offsets[0] = 0;
      this.#data.offsets[row] = 0;
      this.#data.offsets[row + 1] = 0;
      this.#data.offsets[batch.length] = 0;
      this.#output.length = batch.length;
      this.#output.validity = this.#validity;
      return this.#output;
    }
    const sStart = span[0] ?? 0;
    const sEnd = span[1] ?? 0;
    const firstByte = docBytes[sStart] ?? 0;
    let writtenLen: number;
    if (this.fn === "json_get_text") {
      if (firstByte === 110 && sEnd - sStart === 4) {
        this.#clearRow();
        this.#data.bytes = EMPTY_BYTES;
        this.#data.offsets[0] = 0;
        this.#data.offsets[row] = 0;
        this.#data.offsets[row + 1] = 0;
        this.#data.offsets[batch.length] = 0;
        this.#output.length = batch.length;
        this.#output.validity = this.#validity;
        return this.#output;
      }
      if (firstByte === 34) {
        const decoded = decodeJsonStringSync(docBytes, sStart, sEnd, scratch);
        if (decoded < 0) return null;
        writtenLen = decoded;
      } else {
        writtenLen = sEnd - sStart;
        if (writtenLen > scratch.length) return null;
        if (writtenLen <= 32) {
          for (let i = 0; i < writtenLen; i++) scratch[i] = docBytes[sStart + i] ?? 0;
        } else {
          scratch.set(docBytes.subarray(sStart, sEnd), 0);
        }
      }
    } else {
      writtenLen = sEnd - sStart;
      if (writtenLen > scratch.length) return null;
      if (writtenLen <= 32) {
        for (let i = 0; i < writtenLen; i++) scratch[i] = docBytes[sStart + i] ?? 0;
      } else {
        scratch.set(docBytes.subarray(sStart, sEnd), 0);
      }
    }
    this.#clearRow();
    const word = row >>> 5;
    this.#validity[word] = 1 << (row & 31);
    this.#dirtyWord = word;
    this.#data.bytes = writtenLen === 0 ? EMPTY_BYTES : scratch;
    this.#data.offsets[0] = 0;
    this.#data.offsets[row] = 0;
    this.#data.offsets[row + 1] = writtenLen;
    this.#data.offsets[batch.length] = writtenLen;
    this.#output.length = batch.length;
    this.#output.validity = this.#validity;
    return this.#output;
  }
  evaluate(batch: Batch, rows: Selection | null): Vector {
    if (!this.host.replaying && this.#scratch !== null) {
      const checkDue = (this.#fastChecks++ & 63) === 0 || this.#fastReadBytes >= CHECK_BYTES;
      if (checkDue) this.#fastReadBytes = 0;
      if (!checkDue || !this.host.slice.due()) {
        const fast = this.#evaluateGetSync(batch, rows);
        if (fast !== null) return fast;
      }
    }
    if (this.#arena !== null) {
      const input = this.args[0]?.evaluate(batch, rows);
      if (input?.form === "constant") return this.#castConstant(input.value, batch, rows);
      if (input !== undefined && !this.host.replaying) {
        this.#preEvalFirst = input;
        this.#preEvalBatch = batch;
        try {
          return this.host.evaluate(this, batch, rows);
        } finally {
          this.#preEvalFirst = null;
          this.#preEvalBatch = null;
        }
      }
    }
    return this.host.evaluate(this, batch, rows);
  }
  /** Clears the validity the last evaluation left: one word, or every word after `run`. */
  #clearRow(): void {
    if (this.#dirtyWord === EVERY_WORD) this.#validity.fill(0);
    else if (this.#dirtyWord >= 0) this.#validity[this.#dirtyWord] = 0;
    this.#dirtyWord = -1;
  }
  #castConstant(input: FlatVector, batch: Batch, rows: Selection | null): Vector {
    if (this.#constantInput !== input) {
      const result = this.host.evaluate(this, batch, rows);
      if (countIn(rows, batch.length) === 0 || !this.#keep(input, result, rowsIn(rows)[0] ?? 0))
        return result;
    }
    const value = this.#constantResult;
    if (value === null) throw new TypeError("Missing constant JSON");
    return { form: "constant", type: this.type, length: batch.length, value };
  }
  /** Copies the constant's result while it is small and the arena has room; else it is made again. */
  #keep(input: FlatVector, result: Vector, row: number): boolean {
    if (!isValidSlot(result, row)) return false;
    const bytes = valueBytes(result, row);
    if (bytes.length > FAST_JSON_BYTES) return false;
    const held = this.#constantResult === null ? 0 : heldBytes(this.#constantResult);
    try {
      this.#arena?.take(bytes.length + CONSTANT_BYTES);
    } catch (error) {
      if (error instanceof ExpressionMemoryError) return false;
      throw error;
    }
    if (held > 0) this.#arena?.give(held);
    this.#constantInput = input;
    this.#constantResult = {
      form: "flat",
      type: this.type,
      length: 1,
      validity: null,
      data: { layout: "varlen", bytes: bytes.slice(), offsets: Int32Array.of(0, bytes.length) },
    };
    return true;
  }
  reset(): void {
    const returnBuffer =
      this.#pooled &&
      this.#bytes > 0 &&
      this.#data.bytes !== EMPTY_BYTES &&
      this.#data.bytes.buffer.byteLength === this.#bytes
        ? this.#data.bytes.buffer
        : null;
    if (this.#bytes + this.#rawBytes > 0) this.#memory.free(this.#bytes + this.#rawBytes);
    this.#bytes = 0;
    this.#pooled = false;
    this.#rawBytes = 0;
    if (this.#rawUsed) {
      this.#raw.fill(undefined);
      this.#rawUsed = false;
    }
    this.#data.bytes = EMPTY_BYTES;
    if (returnBuffer !== null) this.#scratchPool?.give(returnBuffer);
  }
  *#validated(bytes: Uint8Array): SlicedJob<JsonScan> {
    const scan = new JsonScan(bytes, this.host.slice, this.fn !== "validate_json");
    if (this.#writing) return scan;
    const depth = yield* scan.depth();
    yield* this.#memory.take(depth);
    try {
      yield* scan.validate(new Uint8Array(depth));
    } finally {
      this.#memory.free(depth);
    }
    return scan;
  }
  *#value(value: Vector, row: number, writer: JsonOutput, key = false): SlicedJob<void> {
    // JSONB converts each argument before advancing to the next pair. Deferring all
    // conversion to the completed raw object would let a later bad key hide this value's error.
    if (
      !key &&
      this.type.kind === "json" &&
      this.type.binary &&
      value.type.kind === "json" &&
      !value.type.binary &&
      isValidSlot(value, row)
    )
      yield* canonicalJsonb(valueBytes(value, row), writer, this.#memory, this.host.slice);
    else yield* jsonValue(value, row, writer, this.#memory, this.host.slice, key);
  }
  *#construct(vectors: readonly Vector[], row: number, writer: JsonOutput): SlicedJob<boolean> {
    const first = vectors[0];
    if (this.fn === "json_record_value") {
      const spacing = vectors[1];
      if (!first || !spacing || !isValidSlot(first, row) || !isValidSlot(spacing, row))
        return false;
      const [flag, slot] = slotOf(spacing, row);
      if (flag.data.layout !== "bool") throw new Error("Invalid record spacing");
      const bytes = valueBytes(first, row);
      if (!flag.data.values[slot]) {
        yield* writer.copy(bytes);
        return true;
      }
      let depth = 0,
        string = false,
        escaped = false,
        start = 0;
      for (let i = 0; i < bytes.length; i++) {
        const c = bytes[i] ?? 0;
        if (string) {
          if (escaped) escaped = false;
          else if (c === 92) escaped = true;
          else if (c === 34) string = false;
        } else if (c === 34) string = true;
        else if (c === 123 || c === 91) depth++;
        else if (c === 125 || c === 93) depth--;
        else if (c === 44 && depth === 1) {
          yield* writer.copy(bytes.subarray(start, i + 1));
          writer.put(10);
          writer.put(32);
          start = i + 1;
        }
        if ((i & 1023) === 0 && this.host.slice.due()) yield;
      }
      yield* writer.copy(bytes.subarray(start));
      return true;
    }
    const record = this.fn === "json_record";
    let pretty = false;
    if (record) {
      const p = vectors[1];
      if (!first || !p || !isValidSlot(first, row) || !isValidSlot(p, row)) return false;
      const [presence, ps] = slotOf(first, row),
        [spacing, ss] = slotOf(p, row);
      if (presence.data.layout !== "bool" || spacing.data.layout !== "bool")
        throw new TypeError("Invalid record flags");
      if (!presence.data.values[ps]) return false;
      pretty = spacing.data.values[ss] !== 0;
    }
    if (this.fn === "to_json" || this.fn === "to_jsonb") {
      if (first === undefined || !isValidSlot(first, row)) return false;
      yield* this.#value(first, row, writer);
      return true;
    }
    const object =
      this.fn === "json_build_object" ||
      this.fn === "jsonb_build_object" ||
      this.fn === "json_object" ||
      record;
    if (object && vectors.length % 2 !== 0)
      throw new ExecutionError(
        "argument list must have even number of elements",
        "MINNOW_JSON_PAIRS",
        "22023",
      );
    writer.put(object ? 123 : 91);
    let emitted = false;
    for (let i = record ? 2 : 0; i < vectors.length; i += object ? 2 : 1) {
      const value = vectors[i];
      if (value === undefined) throw new TypeError("Missing JSON argument");
      if (this.fn === "json_array" && !isValidSlot(value, row)) continue;
      if (emitted) {
        writer.put(44);
        if (record) {
          if (pretty) {
            writer.put(10);
            writer.put(32);
          }
        } else writer.put(32);
      }
      emitted = true;
      if (object && this.type.kind === "json" && this.type.binary && !isValidSlot(value, row))
        throw new ExecutionError(
          `argument ${String(i + 1)}: key must not be null`,
          "MINNOW_JSON_KEY_NULL",
          "22023",
        );
      yield* this.#value(value, row, writer, object);
      if (object) {
        if (!record) writer.put(32);
        writer.put(58);
        if (!record) writer.put(32);
        const member = vectors[i + 1];
        if (member === undefined) throw new TypeError("Missing JSON member");
        yield* this.#value(member, row, writer);
      }
    }
    writer.put(object ? 125 : 93);
    return true;
  }
  *#row(vectors: readonly Vector[], row: number, writer: JsonOutput): SlicedJob<boolean> {
    if (this.rowWriter) return yield* this.rowWriter(vectors, row, writer, this.#memory);
    const first = vectors[0];
    if (CONSTRUCTORS.has(this.fn)) {
      if (this.type.kind !== "json" || !this.type.binary)
        return yield* this.#construct(vectors, row, writer);
      if (!this.#writing) {
        const counter = new JsonOutput(null, this.host.slice);
        const valid = yield* this.#construct(vectors, row, counter);
        if (!valid) return false;
        yield* this.#memory.take(counter.position);
        this.#rawBytes += counter.position;
        const bytes = new Uint8Array(counter.position);
        this.#raw[row] = bytes;
        this.#rawUsed = true;
        yield* this.#construct(vectors, row, new JsonOutput(bytes, this.host.slice));
      }
      const bytes = this.#raw[row];
      if (bytes === undefined) return false;
      yield* canonicalJsonb(bytes, writer, this.#memory, this.host.slice);
      if (this.#writing) {
        this.#memory.free(bytes.length);
        this.#rawBytes -= bytes.length;
        this.#raw[row] = undefined;
      }
      return true;
    }
    if (this.fn === "validate_jsonb") {
      if (first === undefined || !isValidSlot(first, row)) return false;
      yield* canonicalJsonb(valueBytes(first, row), writer, this.#memory, this.host.slice);
      return true;
    }
    if (this.fn === "validate_json") {
      if (first === undefined || !isValidSlot(first, row)) return false;
      yield* this.#validated(valueBytes(first, row));
      yield* writer.copy(valueBytes(first, row));
      return true;
    }
    if (this.fn === "json_get" || this.fn === "json_get_text") {
      const key = vectors[1];
      if (
        first === undefined ||
        key === undefined ||
        !isValidSlot(first, row) ||
        !isValidSlot(key, row)
      )
        return false;
      const firstFlat = flatOf(first);
      const firstSlot = slotIndex(first, row);
      if (firstFlat.data.layout !== "varlen") throw new TypeError("Expected JSON/text bytes");
      const docBytes = firstFlat.data.bytes;
      const docStart = firstFlat.data.offsets[firstSlot] ?? 0;
      const docEnd = firstFlat.data.offsets[firstSlot + 1] ?? 0;
      const docLen = docEnd - docStart;
      const isBinary = first.type.kind === "json" && first.type.binary;
      // Fast synchronous extraction inside multi-row/resumed run() for small/medium values.
      if (
        docLen <= READ_BYTES &&
        this.#scratch !== null &&
        this.#span !== null &&
        this.#valStack !== null
      ) {
        this.#fastReadBytes += docLen;
        if (this.#fastReadBytes >= CHECK_BYTES) {
          this.#fastReadBytes = 0;
          if (this.host.slice.due()) yield;
        }
        let canFast = true;
        if (!isBinary && !this.#writing) {
          canFast = validateJsonSync(docBytes, docStart, docEnd, true, this.#valStack);
        }
        if (canFast) {
          let keyBytes: Uint8Array | null = null;
          let keyStart = 0;
          let keyEnd = 0;
          let keyIndex = 0;
          const keyFlat = flatOf(key);
          const keySlot = slotIndex(key, row);
          if (key.type.kind === "text") {
            if (keyFlat.data.layout !== "varlen") throw new TypeError("Expected JSON/text bytes");
            keyBytes = keyFlat.data.bytes;
            keyStart = keyFlat.data.offsets[keySlot] ?? 0;
            keyEnd = keyFlat.data.offsets[keySlot + 1] ?? 0;
          } else {
            if (keyFlat.data.layout !== "i32") throw new TypeError("JSON index must be int4");
            keyIndex = keyFlat.data.values[keySlot] ?? 0;
          }
          const status = extractJsonFieldSync(
            docBytes,
            docStart,
            docEnd,
            keyBytes,
            keyStart,
            keyEnd,
            keyIndex,
            isBinary,
            this.#span,
          );
          if (status === 0) return false;
          if (status === 1) {
            const sStart = this.#span[0] ?? 0;
            const sEnd = this.#span[1] ?? 0;
            const firstByte = docBytes[sStart] ?? 0;
            if (this.fn === "json_get_text") {
              if (firstByte === 110 && sEnd - sStart === 4) return false;
              if (firstByte === 34) {
                const decoded = decodeJsonStringSync(docBytes, sStart, sEnd, this.#scratch);
                if (decoded >= 0) {
                  if (writer.bytes === null) writer.position += decoded;
                  else {
                    writer.bytes.set(this.#scratch.subarray(0, decoded), writer.position);
                    writer.position += decoded;
                  }
                  return true;
                }
              } else {
                const slice = docBytes.subarray(sStart, sEnd);
                if (writer.bytes === null) writer.position += slice.length;
                else {
                  writer.bytes.set(slice, writer.position);
                  writer.position += slice.length;
                }
                return true;
              }
            } else {
              const slice = docBytes.subarray(sStart, sEnd);
              if (writer.bytes === null) writer.position += slice.length;
              else {
                writer.bytes.set(slice, writer.position);
                writer.position += slice.length;
              }
              return true;
            }
          }
        }
      }
      const bytes = docBytes.subarray(docStart, docEnd);
      const scan = yield* this.#validated(bytes);
      let selector: Uint8Array | number;
      if (key.type.kind === "text") selector = valueBytes(key, row);
      else {
        const [flat, slot] = slotOf(key, row);
        if (flat.data.layout !== "i32") throw new TypeError("JSON index must be int4");
        selector = flat.data.values[slot] ?? 0;
      }
      let span = yield* scan.field(selector);
      if (
        span === null &&
        isBinary &&
        typeof selector === "number" &&
        (selector === 0 || selector === -1)
      ) {
        scan.at = 0;
        yield* scan.space();
        if (bytes[scan.at] !== 123 && bytes[scan.at] !== 91) {
          const start = scan.at;
          yield* scan.valueEnd();
          span = { start, end: scan.at };
        }
      }
      if (span === null) return false;
      if (this.fn === "json_get_text") {
        if (bytes[span.start] === 110 && span.end - span.start === 4) return false;
        if (bytes[span.start] === 34) {
          yield* scan.stringBytes(span.start, span.end, writer);
          return true;
        }
      }
      if (isBinary)
        yield* canonicalJsonb(
          bytes.subarray(span.start, span.end),
          writer,
          this.#memory,
          this.host.slice,
        );
      else yield* writer.copy(bytes.subarray(span.start, span.end));
      return true;
    }
    throw new TypeError("Unknown JSON kernel " + this.fn);
  }
  #tryTake(bytes: number): boolean {
    return this.#memory.tryTake?.(bytes) === true;
  }
  /**
   * The whole batch in one pass, by the column writers of `json-parts.ts` and `text-parts.ts`: false when there is
   * none for these arguments, or no room for a buffer that holds more than the exact result (the
   * caller then measures it first). A row the writers decline goes through `#row`.
   */
  *#writeRows(
    vectors: readonly Vector[],
    batch: Batch,
    indexes: Uint16Array,
    count: number,
  ): SlicedJob<boolean> {
    const writer = this.rowWriter
      ? (this.batchWriter?.(vectors, indexes, count) ?? null)
      : jsonRowWriter(this.fn, this.type, vectors, indexes, count);
    if (writer === null || writer.bound > MAX_OUTPUT) return false;
    const pool = this.#scratchPool;
    let allocBytes = writer.bound;
    let pooled = false;
    if (pool !== null && writer.bound > 0 && writer.bound <= SCRATCH_POOL_MAX_BYTES) {
      const classed = Math.min(SCRATCH_POOL_MAX_BYTES, scratchCapacity(writer.bound));
      if (this.#tryTake(classed)) {
        allocBytes = classed;
        pooled = true;
      } else if (!this.#tryTake(writer.bound)) {
        return false;
      }
    } else if (!this.#tryTake(writer.bound)) {
      return false;
    }
    this.#bytes = allocBytes;
    this.#pooled = pooled;
    const recycled = pooled && pool !== null ? pool.takeExact(allocBytes) : null;
    let bytes = recycled !== null ? new Uint8Array(recycled) : new Uint8Array(allocBytes);
    /** Room for `least` more bytes past `at`; false when it is refused. */
    const grow = (at: number, least: number): boolean => {
      const rawNext = Math.max(2 * bytes.length, at + least);
      const next =
        pool !== null && rawNext <= SCRATCH_POOL_MAX_BYTES
          ? Math.min(SCRATCH_POOL_MAX_BYTES, scratchCapacity(rawNext))
          : rawNext;
      if (next > MAX_OUTPUT || !this.#tryTake(next)) return false;
      const recycledNext =
        pool !== null && next <= SCRATCH_POOL_MAX_BYTES ? pool.takeExact(next) : null;
      const grown = recycledNext !== null ? new Uint8Array(recycledNext) : new Uint8Array(next);
      grown.set(bytes.subarray(0, at));
      const oldBytes = bytes;
      const oldSize = this.#bytes;
      const wasPooled = this.#pooled;
      bytes = grown;
      this.#memory.free(oldSize);
      this.#bytes = next;
      this.#pooled = pool !== null && next <= SCRATCH_POOL_MAX_BYTES;
      if (wasPooled && oldBytes.buffer.byteLength === oldSize) pool?.give(oldBytes.buffer);
      return true;
    };
    const refused = (): false => {
      this.reset();
      return false;
    };
    const { offsets } = this.#data;
    // Small documents (<= 256 B average) read <= 16 KiB per CHECK_ROWS (64-row) check, so skip
    // per-row input-byte accounting unless an input carries wide values.
    let wideInputs: Array<{
      readonly vec: Vector;
      readonly offsets: Int32Array;
      readonly isFlat: boolean;
    }> | null = null;
    for (const vec of vectors) {
      const flat = flatOf(vec);
      if (flat.data.layout !== "varlen") continue;
      const total = flat.data.offsets[flat.length] ?? 0;
      if (vec.form === "flat" ? total > count * 256 : total > WIDE_READ_CHECK_BYTES) {
        wideInputs ??= [];
        wideInputs.push({ vec, offsets: flat.data.offsets, isFlat: vec.form === "flat" });
      }
    }
    let at = 0,
      filled = 0,
      checked = 0,
      readBytes = 0,
      checkedRead = 0;
    offsets[0] = 0;
    for (let k = 0; k < count; k++) {
      const row = indexes[k] ?? 0;
      fillVarlenOffsetGap(offsets, filled, row, at);
      if (wideInputs !== null) {
        for (const entry of wideInputs) {
          if (entry.isFlat) {
            readBytes += (entry.offsets[row + 1] ?? 0) - (entry.offsets[row] ?? 0);
          } else if (isValidSlot(entry.vec, row)) {
            const slot = slotIndex(entry.vec, row);
            readBytes += (entry.offsets[slot + 1] ?? 0) - (entry.offsets[slot] ?? 0);
          }
        }
      }
      let next = writer.write(row, bytes, at);
      while (next === NO_ROOM) {
        if (!grow(at, 1024)) return refused();
        next = writer.write(row, bytes, at);
      }
      if (next === IS_NULL) next = at;
      else {
        if (next < 0) {
          const counter = new JsonOutput(null, this.host.slice);
          this.#writing = false;
          if (yield* this.#row(vectors, row, counter)) {
            if (bytes.length - at < counter.position && !grow(at, counter.position))
              return refused();
            this.#writing = true;
            const output = new JsonOutput(bytes, this.host.slice);
            output.position = at;
            yield* this.#row(vectors, row, output);
            next = output.position;
          }
        }
        if (next >= 0)
          this.#validity[row >>> 5] = (this.#validity[row >>> 5] ?? 0) | (1 << (row & 31));
        else next = at;
      }
      const checkMask = wideInputs !== null ? WIDE_CHECK_ROWS - 1 : CHECK_ROWS - 1;
      if (
        (k & checkMask) === checkMask ||
        next - checked > CHECK_BYTES ||
        (wideInputs !== null && readBytes - checkedRead >= WIDE_READ_CHECK_BYTES)
      ) {
        checked = next;
        checkedRead = readBytes;
        if (this.host.slice.due()) yield;
      }
      at = next;
      offsets[row + 1] = at;
      filled = row + 1;
    }
    fillVarlenOffsetGap(offsets, filled, batch.length, at);
    this.#data.bytes = bytes;
    this.#output.length = batch.length;
    this.#output.validity = this.#validity;
    return true;
  }
  *run(batch: Batch, rows: Selection | null): SlicedJob<Vector> {
    const preFirst = this.#preEvalBatch === batch ? this.#preEvalFirst : null;
    this.#preEvalFirst = null;
    this.#preEvalBatch = null;
    this.reset();
    this.#writing = false;
    // Child JSON kernels suspend before this node owns any variable bytes.
    const vectors = this.args.map((arg, idx) =>
      idx === 0 && preFirst !== null ? preFirst : arg.evaluate(batch, rows),
    );
    // Only the selected rows (ascending, unique) cost work: the owner evaluates one row of a
    // batch at a time, so a pass over the whole batch per call would be quadratic in its length.
    const ascending = ascendingSelection(rows);
    const indexes = rowsIn(ascending),
      count = countIn(ascending, batch.length);
    this.#validity.fill(0);
    this.#dirtyWord = EVERY_WORD;
    if (yield* this.#writeRows(vectors, batch, indexes, count)) return this.#output;
    this.#validity.fill(0);
    // A row the writers declined leaves this set; measuring must validate and capture again.
    this.#writing = false;
    const counter = new JsonOutput(null, this.host.slice);
    for (let k = 0; k < count; k++) {
      const row = indexes[k] ?? 0;
      if (yield* this.#row(vectors, row, counter))
        this.#validity[row >>> 5] = (this.#validity[row >>> 5] ?? 0) | (1 << (row & 31));
    }
    // Binary constructors have captured their arguments once into a raw row. Their
    // children can now retire before final canonical output, avoiding a third full copy.
    if (this.type.kind === "json" && this.type.binary && this.#rawBytes > 0)
      this.host.inputsConsumed?.(this);
    if (counter.position > MAX_OUTPUT)
      throw new ExecutionError("JSON result is too large", "MINNOW_JSON_SIZE", "54000");
    yield* this.#memory.take(counter.position);
    this.#bytes = counter.position;
    this.#writing = true;
    const bytes = new Uint8Array(this.#bytes),
      writer = new JsonOutput(bytes, this.host.slice);
    const output = this.#data;
    output.bytes = bytes;
    const offsets = output.offsets;
    // Unselected rows read as empty: each gap takes the position its next selected row starts at.
    let filled = 0;
    offsets[0] = 0;
    for (let k = 0; k < count; k++) {
      const row = indexes[k] ?? 0;
      fillVarlenOffsetGap(offsets, filled, row, writer.position);
      yield* this.#row(vectors, row, writer);
      offsets[row + 1] = writer.position;
      filled = row + 1;
    }
    fillVarlenOffsetGap(offsets, filled, batch.length, writer.position);
    this.#output.length = batch.length;
    this.#output.validity = this.#validity;
    return this.#output;
  }
}

export function compileJson(
  type: PhysicalType,
  fn: string,
  args: readonly Compiled[],
  arena: OutputArena,
  rowWriter?: ByteRowWriter,
  batchWriter?: ByteBatchWriter,
): Compiled {
  if (CONSTRUCTORS.has(fn) && args.some((arg) => !JSON_VALUE_KINDS.has(arg.type.kind)))
    throw new UnsupportedPlanError("JSON construction value type", { construct: "function" });
  const host = hosts.get(arena);
  if (host === undefined)
    throw new UnsupportedPlanError("variable expression outside a resumable projection/filter", {
      construct: "function",
    });
  return new JsonNode(type, fn, args, host, arena, rowWriter, batchWriter);
}

function valueBytes(vector: Vector, row: number): Uint8Array {
  const [flat, slot] = slotOf(vector, row);
  if (flat.data.layout !== "varlen") throw new TypeError("Expected JSON/text bytes");
  return flat.data.bytes.subarray(flat.data.offsets[slot] ?? 0, flat.data.offsets[slot + 1] ?? 0);
}
