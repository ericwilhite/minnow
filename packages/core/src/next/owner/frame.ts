/**
 * Columnar data on the wire: result frames (owner → client) and batch-write input (client →
 * owner).
 *
 * ## Result frames (rulings R3, R16.5)
 * - The executor's payload (exec/result.ts `FramePayload`) is the single definition, re-exported
 *   here. The owner posts `postMessage(frame.payload, frame.transfer)` as the executor built it:
 *   plain data, every typed array covering its whole buffer, no second compaction, no copy. The
 *   release handle and `requiresLsn` stay outside the payload, on exec's `ResultFrame`.
 * - The port adds no copy: every buffer in `transfer` moves (exec `frameTransferList` checks a
 *   payload owns exactly what it transfers). Wide decimal coefficients are cloned. This module
 *   imports exec/ for types only, so ordinary clients need no executor implementation. Recycling
 *   additionally uses the client-safe frame-buffers validator.
 * - Vectors keep their executor form (`VectorData`), so the client sees exact physical values. JS
 *   values are built on the client, on request (api.ts).
 * - **Accounting.** A frame stays charged to its execution's result grant until the client's
 *   `release` signal covers it (protocol.ts), and is released by the owner when the connection
 *   ends.
 * - **Dictionaries are per stream, sent as frame-level deltas.** `payload.dictionaries` lists
 *   `{ id, from, values }`: entries appended to stream dictionary `id` at index `from`, applied
 *   before the frame's columns are read. A dictionary column names its stream dictionary by id;
 *   codes index the whole dictionary so far. Later frames carry only new entries, or none. The
 *   executor stops at `STREAM_DICTIONARY_BYTES` per stream and sends plain values after it. The
 *   client keeps a result's dictionaries for the life of the result (`StreamDictionaries`).
 *
 * ## Batch-write input (ruling R9)
 * Input columns are **structured-cloned, not transferred**: the client keeps them until the
 * request's terminal reply so it can resend them after a reconnect. One clone costs ~4–7 ms per
 * MiB (probe), paid once per write.
 */
import type { DictionaryDelta, FramePayload, WireFlat } from "../exec/result.js";
import type { WireValue } from "./protocol.js";

export type {
  DictionaryDelta,
  FramePayload,
  WireConstant,
  WireDictionary,
  WireFlat,
  WireVector,
} from "../exec/result.js";

/**
 * Client-encoded input for a batch write: one per input column, `rowCount` slots each.
 * Read-only on the receiver side: in-process `owned` deliveries share these buffers directly
 * with the client's retained resend body, so the owner must never mutate them.
 */
export type WireInputColumn =
  | { readonly kind: "bool"; readonly values: Uint8Array; readonly validity: Uint32Array | null }
  | { readonly kind: "i32"; readonly values: Int32Array; readonly validity: Uint32Array | null }
  | { readonly kind: "f64"; readonly values: Float64Array; readonly validity: Uint32Array | null }
  | {
      readonly kind: "date_ms";
      /** JS `Date.prototype.getTime()` finite epoch milliseconds. */
      readonly values: Float64Array;
      readonly validity: Uint32Array | null;
    }
  | {
      readonly kind: "i64";
      readonly values: BigInt64Array;
      readonly validity: Uint32Array | null;
    }
  | {
      readonly kind: "utf8";
      /** Value i is `bytes[offsets[i] … offsets[i + 1])`. */
      readonly bytes: Uint8Array;
      readonly offsets: Int32Array;
      readonly validity: Uint32Array | null;
    }
  | { readonly kind: "values"; readonly values: readonly WireValue[] };

/**
 * The client's per-stream dictionaries: deltas applied in frame order, entries kept as the chunks
 * that arrived (no copy by default; explicit recycling exports request compact owned copies). A delta whose `from` is not the dictionary's current size, or a frame
 * out of sequence, is a protocol error (a lost or reordered frame): `RangeError`.
 */
export class StreamDictionaries {
  readonly #dictionaries = new Map<number, { size: number; readonly parts: WireFlat[] }>();
  #nextSequence: number;
  constructor(nextSequence = 0) {
    this.#nextSequence = nextSequence;
  }

  /** Applies `payload.dictionaries`. Call once per frame, in sequence order, before reading it. */
  apply(payload: FramePayload, ownDeltas = false): void {
    if (payload.sequence !== this.#nextSequence)
      throw new RangeError(
        `Frame ${String(payload.sequence)} arrived, expected ${String(this.#nextSequence)}`,
      );
    this.#nextSequence++;
    for (const delta of payload.dictionaries)
      this.#append(ownDeltas ? { ...delta, values: structuredClone(delta.values) } : delta);
  }

  #append(delta: DictionaryDelta): void {
    let dictionary = this.#dictionaries.get(delta.id);
    if (dictionary === undefined) {
      dictionary = { size: 0, parts: [] };
      this.#dictionaries.set(delta.id, dictionary);
    }
    if (delta.from !== dictionary.size)
      throw new RangeError(
        `Dictionary ${String(delta.id)} delta starts at ${String(delta.from)}, expected ${String(dictionary.size)}`,
      );
    dictionary.parts.push(delta.values);
    dictionary.size += delta.values.length;
  }

  /** Immutable prefix ownership for an ordinary Result; data buffers stay shared, never copied. */
  snapshot(): StreamDictionaries {
    const result = new StreamDictionaries();
    result.#nextSequence = this.#nextSequence;
    for (const [id, dictionary] of this.#dictionaries)
      result.#dictionaries.set(id, { size: dictionary.size, parts: dictionary.parts.slice() });
    return result;
  }

  /** Entries of dictionary `id` so far. */
  size(id: number): number {
    return this.#dictionaries.get(id)?.size ?? 0;
  }

  /** The chunk holding `code`, and the code's index inside it. */
  locate(id: number, code: number): { readonly entries: WireFlat; readonly index: number } {
    let index = code;
    for (const entries of this.#dictionaries.get(id)?.parts ?? []) {
      const count = entries.length;
      if (index < count) return { entries, index };
      index -= count;
    }
    throw new RangeError(`Code ${String(code)} is outside dictionary ${String(id)}`);
  }
}

/**
 * Below this many transferable bytes a result message is structured-cloned, not transferred
 * (ruling R22.1): transferring tiny buffers costs more than copying them (Chromium measured
 * 50–80 µs per cross-process hop for a point read's four buffers, cloning 10–50 µs). Accounting is
 * unchanged: a cloned frame stays charged until the client releases it. Measured per engine by the
 * owner latency lane (`transferCrossover`); one constant until the engines' crossovers differ by
 * more than noise.
 */
export const TRANSFER_MIN_BYTES = 1024;
/**
 * Below this average size per buffer, transferring every tiny ArrayBuffer individually costs
 * more in postMessage handle setup than cloning them (e.g., a 200-column 1-row point read has
 * ~287 tiny buffers totaling ~4 KiB). Only individual buffers of at least
 * `TRANSFER_MIN_SINGLE_BYTES` are transferred in that case.
 */
export const TRANSFER_MIN_AVG_BYTES = 256;
const TRANSFER_MIN_SINGLE_BYTES = 512;

/** The transfer list for frames whose buffers add up to `bytes`: empty below the threshold. */
export function transferFor(buffers: readonly ArrayBuffer[]): ArrayBuffer[] {
  const count = buffers.length;
  if (count === 0) return [];
  let bytes = 0;
  for (let i = 0; i < count; i++) bytes += buffers[i]?.byteLength ?? 0;
  if (bytes < TRANSFER_MIN_BYTES) return [];
  if (bytes >= count * TRANSFER_MIN_AVG_BYTES) return [...buffers];
  const out: ArrayBuffer[] = [];
  for (let i = 0; i < count; i++) {
    const buffer = buffers[i];
    if (buffer !== undefined && buffer.byteLength >= TRANSFER_MIN_SINGLE_BYTES) out.push(buffer);
  }
  return out;
}

/** Bytes a payload's typed arrays occupy (the client's estimate for release pacing). */
export function payloadBytes(payload: FramePayload): number {
  let bytes = 0;
  const seen = new Set<ArrayBufferLike | readonly bigint[]>();
  const add = (view: ArrayBufferView | null | undefined): void => {
    if (view == null || seen.has(view.buffer)) return;
    seen.add(view.buffer);
    bytes += view.buffer.byteLength;
  };
  const flat = (column: WireFlat) => {
    add(column.validity);
    const data = column.data;
    switch (data.layout) {
      case "varlen":
        add(data.bytes);
        add(data.offsets);
        return;
      case "fixed16":
        add(data.bytes);
        return;
      case "int64":
        add(data.values.values);
        return;
      case "interval":
        add(data.months);
        add(data.days);
        add(data.micros.values);
        return;
      case "decimal":
        add(data.scales);
        add(data.specials);
        if (data.coefficients.repr === "int128") add(data.coefficients.limbs);
        else if (data.coefficients.repr === "wide") {
          const values = data.coefficients.values;
          if (!seen.has(values)) {
            seen.add(values);
            bytes += values.length * 16;
          }
        } else add(data.coefficients.values);
        return;
      default:
        add(data.values);
    }
  };
  for (const column of payload.columns) {
    if (column.form === "flat") flat(column);
    else if (column.form === "constant") flat(column.value);
    else {
      add(column.codes);
      add(column.validity);
    }
  }
  for (const delta of payload.dictionaries) flat(delta.values);
  return bytes;
}
