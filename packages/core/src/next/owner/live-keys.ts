/** Key changes as the owner sends them (access/key-changes.ts), read without the writer's code. */
import type { KeyChangeRun } from "../access/key-changes.js";
import type { PhysicalType } from "../types.js";
import { decodeColumnBytes } from "../vector/column-codec.js";
import type { FlatVector } from "../vector/vector.js";
import type { Key, KeyChange, KeyValue } from "./api.js";
import { ProtocolError } from "./protocol.js";
import { scalarValue } from "./result-values.js";

class LiveColumnReader {
  offset = 0;
  constructor(readonly bytes: Uint8Array) {}
  u8(): number {
    if (this.offset >= this.bytes.length) throw new ProtocolError("A key change ends early");
    return this.bytes[this.offset++] ?? 0;
  }
  varuint(): number {
    let value = 0,
      scale = 1;
    for (let index = 0; index < 8; index++) {
      const byte = this.u8();
      value += (byte & 0x7f) * scale;
      if (byte < 0x80) {
        if (!Number.isSafeInteger(value)) break;
        return value;
      }
      scale *= 0x80;
    }
    throw new ProtocolError("A key change's length is out of range");
  }
  u32(): number {
    const [a = 0, b = 0, c = 0, d = 0] = this.raw(4);
    return (a | (b << 8) | (c << 16) | (d << 24)) >>> 0;
  }
  raw(count: number): Uint8Array {
    if (!Number.isSafeInteger(count) || count < 0 || count > this.bytes.length - this.offset)
      throw new ProtocolError("A key change ends early");
    const result = this.bytes.subarray(this.offset, this.offset + count);
    this.offset += count;
    return result;
  }
  end(): void {
    if (this.offset !== this.bytes.length)
      throw new ProtocolError("A rekey column has trailing bytes");
  }
}

/** Reads one lossless column image. */
export function decodeLiveColumn(bytes: Uint8Array, type: PhysicalType): FlatVector {
  return decodeColumnBytes(bytes, type, LiveColumnReader, ProtocolError);
}

/** Reads one key after another: a value of each column, as a query returns it. */
function keyReader(bytes: Uint8Array, columns: KeyChangeRun["columns"]): () => Key {
  const reader = new LiveColumnReader(bytes);
  const metas = columns.map(({ name, type }) => ({
    name,
    type,
    nullable: false,
    sqlType: "",
    render: type.kind === "int64" ? ("bigint" as const) : null,
  }));
  return () => {
    const key = metas.map((meta): KeyValue => {
      const image = reader.raw(reader.u32());
      const value = scalarValue(meta, decodeLiveColumn(image, meta.type).data, 0);
      if (value === null) throw new ProtocolError("A key change holds a NULL");
      return value as KeyValue;
    });
    const [only] = key;
    return key.length === 1 && only !== undefined ? only : key;
  };
}

/** The changes of a run, in order; `keep` says by ordinal which (all where there are none). */
export function readKeyChanges(
  { columns, count, from, ordinals, table, to }: KeyChangeRun,
  keep: (ordinal: number) => boolean = () => true,
): KeyChange[] {
  const [readFrom, readTo] = [keyReader(from, columns), keyReader(to, columns)];
  const changes: KeyChange[] = [];
  for (let k = 0; k < count; k++) {
    const change = { table, from: readFrom(), to: readTo() };
    if (ordinals === null || keep(ordinals[k] ?? 0)) changes.push(change);
  }
  return changes;
}
