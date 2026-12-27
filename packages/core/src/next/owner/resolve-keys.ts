/**
 * `resolveKeys`: the current keys of the keys a caller holds, at one snapshot. A key is converted
 * as a batch write converts it, so what a write could name is resolved, and comes back as a query
 * returns it. Every other key (another shape, a NULL, a value its column refuses) names no row, and
 * is left out of the reply: the caller keeps it as it was.
 */
import type { TableDef } from "../access/catalog.js";
import type { KeyForwards } from "../access/key-forwards.js";
import { flatBytes } from "../exec/agg/values.js";
import { BatchInputSource, batchInputMinimumBytes, checkInputTypes } from "../exec/batch-input.js";
import { ExecutionError } from "../exec/errors.js";
import type { WireFlat } from "../exec/result.js";
import { resultColumn } from "../lower/result.js";
import {
  MemoryAdmissionError,
  type Grant,
  type MemoryGovernor,
  type WaitingHoldings,
} from "../memory/governor.js";
import type { PhysicalType } from "../types.js";
import { BATCH_ROWS, type Vector } from "../vector/vector.js";
import { need } from "../write/bytes.js";
import { withRows } from "../write/key-forwards.js";
import { OwnedAdminReply } from "./admin-reply.js";
import type { ResolvedKeys, WireValue } from "./protocol.js";

export interface ResolveKeysOptions {
  readonly table: TableDef;
  readonly keys: readonly WireValue[];
  /** Null: no key of the snapshot has a forward. */
  readonly forwards: KeyForwards | null;
  readonly now: number;
  readonly governor: MemoryGovernor;
  readonly holdings: () => WaitingHoldings | null;
  readonly signal: AbortSignal;
}

/** Whether a value was refused, not the memory or the time to convert it. */
const refusesValue = (error: unknown): boolean =>
  error instanceof ExecutionError && error.sqlState.startsWith("22");

export async function resolveKeys(
  options: ResolveKeysOptions,
): Promise<OwnedAdminReply<ResolvedKeys>> {
  const { table, keys, governor, signal } = options;
  const primary = table.indexes.find((index) => index.id === table.primaryKey);
  const columns = (primary?.columnIds ?? []).map((id) =>
    need(table.columns.find((column) => column.id === id)),
  );
  const types = columns.map(({ type }) => type);
  checkInputTypes(types);
  const kept = options.holdings();
  const [grant] = await governor.admitGroup({
    label: "resolveKeys",
    ...(kept === null ? {} : { holdings: () => options.holdings() ?? kept }),
    grants: [
      { label: "resolved keys", minimumBytes: batchInputMinimumBytes(types), spillable: true },
    ],
    includesProgress: true,
    signal,
  });
  const held = need(grant);
  try {
    const parts: Array<ResolvedKeys["parts"][number]> = [];
    for (let from = 0; from < keys.length && types.length > 0; from += BATCH_ROWS) {
      const rows: number[] = [];
      for (let row = from; row < Math.min(from + BATCH_ROWS, keys.length); row++)
        if (cells(keys[row] ?? null, types.length) !== null) rows.push(row);
      await addPart(rows, types, options, held, parts);
    }
    return new OwnedAdminReply(
      {
        columns: columns.map((def) => resultColumn(def, def.type.kind === "int64")),
        parts,
      },
      held,
    );
  } catch (error) {
    held.close();
    throw error;
  }
}

/** The key's value for each column, or null when it has another shape or holds a NULL. */
function cells(key: WireValue, width: number): readonly WireValue[] | null {
  const values = width === 1 ? [key] : Array.isArray(key) ? (key as readonly WireValue[]) : [];
  return values.length === width && !values.includes(null) ? values : null;
}

/** Resolves the keys at `rows`; where one has a value its column refuses, the halves apart. */
async function addPart(
  rows: readonly number[],
  types: readonly PhysicalType[],
  options: ResolveKeysOptions,
  grant: Grant,
  parts: Array<ResolvedKeys["parts"][number]>,
): Promise<void> {
  const { governor, signal } = options;
  const values = rows.map((row) => need(cells(options.keys[row] ?? null, types.length)));
  const source = new BatchInputSource({
    types,
    input: {
      columns: types.map((_, c) => ({ kind: "values", values: values.map((key) => need(key[c])) })),
      rowCount: rows.length,
    },
    grant,
    minimum: 0,
    sizingBytes: governor.capBytes,
    capBytes: governor.capBytes,
    usedBytes: () => governor.usedBytes,
    signal,
    stopped: () => false,
  });
  let done = 0;
  try {
    for (;;) {
      let item;
      try {
        item = await source.next();
      } catch (error) {
        if (!refusesValue(error)) throw error;
        const rest = rows.slice(done);
        if (rest.length === 1) return;
        const half = rest.length >>> 1;
        source.release();
        await addPart(rest.slice(0, half), types, options, grant, parts);
        await addPart(rest.slice(half), types, options, grant, parts);
        return;
      }
      if (item === null) return;
      const { columns, length } = item.batch;
      const current = await currentKeys(columns, length, options);
      const bytes = 4 * length + current.reduce((sum, column) => sum + flatBytes(column), 0);
      if (!grant.allocate(bytes) && !(grant.tryGrow(bytes) && grant.allocate(bytes)))
        throw new MemoryAdmissionError(
          "resolved keys",
          governor.usedBytes + bytes,
          governor.capBytes,
        );
      parts.push({
        rows: Uint32Array.from(rows.slice(done, done + length)),
        columns: current.map(({ validity, data }): WireFlat => ({
          form: "flat",
          length,
          validity,
          data,
        })),
      });
      done += length;
    }
  } finally {
    source.release();
  }
}

/** Copies of the key columns with every retired key replaced by its row's current one. */
async function currentKeys(
  columns: readonly Vector[],
  length: number,
  { forwards, table, now }: ResolveKeysOptions,
) {
  const followed =
    (await forwards?.resolve(table, columns, null, length, now)) ??
    new Map<number, readonly Vector[]>();
  return columns.map((column, c) =>
    withRows(
      column,
      length,
      new Map([...followed].map(([row, key]): [number, Vector] => [row, need(key[c])])),
    ),
  );
}
