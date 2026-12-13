/** Metadata-only A1 access. No Reader.open, value/dictionary read, or NUMERIC rescale.
 * This certifies immutable record identity; the executor must separately certify complete
 * exactly-once PINNED visibility, no overlays and proved physical/logical type provenance.
 */
import type { ColumnChunk, GroupRef } from "../format/manifest.js";
import { valid } from "../format/bytes.js";
import { parseCharge } from "../format/manifest-codec.js";
import {
  decodeGroupAggregateRecord,
  MAX_GROUP_AGGREGATE_BYTES,
  GROUP_AGGREGATE_HEADER_BYTES,
  type GroupAggregateRecord,
} from "../format/group-aggregate.js";
import type { ByteBudget, ExtentReader, ReadLease } from "../storage/extents.js";

export { ParseBudgetError } from "../format/manifest-codec.js";
export type { ColumnChunk } from "../format/manifest.js";
export { groupAggregateCoefficient } from "../format/group-aggregate.js";
export type { GroupAggregateRecord } from "../format/group-aggregate.js";
export interface GroupAggregateLease {
  /** Borrowed coefficient bytes expire at release; never retain/transfer them. */
  readonly value: GroupAggregateRecord;
  release(): void;
}
export interface GroupAggregateReadOptions {
  readonly budget: ByteBudget;
  readonly signal?: AbortSignal;
  readonly once?: boolean;
}
/** Complete bounded input plus parse/conversion peak. Consumer state/arithmetic is additional.
 * Read private copies on once misses, so pooled/slab/gap capacity cannot exceed this minimum. */
export function groupAggregateMinimum(column: ColumnChunk): number {
  const ref = column.aggregateSummary;
  if (ref === null) return 0;
  valid(
    Number.isInteger(ref.length) &&
      ref.length >= GROUP_AGGREGATE_HEADER_BYTES &&
      ref.length <= MAX_GROUP_AGGREGATE_BYTES,
    "Invalid aggregate blob length",
  );
  return ref.length + parseCharge(ref.length);
}
export async function readGroupAggregate(
  pages: ExtentReader,
  group: GroupRef,
  column: ColumnChunk,
  options: GroupAggregateReadOptions,
): Promise<GroupAggregateLease | null> {
  options.signal?.throwIfAborted();
  const ref = column.aggregateSummary;
  if (ref === null || group.deletions !== null || group.liveRowCount !== group.rowCount)
    return null;
  groupAggregateMinimum(column);
  const lease = await pages.read([ref], {
    budget: options.budget,
    ...(options.signal === undefined ? {} : { signal: options.signal }),
    ...(options.once === undefined ? {} : { once: options.once }),
    ...(options.once === true ? { retain: false } : {}),
  });
  let release = true;
  try {
    options.signal?.throwIfAborted();
    const bytes = lease.bytes[0];
    valid(bytes?.length === ref.length, "Missing aggregate bytes");
    const parsed = decodeGroupAggregateRecord(bytes, group.rowCount, column, options.budget);
    let value: GroupAggregateRecord | null = parsed.value;
    let owned: ReadLease | null = lease;
    const charge = parsed.charge,
      budget = options.budget;
    const held: GroupAggregateLease = {
      get value() {
        if (value === null) throw new TypeError("Aggregate lease was released");
        return value;
      },
      release() {
        const givingBack = owned;
        if (givingBack === null) return;
        owned = null;
        value = null;
        try {
          budget.free(charge);
        } finally {
          givingBack.release();
        }
      },
    };
    release = false;
    return held;
  } finally {
    if (release) lease.release();
  }
}

export interface GroupAggregateBatchLease {
  readonly values: readonly GroupAggregateRecord[];
  release(): void;
}

/** Batch A1 read across multiple columns of one deletion-free group in a single coalesced
 * `ExtentReader.read(refs)` call (all column summaries share packed 64 KiB tail extents). */
export async function readGroupAggregates(
  pages: ExtentReader,
  group: GroupRef,
  columns: readonly ColumnChunk[],
  options: GroupAggregateReadOptions,
): Promise<GroupAggregateBatchLease | null> {
  options.signal?.throwIfAborted();
  if (columns.length === 0 || group.deletions !== null || group.liveRowCount !== group.rowCount)
    return null;
  const refs = columns.map((column) => {
    const ref = column.aggregateSummary;
    if (ref === null) return null;
    groupAggregateMinimum(column);
    return ref;
  });
  if (refs.some((ref) => ref === null)) return null;
  const nonNullRefs = refs as Array<NonNullable<(typeof refs)[number]>>;
  const lease = await pages.read(nonNullRefs, {
    budget: options.budget,
    ...(options.signal === undefined ? {} : { signal: options.signal }),
    ...(options.once === undefined ? {} : { once: options.once }),
    ...(options.once === true ? { retain: false } : {}),
  });
  let totalCharge = 0;
  let release = true;
  try {
    options.signal?.throwIfAborted();
    const values: GroupAggregateRecord[] = [];
    for (let i = 0; i < columns.length; i++) {
      const column = columns[i];
      const ref = nonNullRefs[i];
      const bytes = lease.bytes[i];
      if (column === undefined || ref === undefined) throw new Error("Missing aggregate column");
      valid(bytes?.length === ref.length, "Missing aggregate bytes");
      const parsed = decodeGroupAggregateRecord(bytes, group.rowCount, column, options.budget);
      totalCharge += parsed.charge;
      values.push(parsed.value);
    }
    let live: readonly GroupAggregateRecord[] | null = values;
    let owned: ReadLease | null = lease;
    const charge = totalCharge,
      budget = options.budget;
    const held: GroupAggregateBatchLease = {
      get values() {
        if (live === null) throw new TypeError("Aggregate lease was released");
        return live;
      },
      release() {
        const givingBack = owned;
        if (givingBack === null) return;
        owned = null;
        live = null;
        try {
          if (charge > 0) budget.free(charge);
        } finally {
          givingBack.release();
        }
      },
    };
    release = false;
    return held;
  } finally {
    if (release) {
      if (totalCharge > 0) options.budget.free(totalCharge);
      lease.release();
    }
  }
}
