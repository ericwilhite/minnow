import { isFtsKeyedUndo, type FtsMutationEffect } from "./fts-undo.js";
/** Registered commit bytes projected a frame at a time without materialized columns. */
import { DURABLE_CODECS, DURABLE_FORMATS } from "../durable-format.js";
import { catalogChangeByteLength, writeCatalogChange } from "./catalog-stream.js";
import type { CommitRequest } from "../access/write-path.js";
import type { FlatVector } from "../vector/vector.js";
import type { LoggedChange } from "./catalog.js";
import { encodeColumn, MEMORY_CHUNK_ROWS } from "./columns.js";
import type { Memtable } from "./memtable.js";
import type { PublishedRows, TransactionImpl, Undo } from "./transaction.js";
import { need } from "./bytes.js";
import { uintLength, type DeletedRows } from "./deleted-rows.js";
import { taskClock, yieldTask } from "../exec/pipeline.js";
import { ByteWindow } from "./window.js";
const KIND = DURABLE_CODECS.effect;

/** Exact column length, using offsets/layout metadata rather than traversing values. */
export function columnLength(vector: FlatVector, from: number, count: number): number {
  let bytes =
    1 + uintLength(count) + 1 + (vector.validity === null ? 0 : Math.ceil(count / 32) * 4);
  const data = vector.data;
  switch (data.layout) {
    case "bool":
      return bytes + count;
    case "i32":
    case "f32":
      return bytes + 4 * count;
    case "f64":
      return bytes + 8 * count;
    case "int64":
      return bytes + 1 + 8 * count;
    case "fixed16":
      return bytes + 16 * count;
    case "interval":
      return bytes + 1 + 16 * count;
    case "varlen":
      return (
        bytes + 4 * (count + 1) + (data.offsets[from + count] ?? 0) - (data.offsets[from] ?? 0)
      );
    case "decimal":
      bytes += 1 + (data.scale === null ? 2 * count : uintLength(data.scale));
      bytes += 1 + (data.specials === null ? 0 : count);
      if (data.coefficients.repr === "wide")
        throw new RangeError("Decimal coefficients past 128 bits are not stored yet");
      return bytes + 1 + count * (data.coefficients.repr === "int128" ? 16 : 8);
  }
}

interface DeleteEffect {
  readonly kind: "deletes";
  readonly tableId: number;
  readonly schemaVersion: number;
  readonly indexIds: readonly number[];
  readonly start: number;
  readonly end: number;
  readonly count: number;
  readonly keyBytes: number;
  readonly ordered: boolean;
  /** Bits a row of any of its records takes: what a row's place in `sortDeleteOrder` is made of. */
  readonly rowBits: number;
}

/** Whether every row of `effect` has a place that fits the order's 32 bits. */
export function orderFits(effect: DeleteEffect): boolean {
  return (effect.end - effect.start) * 2 ** effect.rowBits <= 2 ** 32;
}

type Effect =
  | {
      readonly kind: "inserts";
      readonly memtable: Memtable;
      readonly from: number;
      readonly count: number;
    }
  | { readonly kind: "published"; readonly memtable: Memtable; readonly names: PublishedRows }
  | DeleteEffect
  | { readonly kind: "catalog"; readonly change: LoggedChange };

export interface StreamBodyPlan {
  readonly effects: readonly Effect[];
  readonly ftsMutations: readonly FtsMutationEffect[];
  readonly discarded: (at: number) => boolean;
}

/**
 * Single-pass undo summary: collects bounded per-segment effect descriptors (never per-row arrays)
 * and FTS-keyed table IDs in one linear pass over `tx.undo`. Catalog boundaries preserve exact
 * effect order.
 */
export async function prepareStreamPlan(
  tx: TransactionImpl,
  staged: (tableId: number) => PublishedRows | null,
  check: () => void = () => undefined,
): Promise<StreamBodyPlan> {
  const undo = tx.undo;
  const discarded = await tx.discardedByTruncateAsync(check);
  const effects: Effect[] = [];
  const ftsTouched = new Set<number>();
  const seenStaged = new Set<number>();
  for (let start = 0; start < undo.length;) {
    const rowItems = new Map<Memtable, { staged: boolean; from: number; to: number }>();
    const deleteItems = new Map<
      number,
      {
        tableId: number;
        schemaVersion: number;
        indexIds: readonly number[];
        first: number;
        last: number;
        count: number;
        keyBytes: number;
        ordered: boolean;
        lastRowId: number;
        most: number;
      }
    >();
    let end = start;
    for (; end < undo.length; end++) {
      if ((end & 255) === 0) {
        check();
        if (taskClock.due()) {
          await yieldTask();
          check();
        }
      }
      const entry = need(undo[end]);
      if (entry.kind === "catalog") break;
      if (isFtsKeyedUndo(entry) && "tableId" in entry) ftsTouched.add(entry.tableId);
      if (discarded(end)) continue;
      if (entry.kind === "rows") {
        const memtable = entry.memtable;
        if (memtable.staged !== null) {
          if (memtable.rowCount === 0) continue;
          if (!seenStaged.has(memtable.tableId)) {
            seenStaged.add(memtable.tableId);
            rowItems.set(memtable, { staged: true, from: 0, to: 0 });
          }
          continue;
        }
        const existing = rowItems.get(memtable);
        if (existing === undefined) {
          rowItems.set(memtable, {
            staged: false,
            from: entry.before,
            to: entry.before + entry.count,
          });
        } else {
          existing.to = entry.before + entry.count;
        }
      } else if (entry.kind === "deletes") {
        const { rowIds } = entry;
        const lastRowId = rowIds[rowIds.length - 1] ?? 0;
        const existing = deleteItems.get(entry.tableId);
        if (existing === undefined) {
          deleteItems.set(entry.tableId, {
            tableId: entry.tableId,
            schemaVersion: entry.schemaVersion,
            indexIds: entry.indexIds,
            first: end,
            last: end + 1,
            count: rowIds.length,
            keyBytes: entry.keyBytes,
            ordered: entry.ascending,
            lastRowId,
            most: rowIds.length,
          });
        } else {
          existing.last = end + 1;
          existing.count += rowIds.length;
          existing.keyBytes += entry.keyBytes;
          if (!entry.ascending || (rowIds[0] ?? 0) < existing.lastRowId) existing.ordered = false;
          existing.lastRowId = lastRowId;
          existing.most = Math.max(existing.most, rowIds.length);
        }
      }
    }
    let emitted = 0;
    for (const [memtable, item] of rowItems) {
      if (item.staged) {
        effects.push({ kind: "published", memtable, names: need(staged(memtable.tableId)) });
      } else {
        for (let from = item.from; from < item.to;) {
          if ((++emitted & 255) === 0) {
            check();
            if (taskClock.due()) {
              await yieldTask();
              check();
            }
          }
          const count = Math.min(item.to - from, MEMORY_CHUNK_ROWS - (from % MEMORY_CHUNK_ROWS));
          effects.push({ kind: "inserts", memtable, from, count });
          from += count;
        }
      }
    }
    for (const item of deleteItems.values()) {
      effects.push({
        kind: "deletes",
        tableId: item.tableId,
        schemaVersion: item.schemaVersion,
        indexIds: item.indexIds,
        start: item.first,
        end: item.last,
        count: item.count,
        keyBytes: item.keyBytes,
        ordered: item.ordered,
        rowBits: 32 - Math.clz32(item.most - 1),
      });
    }
    const catalog = undo[end];
    if (catalog?.kind === "catalog") {
      for (const change of catalog.logged) effects.push({ kind: "catalog", change });
    }
    start = end + 1;
  }
  const ftsMutations: FtsMutationEffect[] = [];
  if (ftsTouched.size > 0) {
    for (const table of tx.catalog.tables) {
      if (ftsTouched.has(table.id)) {
        ftsMutations.push({
          kind: "ftsMutation",
          tableId: table.id,
          schemaVersion: table.schemaVersion,
        });
      }
    }
  }
  return { effects, ftsMutations, discarded };
}

/** Writes row `row`'s part of `record`: its row id, or its key list. */
function writeDeleted(
  writer: ByteWindow,
  record: DeletedRows,
  row: number,
  mode: "rowId" | "keys",
): void {
  if (mode === "rowId") {
    writer.f64(record.rowIds[row] ?? 0);
    return;
  }
  writer.varuint(record.keys.length);
  for (const keys of record.keys) keys.write(row, writer);
}

/** Writes deleted rows in stable row-id order without per-row Promise/generator allocations. */
async function emitDeletes(
  undo: readonly Undo[],
  effect: DeleteEffect,
  discarded: (at: number) => boolean,
  order: Uint32Array | undefined,
  orderOffset: number,
  writer: ByteWindow,
  mode: "rowId" | "keys",
  check: () => void,
): Promise<void> {
  const { tableId } = effect;
  if (order !== undefined) {
    const mask = 2 ** effect.rowBits - 1;
    for (let k = 0; k < effect.count; k++) {
      if ((k & 1023) === 0) {
        check();
        if (taskClock.due()) {
          await yieldTask();
          check();
        }
      }
      const place = order[orderOffset + k] ?? 0;
      const entry = need(undo[effect.start + (place >>> effect.rowBits)]);
      if (entry.kind !== "deletes") throw new Error("Invalid deletion order");
      writeDeleted(writer, entry, place & mask, mode);
    }
    return;
  }
  if (effect.ordered) {
    for (let k = effect.start; k < effect.end; k++) {
      if ((k & 255) === 0 || taskClock.due()) {
        check();
        if (taskClock.due()) {
          await yieldTask();
          check();
        }
      }
      const entry = need(undo[k]);
      if (entry.kind !== "deletes" || entry.tableId !== tableId || discarded(k)) continue;
      const rows = entry.rowIds.length;
      const bytes = mode === "rowId" ? 8 * rows : entry.keyBytes;
      // A record outside this window is one step, whatever its rows.
      if (!writer.intersects(bytes)) writer.skip(bytes);
      else for (let row = 0; row < rows; row++) writeDeleted(writer, entry, row, mode);
    }
    return;
  }
  // No order: a walk of the records for every row, with nothing allocated.
  let lastId = -Infinity;
  let lastAt = -1;
  let work = 0;
  for (let emitted = 0; emitted < effect.count; emitted++) {
    let best: DeletedRows | null = null;
    let bestId = Infinity;
    let bestRow = 0;
    let at = -1;
    for (let k = effect.start; k < effect.end; k++) {
      const entry = need(undo[k]);
      if (--work < 0) {
        work = 1023;
        check();
        if (taskClock.due()) {
          await yieldTask();
          check();
        }
      }
      if (entry.kind !== "deletes" || entry.tableId !== tableId || discarded(k)) continue;
      work -= entry.rowIds.length;
      // One record names a row once, so two of the same id are in two records.
      for (let row = 0; row < entry.rowIds.length; row++) {
        const rowId = entry.rowIds[row] ?? 0;
        if (rowId < lastId || (rowId === lastId && k <= lastAt)) continue;
        if (best !== null && rowId >= bestId) continue;
        best = entry;
        bestId = rowId;
        bestRow = row;
        at = k;
      }
    }
    writeDeleted(writer, need(best), bestRow, mode);
    lastId = bestId;
    lastAt = at;
  }
}

/** JSON.stringify/encodeJson spelling, streamed in bounded string pieces. */
async function json(
  writer: ByteWindow,
  value: unknown,
  check: () => void,
  tagged = true,
): Promise<void> {
  if (typeof value === "string") {
    writer.u8(34);
    for (let from = 0; from < value.length;) {
      check();
      if (taskClock.due()) {
        await yieldTask();
        check();
      }
      let to = Math.min(value.length, from + 256);
      const last = value.charCodeAt(to - 1);
      if (to < value.length && last >= 0xd800 && last <= 0xdbff) to--;
      const quoted = JSON.stringify(value.slice(from, to));
      writer.utf8(quoted.slice(1, -1));
      from = to;
    }
    writer.u8(34);
  } else if (typeof value === "bigint") {
    writer.utf8('{"$bigint":');
    await json(writer, value.toString(), check);
    writer.u8(125);
  } else if (
    tagged &&
    typeof value === "number" &&
    (!Number.isFinite(value) || Object.is(value, -0))
  ) {
    writer.utf8('{"$number":');
    await json(writer, Object.is(value, -0) ? "-0" : String(value), check);
    writer.u8(125);
  } else if (value instanceof Uint8Array) {
    writer.utf8('{"$bytes":[');
    for (let k = 0; k < value.length; k++) {
      if ((k & 1023) === 0) {
        check();
        if (taskClock.due()) {
          await yieldTask();
          check();
        }
      }
      if (k > 0) writer.u8(44);
      writer.utf8(String(value[k]));
    }
    writer.utf8("]}");
  } else if (Array.isArray(value)) {
    writer.u8(91);
    for (let k = 0; k < value.length; k++) {
      if (k > 0) writer.u8(44);
      await json(writer, value[k] ?? null, check, tagged);
    }
    writer.u8(93);
  } else if (typeof value === "object" && value !== null) {
    writer.u8(123);
    let first = true;
    for (const key in value) {
      check();
      if (taskClock.due()) {
        await yieldTask();
        check();
      }
      if (!Object.hasOwn(value, key)) continue;
      const child = (value as Record<string, unknown>)[key];
      if (child === undefined || typeof child === "function" || typeof child === "symbol") continue;
      if (!first) writer.u8(44);
      first = false;
      await json(writer, key, check);
      writer.u8(58);
      await json(writer, child, check, tagged);
    }
    writer.u8(125);
  } else writer.utf8(JSON.stringify(value));
}

async function jsonBlob(
  writer: ByteWindow,
  value: unknown,
  check: () => void,
  tagged = true,
): Promise<void> {
  const counter = new ByteWindow(writer.target.subarray(0, 0), 0, writer.scratch);
  await json(counter, value, check, tagged);
  writer.varuint(counter.length);
  if (writer.intersects(counter.length)) await json(writer, value, check, tagged);
  else writer.skip(counter.length);
}

export async function streamBody(
  tx: TransactionImpl,
  request: CommitRequest | null,
  staged: (tableId: number) => PublishedRows | null,
  writer: ByteWindow,
  check: () => void = () => undefined,
  order?: Uint32Array,
  prepared?: StreamBodyPlan,
): Promise<number> {
  writer.u8(DURABLE_FORMATS.commitBody.version);
  if (request === null) writer.u8(0);
  else {
    writer.u8(1);
    writer.blob(request.clientId);
    writer.varuint(request.sequence);
    writer.f64(request.sentAtMs);
    writer.u8(request.returning ? 1 : 0);
    writer.string(request.command);
    // counts uses ordinary JSON.stringify, not encodeJson's tagged values. Counts are numbers.
    await jsonBlob(writer, request.counts, check, false);
  }
  const plan = prepared ?? (await prepareStreamPlan(tx, staged, check));
  const sequenceResets = tx.hooks.txSequenceResets();
  const count =
    plan.effects.length + plan.ftsMutations.length + (tx.ftsEffect ? 1 : 0) + sequenceResets.length;
  writer.varuint(count);
  const discarded = plan.discarded;
  let orderOffset = 0;
  for (const effect of plan.effects) {
    check();
    if (taskClock.due()) {
      await yieldTask();
      check();
    }
    switch (effect.kind) {
      case "catalog": {
        const change = effect.change;
        writer.u8(
          change.op === "dropTable"
            ? KIND.dropTable
            : change.op === "createTable"
              ? KIND.createTable
              : change.op === "alterTable"
                ? KIND.alterTable
                : KIND.catalog,
        );
        if (change.op === "dropTable") writer.varuint(change.tableId);
        if (change.op === "createTable") writer.varuint(change.table.id);
        if (change.op === "alterTable") {
          writer.varuint(change.table.id);
          writer.varuint(change.table.schemaVersion);
        }
        const length = catalogChangeByteLength(change);
        writer.varuint(length);
        if (writer.intersects(length)) writeCatalogChange(writer, change);
        else writer.skip(length);
        break;
      }
      case "published":
        writer.u8(KIND.publishedRows);
        writer.varuint(effect.memtable.tableId);
        writer.varuint(effect.memtable.schemaVersion);
        writer.varuint(effect.names.transaction);
        writer.varuint(effect.names.rootSequence);
        writer.varuint(effect.names.indexIds.length);
        for (const id of effect.names.indexIds) writer.varuint(id);
        break;
      case "inserts": {
        const { memtable, from, count: insertCount } = effect;
        writer.u8(KIND.rows);
        writer.varuint(memtable.tableId);
        writer.varuint(memtable.schemaVersion);
        writer.u8(1);
        writer.varuint(memtable.firstRowId + from);
        writer.varuint(insertCount);
        writer.varuint(memtable.chunks.length);
        writer.u8(1);
        writer.varuint(memtable.columns.length);
        for (const column of memtable.columns) writer.varuint(column.id);
        const chunkIndex = Math.floor(from / MEMORY_CHUNK_ROWS);
        const slot = from % MEMORY_CHUNK_ROWS;
        for (const stored of memtable.chunks) {
          check();
          if (taskClock.due()) {
            await yieldTask();
            check();
          }
          const vector = need(stored[chunkIndex]).view();
          const length = columnLength(vector, slot, insertCount);
          writer.varuint(length);
          if (writer.intersects(length)) encodeColumn(vector, slot, insertCount, writer);
          else writer.skip(length);
        }
        writer.u8(0);
        break;
      }
      case "deletes": {
        writer.u8(KIND.rows);
        writer.varuint(effect.tableId);
        writer.varuint(effect.schemaVersion);
        writer.u8(0);
        writer.u8(1);
        writer.u8(1);
        writer.varuint(effect.indexIds.length);
        for (const id of effect.indexIds) writer.varuint(id);
        writer.varuint(effect.count);
        const rowBytes = effect.count * 8;
        if (writer.intersects(rowBytes)) {
          await emitDeletes(tx.undo, effect, discarded, order, orderOffset, writer, "rowId", check);
        } else {
          writer.skip(rowBytes);
        }
        if (writer.intersects(effect.keyBytes)) {
          await emitDeletes(tx.undo, effect, discarded, order, orderOffset, writer, "keys", check);
        } else {
          writer.skip(effect.keyBytes);
        }
        orderOffset += effect.count;
        break;
      }
    }
  }
  for (const mutation of plan.ftsMutations) {
    writer.u8(KIND.ftsMutation);
    writer.varuint(mutation.tableId);
    writer.varuint(mutation.schemaVersion);
  }
  for (const reset of sequenceResets) {
    writer.u8(KIND.sequence);
    writer.varuint(reset.sequenceId);
    writer.bigint(reset.reservedThrough);
  }
  // FTS effect must remain strictly last so `#sealFtsClaim` patches `invalidated` at the final byte.
  if (tx.ftsEffect) {
    writer.u8(KIND.fts);
    writer.varuint(tx.ftsEffect.transaction);
    writer.varuint(tx.ftsEffect.rootSequence);
    writer.u8(tx.ftsEffect.invalidated ? 1 : 0);
  }
  return count;
}

/** Charged row-order index, sorted in place with no native sort's hidden temporary arrays. */
export async function sortDeleteOrder(
  tx: TransactionImpl,
  staged: (tableId: number) => PublishedRows | null,
  order: Uint32Array,
  check: () => void,
  prepared?: StreamBodyPlan,
): Promise<void> {
  let offset = 0;
  const plan = prepared ?? (await prepareStreamPlan(tx, staged, check));
  const discarded = plan.discarded;
  const undo = tx.undo;
  for (const effect of plan.effects) {
    if (effect.kind !== "deletes") continue;
    const { start, rowBits } = effect;
    if (!orderFits(effect)) throw new Error("Deletion order past 32 bits");
    const mask = 2 ** rowBits - 1;
    const rowIdOf = (place: number): number =>
      (undo[start + (place >>> rowBits)] as DeletedRows).rowIds[place & mask] ?? 0;
    const less = (a: number, b: number): boolean => {
      const left = rowIdOf(a);
      const right = rowIdOf(b);
      return left < right || (left === right && a < b);
    };
    let length = 0;
    for (let k = start; k < effect.end; k++) {
      if ((k & 255) === 0 || taskClock.due()) {
        check();
        if (taskClock.due()) {
          await yieldTask();
          check();
        }
      }
      const entry = need(undo[k]);
      if (entry.kind !== "deletes" || entry.tableId !== effect.tableId || discarded(k)) continue;
      const base = (k - start) * 2 ** rowBits;
      for (let row = 0; row < entry.rowIds.length; row++) order[offset + length++] = base + row;
    }
    const sift = (root: number, size: number): void => {
      const value = order[offset + root] ?? 0;
      while (root * 2 + 1 < size) {
        let child = root * 2 + 1;
        if (child + 1 < size && less(order[offset + child] ?? 0, order[offset + child + 1] ?? 0))
          child++;
        if (!less(value, order[offset + child] ?? 0)) break;
        order[offset + root] = order[offset + child] ?? 0;
        root = child;
      }
      order[offset + root] = value;
    };
    for (let k = (length >>> 1) - 1; k >= 0; k--) {
      if ((k & 1023) === 0) {
        check();
        if (taskClock.due()) {
          await yieldTask();
          check();
        }
      }
      sift(k, length);
    }
    for (let end = length - 1; end > 0; end--) {
      if ((end & 1023) === 0) {
        check();
        if (taskClock.due()) {
          await yieldTask();
          check();
        }
      }
      const root = order[offset] ?? 0;
      order[offset] = order[offset + end] ?? 0;
      order[offset + end] = root;
      sift(0, end);
    }
    offset += length;
  }
  if (offset !== order.length) throw new Error("Deletion order count differs from transaction");
}
