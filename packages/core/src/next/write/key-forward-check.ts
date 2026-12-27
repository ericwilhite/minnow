/** Agreement of stored key forwards with the rows they lead to (`WritePath.checkIntegrity`). */
import type { BrokenKeyForwardReport } from "../access/write-path.js";
import { StoreCorruptionError } from "../storage-errors.js";
import { taskClock, yieldTask } from "../task.js";
import {
  decodeKeyValues,
  forwardsAt,
  isSpent,
  keyRef,
  keyTypes,
  primaryIndex,
  refTable,
  rowKey,
  sameBytes,
  spentRef,
  type ForwardView,
  type StoredForward,
} from "./key-forwards.js";
import type { SnapshotImpl } from "./view.js";

const STEP_ORDINALS = 256;

type Problem = BrokenKeyForwardReport["problem"];

/** Every forward stored at `snapshot` that contradicts its table, counted by table and problem. */
export async function brokenKeyForwards(
  snapshot: SnapshotImpl,
  signal: AbortSignal,
): Promise<BrokenKeyForwardReport[]> {
  const forwards = forwardsAt(snapshot);
  const { last, cleaned } = await forwards.ledger();
  const found = new Map<string, { tableId: number; problem: Problem; forwards: number }>();
  for (let from = cleaned + 1; from <= last; from += STEP_ORDINALS) {
    signal.throwIfAborted();
    const count = Math.min(STEP_ORDINALS, last - from + 1);
    const step = Array.from({ length: count }, (_, k) => from + k);
    for (const forward of await forwards.byOrdinal(step)) {
      const problem = await problemOf(snapshot, forwards, forward);
      if (problem === null) continue;
      const tableId = refTable(forward.fromRef);
      const name = `${String(tableId)}:${problem}`;
      const report = found.get(name) ?? { tableId, problem, forwards: 0 };
      found.set(name, { ...report, forwards: report.forwards + 1 });
    }
    if (taskClock.due()) await yieldTask();
  }
  return [...found.values()].map((report) => ({
    table: snapshot.catalog.table(report.tableId)?.name ?? null,
    ...report,
  }));
}

async function problemOf(
  snapshot: SnapshotImpl,
  forwards: ForwardView,
  forward: StoredForward,
): Promise<Problem | null> {
  const tableId = refTable(forward.fromRef);
  const table = snapshot.catalog.table(tableId);
  if (table === undefined) return "unknown-table";
  const index = primaryIndex(table);
  if (index === undefined) return "unreadable";
  let key: Uint8Array;
  try {
    const refOf = (values: Uint8Array) => keyRef(tableId, forwards.keyOf(tableId, values));
    key = rowKey(decodeKeyValues(forward.from, keyTypes(table)), 0);
    if (isSpent(forward.fromRef)) {
      const ref = spentRef(tableId, forward.ordinal);
      refOf(forward.to);
      return sameBytes(ref, forward.fromRef) && sameBytes(ref, forward.toRef) ? null : "unreadable";
    }
    if (
      !sameBytes(refOf(forward.from), forward.fromRef) ||
      !sameBytes(refOf(forward.to), forward.toRef) ||
      sameBytes(forward.fromRef, forward.toRef)
    )
      return "unreadable";
  } catch (error) {
    if (error instanceof RangeError || error instanceof TypeError) return "unreadable";
    if (error instanceof StoreCorruptionError) return "unreadable";
    throw error;
  }
  if (index.invalid === true) return null;
  const holders: number[] = [];
  await snapshot.index(tableId, index.id).resolve(key, holders);
  return holders.length > 0 ? "live-key" : null;
}
