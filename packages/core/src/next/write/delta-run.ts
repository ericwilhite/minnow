/** Encodes a key delta as a sorted index run: a flush's, a staging's and an index build's. */
import type { ByteBudget } from "../access/space.js";
import type { RunRef } from "../format/manifest.js";
import type { ExtentWriter } from "../storage/extents.js";
import type { DeltaVisitor, KeyDelta } from "./key-hash.js";
import { RunSink } from "./run-output.js";
import { RUN_SPLIT_BYTES, RunBuilder, type RunSummary } from "./runs.js";

/**
 * Streams a retained delta into bounded, charged output batches: one run, or several in key
 * order when its block index or fences would pass the blob cap (wide keys: the fences hold each
 * block's first key), each after the first continuing it (`RunRef.continues`). Empty when the
 * delta holds no entry within `bound` and `keep`.
 */
export async function encodeDelta(
  delta: KeyDelta,
  bound: number,
  keep: ((rowId: number, tombstone: boolean) => boolean) | null,
  check: () => void,
  workspace: ByteBudget,
  writer: ExtentWriter,
  outputs: RunSummary[],
): Promise<RunRef[]> {
  const builder = new RunBuilder(
    false,
    true,
    workspace,
    delta.maxKeyBytes > 2048 ? 2 : 1,
    RUN_SPLIT_BYTES,
    true,
  );
  const sink = new RunSink(builder, writer, delta.bytes, outputs);
  const release = delta.retain();
  try {
    const visit: DeltaVisitor = (arena, start, end, rowId, tombstone, hash, bloomHash, single) => {
      if (single && !tombstone) builder.addUniqueRange(arena, start, end, rowId, hash, bloomHash);
      else builder.addRange(arena, start, end, rowId, tombstone, hash, bloomHash);
    };
    visit.singles = (data, from, to, maximum, predicate) =>
      builder.addSingleBatch(data, from, to, maximum, predicate);
    visit.needsDrain = () => sink.needsDrain;
    visit.flush = () => sink.drain(false, check);
    await delta.forEachSorted(bound, visit, keep, check, workspace);
    return await sink.finish(check);
  } finally {
    builder.close();
    release();
  }
}
