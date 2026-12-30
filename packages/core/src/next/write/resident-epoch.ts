/**
 * A counter that moves whenever a resident byte figure a reader hold reports may change
 * (`ReaderRegistry.holdUntilOlderClose`'s `bytes`): a memtable's charge, the engine's open run
 * readers, a table state's metadata. The memos of what live readers keep
 * (`ReaderRegistry.blockedBytes`, `ViewPinSpace`'s union) are invalidated against it so a shrunk
 * or grown hold never leaves a stale admission bound.
 */
let epoch = 0;

/** The current epoch: equal readings mean no figure a hold reports changed between them. */
export function residentEpoch(): number {
  return epoch;
}

/** A figure a hold may report changed. */
export function residentChanged(): void {
  epoch++;
}
