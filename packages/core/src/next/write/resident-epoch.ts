/**
 * A counter that moves whenever a resident byte figure a reader hold reports may change
 * (`ReaderRegistry.holdUntilOlderClose`'s `bytes`): a memtable's charge, the engine's open run
 * readers, a table state's metadata. The memos of what live readers keep (`ReaderRegistry
 * .blockedBytes`, `ViewPinSpace`'s union) are kept under it (#71 r9 review P1 4: a scan chunk
 * released after its rows were flushed shrank a hold's figure, a cold run reader grew one, and the
 * memo kept the old figure: a stale admission bound, and a join that failed with XX000).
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
