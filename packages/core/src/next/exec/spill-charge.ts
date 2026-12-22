/**
 * A `SpillFiles` charge adapter that refuses retained spill write buffers whenever the grant holds
 * an active progress loan (`grant.loaned > 0`). Retained backend write buffers outlive a single
 * bounded step, whereas `ReservedGrant.allocate` draws from the progress lane before ordinary
 * credit while a loan is active; refusing prevents spill buffers from pinning progress credit.
 */
import type { Grant } from "../memory/governor.js";
import type { ByteCharge } from "../vector/varlen.js";

export function loanGuardedSpillCharge(grant: Grant, charge: ByteCharge): ByteCharge {
  return {
    allocate: (bytes) => (grant.loaned > 0 ? false : charge.allocate(bytes)),
    free: (bytes) => charge.free(bytes),
  };
}
