/**
 * Extent space types (`storage/extents.ts`) under the names the access contracts use.
 *
 * The write path never reads the data space directly and never keeps its own free-space map: it
 * reads through the space's verified cache, writes through its writers, publishes through it, and
 * pins roots through it. Every blob it writes is at most `MAX_BLOB_BYTES` (1 MiB), so
 * large structures it owns (the catalog, a table's group list, the ledger, an index run's entries
 * and Bloom partitions) are split across blobs by their format, and one read leases at most
 * `MAX_READ_BYTES`.
 */
import type {
  ByteBudget,
  ExtentReader,
  ExtentSpace,
  ExtentWriter,
  RootPin,
  SpaceStats,
} from "../storage/extents.js";

export type { BlobRef, ByteBudget, ReadLease } from "../storage/extents.js";
export { MAX_BLOB_BYTES, MAX_READ_BYTES, ReadDeniedError } from "../storage/extents.js";

/**
 * The budget of a reader or view that allocates nothing. One module-level object: a view that a
 * transaction keeps also keeps its budget, and two functions made for each call would keep the
 * finished query's runtime and parameters alive with it.
 */
export const DENY_ALL: ByteBudget = { allocate: () => false, free: () => undefined };

/** Verified, cached reads (`ExtentReader`). */
export type SpaceReader = ExtentReader;
/** Holds one root generation's extents until released (`RootPin`). */
export type SpacePin = RootPin;
/** `ExtentWriter`. */
export type SpaceWriter = ExtentWriter;
/** `SpaceStats`. */
export type SpaceStatsSlice = SpaceStats;
/** The space as the write path holds it (`ExtentSpace`). */
export type Space = ExtentSpace;
