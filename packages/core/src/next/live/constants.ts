/** One bounded delivery may remain unacknowledged for this long before re-subscription. */
export const LIVE_UNACKED_DROP_MS = 60_000;
/** After this long without an answer the live share no longer pays for it: other tabs need the room. */
export const LIVE_HELD_MS = 2_000;
/** A tab that does not answer gets one more result, to see whether it does, each time this passed. */
export const LIVE_PROBE_MS = 5_000;

/** Prepaid bounded diagnostic sizing/fallback, even when query admission has exhausted credit. */
export const LIVE_ERROR_SCRATCH_BYTES = 16 * 1024;
/** Prepaid copy of one error, for when nothing else is left to report that memory is missing. */
export const LIVE_ERROR_ROOM_BYTES = 16 * 1024;
/** Match the runtime's 64 KiB frame target; larger diagnostics become a 53200 error. */
export const LIVE_ERROR_MAX_BYTES = 64 * 1024;

/**
 * How long a live query may go without memory that other work holds before its subscriber is told.
 * It runs again, told or not.
 */
export const LIVE_REFUSAL_GRACE_MS = 5_000;
/**
 * A shown one that waits for its turn, because the results of others have the room, is told once
 * nothing of theirs moved for `LIVE_REFUSAL_GRACE_MS`, or for this long while one of them runs. One
 * that has its memory and works moves the line, however long it makes no frame. And it is told once so
 * many runs for each open query went before it.
 */
export const LIVE_IN_LINE_MS = 30_000;
export const LIVE_PASSED_RUNS = 4;
/** How long the page waits before it asks again for a live query the owner had no memory for. */
export const LIVE_REFUSAL_RETRY_MS = 500;

/**
 * The changed results of a round are sent in one turn if all are there this long after the first,
 * so that a component that reads several queries renders once for a commit. A query that takes
 * longer sends its result later, with others that are late by then: it holds none up longer than this.
 */
export const LIVE_TOGETHER_MS = 200;
/** The least buffer that sending a result moves and does not copy (owner/frame.ts `transferFor`). */
export const LIVE_MOVED_BYTES = 1024;
