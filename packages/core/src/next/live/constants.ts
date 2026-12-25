/** One bounded delivery may remain unacknowledged for this long before re-subscription. */
export const LIVE_UNACKED_DROP_MS = 60_000;

/** Prepaid bounded diagnostic sizing/fallback, even when query admission has exhausted credit. */
export const LIVE_ERROR_SCRATCH_BYTES = 16 * 1024;
/** Match the runtime's 64 KiB frame target; larger diagnostics become a 53200 error. */
export const LIVE_ERROR_MAX_BYTES = 64 * 1024;

/**
 * How long a subscription's runs may be refused memory that other work holds before its subscriber
 * is told. It keeps its last result meanwhile, and is run again on every poll, told or not.
 */
export const LIVE_REFUSAL_GRACE_MS = 5_000;
