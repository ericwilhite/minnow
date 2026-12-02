/**
 * The ways a queued holder reports what it keeps while it waits (memory/README.md "Holder
 * inventory"). The servable-queue generator builds a holder of each kind
 * (`servable-queue-generated.test.ts`, typed exhaustively), and every engine holder site names one
 * of them (`testing/holder-inventory.test.ts`): a new kind fails both until it has a row.
 */
export const HOLDER_REPORTS = [
  /** The owner's own work (a flush's, a merge's growth): `owner` and `returns`. */
  "owner work",
  /** `holdings` with the grants it keeps and/or a lent owner (a statement's holder, or owner work
   * beside the open write path). */
  "held grants and a lent owner",
  /** `holdings` naming only bytes it keeps outside any grant (`retainedInput`): a snapshot load's
   * retained input. */
  "kept bytes",
  /** `holdings` naming nothing: it keeps only registered permanent holdings. */
  "permanent only",
  /** Nothing: an external or unknown holder, counted conservatively. */
  "nameless",
] as const;

export type HolderReport = (typeof HOLDER_REPORTS)[number];

/** The kind a holder request reports, read from its options as the governor reads them. */
export function holderReportOf(options: {
  readonly returns?: unknown;
  readonly owner?: unknown;
  readonly holdings?: () => {
    readonly grants: readonly unknown[];
    readonly lent?: unknown;
    readonly retainedInput?: () => number;
  };
}): HolderReport {
  if (options.returns !== undefined) return "owner work";
  if (options.holdings === undefined)
    return options.owner === undefined ? "nameless" : "owner work";
  const holdings = options.holdings();
  if (holdings.lent !== undefined || holdings.grants.length > 0)
    return "held grants and a lent owner";
  return holdings.retainedInput === undefined ? "permanent only" : "kept bytes";
}
