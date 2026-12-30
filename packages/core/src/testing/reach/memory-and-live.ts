/** Declared reach states for next/memory and next/live campaigns. */

/** Capacity errors do not mutate a private progress lane or mask ownership errors. */
export const STEP_LOANS_REFUSAL_REACH = [
  "oversized refused without allocation",
  "ownership violation stays distinct",
  "capacity boundary and retry succeed",
  "abort has precedence",
  "closed has precedence",
  "two loans out at once",
  "a second loan past the lane is refused",
] as const;

/** Moving an existing allocation changes ownership, never capacity or the progress reserve. */
export const CACHE_TRANSFER_REACH = [
  "at capacity",
  "queued admission unchanged",
  "loan capture refused",
  "ordinary transfer beside loan",
  "both owners close",
] as const;

/** Native groups acquire one complete minimum; moving its ordinary credit never re-admits. */
export const NATIVE_CREDIT_STATES = [
  "private progress group",
  "transfer keeps queued admission waiting",
  "named native split",
  "same owner transfer",
  "live allocation protected",
  "loan credit protected",
  "foreign owner refused",
  "closed side refused",
  "close returns exact holdings",
  "queued group holds nothing",
  "zero group takes no credit",
  "queued cancellation",
  "queued request snapshot",
  "invalid credit rejected",
  "invalid group rejected",
  "served cancellation",
] as const;

/** Required where the cache can take allocated native credit. */
export const NATIVE_CREDIT_CACHE_STATES = [
  "takeover owns real buffer",
  "transfer after takeover",
  "close leaves retained owner paid",
] as const;

export const LIVE_ROW_VALUE_REACH = [
  "retained previous rows",
  "composite notices",
  "Date keys",
  "Date value changes",
  "captured input",
  "invalid key refused",
  "zero charges",
] as const;

export const LIVE_BACKING_REACH = [
  "shadowed buffer",
  "shadowed capacity",
  "bytes",
  "words",
  "data",
  "buffer",
  "refused before clone",
  "whole backing charged",
  "previous row charged",
  "old diff released",
  "zero charges",
] as const;

export const LIVE_IDENTITY_REACH = [
  "reuse source",
  "reuse destination",
  "retire chain",
  "swap",
  "chain",
  "shift",
  "unrelated",
  "merge",
  "take over",
  "take over without forwards",
  "take over a new key without forwards",
  "new identity hop",
  "new identity insert",
  "zero charges",
] as const;

export const KEY_HISTORY_REACH = [
  "a stream starts again behind a listener",
  "a live query needs changes that the page no longer has",
  "a result waits for changes that did not arrive yet",
  "a listener joins others",
  "a new owner",
  "the last commits are lost",
  "a result shows new changes in the place of lost ones",
  "changes expire before they are sent",
] as const;

export const LIVE_BINARY_VALUE_REACH = [
  "buffer",
  "bytes",
  "words",
  "data",
  "equal",
  "different",
  "grow",
  "shrink",
  "updated patch",
  "offset view",
  "private copy",
  "zero charges",
] as const;

/** Holder growth is served before queued new admissions; everyone eventually progresses. */
export const GOVERNOR_HOLDER_PRIORITY_REACH = [
  "holder served ahead of an earlier new admission",
  "new admission served after waiting",
  "holder with progress credit",
  "holder without progress credit",
  "new admission of almost all room",
  "holder queued inside a reclaim callout",
  "holder granted while a new admission waits",
] as const;

/**
 * The holder-grants property (next/memory/holder-grants-generated.test.ts): three owners, three to
 * five statement holders sharing or not their outer statement's grant, identity pins and a
 * withdrawal, checked against an exact FIFO oracle.
 */
export const HOLDER_GRANTS_REACH = [
  "a statement grant two queued holders keep",
  "a shared grant kept after a holder keeping it is withdrawn or served",
  "a holder's pin in another owner's space",
  "the FIFO order finishes after a withdrawal",
  // One grant in two roles counts once.
  "the outer statement's grant in an owner's accounts while a statement keeps it",
  "a holder returns none of a grant another holder keeps",
  "the waiting statement's own grant in an owner's accounts",
  // A figure the owner places by account (`retainedIn`) is exact there.
  "a figure placed by account over a grant kept elsewhere, exact",
] as const;

/**
 * The production fallback for an owner that does not place its figure
 * (next/memory/owner-placement-production.test.ts): test builds refuse such an owner
 * (`OwnerPlacementRequiredError`), so this runs with that check off.
 */
export const OWNER_FIGURE_FALLBACK_REACH = [
  "an unplaced figure lying in the kept grant, counted beside it (early)",
  "an unplaced figure lying outside the kept grant, exact",
  "a request above the fallback bound refused 53200",
  "a request within the fallback bound served",
] as const;

/**
 * The serving-order property (next/memory/serving-orders-generated.test.ts): two queued holders
 * and two waiting statements over a writer account whose pins are sets of regions, checked against
 * an exact FIFO oracle.
 */
export const SERVING_ORDER_REACH = [
  "the FIFO order finishes",
  "the FIFO order finishes beside two owners",
  "the FIFO order finishes with one region in both pins",
  "a holder's pin retired at its service, the owner's work queued",
  "a holder's sole pin retired at its service, its owner freed",
  "pins reported as figures, exactly",
  "the FIFO order does not finish",
  "a statement refused",
  // Exhaustive tier-respecting oracle.
  "an R* order finishes where FIFO's does not",
  // The writer lists a statement's own account while its figure lies elsewhere.
  "the writer lists a waiting statement's own account",
  "a statement whose own account the writer lists, refused",
] as const;

/**
 * GOVERNOR-WAIT-POLICY point 5 over the governor's real holder queue
 * (next/memory/servable-queue-generated.test.ts): the step's four outcomes and edge queue shapes.
 */
export const SERVABLE_QUEUE_REACH = [
  "served at once",
  "served after release",
  "refused at once",
  "refused after a cancel",
  "simultaneous writer growth",
  "mixed capacity classes",
  "loan held beside queued growth",
  "shared account named twice",
  "cancel before the decision",
  "cancel during a drain",
  "statement without the turn beside queued growth",
  "loan on a lent grant",
  "owner keeps floors",
  "refusal confirmed by an unbounded replay",
  // What the owner's one figure leaves out, and a holder naming nothing.
  "lifetime holding inside the owner's account",
  "statement's pin inside the owner's account",
  "a queued holder naming nothing",
  "refused behind a holder naming nothing",
  // A loose figure pin counts beside its owner's figure.
  "a loose figure pin counted beside its owner, early",
  // A queued holder of every kind a holder may report by (memory/holder-reports.test-support.ts).
  "a queued holder reporting owner work",
  "a queued holder reporting held grants and a lent owner",
  "a queued holder reporting kept bytes",
  "a queued holder reporting permanent only",
  "a queued holder reporting nameless",
  // A statement holder's pin inside the owner's account, beside the owner's queued work.
  "a statement holder's pin inside the owner beside its queued work",
  // An import's reopen keeping its funding through its wait, at the fit boundary.
  "a reopen holder keeping its caller's grant at the boundary",
] as const;

/**
 * Knots among three waiting statements (next/memory/knot-generated.test.ts): who is refused,
 * and who waits behind a knot without being part of it.
 */
export const KNOT_REACH = [
  "three waiters",
  "a member alone unservable",
  "a knot of two",
  "knot formed by a pin change",
  "bystander of a lower tier",
  "bystander waiting on a member's credit",
  "waiter cancelled",
  "all served after the releases",
  "four waiters",
  "maintenance queued beside a knot",
  // Pins by identity over shared regions, the overlap changing after queueing.
  "knot formed by a change in pin overlap",
  // Spillable grants of the waiting statements, asked by themselves or behind maintenance.
  "a waiter spills",
  "a waiter spills behind maintenance",
] as const;

/**
 * Bounded fairness in the R* order (next/memory/rstar-fairness-generated.test.ts): sessions
 * issuing steps beside a new admission and a large session request.
 */
export const RSTAR_FAIRNESS_REACH = [
  "a pin every session keeps",
  "pins that lie in the writer",
  "a writer with lifetime holdings",
  "a writer with a progress loan",
  "a grant both the writer and its session name",
  "the admissions head goes first",
  "a large session request goes first",
] as const;

/** The same order beside an open write transaction. */
export const RSTAR_WRITER_FAIRNESS_REACH = [
  "passed often while the transaction was open",
  "a figure that names all the writer holds",
  "a figure that names little of what the writer holds",
] as const;

/**
 * Live-query skip oracle (next/testing/live-skip-generated.test.ts): every plan shape skips and
 * runs, and every soundness boundary from DESIGN.md section 5 is entered.
 */
export const LIVE_SKIP_REACH = [
  "keyLookup:skipped",
  "keyLookup:ran",
  "indexRange:skipped",
  "indexRange:ran",
  "scan:skipped",
  "scan:ran",
  "countEmpty:skipped",
  "countEmpty:ran",
  "join:skipped",
  "join:ran",
  "selfJoin:skipped",
  "selfJoin:ran",
  "leftJoin:skipped",
  "leftJoin:ran",
  "semiJoin:skipped",
  "semiJoin:ran",
  "antiJoin:skipped",
  "antiJoin:ran",
  "cte:skipped",
  "cte:ran",
  "view:skipped",
  "view:ran",
  "aggregate:skipped",
  "aggregate:ran",
  "limitHint:skipped",
  "limitHint:ran",
  "noOrderBy:skipped",
  "noOrderBy:ran",
  "oldImageMatched",
  "nullableSideEntered",
  "selfJoinSecondRef",
  "storedBytesDiffer",
  "savepointRollbackSkipped",
  "boundExceeded",
  "lateRegistration",
  "watermarkAdvanced",
  "missingImageCountRan",
  "runtimeParamAndHint",
  "upsert",
  "merge",
  "cascade",
  "trigger",
  "nullValues",
  "filterError",
  "coalescedDispatch",
  "coalescedSameTable",
  "cascadeGenerated",
  "reusedForwardedKey",
  "forwardNewKeyWrite",
  "forwardExpiredOtherRowWrite",
  "forwardOtherTableStillSkips",
  "forwardUnrelatedQuerySkipped",
  "forwardParentTableWokeChild",
  "forwardUpsertMergeReuse",
  "keyChange",
  "smallCap",
  "restingNotSkipped",
] as const;

export const LIVE_SLOW_STORE_REACH = [
  "IndexedDB",
  "OPFS",
  "one tab",
  "two tabs",
  "a key changed",
  "only values changed",
  "a second writer beside the first one",
  "a child by the old key",
  "a run read less than the runtime had heard of",
  "a schema change beside another one",
] as const;
