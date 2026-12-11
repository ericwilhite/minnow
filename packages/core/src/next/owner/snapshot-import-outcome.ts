/**
 * Shared snapshot-import publication outcome decision used by both `owner/native.ts` and
 * `owner/native-boot.ts`. One function answers every import that fails after publication starts.
 */
import type { StoreSession } from "../storage/contract.js";
import { decodeRootSlot } from "../storage/root-slot.js";
import { MemoryAdmissionError } from "../memory/governor.js";
import { ImportNotPublishedError, ImportOutcomeUnknownError } from "./errors.js";

/**
 * The highest sequence of the store's two root slots (each publish writes the next), or null
 * when the session cannot read them.
 */
export async function rootSequence(
  session: StoreSession | null | undefined,
): Promise<number | null> {
  if (session?.readRootSlot === undefined) return null;
  let most = -1;
  for (const slot of [0, 1] as const) {
    const value = decodeRootSlot(await session.readRootSlot(slot), true);
    if (value !== null && value.sequence > most) most = value.sequence;
  }
  return most;
}

/**
 * Whether the import published, from the store's root slots against the highest sequence read
 * before it: `true` when either slot holds a newer root (each publish writes the next sequence,
 * so one readable newer slot proves it, whatever the other does; #71 r10 review P2), `false` when
 * both read and neither is newer, else `{ unknown }` with what prevented the read.
 */
export async function published(
  session: StoreSession | null | undefined,
  before: number | null,
): Promise<boolean | { readonly unknown: unknown }> {
  if (session?.readRootSlot === undefined || before === null)
    return { unknown: new Error("The store's root slots cannot be read") };
  let unread: { readonly error: unknown } | undefined;
  for (const slot of [0, 1] as const)
    try {
      const value = decodeRootSlot(await session.readRootSlot(slot), true);
      if (value !== null && value.sequence > before) return true;
    } catch (error) {
      unread ??= { error };
    }
  return unread === undefined ? false : { unknown: unread.error };
}

export type Publication = "none" | "attempted" | "acknowledged";

/** A memory refusal (SQLSTATE 53200). */
const isMemoryRefusal = (error: unknown): boolean =>
  typeof error === "object" &&
  error !== null &&
  (error as { sqlState?: unknown }).sqlState === "53200";

/** An import's faults, by where each arose. */
export interface ImportFaults {
  /** The spool or the load, the publish among them. */
  load?: { readonly error: unknown };
  /** Closing the spooled archive, sweeping scratch, ending unread input. */
  cleanup?: { readonly error: unknown };
  /** Reopening the store (never the old path). */
  reopen?: { readonly error: unknown };
}

/** What an import answers: its error (none: it succeeded), and whether the owner steps down. */
export interface ImportAnswer {
  readonly error?: Error;
  /** Answered with the caller's own cancellation reason, as it gave it (`AbortSignal.reason`). */
  readonly cancelled?: true;
  readonly fatal: boolean;
}

/**
 * The snapshot was published, but the owner could not reopen: its caller cancelled while the
 * reopen waited for memory, the reopen could not fit, or it failed (a storage fault, its `cause`);
 * or cleaning up after it failed (#71 r10 review P1 1, the fault its `cause`).
 * SQLSTATE 53200 either way, so a published import is never answered with a bare storage error
 * (#71 r9 review P1 1). The owner steps down unopened, and a fresh open sees the imported database.
 */
export function publishedUnopened(
  cause: unknown,
  why: "cancelled" | "memory" | "failed" | "cleanup",
): MemoryAdmissionError {
  const error = new MemoryAdmissionError("native owner reopen after a published import", 0, 0);
  error.message =
    "The snapshot import was published, but " +
    (why === "cancelled"
      ? "it was cancelled while the owner's reopen waited for memory"
      : why === "memory"
        ? "the owner could not reopen in the memory available"
        : why === "cleanup"
          ? "cleaning up after it failed"
          : "the owner's reopen failed") +
    ": open the database again to see the imported data";
  Object.defineProperty(error, "cause", { value: cause, configurable: true, writable: true });
  return error;
}

/**
 * The one answer of an import that has run (#71 r10 review P1 1): every fault after the root
 * write was called comes here, the cleanup's among them. Whether it published is decided first:
 * - never attempted: it did not; acknowledged: it did (durable);
 * - attempted without an acknowledgement: the reopened store's identity says, else the root slots
 *   (`slots`), else nobody can.
 *
 * Then:
 * - published: success when the owner reopened and cleaned up; else the typed 53200 saying it was
 *   published (`publishedUnopened`), the fault as its cause;
 * - not published: the caller's own reason when it cancelled, whatever else failed (#71 r8 P2,
 *   r10 review P2); after an attempt, `ImportNotPublishedError`, its cause the fault that stopped
 *   the publish and a failed reopen beside it (`reopenError`); else (no attempt) the fault itself,
 *   so a bare storage error means no publish was attempted;
 * - unknown: `ImportOutcomeUnknownError` (40003), its cause what prevented the decision (the
 *   slots' read fault), even when the reopen failed too.
 *
 * A fault in the reopen or the cleanup leaves the owner unusable: it steps down (`fatal`).
 */
export function importAnswer(input: {
  readonly publication: Publication;
  readonly slots: boolean | { readonly unknown: unknown } | null;
  readonly reopened: boolean | null;
  readonly faults: ImportFaults;
  readonly signal: AbortSignal;
}): ImportAnswer {
  const { publication, slots, reopened, faults, signal } = input;
  const fatal = faults.reopen !== undefined || faults.cleanup !== undefined;
  const decided =
    publication === "none"
      ? false
      : publication === "acknowledged"
        ? true
        : (reopened ?? slots ?? { unknown: new Error("The store's root slots were not read") });
  if (decided === true) {
    if (faults.reopen !== undefined) {
      const error = faults.reopen.error;
      const cancelled = signal.aborted && error === signal.reason;
      return {
        error: publishedUnopened(
          error,
          cancelled ? "cancelled" : isMemoryRefusal(error) ? "memory" : "failed",
        ),
        fatal,
      };
    }
    if (faults.cleanup !== undefined)
      return { error: publishedUnopened(faults.cleanup.error, "cleanup"), fatal };
    return { fatal };
  }
  if (decided === false) {
    const fault = faults.reopen ?? faults.load ?? faults.cleanup;
    if (fault === undefined) return { fatal };
    if (signal.aborted) return { cancelled: true, fatal };
    // After an attempt, typed: the store failed as it published, and nothing was published (lead
    // ruling 2026-12-01, #71 r11 review P2). A bare error means no publish was attempted. Its
    // cause is the fault that stopped the publish; a reopen that failed too is beside it (#71
    // r12 review P3).
    if (publication !== "none") {
      const stopped = faults.load ?? fault;
      return {
        error: new ImportNotPublishedError({
          cause: stopped.error,
          ...(faults.reopen !== undefined && faults.reopen !== stopped
            ? { reopenError: faults.reopen.error }
            : {}),
        }),
        fatal,
      };
    }
    return {
      error:
        fault.error instanceof Error
          ? fault.error
          : new Error("Native snapshot import failed", { cause: fault.error }),
      fatal,
    };
  }
  // Neither the acknowledgement, the reopened store nor the slots can say: what prevented the
  // decision (#71 r10 review: the reopen's own fault, when it failed too, used to take its place).
  return { error: new ImportOutcomeUnknownError({ cause: decided.unknown }), fatal };
}
