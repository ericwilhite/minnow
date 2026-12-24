/**
 * The no-progress backstop of every wait for memory a statement awaits.
 *
 * The governor refuses a wait that no finite holder's release could ever serve. That is only as
 * exact as every holder's figure: a byte held for good that some figure leaves out counts as
 * finite, and the statement waits for it forever, holding the writer turn. So the wait is also
 * watched. It ends in the typed refusal (53200) once nothing could still free memory for it:
 * nothing runs beside it (`MemoryGovernor.quiescentBeside` and the owner's `still`), and the
 * governor makes no progress for `QUIET_TICKS` ticks in a row.
 */
import type { MemoryGovernor, WaitingHoldings } from "../memory/governor.js";
import { MemoryAdmissionError } from "../memory/governor.js";
import { deterministicAdmissionError } from "../memory-values.js";

/** The no-progress backstop's tick. */
export const QUIET_TICK_MS = 100;
/** Ticks in a row without progress before a wait is refused. They give an outside release already
 * under way (a live result's acknowledgement crossing the port) time to land. */
export const QUIET_TICKS = 3;

export interface QuietWait {
  readonly governor: MemoryGovernor;
  readonly label: string;
  readonly bytes: number;
  /** What the waiting statement and its writer keep. */
  readonly holdings: () => WaitingHoldings;
  /** The queued request's `onLeave`, which names it when it does not carry `holdings`. */
  readonly request?: () => void;
  /** Whether the writer runs no work of its own that could free or move its credit. */
  readonly still: () => boolean;
  readonly refuse: (error: MemoryAdmissionError) => void;
}

/** Watches one wait until the returned function is called, or it is refused. */
export function watchQuietWait(wait: QuietWait): () => void {
  const { governor, holdings } = wait;
  if (governor.quiescentBeside === undefined || governor.progressStamp === undefined)
    return () => undefined;
  let stamp = governor.progressStamp,
    quiet = 0;
  const timer = setInterval(() => {
    const now = governor.progressStamp ?? 0;
    if (
      now !== stamp ||
      !wait.still() ||
      !(governor.quiescentBeside?.(holdings, wait.request) ?? false)
    ) {
      stamp = now;
      quiet = 0;
      return;
    }
    if (++quiet < QUIET_TICKS) return;
    clearInterval(timer);
    wait.refuse(quietRefusal(wait));
  }, QUIET_TICK_MS);
  (timer as { unref?: () => void }).unref?.();
  return () => {
    clearInterval(timer);
  };
}

/** Transient (`overCap: false`) when closing the open cursors and live queries would make room,
 * deterministic (`overCap`) otherwise. */
function quietRefusal({ governor, label, bytes, holdings }: QuietWait): MemoryAdmissionError {
  const free = Math.max(0, governor.capBytes - governor.reserveBytes - governor.usedBytes);
  const otherWork = governor.otherWorkHeldBytes?.(holdings()) ?? 0;
  return otherWork > 0 && free + otherWork >= bytes
    ? new MemoryAdmissionError(
        label,
        bytes,
        free,
        "needs memory other active queries, live queries, or open cursors currently hold: retry once they finish or close",
      )
    : deterministicAdmissionError(
        label,
        bytes,
        free,
        "needs memory that nothing running beside it will free: plan smaller batches",
      );
}
