/**
 * The replay allocation oracle (#70 round 7): every byte the write owner's accounts allocate while
 * an open replays, attributed to what admitted it.
 *
 * - A replay step (write/engine.ts `#replayStep`, seen through `holdRowsWhileWaiting`) admits its
 *   charge in the row account and prepays one state pin in the metadata account. A read attempt
 *   is a step too (`ReplayReadBudget`, which caps it at its charge).
 * - Before replay (`REPLAY_ACTIVITY.replaying` is 0 until `#recover` runs), the write path is
 *   built inside the owner's boot minimum: each account's allocations stay within its prepaid
 *   minimum (`WriteCredits.minimum`).
 * - During replay, outside any step, the row account may allocate only the log scan's buffer,
 *   which the boot minimum prepays (`RECOVERY_SCAN_BYTES`); the metadata account only inside a
 *   metadata retry (write/budget.ts `MetadataBudget.retry`, which waits for what it was refused);
 *   the commit and merge accounts only within their prepaid minimums.
 *
 * Anything else is unadmitted: `unadmitted` lists it by site. Accounts are read through the
 * test-build holdings hook: a grant holds before it allocates, so its first change of holdings
 * comes before its first allocation.
 */
import { vi } from "vitest";
import { Governor, type Grant } from "../memory/governor.js";
import { MetadataBudget } from "../write/budget.js";
import { WriteCredits } from "../write/credits.js";
import { REPLAY_ACTIVITY } from "../write/engine.js";
import { ReplayReadBudget } from "../write/replay-read-budget.js";
import { liveBytes, watchHeap, type HeapWatch } from "./replay-heap.js";

/** The write owner's accounts (write/credits.ts). */
export const WRITE_ACCOUNTS = {
  rows: "write path",
  metadata: "write path metadata",
  commits: "write commit buffers",
  merge: "write merge credit",
} as const;
const LABELS = new Set<string>(Object.values(WRITE_ACCOUNTS));

/** One replay step: what it was charged, and the most each account allocated past its start. */
export interface ReplayStep {
  readonly charged: number;
  /** A read attempt (`ReplayReadBudget`), not a store. */
  readonly read: boolean;
  /** Charged its cheap upper bound, which fit at once (write/engine.ts `#replayStepBounded`). */
  readonly bounded: boolean;
  /** Took its exact charge where its bound did not fit at once (`#replayStepBounded`'s own
   * decision). */
  readonly fallback: boolean;
  /** What a refusal of it would have named: its charge, or for a bounded step its exact one. */
  readonly exact: number;
  /** Row account. */
  used: number;
  metadata: number;
  /** Commit and merge accounts. */
  others: number;
}

/** Bytes allocated that nothing admitted, by account and site. */
export interface Unadmitted {
  readonly account: string;
  readonly site: string;
  bytes: number;
}

export interface AllocationWatch {
  readonly steps: ReplayStep[];
  readonly unadmitted: () => Unadmitted[];
  /** The most the write accounts allocated (and borrowed) at once. */
  readonly peak: () => number;
  /** The most the owner's mandatory holdings were (`WriteCredits.ownerHoldingsBytes`). */
  readonly owner: () => number;
  /** Ends attribution (the open completed): later allocations are the database's own. */
  readonly opened: () => void;
  /** With `heap`: the most live memory exceeded the governor's holdings at a sampled step, the
   * and the last step sampled. */
  readonly heap: () => (HeapWatch["worst"] & { lastSampled: number; decodes: number }) | null;
  /** With `heap`: the most live memory grew inside a sampled read attempt beyond what the
   * governor's holders allocated meanwhile and what the attempt was admitted but has not spent,
   * measured at each of its first three allocations (#70 round 9 review: an index build's read built
   * 9.9 MB of workspace before its first charge, on a 0 B admission), and how many reads were
   * sampled. */
  readonly readHeap: () => { excess: number; at: string; reads: number };
  readonly stop: () => void;
}

/** Where an allocation came from: next/'s frames outside the accounting, innermost first. */
function framesOf(): string[] {
  const limit = Error.stackTraceLimit;
  Error.stackTraceLimit = 60;
  const stack = new Error().stack ?? "";
  Error.stackTraceLimit = limit;
  return stack
    .split("\n")
    .slice(1)
    .filter(
      (frame) =>
        frame.includes("/src/next/") &&
        !frame.includes("replay-allocations") &&
        !frame.includes("memory/governor"),
    )
    .map((frame) => /at (?:async )?([^\s(]+)/.exec(frame.trim())?.[1] ?? "?");
}

/** With MINNOW_REPLAY_SITES=1, every allocation's site and bytes across this process's watches
 * (`replaySites`): the inventory's evidence (next/README.md). */
const SITES = process.env.MINNOW_REPLAY_SITES === undefined ? undefined : new Map<string, number>();

/** "account | step, read or outside | frames" → bytes, when MINNOW_REPLAY_SITES is set. */
export function replaySites(): ReadonlyMap<string, number> | undefined {
  return SITES;
}

/** Each account's prepaid minimum, by label. */
function minimumOf(credits: WriteCredits): Record<string, number> {
  return {
    [WRITE_ACCOUNTS.rows]: credits.minimum.rows,
    [WRITE_ACCOUNTS.metadata]: credits.minimum.metadata,
    [WRITE_ACCOUNTS.commits]: credits.minimum.commits,
    [WRITE_ACCOUNTS.merge]: credits.minimum.merge,
  };
}

/**
 * Watches the next open's replay. `scanBytes` is what the boot minimum prepays the log scan.
 */
export function watchReplayAllocations(
  scanBytes: number,
  /** The heap side: memory outside replay and its accounts (a simulated store's files). */
  heap: (() => number) | null = null,
): AllocationWatch {
  const steps: ReplayStep[] = [];
  const heapWatch = heap === null ? null : watchHeap(heap);
  const sampling = { stride: 64, strided: 0, large: 0, last: -1 };
  REPLAY_ACTIVITY.observing = true;
  const unadmitted: Unadmitted[] = [];
  let current: { step: ReplayStep; start: Map<Grant, number> } | null = null;
  let nextIsRead = false;
  let opening = true;
  let retrying = 0;
  let scanHeld = 0;
  let now = 0,
    peak = 0,
    owner = 0;
  let governor: Governor | null = null;
  const accounts = new Map<Grant, string>();
  const totals = new Map<Grant, () => number>();

  /** Allocations before replay or in a prepaid account: admitted while within the minimum. */
  const withinMinimum: Array<{ account: string; site: string; bytes: number; after: number }> = [];
  let minimum: Record<string, number> | null = null;
  const record = (account: string, bytes: number, frames: string[]) => {
    const site = frames.slice(0, 5).join(" < ");
    const found = unadmitted.find((entry) => entry.account === account && entry.site === site);
    if (found === undefined) unadmitted.push({ account, site, bytes });
    else found.bytes += bytes;
  };
  /** A grant's allocations plus loans changed from `before` to `after`. */
  const changed = (grant: Grant, label: string, before: number, after: number) => {
    now += after - before;
    peak = Math.max(peak, now);
    if (!opening || after <= before) return;
    const step = current;
    if (SITES !== undefined) {
      const kind = step === null ? "outside" : step.step.read ? "read" : "step";
      const key = `${label} | ${kind} | ${framesOf().slice(0, 6).join(" < ")}`;
      SITES.set(key, (SITES.get(key) ?? 0) + after - before);
    }
    if (step !== null) {
      const used = after - (step.start.get(grant) ?? before);
      if (label === WRITE_ACCOUNTS.rows) step.step.used = Math.max(step.step.used, used);
      else if (label === WRITE_ACCOUNTS.metadata)
        step.step.metadata = Math.max(step.step.metadata, used);
      else step.step.others = Math.max(step.step.others, used);
      return;
    }
    const grown = after - before;
    if (label === WRITE_ACCOUNTS.metadata && retrying > 0) return;
    // A replay hold within the row account's held credit (write/engine.ts `#replayHold`): that
    // credit was admitted; a hold that grew the account is recorded below (`observeHoldings`).
    if (label === WRITE_ACCOUNTS.rows && REPLAY_ACTIVITY.holding > 0) return;
    const frames = framesOf();
    const replaying = REPLAY_ACTIVITY.replaying > 0;
    if (!replaying || label === WRITE_ACCOUNTS.commits || label === WRITE_ACCOUNTS.merge) {
      withinMinimum.push({
        account: label,
        site: frames.slice(0, 5).join(" < "),
        bytes: grown,
        after,
      });
      return;
    }
    if (label === WRITE_ACCOUNTS.rows && frames.includes("scanLogIncremental")) {
      scanHeld += grown;
      if (scanHeld <= scanBytes) return;
    }
    record(label, grown, frames);
  };

  const previous = Governor.observeHoldings;
  const seen = new WeakSet<Grant>();
  Governor.observeHoldings = (grant, delta) => {
    previous?.(grant, delta);
    // A replay hold allocates only within held credit: one that grows the row account is not.
    if (delta > 0 && REPLAY_ACTIVITY.holding > 0 && accounts.get(grant) === WRITE_ACCOUNTS.rows)
      record(WRITE_ACCOUNTS.rows, delta, ["a replay hold grew its account", ...framesOf()]);
    const observed = grant as Grant & {
      allocated: number;
      loan: number;
      governor: Governor;
      label: string;
    };
    if (seen.has(grant) || !LABELS.has(observed.label)) return;
    seen.add(grant);
    // The first write account's governor is the native owner's.
    governor ??= observed.governor;
    if (observed.governor !== governor) return;
    accounts.set(grant, observed.label);
    let allocated = observed.allocated;
    let loan = observed.loan;
    totals.set(grant, () => allocated + loan);
    now += allocated + loan;
    peak = Math.max(peak, now);
    const hook = (field: "allocated" | "loan") =>
      Object.defineProperty(observed, field, {
        configurable: true,
        enumerable: true,
        get: () => (field === "allocated" ? allocated : loan),
        set: (bytes: number) => {
          const before = allocated + loan;
          if (field === "allocated") allocated = bytes;
          else loan = bytes;
          changed(grant, observed.label, before, allocated + loan);
        },
      });
    hook("allocated");
    hook("loan");
  };

  // Inside reads (round 9): the first 8 read attempts, then every 2nd for 8, every 4th, and so
  // on; each at its start and at its first three allocations (each sample is a full collection:
  // six a read made the generator's seeds run past their 15 minutes).
  const readSampling = { stride: 1, seen: 0, sampled: 0 };
  const readWorst = { excess: 0, at: "" };
  let inRead: {
    budget: ReplayReadBudget;
    live: number;
    allocated: number;
    samples: number;
    index: number;
  } | null = null;
  const allocatedNow = (): number => {
    if (governor === null) return 0;
    let unused = 0;
    for (const [grant] of accounts) unused += grant.held - grant.allocated - grant.loaned;
    return governor.usedBytes - unused;
  };
  const outside = heap ?? (() => 0);
  // The heap as each logged commit's body is decoded (#70 round 10 review: the decoder's working
  // set, 30.5 MB beyond its charge, was seen only at the next sampled step): every decode until 16
  // are sampled, then every second, and so on.
  const decodeSampling = { stride: 1, seen: 0, sampled: 0 };
  REPLAY_ACTIVITY.decoded = () => {
    if (heapWatch === null || !opening) return;
    if (decodeSampling.seen++ % decodeSampling.stride !== 0) return;
    if (++decodeSampling.sampled % 16 === 0) decodeSampling.stride *= 2;
    heapWatch.sample(`a decoded body (decode ${String(decodeSampling.seen)})`, allocatedNow);
  };
  const reads = (ReplayReadBudget.observe = (budget) => {
    nextIsRead = true;
    inRead = null;
    if (heapWatch === null || !opening) return;
    const index = readSampling.seen++;
    if (index % readSampling.stride !== 0) return;
    if (++readSampling.sampled % 8 === 0) readSampling.stride *= 2;
    inRead = {
      budget,
      live: liveBytes() - outside(),
      allocated: allocatedNow(),
      samples: 0,
      index,
    };
  });
  // eslint-disable-next-line @typescript-eslint/unbound-method -- called with its receiver below
  const readAllocate = ReplayReadBudget.prototype.allocate;
  ReplayReadBudget.prototype.allocate = function (this: ReplayReadBudget, bytes: number) {
    const read = inRead;
    if (read?.budget === this && read.samples < 3) {
      read.samples++;
      // Uncharged growth beyond what the attempt was admitted and has not spent: its admission
      // must cover what it builds before charging it.
      const excess =
        liveBytes() -
        outside() -
        read.live -
        (allocatedNow() - read.allocated) -
        Math.max(0, this.limit - this.used);
      if (excess > readWorst.excess) {
        readWorst.excess = excess;
        readWorst.at = `read ${String(read.index)}, allocation ${String(read.samples)} (${String(bytes)} B, limit ${String(this.limit)})`;
      }
    }
    return readAllocate.call(this, bytes);
  };
  // eslint-disable-next-line @typescript-eslint/unbound-method -- called with its receiver below
  const hold = WriteCredits.prototype.holdRowsWhileWaiting;
  // A plain patch, not vi.spyOn: a spy keeps every call's result, here each step's release, which
  // holds the step's account snapshot: 10,000 steps kept about 7 MB the heap side counted as
  // replay's (#70 round 9).
  const holding = function (this: WriteCredits, bytes: number) {
    owner = Math.max(owner, this.ownerHoldingsBytes);
    minimum ??= minimumOf(this);
    // The heap side (round 8): live memory against all the governor holds, before this step's
    // admission (what replay holds uncharged so far). Sampled across the whole replay: every
    // `stride`th step, the stride doubling after each 16 such samples (about 80 samples to
    // 17,000 steps, the last within a stride of the end: #70 round 8 review, 64 samples were
    // spent by step 4,032 of 17,094 and the peak at step 16,897 was never seen), and every step
    // of 2 MiB or more (at most 64 of them).
    const strided = steps.length % sampling.stride === 0;
    const large = bytes >= 2 * 1024 * 1024 && sampling.large < 64;
    if (heapWatch !== null && opening && (strided || large)) {
      if (strided && ++sampling.strided % 16 === 0) sampling.stride *= 2;
      if (large) sampling.large++;
      sampling.last = steps.length;
      const governor = (this.rows as unknown as { governor: Governor }).governor;
      // Allocated, not held: the governor's charges less the write accounts' unused credit.
      heapWatch.sample(`step ${String(steps.length)} (charged ${String(bytes)})`, () => {
        let unused = 0;
        for (const [grant] of accounts) unused += grant.held - grant.allocated - grant.loaned;
        return governor.usedBytes - unused;
      });
    }
    const release = hold.call(this, bytes);
    const step: ReplayStep = {
      charged: bytes,
      read: nextIsRead,
      bounded: REPLAY_ACTIVITY.bounded,
      fallback: REPLAY_ACTIVITY.considered && !REPLAY_ACTIVITY.bounded,
      exact: REPLAY_ACTIVITY.bounded ? REPLAY_ACTIVITY.exact : bytes,
      used: 0,
      metadata: 0,
      others: 0,
    };
    nextIsRead = false;
    const start = new Map<Grant, number>();
    for (const [grant] of accounts) start.set(grant, totals.get(grant)?.() ?? 0);
    const mine = { step, start };
    current = mine;
    return () => {
      if (current === mine) {
        current = null;
        if (opening) steps.push(step);
      }
      release();
    };
  };
  (WriteCredits.prototype as unknown as { holdRowsWhileWaiting: unknown }).holdRowsWhileWaiting =
    holding;
  // eslint-disable-next-line @typescript-eslint/unbound-method -- called with its receiver below
  const retire = WriteCredits.prototype.retireRowsMinimum;
  const retiring = vi
    .spyOn(WriteCredits.prototype, "retireRowsMinimum")
    .mockImplementation(function (this: WriteCredits, bytes: number) {
      minimum ??= minimumOf(this);
      return retire.call(this, bytes);
    });
  // eslint-disable-next-line @typescript-eslint/unbound-method -- called with its receiver below
  const retry = MetadataBudget.prototype.retry;
  // A plain patch, not vi.spyOn: a spy keeps every call's arguments (mock.calls), and a retry's
  // work closure holds what it replays (a commit's decoded body), so the oracle itself would
  // keep every replayed body alive (round 8, found by the heap side).
  const retries = function (this: MetadataBudget, ...args: Parameters<MetadataBudget["retry"]>) {
    retrying++;
    let result: ReturnType<MetadataBudget["retry"]>;
    try {
      result = retry.apply(this, args);
    } catch (error) {
      retrying--;
      throw error;
    }
    if (result instanceof Promise)
      return result.finally(() => {
        retrying--;
      });
    retrying--;
    return result;
  };
  (MetadataBudget.prototype as unknown as { retry: unknown }).retry = retries;
  return {
    heap: () =>
      heapWatch === null
        ? null
        : { ...heapWatch.worst, lastSampled: sampling.last, decodes: decodeSampling.sampled },
    readHeap: () => ({ ...readWorst, reads: readSampling.sampled }),
    steps,
    unadmitted: () => {
      const all = [...unadmitted];
      for (const entry of withinMinimum)
        if (minimum === null || entry.after > (minimum[entry.account] ?? 0)) {
          const found = all.find((e) => e.account === entry.account && e.site === entry.site);
          if (found === undefined)
            all.push({ account: entry.account, site: entry.site, bytes: entry.bytes });
          else found.bytes += entry.bytes;
        }
      return all;
    },
    peak: () => peak,
    owner: () => owner,
    opened: () => {
      opening = false;
    },
    stop: () => {
      (
        WriteCredits.prototype as unknown as { holdRowsWhileWaiting: unknown }
      ).holdRowsWhileWaiting = hold;
      retiring.mockRestore();
      (MetadataBudget.prototype as unknown as { retry: unknown }).retry = retry;
      if (ReplayReadBudget.observe === reads) ReplayReadBudget.observe = null;
      ReplayReadBudget.prototype.allocate = readAllocate;
      REPLAY_ACTIVITY.observing = false;
      REPLAY_ACTIVITY.decoded = null;
      Governor.observeHoldings = previous;
    },
  };
}
