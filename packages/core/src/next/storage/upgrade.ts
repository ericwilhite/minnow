/**
 * Automatic on-open upgrades for the 1.x stored-format chain (AGENTS.md "Changes").
 *
 * The first released 1.0 format is the chain's baseline (`FIRST_SUPPORTED_FORMAT_VERSION`).
 * Every later format registers one step `from → to` here, and an ordinary open converts an older
 * store before it serves anything. Nothing older than the baseline is supported: 0.x data is
 * refused by `legacy-data.ts`, and unreleased development formats are refused by the outer gates.
 *
 * ## Versions
 * A store's version is the durable writer version (`DURABLE_WRITER_VERSION`) its root was written
 * with. Two durable places carry it:
 * - **root**: the published root (both root-slot selectors). Readers see this.
 * - **barrier**: the epoch slot's minimum reader/writer. An acquiring writer checks it before it
 *   fences, so an older writer refuses before it changes a byte.
 *
 * ## One step, crash-safe
 * A step publishes in exactly this order, each publication atomic on its own (the dual root slots
 * and the epoch slot pair already are):
 * 1. **convert**: read the `from` state and write the converted state into unpublished space.
 *    The `from` root still names only `from` bytes, so a crash here leaves the store a valid
 *    `from` store, and a retry simply converts again (a step must tolerate repetition).
 * 2. **root flip**: publish the converted root at version `to`.
 * 3. **barrier**: raise the epoch barrier to `to`.
 *
 * So every durable state is one of: `{root: from, barrier: from}` (not started, or interrupted
 * during convert or before the flip), `{root: to, barrier: from}` (interrupted after the flip; the
 * retry raises the barrier only), or `{root: to, barrier: to}` (done). Any other combination is
 * corruption, refused before anything is written. Between steps the store is a valid store of
 * the intermediate version, so a multi-step upgrade resumes at the step it stopped in.
 *
 * ## Fencing
 * The runner works only under the caller's ownership (the backend's lease: Web Lock plus epoch
 * fence). `host.guard()` runs before every publication and throws once ownership is lost, so a
 * stale opener publishes nothing after a newer opener took over; the newer one resumes from the
 * durable state. A second opener that waits for the lease finds the upgrade done (fast path).
 *
 * ## Cost on current-version opens
 * `runFormatUpgrade` reads the two versions once; when both are the target it returns without
 * planning, converting, guarding or writing.
 *
 * This module is storage-agnostic: it never touches files itself. A backend supplies a
 * `FormatUpgradeHost` over its own root and epoch publication.
 */
import { DURABLE_WRITER_VERSION, DurableFormatError } from "../durable-format.js";
import { StoreCorruptionError } from "../storage-errors.js";

/**
 * The first supported stored format: the one the first released 1.0 build writes. Fixed for the
 * life of 1.x; a format change raises `DURABLE_WRITER_VERSION` and registers a step instead.
 * Until 1.0 ships it tracks the development format, and the frozen fixtures in
 * `format-fixtures/next-v1/` are regenerated with it (`scripts/write-next-format-fixture.mts`).
 */
export const FIRST_SUPPORTED_FORMAT_VERSION = 15;

/** The version this build writes: the target of every automatic upgrade. */
export const CURRENT_FORMAT_VERSION = DURABLE_WRITER_VERSION;

/** The durable versions of one store, read under the caller's ownership. */
export interface DurableFormatState {
  /** Version of the published root. */
  readonly root: number;
  /** Version of the epoch barrier (minimum reader/writer). */
  readonly barrier: number;
}

/** What the runner needs from a backend. Every method runs under the caller's ownership. */
export interface FormatUpgradeHost<Staged> {
  /** The durable versions as of now. A corrupt or unknown slot throws typed, never guesses. */
  readState(): Promise<DurableFormatState>;
  /** Throws (typically `OwnershipLostError`) once this opener no longer owns the store. */
  guard(): void;
  /** Atomically publishes the converted root as `version` (the root flip). */
  publishRoot(version: number, staged: Staged): Promise<void>;
  /** Durably raises the epoch barrier to `version`; older writers refuse from then on. */
  raiseBarrier(version: number): Promise<void>;
}

/** One registered conversion. */
export interface FormatUpgradeStep<Host, Staged> {
  readonly from: number;
  readonly to: number;
  /** Shown in errors and progress events. */
  readonly name: string;
  /**
   * Reads the `from` state and writes the converted state into space the `from` root does not
   * name. Must leave everything a `from` reader sees unchanged, and must tolerate running again
   * after an interruption. Refuses corrupt source bytes typed, before returning.
   */
  convert(host: Host, signal?: AbortSignal): Promise<Staged>;
}

/** Progress, in publication order. A test can stop the world at each of these points. */
export type FormatUpgradePhase =
  "convert" | "publish-root" | "raise-barrier" | "step-done" | "resume-barrier";

export interface FormatUpgradeEvent {
  readonly phase: FormatUpgradePhase;
  readonly from: number;
  readonly to: number;
  readonly step: string | null;
}

export interface FormatUpgradeReport {
  /** The store's root version before this run. */
  readonly from: number;
  /** The store's version after this run (the target). */
  readonly to: number;
  /** Steps this run converted, in order (a resumed barrier-only finish is not counted). */
  readonly steps: readonly string[];
  /** True when this run finished an earlier run's raised root (barrier only). */
  readonly resumedBarrier: boolean;
}

function requireVersion(value: unknown, label: string): number {
  if (typeof value !== "number" || !Number.isSafeInteger(value) || value < 1)
    throw new TypeError(`${label} must be a positive safe integer`);
  return value;
}

/**
 * The registered steps of one stored-format chain. Construction checks the chain is contiguous
 * from the baseline: no gap, fork, cycle, or downgrade can be registered.
 */
export class FormatUpgradeRegistry<Host, Staged> {
  readonly baseline: number;
  readonly #steps: ReadonlyMap<number, FormatUpgradeStep<Host, Staged>>;
  /** The newest version the chain reaches. */
  readonly latest: number;

  constructor(baseline: number, steps: ReadonlyArray<FormatUpgradeStep<Host, Staged>> = []) {
    this.baseline = requireVersion(baseline, "Upgrade baseline");
    const byFrom = new Map<number, FormatUpgradeStep<Host, Staged>>();
    for (const step of steps) {
      requireVersion(step.from, `Upgrade step ${step.name} from`);
      requireVersion(step.to, `Upgrade step ${step.name} to`);
      if (step.from < this.baseline)
        throw new RangeError(
          `Upgrade step ${step.name} starts at ${String(step.from)}, before the baseline ${String(this.baseline)}`,
        );
      if (step.to <= step.from)
        throw new RangeError(
          `Upgrade step ${step.name} goes from ${String(step.from)} to ${String(step.to)}: a step must move forward`,
        );
      if (byFrom.has(step.from))
        throw new RangeError(`Two upgrade steps start at version ${String(step.from)}`);
      byFrom.set(step.from, step);
    }
    let version = this.baseline;
    for (let seen = 0; seen < byFrom.size; seen++) {
      const step = byFrom.get(version);
      if (step === undefined)
        throw new RangeError(
          `The upgrade chain has a gap at version ${String(version)}: no step starts there`,
        );
      version = step.to;
    }
    this.#steps = byFrom;
    this.latest = version;
  }

  /** The step starting at `version`, if any. */
  step(version: number): FormatUpgradeStep<Host, Staged> | undefined {
    return this.#steps.get(version);
  }

  /** Every version a store of this chain may durably hold. */
  get versions(): readonly number[] {
    const versions = [this.baseline];
    for (let step = this.#steps.get(this.baseline); step; step = this.#steps.get(step.to))
      versions.push(step.to);
    return versions;
  }
}

/**
 * The steps converting a `from` store to `to`, in order. Refuses (`DurableFormatError`, nothing
 * written) a downgrade, a version before the baseline, a version newer than the chain, and a
 * version the chain skips (no store can hold it).
 */
export function planFormatUpgradePath<Host, Staged>(
  registry: FormatUpgradeRegistry<Host, Staged>,
  from: number,
  to: number,
): ReadonlyArray<FormatUpgradeStep<Host, Staged>> {
  requireVersion(from, "Upgrade source version");
  requireVersion(to, "Upgrade target version");
  if (from < registry.baseline)
    throw new DurableFormatError(
      `Stored format ${String(from)} predates the first supported 1.0 format ${String(registry.baseline)}`,
    );
  if (to > registry.latest)
    throw new DurableFormatError(
      `No upgrade is registered to stored format ${String(to)} (the chain ends at ${String(registry.latest)})`,
    );
  if (from > to)
    throw new DurableFormatError(
      `Stored format ${String(from)} is newer than this build's ${String(to)}; a newer Minnow wrote it`,
    );
  const path: Array<FormatUpgradeStep<Host, Staged>> = [];
  let version = from;
  while (version < to) {
    const step = registry.step(version);
    if (step === undefined)
      throw new DurableFormatError(`Stored format ${String(version)} is not on the upgrade chain`);
    path.push(step);
    version = step.to;
  }
  if (version !== to)
    throw new DurableFormatError(
      `The upgrade chain skips stored format ${String(to)} (it reaches ${String(version)})`,
    );
  return path;
}

/**
 * The check every writer applies before it changes a byte: a store whose root or barrier is newer
 * than the writer's own version was upgraded by a newer build, so this one refuses
 * (`DurableFormatError`). The native gates (`root-slot.ts`, `owner-identity.ts`) enforce the same
 * rule on the exact selectors; this is the runner-level statement of it.
 */
export function requireWritableFormat(state: DurableFormatState, writerVersion: number): void {
  requireVersion(writerVersion, "Writer version");
  const newest = Math.max(state.root, state.barrier);
  if (newest > writerVersion)
    throw new DurableFormatError(
      `Stored format ${String(newest)} is newer than this writer's ${String(writerVersion)}; a newer Minnow upgraded it`,
    );
}

function checkState<Host, Staged>(
  registry: FormatUpgradeRegistry<Host, Staged>,
  state: DurableFormatState,
  target: number,
): void {
  const root = requireVersion(state.root, "Stored root version");
  const barrier = requireVersion(state.barrier, "Stored barrier version");
  if (root > target || barrier > target)
    throw new DurableFormatError(
      `Stored format ${String(Math.max(root, barrier))} is newer than this build's ${String(target)}; a newer Minnow wrote it`,
    );
  if (root < registry.baseline)
    throw new DurableFormatError(
      `Stored format ${String(root)} predates the first supported 1.0 format ${String(registry.baseline)}`,
    );
  if (barrier > root)
    throw new StoreCorruptionError(
      `The epoch barrier (format ${String(barrier)}) is ahead of the root (format ${String(root)}); an upgrade raises the root first`,
    );
  if (barrier < root) {
    // Only the step that produced this root may have left its barrier behind.
    const previous = registry.step(barrier);
    if (previous?.to !== root)
      throw new StoreCorruptionError(
        `The epoch barrier (format ${String(barrier)}) is not the previous step of the root (format ${String(root)})`,
      );
  }
}

async function expectState(
  host: FormatUpgradeHost<unknown>,
  expected: DurableFormatState,
  after: string,
): Promise<void> {
  const state = await host.readState();
  if (state.root !== expected.root || state.barrier !== expected.barrier)
    throw new StoreCorruptionError(
      `After ${after} the store reads root ${String(state.root)} / barrier ${String(state.barrier)}, not ${String(expected.root)} / ${String(expected.barrier)}`,
    );
}

export interface RunFormatUpgradeOptions<Host extends FormatUpgradeHost<Staged>, Staged> {
  readonly registry: FormatUpgradeRegistry<Host, Staged>;
  readonly host: Host;
  /** Defaults to the registry's newest version. */
  readonly target?: number;
  readonly signal?: AbortSignal;
  /** Told before each publication phase (diagnostics; tests stop the world here). */
  readonly onPhase?: (event: FormatUpgradeEvent) => void;
}

/**
 * Brings the owned store to `target`, resuming whatever an interrupted run left. Returns at once
 * when the store is current. Refuses typed, before any write, a newer or pre-baseline format and
 * an impossible root/barrier pair.
 */
export async function runFormatUpgrade<Host extends FormatUpgradeHost<Staged>, Staged>(
  options: RunFormatUpgradeOptions<Host, Staged>,
): Promise<FormatUpgradeReport> {
  const { registry, host, signal, onPhase } = options;
  const target = options.target ?? registry.latest;
  const initial = await host.readState();
  if (initial.root === target && initial.barrier === target)
    return { from: target, to: target, steps: [], resumedBarrier: false };
  checkState(registry, initial, target);
  const path = planFormatUpgradePath(registry, initial.root, target);
  let resumedBarrier = false;
  if (initial.barrier < initial.root) {
    signal?.throwIfAborted();
    host.guard();
    onPhase?.({ phase: "resume-barrier", from: initial.barrier, to: initial.root, step: null });
    await host.raiseBarrier(initial.root);
    await expectState(host, { root: initial.root, barrier: initial.root }, "the barrier");
    resumedBarrier = true;
  }
  const steps: string[] = [];
  for (const step of path) {
    const event = (phase: FormatUpgradePhase): FormatUpgradeEvent => ({
      phase,
      from: step.from,
      to: step.to,
      step: step.name,
    });
    signal?.throwIfAborted();
    host.guard();
    onPhase?.(event("convert"));
    const staged = await step.convert(host, signal);
    signal?.throwIfAborted();
    host.guard();
    onPhase?.(event("publish-root"));
    await host.publishRoot(step.to, staged);
    await expectState(host, { root: step.to, barrier: step.from }, `step ${step.name}'s root`);
    host.guard();
    onPhase?.(event("raise-barrier"));
    await host.raiseBarrier(step.to);
    await expectState(host, { root: step.to, barrier: step.to }, `step ${step.name}'s barrier`);
    onPhase?.(event("step-done"));
    steps.push(step.name);
  }
  return { from: initial.root, to: target, steps, resumedBarrier };
}

/**
 * The native stores' chain. 1.0 is its baseline and registers no step. A format change appends
 * its step here: the step's `convert` writes the new root into unpublished extents and returns
 * its encoded bytes, which the backend's host publishes through its root slots.
 * `upgrade.test.ts` checks this chain reaches `CURRENT_FORMAT_VERSION`, so raising the writer
 * version without a step fails there.
 */
export const NATIVE_FORMAT_UPGRADES = new FormatUpgradeRegistry<
  FormatUpgradeHost<Uint8Array>,
  Uint8Array
>(FIRST_SUPPORTED_FORMAT_VERSION);
