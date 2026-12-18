/**
 * Automatic on-open upgrades for the 1.x stored-format chain (AGENTS.md "Changes").
 *
 * The first released 1.0 format is the chain's baseline (`FIRST_SUPPORTED_FORMAT_VERSION`).
 * Every later format registers one step `from → to` in a `FormatUpgradeRegistry` (concrete
 * conversion steps live above `storage/`, in `write/` or `owner/`, per `dependency-rules.test.ts`),
 * and an ordinary open converts an older store before serving anything. Nothing older than the
 * baseline is supported: 0.x data is refused by `legacy-data.ts`, and unreleased development
 * formats are refused by the outer gates.
 *
 * ## Versions & Barrier-First Fencing
 * A store's durable state carries two versions under the caller's ownership:
 * - **barrier**: the epoch slot's reader/writer capability, stamped by `acquireNative` before
 *   the upgrade runner starts. Once stamped, older writers refuse before mutating a byte.
 * - **root**: the published root (both root-slot selectors). Readers see this.
 *
 * ## One step, crash-safe (barrier-first)
 * Because `acquireNative` already raises the epoch barrier to `target` when taking ownership:
 * 1. A healthy pre-upgrade open enters with `{root: from, barrier: target}` (or `{root: v, barrier: target}`
 *    with `from <= v < target` after an interrupted earlier upgrade; `barrier < target` is refused).
 * 2. **convert**: read the `from` state (and checkpoint/drain any un-checkpointed WAL or `MNLH`
 *    updates inside the host's conversion contract) and write converted extents into unpublished
 *    space. A crash here leaves `{root: from, barrier: target}`, so older writers still refuse
 *    and the next opener of version `>= target` resumes conversion cleanly.
 * 3. **root flip**: atomically publish the converted root at version `to`.
 *
 * So every valid durable state has `baseline <= root <= barrier <= target`. `barrier < root` is
 * impossible under barrier-first acquisition and is refused as `StoreCorruptionError` before any
 * write. Between steps, `{root: mid, barrier: target}` resumes at the next step `mid → ... → target`.
 *
 * ## Cost on current-version opens
 * `runFormatUpgrade` reads the durable versions once; when `root === target && barrier === target`
 * it returns immediately without planning, converting, guarding, or writing.
 *
 * Note: this registry tracks the durable writer version chain. Reader-only, manifest, `MNLH`,
 * and IndexedDB-schema compatibility are gated end-to-end by `testing/format-v1-compat.test.ts`.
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
  /** Version of the epoch barrier stamped by `acquireNative`. */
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
}

/** One registered conversion. */
export interface FormatUpgradeStep<Host, Staged> {
  readonly from: number;
  readonly to: number;
  /** Shown in errors and progress events. */
  readonly name: string;
  /**
   * Reads the `from` state (including any WAL checkpointing required by the step) and writes the
   * converted state into unpublished space. Must leave everything the `from` root names unchanged,
   * and must tolerate running again after an interruption. Refuses corrupt source bytes typed
   * before returning.
   */
  convert(host: Host, signal?: AbortSignal): Promise<Staged>;
}

/** Progress, in publication order. A test can stop the world at each of these points. */
export type FormatUpgradePhase = "convert" | "publish-root" | "step-done";

export interface FormatUpgradeEvent {
  readonly phase: FormatUpgradePhase;
  readonly from: number;
  readonly to: number;
  readonly step: string;
}

export interface FormatUpgradeReport {
  /** The store's root version before this run. */
  readonly from: number;
  /** The store's version after this run (the target). */
  readonly to: number;
  /** Steps this run converted, in order. */
  readonly steps: readonly string[];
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
  if (barrier < root)
    throw new StoreCorruptionError(
      `The epoch barrier (format ${String(barrier)}) is behind the root (format ${String(root)}); acquisition raises the barrier before any root flip`,
    );
}

async function expectRoot(
  host: FormatUpgradeHost<unknown>,
  expectedRoot: number,
  expectedBarrier: number,
  after: string,
): Promise<void> {
  const state = await host.readState();
  if (state.root !== expectedRoot || state.barrier < expectedBarrier)
    throw new StoreCorruptionError(
      `After ${after} the store reads root ${String(state.root)} / barrier ${String(state.barrier)}, expected root ${String(expectedRoot)} / barrier >= ${String(expectedBarrier)}`,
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
 * Brings the owned store from `initial.root` to `target` under an already-raised barrier
 * (`acquireNative` stamps the opener's capability before this runs). Returns at once when the
 * store is current. Refuses typed, before any write, a newer or pre-baseline format or an
 * impossible `barrier < root` pair.
 */
export async function runFormatUpgrade<Host extends FormatUpgradeHost<Staged>, Staged>(
  options: RunFormatUpgradeOptions<Host, Staged>,
): Promise<FormatUpgradeReport> {
  const { registry, host, signal, onPhase } = options;
  const target = options.target ?? registry.latest;
  const initial = await host.readState();
  if (initial.root === target && initial.barrier === target)
    return { from: target, to: target, steps: [] };
  checkState(registry, initial, target);
  if (initial.barrier < target)
    throw new StoreCorruptionError(
      `The epoch barrier (format ${String(initial.barrier)}) is below the upgrade target (${String(target)}); acquire must stamp the target barrier first`,
    );
  const path = planFormatUpgradePath(registry, initial.root, target);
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
    await expectRoot(host, step.to, target, `step ${step.name}'s root`);
    onPhase?.(event("step-done"));
    steps.push(step.name);
  }
  return { from: initial.root, to: target, steps };
}

/**
 * The native stores' chain. 1.0 is its baseline and registers no step. Concrete 1.1+ conversion
 * steps live above `storage/` (in `write/` or `owner/`) so they can read manifests, catalogs,
 * pages, and WAL state while obeying layer boundaries.
 */
export const NATIVE_FORMAT_UPGRADES = new FormatUpgradeRegistry<
  FormatUpgradeHost<Uint8Array>,
  Uint8Array
>(FIRST_SUPPORTED_FORMAT_VERSION);
