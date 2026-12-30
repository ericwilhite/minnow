/**
 * An index built from rows a table already has (CREATE INDEX, and every catalog change that logs
 * one: migrations, ALTER TABLE's rebuilt foreign-key support index, ADD UNIQUE), as an external
 * sort: its memory does not grow with the index.
 *
 * - **Pieces.** The build's entries fill one key delta. Once the delta holds the build's bound
 *   (engine.ts `indexBuildBytes`) it is written as a sorted run, a *piece*, and the next entries
 *   fill a new one. A build that never reaches the bound writes nothing here: its delta joins the
 *   live memtable (`Memtable.adoptDelta`).
 * - **Merges.** Pieces start at level 1. A level that holds a merge's fan-in of them is merged into
 *   the next (write/merge.ts, bounded working memory), so a query reads fewer than the fan-in of
 *   runs a level from the statement's end, as it does of any index.
 * - **Uniqueness.** A key two live rows hold is found while a piece is filled, or by one ordered
 *   pass over the finished runs (`repeatedKey`).
 * - **Unpublished.** Every run is written through a writer of its own, which no root names: a
 *   crash, or a build given up, leaves only extents that no root reaches. The finished runs are the
 *   index's oldest entries in the table's view, and a rowless frozen memtable (`Memtable.built`)
 *   holds the build's place among the table's memtables, so the ordinary flush rules decide when a
 *   root may name them. That flush publishes with these writers beside its own (`settle`): the
 *   runs are not written again. Until then the log has only the catalog change, and a reopen
 *   builds the index again, the same way.
 */
import type { ByteBudget, Space } from "../access/space.js";
import type { RunRef } from "../format/manifest.js";
import type { ExtentWriter } from "../storage/extents.js";
import { taskClock, yieldTask } from "../task.js";
import { encodeDelta } from "./delta-run.js";
import { need, type Charge } from "./bytes.js";
import { KeyDelta } from "./key-hash.js";
import { DetachedCharge, type Memtable } from "./memtable.js";
import {
  mergeSortedRuns,
  repeatedKey,
  runsDisjoint,
  sortedMergeWorkingBytes,
  type MergePolicy,
} from "./merge.js";
import type { RunSummary } from "./runs.js";

/** The most one piece's key delta holds. */
export const INDEX_BUILD_BYTES = 32 * 1024 * 1024;
/** The most key bytes one step of a build adds to its delta: a task's worth of work. */
const FILL_STEP_BYTES = 1024 * 1024;

/** What a build needs of the write path. */
export interface IndexBuildHost {
  readonly space: Space;
  /** The writer's metadata account: the builds' runs, encoders and merges are charged to it. */
  readonly budget: ByteBudget;
  readonly policy: MergePolicy;
  readonly signal: AbortSignal;
  /** Throws once the write path has closed or failed. */
  check(): void;
  /** Runs one step, again once the memory it was refused is granted (it has unwound by then). */
  step<T>(work: () => Promise<T>): Promise<T>;
  /** Funds a step's whole working memory before it starts; throws the refusal `step` retries. */
  preflight(bytes: number): void;
}

/** One sorted run (one piece or a merge's output), and the writer that owns its extents. */
interface BuiltRun {
  readonly level: number;
  readonly runs: readonly RunRef[];
  /**
   * Whether a unique index's keys in it are known to be distinct without reading them: a piece's
   * were checked before it was written, and a merge of such runs that share no key range adds none.
   */
  readonly distinct: boolean;
  readonly writer: ExtentWriter;
  /** Returns the charge of its boundary keys. */
  release(): void;
}

/**
 * A budget that counts what it holds of another: for what a build allocates and frees itself. A
 * read's and a writer's charges may move to the space's own accounts, so those take the source.
 */
class CountedBudget implements ByteBudget {
  bytes = 0;
  constructor(readonly source: ByteBudget) {}
  ordinarySource(): ByteBudget {
    return this.source.ordinarySource?.() ?? this.source;
  }
  tryAllocate(bytes: number): boolean {
    if (this.source.tryAllocate?.(bytes) !== true) return false;
    this.bytes += bytes;
    return true;
  }
  allocate(bytes: number): boolean {
    if (!this.source.allocate(bytes)) return false;
    this.bytes += bytes;
    return true;
  }
  free(bytes: number): void {
    this.bytes -= bytes;
    this.source.free(bytes);
  }
}

export class IndexBuild {
  /** The build's sequence: its statement's pending one, then its commit's LSN. */
  seq: number;
  /** Newest levels first; a level's runs in the order they were made. */
  #built: BuiltRun[] = [];
  readonly #budget: CountedBudget;
  #settled = false;

  constructor(
    readonly tableId: number,
    readonly indexId: number,
    seq: number,
    readonly host: IndexBuildHost,
  ) {
    this.seq = seq;
    this.#budget = new CountedBudget(host.budget);
  }

  /** Whether anything was written: the index then needs its place in the view (`Memtable.built`). */
  get written(): boolean {
    return this.#built.length > 0;
  }

  /** The index's runs, newest level first, as `TableView.runs` lists them. */
  get runs(): readonly RunRef[] {
    return this.#built.flatMap((built) => built.runs);
  }

  /** The same runs as `SortedRuns` takes them: a list per sorted run. */
  get lists(): ReadonlyArray<readonly RunRef[]> {
    return this.#built.map((built) => built.runs);
  }

  /** The writers whose extents `runs` are: the publication that names the runs takes them. */
  get writers(): readonly ExtentWriter[] {
    return this.#built.map((built) => built.writer);
  }

  /** Metadata its runs hold until it is published or given up (`#holdRelease`'s figure). */
  get heldBytes(): number {
    return this.#budget.bytes;
  }

  /** Writes `delta` as a piece, then merges every level that is full. */
  async add(delta: KeyDelta): Promise<void> {
    if (delta.entryCount === 0) return;
    await this.#keep(await this.host.step(() => this.#write(delta)), 0, []);
    const { fanIn } = this.host.policy;
    for (let level = 1; ; level++) {
      const full = this.#built.filter((built) => built.level === level);
      if (full.length < fanIn) return;
      const merged = await this.host.step(() => this.#merge(full, level + 1));
      await this.#keep(merged, this.#built.indexOf(need(full[0])), full);
    }
  }

  /** Puts `run` in place of `inputs`, which go; given up meanwhile (a close), it goes too. */
  async #keep(run: BuiltRun, at: number, inputs: readonly BuiltRun[]): Promise<void> {
    if (this.#settled) {
      await this.#drop(run);
      this.host.check();
      throw new Error("An index build was given up while it ran");
    }
    this.#built.splice(at, inputs.length, run);
    for (const input of inputs) await this.#drop(input);
  }

  /**
   * A key that two of the index's entries hold, or null: a unique index's check. Its caller has
   * checked each piece's own keys (`KeyDelta.repeatedKey`) before it was written.
   */
  repeatedKey(): Promise<Uint8Array | null> {
    const { lists } = this;
    // Keys written in order (serial ids) make runs that share no key range: nothing to read.
    if (distinctRuns(this.#built)) return Promise.resolve(null);
    return this.host.step(() => {
      this.host.preflight(sortedMergeWorkingBytes(lists));
      return repeatedKey({
        space: this.host.space,
        budget: this.host.budget,
        runs: lists,
        check: () => {
          this.host.check();
        },
        signal: this.host.signal,
      });
    });
  }

  /**
   * A root names the runs: it accounts for their keys, and the space for their extents. At close,
   * no root ever will: older readers may still read them, and the next open finds them free.
   */
  settle(): void {
    this.#settled = true;
    for (const built of this.#built.splice(0)) built.release();
  }

  /**
   * Gives the runs back: their charge and, through the space's free list, their extents. Only once
   * no view can read them (the caller holds it for older readers). Safe to call more than once,
   * and after `settle`.
   */
  async discard(): Promise<void> {
    if (this.#settled) return;
    this.#settled = true;
    for (const built of this.#built.splice(0)) await this.#drop(built);
  }

  async #write(delta: KeyDelta): Promise<BuiltRun> {
    const { writer, outputs, abandon } = this.#begin("piece");
    try {
      const runs = await encodeDelta(
        delta,
        Infinity, // the build's own entries, pending or replayed: all of them
        null,
        () => {
          this.host.check();
          this.host.signal.throwIfAborted();
        },
        this.#budget,
        writer,
        outputs,
      );
      return {
        level: 1,
        runs: runs.map((run) => ({ ...run, level: 1 })),
        distinct: true,
        writer,
        release: () => {
          for (const output of outputs) output.release();
        },
      };
    } catch (error) {
      await abandon();
      throw error;
    }
  }

  async #merge(inputs: readonly BuiltRun[], level: number): Promise<BuiltRun> {
    this.host.preflight(sortedMergeWorkingBytes(inputs.map((input) => input.runs)));
    const { writer, abandon } = this.#begin("merge");
    try {
      const output = await mergeSortedRuns({
        space: this.host.space,
        writer,
        grant: this.host.budget,
        outputBudget: this.#budget,
        runs: inputs.map((input) => input.runs),
        level,
        bottom: true,
        policy: this.host.policy,
        stopped: () => {
          this.host.check();
          return false;
        },
        signal: this.host.signal,
      });
      return {
        level,
        runs: output.runs,
        distinct: distinctRuns(inputs),
        writer,
        release: () => {
          output.release();
        },
      };
    } catch (error) {
      await abandon();
      throw error;
    }
  }

  #begin(what: string): {
    readonly writer: ExtentWriter;
    readonly outputs: RunSummary[];
    readonly abandon: () => Promise<void>;
  } {
    const outputs: RunSummary[] = [];
    const writer = this.host.space.beginWrite(
      `index build ${what} t${String(this.tableId)} i${String(this.indexId)}`,
      { ownershipBudget: this.host.budget },
    );
    return {
      writer,
      outputs,
      abandon: async () => {
        for (const output of outputs) output.release();
        await abortWriter(writer);
      },
    };
  }

  async #drop(built: BuiltRun): Promise<void> {
    built.release();
    await abortWriter(built.writer);
    if (taskClock.due()) await yieldTask();
  }
}

/**
 * An index build's entries not written yet: a key delta outside any memtable, so the table's own
 * can freeze and flush while its rows are read. Past `bound` bytes it goes to the build's runs.
 */
export class IndexFill {
  #delta: { readonly delta: KeyDelta; readonly charge: DetachedCharge } | null = null;
  #build: IndexBuild | null = null;
  #installed = false;

  constructor(
    readonly grant: Charge,
    /** The most the delta holds (engine.ts `indexBuildBytes`). */
    readonly bound: number,
    /** Starts the build, once it has something to write. */
    readonly start: () => IndexBuild,
    /** Gives back the memory and extents of a build that failed or was given up. */
    readonly discard: (build: IndexBuild) => Promise<void>,
    /** What each delta charges for its objects (`KeyDelta`). */
    readonly deltaObjects = 0,
  ) {}

  /** The entries not written yet, or null before the first. */
  get delta(): KeyDelta | null {
    return this.#delta?.delta ?? null;
  }

  /** The build, once a piece is written. */
  get build(): IndexBuild | null {
    return this.#build;
  }

  /** Makes the delta entries go to; the caller admitted `KEY_DELTA_INITIAL_BYTES` and its objects. */
  open(): KeyDelta {
    if (this.#delta === null) {
      const charge = new DetachedCharge(this.grant);
      this.#delta = { delta: new KeyDelta(charge, this.deltaObjects), charge };
    }
    return this.#delta.delta;
  }

  /** The most key bytes one step adds: wide keys are taken in parts of a chunk. */
  get stepBytes(): number {
    return Math.min(FILL_STEP_BYTES, this.bound / 2);
  }

  /** Whether the delta stays within its bound with `keys` more keys of `bytes` in all. */
  takes(keys: number, bytes: number): boolean {
    const delta = this.delta;
    return (
      delta === null ||
      delta.entryCount === 0 ||
      delta.bytes + delta.appendBytes(keys, keys, bytes) <= this.bound
    );
  }

  /** Writes the delta to the build's runs and frees it. */
  async spill(): Promise<void> {
    const own = this.#delta;
    if (own === null) return;
    await this.write(own.delta);
    this.clear();
  }

  /** Frees the delta unwritten. */
  clear(): void {
    this.#delta?.delta.releaseCharge();
    this.#delta = null;
  }

  /** Writes `delta`, which its caller keeps and frees, to the build's runs. */
  async write(delta: KeyDelta): Promise<void> {
    this.#build ??= this.start();
    await this.#build.add(delta);
  }

  /** The delta, never spilled, becomes `memtable`'s: the memtable owns and charges it. */
  adopt(memtable: Memtable, indexId: number): void {
    const own = need(this.#delta);
    memtable.adoptDelta(indexId, own.delta, own.charge);
    this.#delta = null;
  }

  /** The build's runs are in the table's view, whose memtable now owns them. */
  installed(): void {
    this.#installed = true;
  }

  /** Gives back what no memtable took: the build ended, failed or was given up. */
  async close(): Promise<void> {
    this.clear();
    if (!this.#installed && this.#build !== null) await this.discard(this.#build);
  }
}

/** Whether no key of a unique index can be in `built` twice, as far as their key ranges show. */
function distinctRuns(built: readonly BuiltRun[]): boolean {
  return built.every((run) => run.distinct) && runsDisjoint(built.map((run) => run.runs));
}

/** A writer the space already failed or closed with keeps its extents for the next open. */
async function abortWriter(writer: ExtentWriter): Promise<void> {
  try {
    if (writer.state === "open") await writer.abort();
  } catch {
    // The failure that stopped the space is the one its caller reports.
  }
}
