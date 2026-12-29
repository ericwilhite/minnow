/** PostgreSQL-style hybrid hash aggregation. A pass owns complete groups. Once it
 * freezes, resident groups keep transitioning; new groups spill in source order.
 * Law: REL_17_STABLE nodeAgg.c, "Spilling To Disk" (lines 196-226).
 */
import { ownedController, ownedOrNone } from "../../signals.js";
import type { MaybePromise } from "../../access/key-index.js";
import { MemoryAdmissionError, type Grant } from "../../memory/governor.js";
import type { ByteCharge } from "../../vector/varlen.js";
import type { Rel } from "../../ir/ir.js";
import type { SpillService } from "../../spill/contract.js";
import {
  BATCH_ROWS as IMPORTED_BATCH_ROWS,
  type Batch,
  type Selection,
  type Vector,
  type VectorData,
} from "../../vector/vector.js";
import type { CompileContext } from "../kernels/compile.js";
import { OutputArena, IDENTITY as IMPORTED_IDENTITY, isValidSlot } from "../kernels/vectors.js";

const BATCH_ROWS = IMPORTED_BATCH_ROWS;
const IDENTITY = IMPORTED_IDENTITY;
import {
  afterYield,
  yieldTask,
  YIELD_INTERVAL_MS,
  type Operator,
  type PushResult,
} from "../pipeline.js";
import { Slice, runSliced, type SlicedJob } from "../slices.js";
import { readValue } from "../../page/read-bounds.js";
import { Charge, Pool, SpillIo } from "../spill-pool.js";
import { PageWriter, SpillFiles } from "../spill-pages.js";
import { AggregateOperator, type AggregateOptions } from "./aggregate.js";
import { SortGrants } from "./sort-grants.js";
import { HashWorkspace, HashHeadroomError } from "./hash-workspace.js";
import { GroupCheckpoint } from "./checkpoint.js";
import { ParameterCheckpoint } from "../parameter-checkpoint.js";
import { ColumnStore } from "../column-store.js";
import { FrozenGroups } from "./frozen-groups.js";
import { FANOUT, HashPartitions } from "./hash-partitions.js";
import { simpleAggregateType } from "./parameter-copies.js";
import { TapeDirectory, HashTape } from "./hash-tape.js";

type AggregateRel = Extract<Rel, { op: "aggregate" }>;
interface HybridContext {
  readonly grant: Grant;
  readonly extras: readonly Grant[];
  readonly hashMinimum: number;
  readonly ioMinimum: number;
  readonly spill: SpillService;
  readonly queryId: number;
  readonly signal?: AbortSignal;
  /** The recipe retires the producer graph before admitting this continuation. */
  readonly handoff?: (phase: HybridPhase) => MaybePromise<void>;
  readonly resume?: HybridPhase;
  /**
   * Only COUNT and float transitions over bounded fixed-width keys; no variable state. Without a
   * `handoff`, `hashMinimum` must then cover `chargeFixedPass`: no pass is left without a group.
   */
  readonly fixed?: boolean;
  /** Generated pressure fixtures force collapse at a smaller directory size. */
  readonly pendingPasses?: number;
  readonly progressBytes?: number;
}

/** The buffers for rows that leave memory, which hold whole blocks of what is written. */
export const HYBRID_IO_BYTES = 2 << 20;
/**
 * The least of them, for a plan of many aggregates: a state's row with its scratch (384 KiB, state-row.ts),
 * the batch it is staged in and that batch's page (64 KiB each, checkpoint.ts), and the directory.
 */
export const LEAST_HYBRID_IO_BYTES = 640 << 10;
/** The least room worth taking for them. */
const IO_PART_BYTES = 128 << 10;
/** An output batch's size: a pass keeps twice this free for it, so the rest can hold groups. */
const OUTPUT_TARGET_BYTES = 256 << 10;
/** Pool room the write buffers leave: one step's keys, staging page, encoder and directory. */
const STEP_ROOM_BYTES = 1 << 20;

/**
 * The write buffers of the files this phase opens, charged to its I/O pool while that keeps a
 * step's room. The files outlive the phase, so each buffer is written out before the pool closes
 * (`SpillFiles.sealAll`) and a later phase's appends to the same file go straight to scratch.
 */
class WriteBuffers implements ByteCharge {
  #pool: Pool | null = null;
  attach(pool: Pool | null): void {
    this.#pool = pool;
  }
  allocate(bytes: number): boolean {
    const pool = this.#pool;
    return pool !== null && pool.lastingRoom - bytes >= STEP_ROOM_BYTES && pool.allocate(bytes);
  }
  free(bytes: number): void {
    if (this.#pool === null) throw new Error("A write buffer outlived its phase");
    this.#pool.free(bytes);
  }
}
const PASS_SLOTS = 64;
const PASS_METADATA_BYTES = PASS_SLOTS * 512;
/** What the lookup and the partitions of a frozen pass take before their first row. */
const FREEZE_BYTES = 32 << 10;

/** How a pass hashes: ordinary accumulators, which say what their next batch needs. */
const HASH_OPTIONS = {
  targetBytes: OUTPUT_TARGET_BYTES,
} as const satisfies AggregateOptions;

/**
 * Builds a pass over `fixed` keys and states on `charge`, and charges what its first row can ask
 * for besides. A pass that holds one group can set all others' rows aside, so with that much a
 * plan without a phase handoff always ends.
 */
export function chargeFixedPass(
  rel: AggregateRel,
  context: CompileContext,
  charge: ByteCharge,
  downstream: Operator,
  options: AggregateOptions,
): AggregateOperator {
  const pass = new AggregateOperator(rel, context, charge, downstream, {
    ...options,
    ...HASH_OPTIONS,
  });
  charge.allocate(pass.firstRowBytes());
  return pass;
}

/** `vector` with its one active row's value in place of a dictionary, which has more entries. */
function atRow(vector: Vector, row: number): Vector {
  if (vector.form !== "dictionary") return vector;
  const { type, length, dictionary } = vector,
    valid = isValidSlot(vector, row),
    at = valid ? (vector.codes[row] ?? 0) : 0,
    data = dictionary.data;
  const one = <T extends { subarray(from: number, to: number): T }>(values: T, width = 1): T =>
    values.subarray(at * width, (at + 1) * width);
  let value: VectorData;
  switch (data.layout) {
    case "bool":
      value = { layout: "bool", values: one(data.values) };
      break;
    case "i32":
      value = { layout: "i32", values: one(data.values) };
      break;
    case "f32":
      value = { layout: "f32", values: one(data.values) };
      break;
    case "f64":
      value = { layout: "f64", values: one(data.values) };
      break;
    case "int64":
      value = {
        layout: "int64",
        values:
          data.values.repr === "safe"
            ? { repr: "safe", values: one(data.values.values) }
            : { repr: "int64", values: one(data.values.values) },
      };
      break;
    case "fixed16":
      value = { layout: "fixed16", bytes: one(data.bytes, 16) };
      break;
    default:
      throw new TypeError(`A ${type.kind} key has no fixed width`);
  }
  const validity = valid && isValidSlot(dictionary, at) ? null : new Uint32Array(1);
  return {
    form: "constant",
    type,
    length,
    value: { form: "flat", type, length: 1, validity, data: value },
  };
}

interface Pass {
  readonly run: HashTape;
  readonly level: number;
}
/** Only native files and immutable sizing metadata survive between admissions. No
 * input vector, old compile arena or native grant is retained by this record. */
export interface HybridPhase {
  readonly files: SpillFiles;
  /** What `files` charges its write buffers to; absent when the files have none. */
  readonly buffers?: WriteBuffers;
  readonly directory: TapeDirectory;
  readonly checkpoint: GroupCheckpoint;
  readonly parameters: ParameterCheckpoint;
  readonly suffix: HashTape;
  readonly partitions: readonly HashTape[] | null;
  readonly pending: Pass[];
  readonly output: HashTape | null;
  readonly resident: number;
  readonly level: number;
  readonly frozen: boolean;
  readonly minimum: number;
  readonly progressBytes: number;
  /** Widest observed byte width per input column on spilled/checkpointed rows (-1 when unknown). */
  readonly columnBytes?: readonly number[];
  /** Widest observed byte width per aggregate call state on spilled/checkpointed rows. */
  readonly callBytes?: readonly number[];
  readonly profile: HybridAggregateOperator["profile"];
}
export async function closeHybridPhase(phase: HybridPhase): Promise<void> {
  await phase.files.closeAll();
}

export class HybridAggregateOperator implements Operator {
  readonly #grants: SortGrants;
  readonly #hashGrant: Grant;
  readonly #ioPool: Pool;
  /** What the I/O pool still lacks of its usual size. */
  #missingIo: number;
  readonly #files: SpillFiles;
  readonly #buffers: WriteBuffers;
  readonly #pages: PageWriter;
  readonly #io: SpillIo;
  readonly #slice = new Slice(YIELD_INTERVAL_MS);
  #residentRows: Uint16Array | null = null;
  #newRows: Uint16Array | null = null;
  #ids: Int32Array | null = null;
  readonly #controller = ownedController();
  readonly #parentAbort: () => void;
  #workspace: HashWorkspace;
  #arena: OutputArena;
  #hash: AggregateOperator;
  #frozen: FrozenGroups | null = null;
  #resident = 0;
  #parts: HashPartitions | null = null;
  #level = 0;
  #directory: TapeDirectory | null = null;
  #pending: Promise<void> | null = null;
  #cleanup: Promise<void> | null = null;
  #finishWork: Promise<void> | null = null;
  #finished: Promise<void> | null = null;
  #aborted = false;
  #reason: unknown;
  #checkpoint: GroupCheckpoint | null = null;
  #suffix: HashTape | null = null;
  #output: HashTape | null = null;
  #staging: ColumnStore | null = null;
  #phaseMinimum = 0;
  #evicted = false;
  #transferred = false;
  readonly #columnBytes: Float64Array;
  readonly #callBytes: Float64Array;
  readonly #varlenColumns: readonly number[];
  #restore: Promise<void> | null = null;
  #savedParameters: ParameterCheckpoint | null = null;
  /** Rows this pass reads in all when known (a spilled run's), and those it has read. */
  #passRows = Infinity;
  #passRead = 0;
  /** This pass was refused a geometric growth: key bytes grow by what they need from here on. */
  #tight = false;
  /** A frozen tight pass's room for its output batches, charged until they are written. */
  #outputRoom = 0;
  readonly #stack: Pass[] = [];
  readonly profile = {
    spilledBytes: 0,
    passes: 0,
    evictions: 0,
    maxLevel: 0,
    residentRows: 0,
    spilledRows: 0,
    collapsed: 0,
  };
  constructor(
    readonly rel: AggregateRel,
    readonly context: CompileContext,
    readonly shared: HybridContext,
    readonly downstream: Operator,
    readonly options: AggregateOptions = {},
  ) {
    this.#grants = new SortGrants(shared.grant, shared.extras);
    this.#columnBytes = new Float64Array(context.input.length);
    this.#callBytes = new Float64Array(rel.aggregates.length);
    const varlenColumns: number[] = [];
    for (let c = 0; c < context.input.length; c++) {
      const type = context.input[c];
      if (!type || !simpleAggregateType(type)) {
        this.#columnBytes[c] = -1;
      } else {
        this.#columnBytes[c] = shared.resume?.columnBytes?.[c] ?? 0;
        if (type.kind === "text" || type.kind === "bytes") varlenColumns.push(c);
      }
    }
    this.#varlenColumns = varlenColumns;
    for (let i = 0; i < rel.aggregates.length; i++)
      this.#callBytes[i] = shared.resume?.callBytes?.[i] ?? 0;
    this.#hashGrant = this.#grants.fork(shared.hashMinimum, 0);
    const ioGrant = this.#grants.fork(shared.ioMinimum, 1);
    this.#ioPool = new Pool(new Charge(ioGrant), shared.ioMinimum);
    this.#missingIo = Math.max(0, HYBRID_IO_BYTES - shared.ioMinimum);
    this.#buffers = shared.resume?.buffers ?? new WriteBuffers();
    this.#files =
      shared.resume?.files ?? new SpillFiles(shared.spill, shared.queryId, this.#buffers);
    this.#pages = new PageWriter(this.#ioPool);
    this.#io = new SpillIo(
      this.#ioPool,
      this.#files,
      this.#pages,
      { grant: ioGrant, queryId: shared.queryId, signal: this.#controller.signal },
      () => this.#check(),
      () => this.#pace(),
    );
    if (!this.#ioPool.allocate(8 * BATCH_ROWS + PASS_METADATA_BYTES))
      throw new Error("Hybrid row routing was not admitted");
    this.#buffers.attach(this.#ioPool);
    this.#workspace = new HashWorkspace(this.#hashGrant, shared.hashMinimum, () =>
      this.#grants.stateCapacity(this.#hashGrant),
    );
    this.#arena = new OutputArena(this.#workspace, BATCH_ROWS);
    try {
      this.#hash = this.#makeHash();
    } catch (error) {
      this.#arena.close();
      this.#workspace.close();
      this.#buffers.attach(null);
      this.#pages.close();
      this.#ioPool.free(8 * BATCH_ROWS + PASS_METADATA_BYTES);
      this.#ioPool.close();
      this.#grants.close();
      throw error;
    }
    if (shared.resume) {
      this.#directory = shared.resume.directory;
      this.#directory.attach(this.#io, this.#ioPool);
      this.#fillPool();
      this.#output = shared.resume.output;
      this.#level = shared.resume.level;
      for (const pending of shared.resume.pending) this.#stack.push(pending);
      Object.assign(this.profile, shared.resume.profile);
      this.#restore = this.#resume(shared.resume);
    }
    this.#parentAbort = () => this.abort(shared.signal?.reason);
    ownedOrNone(shared.signal)?.addEventListener("abort", this.#parentAbort, { once: true });
    if (shared.signal?.aborted) this.#parentAbort();
  }
  #makeHash(): AggregateOperator {
    const sink: Operator = {
      push: (batch) => {
        if (this.#output === null) return this.downstream.push(batch);
        this.#pending = this.#write(this.#output, batch);
        return "blocked";
      },
      ready: () =>
        this.#output === null ? this.downstream.ready() : (this.#pending ?? Promise.resolve()),
      finish: () => undefined,
      abort: () => undefined,
    };
    return new AggregateOperator(
      this.rel,
      { ...this.context, arena: this.#arena },
      this.#workspace,
      sink,
      {
        ...this.options,
        ...HASH_OPTIONS,
        signal: this.#controller.signal,
        ...(this.shared.fixed ? { outputCharge: this.#ioPool } : {}),
      },
    );
  }
  /**
   * Takes the room of the usual buffers, or as much as the grant has. Rows leave memory once the
   * groups have taken the rest of the grant, so a pass asks when its groups hold as much, and again
   * while it sets rows aside. With the least buffers no file has a write buffer, and each short
   * page is a write of its own.
   */
  #fillPool(): void {
    for (
      let part = this.#missingIo;
      part >= IO_PART_BYTES;
      part = Math.min(part, this.#missingIo)
    ) {
      if (this.#ioPool.grow(part)) this.#missingIo -= part;
      else part = Math.floor(part / 2);
    }
  }
  /** Rows are about to leave memory: `#fillPool`, with what others can give back. */
  async #fundPool(): Promise<void> {
    this.#fillPool();
    if (this.#missingIo < IO_PART_BYTES) return;
    const { grant } = this.#io.context;
    await grant.reclaimRoom?.(this.#missingIo, this.#controller.signal);
    this.#fillPool();
    this.#check();
  }
  #dir(): TapeDirectory {
    if (this.#directory === null) this.#fillPool();
    return (this.#directory ??= new TapeDirectory(this.#io, this.#ioPool));
  }
  #measureInput(batch: Batch): void {
    if (this.#varlenColumns.length === 0) return;
    const selection = batch.selection;
    const count = selection?.count ?? batch.length;
    for (const c of this.#varlenColumns) {
      const vec = batch.columns[c];
      if (!vec) continue;
      let max = this.#columnBytes[c] ?? 0;
      if (vec.form === "flat" && vec.data.layout === "varlen") {
        const offsets = vec.data.offsets;
        if (selection === null) {
          if ((offsets[count] ?? 0) - (offsets[0] ?? 0) <= max) continue;
          for (let i = 0; i < count; i++) {
            const len = (offsets[i + 1] ?? 0) - (offsets[i] ?? 0);
            if (len > max) max = len;
          }
        } else {
          const rows = selection.rows;
          for (let i = 0; i < count; i++) {
            const r = rows[i] ?? 0;
            const len = (offsets[r + 1] ?? 0) - (offsets[r] ?? 0);
            if (len > max) max = len;
          }
        }
      } else if (vec.form === "constant" && vec.value.data.layout === "varlen") {
        const len = (vec.value.data.offsets[1] ?? 0) - (vec.value.data.offsets[0] ?? 0);
        if (len > max) max = len;
      } else if (vec.form === "dictionary" && vec.dictionary.data.layout === "varlen") {
        const offsets = vec.dictionary.data.offsets;
        const codes = vec.codes;
        const rows = selection?.rows ?? null;
        for (let i = 0; i < count; i++) {
          const r = rows === null ? i : (rows[i] ?? 0);
          const code = codes[r] ?? 0;
          const len = (offsets[code + 1] ?? 0) - (offsets[code] ?? 0);
          if (len > max) max = len;
        }
      }
      this.#columnBytes[c] = max;
    }
  }
  async #write(tape: HashTape, batch: Batch): Promise<void> {
    if (tape !== this.#output) this.#measureInput(batch);
    this.#staging ??= new ColumnStore(
      batch.columns.map((c) => c.type),
      this.#ioPool,
      {
        chunkRows: 256,
        targetBytes: 32768,
        varlenBytes: 1024,
      },
    );
    await this.#io.stage(
      this.#staging,
      tape,
      { run: 0, partition: 0 },
      batch.columns,
      batch.selection?.rows ?? null,
      0,
      batch.selection?.count ?? batch.length,
    );
    await this.#io.flush(this.#staging, tape, { run: 0, partition: 0 });
    // Checkpoint input and completed output can have different schemas.
    this.#staging.close();
    this.#staging = null;
  }
  async #evict(batch: Batch | null, minimum: number): Promise<void> {
    if (!this.shared.handoff)
      throw new MemoryAdmissionError(
        "Hash aggregate",
        minimum,
        this.#grants.stateCapacity(this.#hashGrant),
        "has no room for one more group's row",
      );
    await this.#fundPool();
    await this.#parts?.drain();
    this.#checkpoint = new GroupCheckpoint(this.#dir(), this.rel.groupBy.length);
    await this.#checkpoint.save(
      this.#hash,
      this.#resident || (this.rel.groupBy.length === 0 ? 1 : 0),
      this.#ioPool,
    );
    for (let c = 0; c < this.rel.groupBy.length; c++) {
      const col = this.rel.groupBy[c];
      if (col !== undefined && (this.#columnBytes[col] ?? -1) >= 0) {
        const bytes = this.#checkpoint.keyBytes(c);
        if (bytes > (this.#columnBytes[col] ?? 0)) this.#columnBytes[col] = bytes;
      }
    }
    for (let i = 0; i < this.rel.aggregates.length; i++) {
      const bytes = this.#checkpoint.callBytes(i);
      if (bytes > (this.#callBytes[i] ?? 0)) this.#callBytes[i] = bytes;
      const arg = this.rel.aggregates[i]?.args[0];
      if (arg?.op === "column" && (this.#columnBytes[arg.index] ?? -1) >= 0) {
        if (bytes > (this.#columnBytes[arg.index] ?? 0)) this.#columnBytes[arg.index] = bytes;
      }
    }
    this.profile.evictions++;
    this.#phaseMinimum = Math.max(this.shared.hashMinimum + 4096, minimum);
    this.#suffix = new HashTape(this.#dir());
    this.#evicted = true;
    this.#frozen?.close();
    this.#frozen = null;
    this.#hash.abort(undefined);
    this.#arena.close();
    this.#releaseOutputRoom();
    this.#workspace.close();
    if (batch) await this.#write(this.#suffix, batch);
  }
  async #resume(phase: HybridPhase): Promise<void> {
    this.#resident = phase.resident;
    const continuation = { started: false };
    try {
      await phase.checkpoint.resume(this.#hash, async () => {
        continuation.started = true;
        if (phase.frozen && this.#resident > 0)
          await this.#freeze(this.#resident, phase.partitions ?? undefined);
        for await (const batch of this.#rowsOf(phase.suffix)) {
          const work = runSliced(this.#push(batch), this.#slice, () => this.#check());
          if (work instanceof Promise) await work;
        }
      });
    } catch (error) {
      if (!(error instanceof HashHeadroomError)) throw error;
      if (continuation.started)
        throw new MemoryAdmissionError(
          "Hash aggregate",
          error.requested,
          error.admitted,
          "exceeded admitted workspace headroom",
        );
      // Restoration has applied no continuation when an underestimated layout fails.
      // The immutable prefix can be re-read after retiring this incomplete workspace.
      if (this.#evicted) throw error;
      this.#checkpoint = phase.checkpoint;
      this.#suffix = phase.suffix;
      // Admit the actual denied allocation, rather than doubling an already large
      // minimum into an artificial over-cap refusal. No suffix transition has run.
      this.#phaseMinimum = Math.max(this.shared.hashMinimum + 1, error.requested);
      this.#evicted = true;
      this.#savedParameters = phase.parameters;
      this.#parts?.close();
      this.#parts = null;
      this.#hash.abort(undefined);
      this.#arena.close();
      this.#workspace.close();
      return;
    }
    await phase.checkpoint.close();
    await phase.suffix.release();
    await phase.parameters.close();
  }
  #pace(): Promise<void> | null {
    this.#check();
    return this.#slice.due()
      ? yieldTask().then(() => {
          afterYield(this.#slice.clock);
          this.#check();
        })
      : null;
  }
  #hasEvicted(): boolean {
    return this.#evicted;
  }
  #check(): void {
    if (this.#aborted) throw this.#reason;
    this.shared.signal?.throwIfAborted();
  }
  push(batch: Batch): PushResult {
    this.#check();
    const count = batch.selection?.count ?? batch.length;
    if (count === 0) return "ready";
    this.#passRead += count;
    if (
      this.#missingIo >= IO_PART_BYTES &&
      (this.#frozen !== null || this.#workspace.used > this.#missingIo)
    )
      this.#fillPool();
    if (!this.#evicted && this.#frozen === null && !this.#slice.due()) {
      const previous = this.#resident;
      const keys = this.#workspace.used + this.#hash.keyGrowthBytes(batch);
      if (this.#workspace.tryPrepareSync(keys, this.#controller.signal)) {
        let ids: Int32Array;
        try {
          ids = this.#hash.assignGroups(batch);
        } catch (error) {
          if (!(error instanceof HashHeadroomError)) throw error;
          const work = runSliced(this.#recoverAssign(batch, previous, error), this.#slice, () =>
            this.#check(),
          );
          if (work instanceof Promise) {
            this.#pending = work;
            return "blocked";
          }
          return "ready";
        }
        const groups = this.#hash.groupCount;
        const state = this.#statePeak(batch, groups);
        if (this.#workspace.tryPrepareSync(state, this.#controller.signal)) {
          this.#pushPrepared(batch, ids, groups);
          this.#resident = groups;
          this.profile.residentRows += count;
          return "ready";
        }
        const work = runSliced(this.#finishState(batch, ids, groups, previous), this.#slice, () =>
          this.#check(),
        );
        if (work instanceof Promise) {
          this.#pending = work;
          return "blocked";
        }
        return "ready";
      }
    }
    const work = runSliced(this.#push(batch), this.#slice, () => this.#check());
    if (work instanceof Promise) {
      this.#pending = work;
      return "blocked";
    }
    return "ready";
  }
  #pushPrepared(batch: Batch, ids: Int32Array, groups: number): void {
    try {
      this.#hash.pushPrepared(batch, ids, groups);
    } catch (error) {
      if (error instanceof HashHeadroomError) {
        throw new MemoryAdmissionError(
          "Hash aggregate",
          error.requested,
          error.admitted,
          "exceeded admitted workspace headroom",
        );
      }
      throw error;
    }
  }
  *#recoverAssign(batch: Batch, previous: number, error: HashHeadroomError): SlicedJob<void> {
    if (previous === 0) {
      this.#resetEmpty();
      yield* this.#split(batch);
    } else {
      yield* readValue(this.#evict(batch, error.requested));
    }
  }
  *#finishState(batch: Batch, ids: Int32Array, groups: number, previous: number): SlicedJob<void> {
    if (!(yield* readValue(this.#prepareState(batch, groups)))) {
      if (this.rel.groupBy.length === 0) {
        if ((batch.selection?.count ?? batch.length) > 1) {
          yield* this.#split(batch);
          return;
        }
        yield* readValue(this.#evict(batch, this.#statePeak(batch, groups, true)));
        return;
      }
      if (previous === 0) {
        this.#resetEmpty();
        yield* this.#split(batch);
        return;
      }
      yield* readValue(this.#freeze(previous));
      yield* readValue(this.#routeFrozen(batch));
      return;
    }
    this.#pushPrepared(batch, ids, groups);
    this.#resident = groups;
    this.profile.residentRows += batch.selection?.count ?? batch.length;
  }
  ready(): Promise<void> {
    return this.#restore ?? this.#pending ?? Promise.resolve();
  }
  *#push(batch: Batch): SlicedJob<void> {
    this.#check();
    if ((batch.selection?.count ?? batch.length) === 0) return;
    if (this.#evicted) {
      if (!this.#suffix) throw new Error("Missing evicted input tape");
      yield* readValue(this.#write(this.#suffix, batch));
      return;
    }
    if (this.#frozen !== null) {
      yield* readValue(this.#routeFrozen(batch));
      return;
    }
    const previous = this.#resident;
    const keys = this.#workspace.used + this.#hash.keyGrowthBytes(batch);
    if (!(yield* readValue(this.#prepareKeys(batch, keys)))) {
      if (previous === 0) {
        yield* this.#split(batch);
        return;
      }
      // Without GROUP BY there is one group: no other groups' rows to set aside.
      if (this.rel.groupBy.length === 0) {
        yield* readValue(this.#evict(batch, keys));
        return;
      }
      yield* readValue(this.#freeze(previous));
      yield* readValue(this.#routeFrozen(batch));
      return;
    }
    let ids: Int32Array;
    try {
      ids = this.#hash.assignGroups(batch);
    } catch (error) {
      if (!(error instanceof HashHeadroomError)) throw error;
      // Key admission is append-only, and no transition has consumed this batch.
      // Keep the ordinary growth policy: clipping an arena changes later batch
      // peaks even when the parent's allocation fits. The guard charges old+new
      // once and stops before allocation. Retire this incomplete lookup before
      // retrying: its new IDs/layout need not be usable after a denied resize.
      if (previous === 0) {
        this.#resetEmpty();
        yield* this.#split(batch);
      } else {
        // Canonical representatives and states of the committed prefix survive
        // key insertion. Restore that exact prefix before any row in this batch;
        // never reuse the partially changed lookup or combine aggregate states.
        yield* readValue(this.#evict(batch, error.requested));
      }
      return;
    }
    const groups = this.#hash.groupCount;
    if (!(yield* readValue(this.#prepareState(batch, groups)))) {
      if (this.rel.groupBy.length === 0) {
        if ((batch.selection?.count ?? batch.length) > 1) {
          yield* this.#split(batch);
          return;
        }
        yield* readValue(this.#evict(batch, this.#statePeak(batch, groups, true)));
        return;
      }
      if (previous === 0) {
        this.#resetEmpty();
        yield* this.#split(batch);
        return;
      }
      yield* readValue(this.#freeze(previous));
      yield* readValue(this.#routeFrozen(batch));
      return;
    }
    this.#pushPrepared(batch, ids, groups);
    this.#resident = groups;
    this.profile.residentRows += batch.selection?.count ?? batch.length;
  }
  /** The whole allocation once `batch`'s transitions ran, and a tight pass's room for its output. */
  #statePeak(batch: Batch, groups: number, tight = this.#tight): number {
    return (
      this.#workspace.used +
      this.#hash.stateGrowthBytes(batch, groups, this.shared.fixed ? 0 : 4096, tight) +
      (tight ? 2 * OUTPUT_TARGET_BYTES : 0)
    );
  }
  /**
   * Funds `batch`'s accumulator transitions. When doubling is refused, retries with exact-size
   * compacting growth (`tight = true`) before freezing or evicting.
   */
  async #prepareState(batch: Batch, groups: number): Promise<boolean> {
    if (!this.#tight) {
      if (
        await this.#workspace.prepare(
          this.#statePeak(batch, groups, false),
          this.#controller.signal,
        )
      )
        return true;
      if (this.shared.fixed) return false;
      this.#tight = true;
    }
    return this.#workspace.prepare(this.#statePeak(batch, groups, true), this.#controller.signal);
  }
  /**
   * Funds `batch`'s keys. A geometric step asks up to eight times the bytes it adds, so a grant
   * with megabytes left can refuse it while the pass holds almost no group; then one buffer of
   * the size needed is asked, beside the room this pass's output batches take.
   */
  async #prepareKeys(batch: Batch, geometric: number): Promise<boolean> {
    // Without GROUP BY there is one group and no key; its state asks for its output's room.
    if (!this.#tight || this.rel.groupBy.length === 0) {
      if (await this.#workspace.prepare(geometric, this.#controller.signal)) return true;
      if (this.shared.fixed || this.rel.groupBy.length === 0) return false;
      this.#tight = true;
    }
    return this.#workspace.prepare(
      this.#workspace.used + this.#hash.keyGrowthBytes(batch, true) + 2 * OUTPUT_TARGET_BYTES,
      this.#controller.signal,
    );
  }
  #releaseOutputRoom(): void {
    if (this.#outputRoom > 0) this.#workspace.free(this.#outputRoom);
    this.#outputRoom = 0;
  }
  *#split(batch: Batch): SlicedJob<void> {
    const count = batch.selection?.count ?? batch.length;
    if (count <= 1) {
      const keys = this.rel.groupBy,
        row = batch.selection?.rows[0] ?? 0;
      if (this.shared.fixed && keys.some((c) => batch.columns[c]?.form === "dictionary")) {
        const columns = batch.columns.map((v, c) => (keys.includes(c) ? atRow(v, row) : v));
        yield* this.#push({ ...batch, columns });
        return;
      }
      yield* readValue(
        this.#evict(
          batch,
          this.#workspace.used +
            this.#hash.keyGrowthBytes(batch) +
            this.#hash.stateGrowthBytes(batch, this.#hash.groupCount + 1),
        ),
      );
      return;
    }
    const rows = batch.selection?.rows ?? IDENTITY,
      middle = Math.floor(count / 2);
    yield* this.#push({ ...batch, selection: { rows: rows.subarray(0, middle), count: middle } });
    yield* this.#push({
      ...batch,
      selection: { rows: rows.subarray(middle, count), count: count - middle },
    });
  }
  #resetEmpty(): void {
    if (this.#resident !== 0) throw new Error("Cannot retry transitioned groups");
    this.#hash.abort(undefined);
    this.#arena.close();
    this.#workspace.close();
    this.#workspace = new HashWorkspace(
      this.#hashGrant,
      this.#grants.stateCapacity(this.#hashGrant),
      () => this.#grants.stateCapacity(this.#hashGrant),
    );
    this.#arena = new OutputArena(this.#workspace, BATCH_ROWS);
    this.#hash = this.#makeHash();
  }
  async #freeze(groups: number, runs?: readonly HashTape[]): Promise<void> {
    const table = this.#hash.groupTable;
    if (!table) throw new Error("Variable scalar state needs eviction, not new-group spilling");
    // A freeze stops admission permanently for this pass, including key IDs assigned
    // in preparation but never transitioned. They are not resident groups.
    await this.#fundPool();
    // Keys read by now may have filled the pool past its size.
    await this.#io.need(FREEZE_BYTES);
    this.#check();
    this.#frozen = new FrozenGroups(this.#ioPool, groups);
    this.#frozen.build(table, () => this.#check());
    this.#hash.sealGroups(groups);
    // Everything after this pass may take the bytes it left free. Without room for its own
    // output batches the finished groups would have to be saved and restored by a sort.
    const room = 2 * OUTPUT_TARGET_BYTES;
    if (
      this.#tight &&
      (await this.#workspace.prepare(this.#workspace.used + room, this.#controller.signal))
    ) {
      this.#workspace.allocate(room);
      this.#outputRoom = room;
    }
    this.#output ??= new HashTape(this.#dir());
    this.#parts = new HashPartitions(
      this.context.input,
      this.rel.groupBy,
      this.#ioPool,
      this.#io,
      this.#level,
      this.#dir(),
      runs,
      this.#fanout(),
    );
  }
  /**
   * Partitions for the rows this pass leaves. A pass holds the groups of the rows it has read by
   * now, so the rest needs about as many passes as it is times longer: half again for uneven
   * partitions. More would only cut the rest into short pages.
   */
  #fanout(): number {
    const passes = (1.5 * (this.#passRows - this.#passRead)) / Math.max(1, this.#passRead);
    if (!(passes < FANOUT)) return FANOUT;
    return 2 ** Math.ceil(Math.log2(Math.max(1, passes)));
  }
  async #routeFrozen(batch: Batch): Promise<void> {
    const frozen = this.#frozen,
      parts = this.#parts;
    if (!frozen || !parts) throw new Error("No frozen pass");
    const grant = this.#io.context.grant;
    await this.#ioPool.prepareStep(
      this.#grants.stepCapacity(grant),
      grant,
      this.#controller.signal,
    );
    const unpin = this.#ioPool.pinStep();
    try {
      frozen.encode(
        batch,
        this.rel.groupBy.map((c) => {
          const v = batch.columns[c];
          if (!v) throw new Error("Missing key");
          return v;
        }),
      );
      let resident = 0,
        spilled = 0;
      const residentRows = (this.#residentRows ??= new Uint16Array(BATCH_ROWS));
      const newRows = (this.#newRows ??= new Uint16Array(BATCH_ROWS));
      const ids = (this.#ids ??= new Int32Array(BATCH_ROWS));
      const count = batch.selection?.count ?? batch.length;
      for (let k = 0; k < count; k++) {
        const row = batch.selection?.rows[k] ?? k,
          id = frozen.find(k);
        if (id < 0) newRows[spilled++] = row;
        else {
          ids[row] = id;
          residentRows[resident++] = row;
        }
      }
      // IDs and row ordinals now own the result; no encoded lookup key survives
      // into partition-key resize or row staging on this same I/O account.
      frozen.releaseBorrow();
      if (spilled > 0) {
        const spilledBatch = { ...batch, selection: { rows: newRows, count: spilled } };
        this.#measureInput(spilledBatch);
        await parts.write(spilledBatch);
        this.profile.spilledRows += spilled;
        this.profile.spilledBytes = this.#files.written;
      }
      if (resident > 0) {
        const scratch = this.shared.fixed ? 0 : 4096;
        let at = 0;
        let step = resident;
        while (at < resident) {
          const selection: Selection = { rows: residentRows.subarray(at, at + step), count: step };
          const selected = { ...batch, selection };
          let ok = false;
          if (!this.#tight) {
            ok = await this.#workspace.prepare(
              this.#workspace.used +
                this.#hash.stateGrowthBytes(selected, this.#resident, scratch, false),
              this.#controller.signal,
            );
            if (!ok && !this.shared.fixed) this.#tight = true;
          }
          if (!ok && !this.shared.fixed) {
            ok = await this.#workspace.prepare(
              this.#workspace.used +
                this.#hash.stateGrowthBytes(selected, this.#resident, scratch, true),
              this.#controller.signal,
            );
          }
          if (ok) {
            this.#pushPrepared(selected, ids, this.#resident);
            this.profile.residentRows += step;
            at += step;
            step = Math.min(step, resident - at);
            continue;
          }
          if (step > 1) {
            step = Math.max(1, step >> 1);
            continue;
          }
          const remaining: Batch = {
            ...batch,
            selection: { rows: residentRows.subarray(at, resident), count: resident - at },
          };
          await this.#evict(
            remaining,
            this.#workspace.used +
              this.#hash.stateGrowthBytes(selected, this.#resident, scratch, true),
          );
          return;
        }
      }
    } finally {
      frozen.releaseBorrow();
      unpin();
    }
  }
  /**
   * The saved input rows of `tape`. A page wider than the pool lies in the pool's one loan while
   * its rows are routed or saved again, so the page is read in the room of that whole step.
   */
  async *#rowsOf(tape: HashTape): AsyncGenerator<Batch, void, undefined> {
    const pool = this.#ioPool,
      { grant } = this.#io.context,
      pages = tape.read(this.context.input)[Symbol.asyncIterator]();
    try {
      for (;;) {
        await pool.prepareStep(this.#grants.stepCapacity(grant), grant, this.#controller.signal);
        const unpin = pool.pinStep();
        let page;
        try {
          page = await pages.next();
        } finally {
          unpin();
        }
        if (page.done === true) return;
        yield page.value;
      }
    } finally {
      await pages.return(undefined);
    }
  }
  async #queue(runs: readonly HashTape[], level: number): Promise<void> {
    const slots = this.shared.pendingPasses ?? PASS_SLOTS;
    if (!Number.isSafeInteger(slots) || slots < 1 || slots > PASS_SLOTS)
      throw new Error("Invalid hash job directory size");
    if (runs.length + this.#stack.length <= slots) {
      for (const run of runs) this.#stack.push({ run, level });
      return;
    }
    // Bound the resident job directory even for adversarial hash collisions. Each
    // group is in exactly one child, so concatenating children preserves its order.
    // At least this pass's resident groups have finished; repeated collapsed passes
    // therefore remove groups instead of retrying the same state indefinitely.
    this.profile.collapsed++;
    const merged = new HashTape(this.#dir());
    for (const run of runs) {
      for await (const batch of this.#rowsOf(run)) await this.#write(merged, batch);
      await run.release();
    }
    this.#stack.push({ run: merged, level });
  }
  /** Funds the finished groups' output, in smaller batches where the grant has no more room:
   * saving the groups and restoring them by a sort costs more than either. */
  async #prepareOutput(): Promise<boolean> {
    const { signal } = this.#controller;
    const fund = () =>
      this.#workspace.prepare(this.#workspace.used + this.#hash.outputGrowthBytes(), signal);
    if (await fund()) return true;
    const room = this.#workspace.admitted - this.#workspace.used;
    return this.#hash.shrinkOutput(room) && (await fund());
  }
  async #endPass(): Promise<HashTape[]> {
    const runs = (await this.#parts?.finish()) ?? [];
    this.#releaseOutputRoom();
    if (!this.shared.fixed && !(await this.#prepareOutput())) {
      await this.#evict(null, this.#workspace.used + this.#hash.outputGrowthBytes());
      return [];
    }
    this.#workspace.keepFunded();
    await this.#hash.finish();
    this.#frozen?.close();
    this.#frozen = null;
    this.#hash.abort(undefined);
    this.#arena.close();
    this.#workspace.close();
    this.#parts?.close();
    this.#parts = null;
    return runs;
  }
  #newPass(level: number, rows: number): void {
    this.#level = level;
    this.#tight = false;
    this.#passRows = rows;
    this.#passRead = 0;
    this.profile.maxLevel = Math.max(this.profile.maxLevel, level);
    this.#resident = 0;
    this.#workspace = new HashWorkspace(
      this.#hashGrant,
      this.#grants.stateCapacity(this.#hashGrant),
      () => this.#grants.stateCapacity(this.#hashGrant),
    );
    this.#arena = new OutputArena(this.#workspace, BATCH_ROWS);
    this.#hash = this.#makeHash();
    this.profile.passes++;
  }
  finish(): Promise<void> {
    if (this.#finished !== null) return this.#finished;
    this.#finishWork = this.#finishPasses();
    return (this.#finished = this.#finishWork.then(
      () => this.#close(),
      async (error: unknown) => {
        this.abort(error);
        await this.#close().catch(() => undefined);
        throw error;
      },
    ));
  }
  async #finishPasses(): Promise<void> {
    await this.#restore;
    this.#restore = null;
    await this.#pending;
    if (!this.#evicted) {
      const runs = await this.#endPass();
      await this.#queue(runs, this.#level + 1);
    }
    while (!this.#evicted && this.#stack.length > 0) {
      this.#check();
      const item = this.#stack.pop();
      if (!item) break;
      this.#newPass(item.level, item.run.rows);
      for await (const batch of this.#rowsOf(item.run)) {
        if (this.push(batch) === "blocked") await this.ready();
      }
      await item.run.release();
      if (!this.#hasEvicted()) {
        const children = await this.#endPass();
        await this.#queue(children, item.level + 1);
      }
    }
    if (this.#evicted) {
      if (!this.#checkpoint || !this.#suffix || !this.shared.handoff)
        throw new Error("Incomplete aggregate checkpoint");
      const parameters = this.#savedParameters ?? new ParameterCheckpoint(this.#dir());
      if (!this.#savedParameters) await parameters.save(this.context.params.slots);
      await this.#files.sealAll();
      this.profile.spilledBytes = this.#files.written;
      const phase: HybridPhase = {
        files: this.#files,
        buffers: this.#buffers,
        directory: this.#dir(),
        checkpoint: this.#checkpoint,
        parameters,
        suffix: this.#suffix,
        partitions: this.#parts?.runs ?? this.shared.resume?.partitions ?? null,
        pending: this.#stack.splice(0),
        output: this.#output,
        resident: this.#resident || (this.rel.groupBy.length === 0 ? 1 : 0),
        level: this.#level,
        frozen: this.#parts !== null || (this.shared.resume?.frozen ?? false),
        minimum: this.#phaseMinimum,
        progressBytes: this.shared.progressBytes ?? 0,
        columnBytes: Array.from(this.#columnBytes),
        callBytes: Array.from(this.#callBytes),
        profile: { ...this.profile },
      };
      await this.shared.handoff(phase);
      this.#transferred = true;
      return;
    }
    if (this.#output) {
      const outputTypes = [
        ...this.rel.groupBy.map((c) => {
          const type = this.context.input[c];
          if (!type) throw new Error("Missing aggregate output key type");
          return type;
        }),
        ...this.rel.aggregates.map((c) => c.type),
      ];
      for await (const batch of this.#output.read(outputTypes)) {
        // A task yield once the slice is due, before and after each push: over an in-memory spill
        // service every read settles in a microtask, so neither the reads nor a downstream ready
        // at once would ever yield, and a slow consumer's push spends the same slice.
        const before = this.#pace();
        if (before) await before;
        if (this.downstream.push(batch) === "blocked") await this.downstream.ready();
        const paced = this.#pace();
        if (paced) await paced;
      }
    }
    this.profile.spilledBytes = this.#files.written;
    await this.downstream.finish();
  }
  abort(reason: unknown): void {
    if (this.#aborted) return;
    this.#aborted = true;
    this.#reason = reason;
    this.#controller.abort(reason);
    this.downstream.abort(reason);
    void this.#close().catch(() => undefined);
  }
  #close(): Promise<void> {
    return (this.#cleanup ??= (async () => {
      // Cancellation first drains every operation borrowing pages or routing buffers.
      // In particular finish() can be reading a tape without a pending push().
      await this.#finishWork?.catch(() => undefined);
      await this.#pending?.catch(() => undefined);
      await this.#restore?.catch(() => undefined);
      const errors: unknown[] = [];
      try {
        if (!this.#transferred) await this.#files.closeAll();
      } catch (error) {
        errors.push(error);
      }
      const clean = (action: () => void) => {
        try {
          action();
        } catch (error) {
          errors.push(error);
        }
      };
      clean(() => this.#frozen?.close());
      clean(() => this.#parts?.close());
      clean(() => this.#staging?.close());
      clean(() => this.#hash.abort(this.#reason));
      clean(() => this.#arena.close());
      clean(() => this.#releaseOutputRoom());
      clean(() => this.#workspace.close());
      clean(() => this.#directory?.detach());
      clean(() => this.#buffers.attach(null));
      clean(() => this.#pages.close());
      clean(() => this.#ioPool.free(8 * BATCH_ROWS + PASS_METADATA_BYTES));
      clean(() => this.#ioPool.close());
      clean(() => this.#grants.close());
      ownedOrNone(this.shared.signal)?.removeEventListener("abort", this.#parentAbort);
      if (errors.length) throw new AggregateError(errors, "Hybrid aggregate cleanup failed");
    })());
  }
  get closed(): Promise<void> {
    return this.#cleanup ?? Promise.resolve();
  }
}
