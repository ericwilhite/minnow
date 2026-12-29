/**
 * Governed, memory-bounded host for variable-size scalar expressions (text/array concat,
 * output-function casts to text, JSON/JSONB constructors, validators, and extractors) at
 * row sites outside a resumable projection/filter: VALUES, CHECK constraints, stored
 * generated columns, ON CONFLICT DO UPDATE SET/WHERE, RETURNING, index keys, and defaults.
 *
 * - Every variable output and transient scratch buffer is charged through `arena.charge`
 *   before allocation and freed on `retire()` / `arena.close()` or immediately on error/abort.
 * - Supports both synchronous evaluation (for `TableRules.check`/`generate` and direct
 *   synchronous callers) and cooperative async evaluation (`evalAsync`) that yields to
 *   the event loop on slice expiry and honours cancellation.
 */
import { deterministicAdmissionError, MemoryAdmissionError } from "../memory-values.js";
import { ValueTooLargeError, type Grant } from "../memory/governor.js";
import { retryGuard } from "../memory/retry-guard.js";
import type { ByteCharge } from "../vector/varlen.js";
import { ReservedGrant } from "./admission.js";
import { DeferredGrant } from "./deferred-grant.js";
import type { Batch, Selection, Vector } from "../vector/vector.js";
import { DeferredInitPlanError, PendingSequenceError } from "./kernels/compile.js";
import {
  installJsonHost,
  type JsonHost,
  type JsonMemory,
  type SlicedEvalNode,
} from "./kernels/json.js";
import { ExpressionMemoryError, type OutputArena } from "./kernels/vectors.js";
import { afterYield, yieldTask, YIELD_INTERVAL_MS } from "./pipeline.js";
import { Slice, runSliced, type SlicedJob } from "./slices.js";
import type { Pool } from "./spill-pool.js";

export interface RowExpressionHostOptions {
  readonly signal?: AbortSignal | undefined;
  readonly check?: (() => void) | undefined;
  /** Optional synchronous growth callback (e.g. Grant.tryGrow) tried before refusing. */
  readonly grow?: ((bytes: number) => boolean) | undefined;
  /** Optional refusal classifier when a pool step cannot grow while a loan is already active. */
  readonly onRefuse?: ((missing: number, available: number) => never) | undefined;
}

/** Internal suspension caught only by `RowExpressionHost.evalAsync` / `resumeAsync`. Reused per node. */
export class RowRequest extends Error {
  batch!: Batch;
  rows: Selection | null = null;
  job: SlicedJob<Vector> | null = null;
  constructor(readonly node: SlicedEvalNode) {
    super("Internal row expression suspension");
  }
}

interface SelectionSnapshot {
  readonly rows: Uint16Array | null;
  readonly count: number;
}

const ALL_ROWS_SNAPSHOT: SelectionSnapshot = { rows: null, count: -1 };

function cloneSelection(rows: Selection | null): Selection | null {
  if (rows === null) return null;
  const copy = new Uint16Array(rows.count);
  copy.set(rows.rows.subarray(0, rows.count));
  return { rows: copy, count: rows.count };
}

function sameSelection(cached: SelectionSnapshot | undefined, rows: Selection | null): boolean {
  if (cached === undefined) return false;
  if (rows === null) return cached.rows === null;
  if (cached.rows === null || cached.count !== rows.count) return false;
  const a = cached.rows;
  const b = rows.rows;
  for (let i = 0; i < cached.count; i++) {
    if (a[i] !== b[i]) return false;
  }
  return true;
}

export function isRowSuspension(error: unknown): error is RowRequest {
  return error instanceof RowRequest;
}

class RowMemory implements JsonMemory {
  #used = 0;
  constructor(readonly host: RowExpressionHost) {}
  // eslint-disable-next-line require-yield -- synchronous governed allocation, never waits
  *take(bytes: number): SlicedJob<void> {
    if (bytes === 0) return;
    this.host.check();
    if (!this.host.takeBytes(bytes)) throw new ExpressionMemoryError(bytes);
    this.#used += bytes;
  }
  tryTake(bytes: number): boolean {
    this.host.check();
    if (!this.host.tryTakeBytes(bytes)) return false;
    this.#used += bytes;
    return true;
  }
  free(bytes: number): void {
    if (bytes === 0) return;
    if (bytes < 0 || bytes > this.#used) throw new Error("Row expression workspace underflow");
    this.#used -= bytes;
    this.host.freeBytes(bytes);
  }
}

/**
 * Free bytes immediately allocatable via `grant.allocate(bytes)` (including any active loan on
 * `grant` / `grant.extra`, excluding unborrowed `ReservedGrant.progress` step-loan capacity).
 */
export function allocatableFree(grant: Grant): number {
  let target: Grant = grant;
  while (target instanceof DeferredGrant) {
    if (target.inner === null) return 0;
    target = target.inner;
  }
  if (target instanceof ReservedGrant) {
    const progressUnused = target.progress
      ? Math.max(0, target.progress.capacity - target.progress.budget.allocated)
      : 0;
    return Math.max(0, target.held - target.allocated - progressUnused);
  }
  return Math.max(0, target.held - target.allocated);
}

/** Room in `pool` for `bytes` more when it takes no loan and no waiting; else false. */
export async function offerPoolRoom(pool: Pool, grant: Grant, bytes: number): Promise<boolean> {
  pool.settle();
  const missing = bytes - pool.room;
  if (missing <= 0) return true;
  const free = allocatableFree(grant);
  if (missing > free && !grant.tryGrow(missing - free)) return false;
  await pool.need(bytes, grant);
  return true;
}

/**
 * Ensures `pool` has room for `bytes` more, first trying non-blocking grant growth under the
 * cap and otherwise falling back to `pool.need` (private step loan). Surfaces typed
 * `MemoryAdmissionError` (SQLSTATE 53200) instead of an untyped second-loan error when the
 * governor cap is exhausted while a prior step loan is still active.
 */
export async function ensurePoolRoom(
  pool: Pool,
  grant: Grant,
  bytes: number,
  signal: AbortSignal,
  onRefuse?: (missing: number, available: number) => never,
): Promise<void> {
  signal.throwIfAborted();
  pool.settle();
  if (bytes > pool.room) {
    const missing = bytes - pool.room;
    const free = allocatableFree(grant);
    if (missing > free && !grant.tryGrow(missing - free)) {
      await grant.reclaimRoom?.(missing, signal, true);
      signal.throwIfAborted();
      const afterReclaim = allocatableFree(grant);
      if (missing > afterReclaim) grant.tryGrow(missing - afterReclaim);
    }
    const available = allocatableFree(grant);
    if (pool.loaned && available < missing) {
      if (onRefuse !== undefined) onRefuse(missing, available);
      throw deterministicAdmissionError(grant.label, missing, available);
    }
  }
  try {
    await pool.need(bytes, grant, signal);
  } catch (error) {
    if (
      (error instanceof MemoryAdmissionError || error instanceof ValueTooLargeError) &&
      onRefuse !== undefined
    ) {
      const missing = Math.max(1, bytes - pool.room);
      onRefuse(missing, allocatableFree(grant));
    }
    throw error;
  }
}

/**
 * Evaluates a pool-backed single-row expression callback, retrying on pending sequences,
 * deferred initPlans (when `resolveInitPlan` is provided), and `ExpressionMemoryError`
 * by growing `pool` under `grant`.
 */
export async function evalPoolWithRetry<T>(
  options: {
    readonly label: string;
    readonly signal: AbortSignal;
    readonly arena: OutputArena;
    readonly pool: Pool;
    readonly grant: Grant;
    readonly host?: RowExpressionHost | undefined;
    readonly resolveInitPlan?: ((slot: number) => Promise<void>) | undefined;
  },
  run: () => Promise<T> | T,
): Promise<T> {
  const { label, signal, arena, pool, grant, host, resolveInitPlan } = options;
  const guard = retryGuard(label);
  let need = 0;
  let resolvedSlots: Set<number> | null = null;
  for (;;) {
    signal.throwIfAborted();
    try {
      return await run();
    } catch (error) {
      arena.retireVarlen();
      if (error instanceof DeferredInitPlanError && resolveInitPlan !== undefined) {
        if (resolvedSlots?.has(error.slot) === true) {
          throw new Error(
            `DeferredInitPlanError rethrown after resolving slot ${String(error.slot)}`,
            { cause: error },
          );
        }
        (resolvedSlots ??= new Set()).add(error.slot);
        await resolveInitPlan(error.slot);
        continue;
      }
      if (error instanceof PendingSequenceError) {
        await error.wait;
        continue;
      }
      if (!(error instanceof ExpressionMemoryError)) throw error;
      const denied = Math.max(error.bytes, host?.consumeDenied() ?? 0);
      need = Math.max(need + Math.max(65536, denied), pool.room + denied);
      guard.round(need);
      await ensurePoolRoom(pool, grant, need, signal, host?.onRefuse);
    }
  }
}

/**
 * The charge of buffers an operator returns before one of its calls ends: its grant, and where that
 * is full the step it was admitted with (`ReservedGrant.progress`). The grant counts what its step
 * lent and takes that back first, so others may allocate and free from it at the same time.
 */
export class StepCharge implements ByteCharge {
  readonly #grant: Grant;
  readonly #step: ByteCharge | null;
  constructor(grant: Grant) {
    this.#grant = grant;
    this.#step = grant instanceof ReservedGrant ? (grant.progress?.budget ?? null) : null;
  }
  allocate(bytes: number): boolean {
    return this.#grant.allocate(bytes) || this.lend(bytes);
  }
  /** Room of the step alone. */
  lend(bytes: number): boolean {
    return this.#step?.allocate(bytes) === true;
  }
  free(bytes: number): void {
    this.#grant.free(bytes);
  }
}

/** Synchronous growth helper for a `Grant`-backed arena. */
export function grantGrow(grant: Grant): (bytes: number) => boolean {
  return (bytes: number) => {
    const free = allocatableFree(grant);
    if (bytes <= free) return false;
    return grant.tryGrow(bytes - free);
  };
}

const rowHosts = new WeakMap<OutputArena, RowExpressionHost>();

/** Returns the `RowExpressionHost` installed on `arena`, if any. */
export function rowExpressionHostOf(arena: OutputArena): RowExpressionHost | undefined {
  return rowHosts.get(arena);
}

/**
 * The charge of an arena whose steps grow a grant of their own: what `base` refuses is taken there.
 * Without it such a step would ask again and again for room that its output can never use.
 */
export class KeyStepCharge implements ByteCharge {
  #grant: Grant | null = null;
  #base = 0;
  #own = 0;
  constructor(readonly base: ByteCharge) {}

  useGrant(grant: Grant): void {
    this.#grant = grant;
  }

  get allocated(): number {
    return this.#base + (this.#grant?.allocated ?? 0);
  }

  allocate(bytes: number): boolean {
    if (this.base.allocate(bytes)) {
      this.#base += bytes;
      return true;
    }
    if (this.#grant?.allocate(bytes) !== true) return false;
    this.#own += bytes;
    return true;
  }

  /** The step's grant first: its loan is repaid when the step ends. */
  free(bytes: number): void {
    const own = Math.min(bytes, this.#own);
    if (own > 0) this.#grant?.free(own);
    this.#own -= own;
    if (bytes > own) this.base.free(bytes - own);
    this.#base -= bytes - own;
  }
}

/** Returns the existing `RowExpressionHost` on `arena`, or installs a new one. */
export function ensureRowExpressionHost(
  arena: OutputArena,
  options: RowExpressionHostOptions = {},
): RowExpressionHost {
  const existing = rowHosts.get(arena);
  if (existing !== undefined) return existing;
  const created = new RowExpressionHost(arena, options);
  rowHosts.set(arena, created);
  return created;
}

export class RowExpressionHost implements JsonHost {
  readonly slice: Slice;
  readonly #arena: OutputArena;
  readonly #options: RowExpressionHostOptions;
  readonly #nodes: SlicedEvalNode[] = [];
  readonly #dependencies = new Map<SlicedEvalNode, Set<SlicedEvalNode>>();
  readonly #users = new Map<SlicedEvalNode, number>();
  readonly #requests = new Map<SlicedEvalNode, RowRequest>();
  readonly #completed = new Map<SlicedEvalNode, number>();
  readonly #values = new Map<SlicedEvalNode, Vector>();
  readonly #valueRows = new Map<SlicedEvalNode, SelectionSnapshot>();
  readonly #stack: SlicedEvalNode[] = [];
  #epoch = 0;
  #asyncMode = false;
  #suspendable = false;
  #rowBytes = 0;
  #denied = 0;
  #variableCharge: ByteCharge;
  #variableGrow: ((bytes: number) => boolean) | undefined;
  #step: StepCharge | null = null;

  constructor(arena: OutputArena, options: RowExpressionHostOptions = {}) {
    this.slice = new Slice(YIELD_INTERVAL_MS);
    this.#arena = arena;
    this.#options = options;
    this.#variableCharge = arena.charge;
    this.#variableGrow = options.grow;
    arena.take(512);
    installJsonHost(arena, this);
    rowHosts.set(arena, this);
    arena.onVarlenRetire(() => this.retire());
  }

  get volatileEpoch(): number {
    return this.#suspendable || this.#asyncMode ? this.#epoch : 0;
  }

  /** Redirects variable-expression buffer charges to a dedicated grant (must be called while `#rowBytes === 0`). */
  useVariableGrant(grant: Grant): void {
    if (this.#rowBytes !== 0)
      throw new Error("Cannot switch variable grant while buffers are live");
    this.#variableCharge = grant;
    this.#variableGrow = grantGrow(grant);
  }

  /**
   * Allows a strictly synchronous host (such as a join predicate whose buffers are always retired
   * in a synchronous `finally` before returning) to fall back to the operator's step room.
   */
  useStep(step: StepCharge): void {
    if (this.#rowBytes !== 0)
      throw new Error("Cannot switch progress fallback while buffers are live");
    this.#step = step;
  }

  get onRefuse(): ((missing: number, available: number) => never) | undefined {
    return this.#options.onRefuse;
  }

  get nodeCount(): number {
    return this.#nodes.length;
  }

  get usedBytes(): number {
    return this.#rowBytes;
  }

  check(): void {
    this.#options.signal?.throwIfAborted();
    this.#options.check?.();
  }

  /** Room the grant has or can get now, without the step reserve; no refusal is recorded. */
  tryTakeBytes(bytes: number): boolean {
    if (
      !this.#variableCharge.allocate(bytes) &&
      !(this.#variableGrow?.(bytes) === true && this.#variableCharge.allocate(bytes))
    )
      return false;
    this.#rowBytes += bytes;
    return true;
  }

  takeBytes(bytes: number): boolean {
    if (this.tryTakeBytes(bytes)) return true;
    if (this.#step?.lend(bytes) === true) {
      this.#rowBytes += bytes;
      return true;
    }
    this.#denied = Math.max(this.#denied, this.#rowBytes + bytes);
    return false;
  }

  freeBytes(bytes: number): void {
    if (bytes < 0 || bytes > this.#rowBytes) throw new Error("Row expression byte underflow");
    this.#rowBytes -= bytes;
    (this.#step ?? this.#variableCharge).free(bytes);
  }

  /** Peak row-variable bytes required by the last denied allocation, then resets the counter. */
  consumeDenied(): number {
    const need = this.#denied;
    this.#denied = 0;
    return need;
  }

  memory(node: SlicedEvalNode): JsonMemory {
    this.#arena.take(256);
    this.#nodes.push(node);
    this.#dependencies.set(node, new Set());
    this.#users.set(node, 0);
    this.#requests.set(node, new RowRequest(node));
    return new RowMemory(this);
  }

  inputsConsumed(node: SlicedEvalNode): void {
    const dependencies = this.#dependencies.get(node);
    if (!dependencies || dependencies.size === 0) return;
    for (const child of dependencies) {
      const users = (this.#users.get(child) ?? 0) - 1;
      if (users < 0) throw new Error("Row expression dependency underflow");
      this.#users.set(child, users);
      if (users === 0) {
        child.reset();
        this.#completed.delete(child);
        this.#values.delete(child);
        this.#valueRows.delete(child);
      }
    }
    dependencies.clear();
  }

  get replaying(): boolean {
    return this.#asyncMode;
  }

  evaluate(node: SlicedEvalNode, batch: Batch, rows: Selection | null): Vector {
    if (this.#completed.get(node) === this.#epoch) {
      if (sameSelection(this.#valueRows.get(node), rows)) {
        const value = this.#values.get(node);
        if (value === undefined) throw new Error("Missing row expression value");
        return value;
      }
      // Same node re-entered in this epoch with a different selection: discard stale rows.
      node.reset();
      this.#completed.delete(node);
      this.#values.delete(node);
      this.#valueRows.delete(node);
    }
    if (this.#asyncMode) {
      const request = this.#requests.get(node);
      if (request === undefined) throw new Error("Unregistered row expression kernel");
      request.batch = batch;
      request.rows = cloneSelection(rows);
      request.job = null;
      throw request;
    }
    this.check();
    const parent = this.#stack[this.#stack.length - 1];
    if (parent !== undefined) {
      const dependencies = this.#dependencies.get(parent);
      if (dependencies && !dependencies.has(node)) {
        dependencies.add(node);
        this.#users.set(node, (this.#users.get(node) ?? 0) + 1);
      }
    }
    this.#stack.push(node);
    const evalRows = this.#suspendable ? cloneSelection(rows) : rows;
    const job = node.run(batch, evalRows);
    let suspended = false;
    try {
      let step: IteratorResult<void | Promise<void>, Vector> = job.next();
      if (!step.done && this.#suspendable) {
        const request = this.#requests.get(node);
        if (request === undefined) throw new Error("Unregistered row expression kernel");
        request.batch = batch;
        request.rows = evalRows;
        request.job = job;
        suspended = true;
        throw request;
      }
      while (!step.done) {
        this.check();
        step = job.next();
      }
      if (this.#suspendable) {
        this.#completed.set(node, this.#epoch);
        this.#values.set(node, step.value);
        // `evalRows` was already freshly cloned above (or is `null`), so keep it directly.
        this.#valueRows.set(node, evalRows ?? ALL_ROWS_SNAPSHOT);
      }
      return step.value;
    } catch (error) {
      if (error instanceof RowRequest) {
        if (!suspended) {
          node.discard(job);
          node.reset();
        }
        suspended = true;
        throw error;
      }
      node.discard(job);
      node.reset();
      throw error;
    } finally {
      this.#stack.pop();
      if (!suspended) this.inputsConsumed(node);
    }
  }

  /**
   * Begins a suspendable epoch without allocating a closure; pair with `endSuspendable(prev)`
   * in a `finally` block.
   */
  beginSuspendable(): boolean {
    this.check();
    this.#epoch++;
    const previous = this.#suspendable;
    this.#suspendable = true;
    return previous;
  }

  endSuspendable(previous: boolean): void {
    this.#suspendable = previous;
  }

  /** Finishes a suspended `RowRequest` cooperatively and completes `fn` in async mode. */
  async resumeAsync<T>(suspended: RowRequest, fn: () => T): Promise<T> {
    const previous = this.#asyncMode;
    this.#asyncMode = true;
    try {
      const job = suspended.job;
      suspended.job = null;
      if (job !== null) {
        try {
          await yieldTask();
          afterYield(this.slice.clock);
          this.check();
          const value = await runSliced(job, this.slice, () => this.check());
          this.#completed.set(suspended.node, this.#epoch);
          this.#values.set(suspended.node, value);
          this.#valueRows.set(suspended.node, suspended.rows ?? ALL_ROWS_SNAPSHOT);
        } catch (error) {
          suspended.node.discard(job);
          suspended.node.reset();
          throw error;
        } finally {
          this.inputsConsumed(suspended.node);
        }
      } else {
        await this.#computeAsync(suspended);
      }
      return await this.#replayAsync(fn);
    } finally {
      this.#asyncMode = previous;
    }
  }

  async #replayAsync<T>(fn: () => T): Promise<T> {
    const maxReplays = Math.max(16, this.#nodes.length * 4);
    for (let replays = 0; ; replays++) {
      this.check();
      try {
        return fn();
      } catch (error) {
        if (!(error instanceof RowRequest)) throw error;
        if (replays >= maxReplays) {
          throw new Error("Row expression replay did not converge (non-deterministic selection)", {
            cause: error,
          });
        }
        await this.#computeAsync(error);
      }
    }
  }

  async #computeAsync(request: RowRequest): Promise<void> {
    try {
      for (;;) {
        this.check();
        if (this.slice.due()) {
          await yieldTask();
          afterYield(this.slice.clock);
          this.check();
        }
        try {
          const job = request.node.run(request.batch, request.rows);
          let value: Vector;
          try {
            value = await runSliced(job, this.slice, () => this.check());
          } catch (error) {
            request.node.discard(job);
            request.node.reset();
            throw error;
          }
          this.#completed.set(request.node, this.#epoch);
          this.#values.set(request.node, value);
          this.#valueRows.set(request.node, request.rows ?? ALL_ROWS_SNAPSHOT);
          return;
        } catch (error) {
          if (!(error instanceof RowRequest)) throw error;
          const dependencies = this.#dependencies.get(request.node);
          if (!dependencies)
            throw new Error("Missing row expression dependency owner", { cause: error });
          if (!dependencies.has(error.node)) {
            dependencies.add(error.node);
            this.#users.set(error.node, (this.#users.get(error.node) ?? 0) + 1);
          }
          await this.#computeAsync(error);
        }
      }
    } finally {
      this.inputsConsumed(request.node);
    }
  }

  /** Evaluates `fn` with cooperative slicing for every variable expression it triggers. */
  async evalAsync<T>(fn: () => T): Promise<T> {
    this.check();
    if (this.#nodes.length === 0) return fn();
    this.#epoch++;
    return this.continueAsync(fn);
  }

  /**
   * Continues evaluating `fn` in async mode within the current epoch (for init-plan or sequence
   * retries on the same batch after `evalOrSuspend` already started the epoch, so volatile
   * scalar kernels memoized in that epoch are not re-invoked).
   */
  async continueAsync<T>(fn: () => T): Promise<T> {
    this.check();
    if (this.#nodes.length === 0) return fn();
    const previous = this.#asyncMode;
    this.#asyncMode = true;
    try {
      return await this.#replayAsync(fn);
    } finally {
      this.#asyncMode = previous;
    }
  }

  /** Frees every live variable buffer owned by kernels on this host. */
  retire(): void {
    this.#completed.clear();
    this.#values.clear();
    this.#valueRows.clear();
    for (const dependencies of this.#dependencies.values()) dependencies.clear();
    for (const node of this.#nodes) {
      const request = this.#requests.get(node);
      if (request !== undefined) {
        request.rows = null;
        if (request.job !== null) {
          const job = request.job;
          request.job = null;
          node.discard(job);
        }
      }
      this.#users.set(node, 0);
      node.reset();
    }
  }
}
