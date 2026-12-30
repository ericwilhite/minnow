/**
 * WITH RECURSIVE: the non-recursive term's rows, then the recursive term over each level's rows
 * until a level is empty (PostgreSQL's working-table iteration).
 *
 * ## Plan
 * The recursive term (`rel.step`) is an ordinary plan over one `workTableScan` leaf, compiled by
 * the ordinary recipes (exec/plan.ts). `recursiveStep` classifies it:
 * - **Streaming**: from the work table to the step's output there are only projections, filters
 *   and hash joins probed by the work rows. The step's operators are built once. The scan drives
 *   every level through them, so a level costs its own rows: the build sides are read once, and
 *   a chain of one-row levels allocates nothing per level.
 * - **Repeated**: the work rows also reach an operator that needs a whole input (a correlated
 *   subquery's groups, DISTINCT, a window, a set operation). The step runs once per level. A hash
 *   join whose build side does not read the work table still keeps its table for every level.
 *
 * A join that spilled its build side holds back probe rows for the spilled partitions. At the end
 * of a level each such join delivers them (`HashJoin.finishRound`), nearest the scan first, before
 * the next level starts.
 *
 * ## Rows
 * Each level is copied to a work queue (exec/work-queue.ts) and passed on at once, so a consumer
 * that stops (LIMIT) ends an endless recursion. `UNION` keeps only rows not seen before
 * (exec/row-set.ts), which also ends a cyclic one.
 */
import type { MaybePromise } from "../access/key-index.js";
import type { Rel } from "../ir/ir.js";
import { samePhysicalType } from "../types.js";
import type { Batch } from "../vector/vector.js";
import { BATCH_ROWS } from "../vector/vector.js";
import { UnsupportedPlanError } from "./errors.js";
import { afterYield, isPromise, yieldTask, YIELD_INTERVAL_MS, type Operator } from "./pipeline.js";
import type { RowSet } from "./row-set.js";
import { Slice } from "./slices.js";
import type { WorkQueue } from "./work-queue.js";

type RecursiveRel = Extract<Rel, { op: "recursive" }>;
type JoinRel = Extract<Rel, { op: "join" }>;

/** Direct relational child nodes of `rel`. */
export function childrenOf(rel: Rel): readonly Rel[] {
  return rel.op === "recursive"
    ? [rel.base, rel.step]
    : rel.op === "apply"
      ? [rel.outer, rel.inner]
      : "left" in rel
        ? [rel.left, rel.right]
        : "inputs" in rel
          ? rel.inputs
          : "input" in rel
            ? [rel.input]
            : [];
}

/** Whether `rel` reads work table `workTable`. */
function readsWorkTable(rel: Rel, workTable: number): boolean {
  return (
    (rel.op === "workTableScan" && rel.workTable === workTable) ||
    childrenOf(rel).some((input) => readsWorkTable(input, workTable))
  );
}

/** Whether a recursion in `rel` carries values without a fixed width from level to level. */
export function recursesOverWideValues(rel: Rel): boolean {
  return (
    (rel.op === "recursive" &&
      rel.output.some(({ type }) => ["text", "bytes", "json", "array"].includes(type.kind))) ||
    childrenOf(rel).some(recursesOverWideValues)
  );
}

/** The joins whose build side can stay for the whole recursion: they probe with work rows. */
const keepsBuild = (rel: JoinRel): boolean => rel.kind !== "right" && rel.kind !== "full";

export interface RecursiveStep {
  readonly streaming: boolean;
  /** Joins that build once, and are probed by every level. */
  readonly keptJoins: ReadonlySet<number>;
}

export function recursiveStep(rel: RecursiveRel): RecursiveStep {
  if (readsWorkTable(rel.base, rel.workTable))
    throw new UnsupportedPlanError("a non-recursive term that reads its own work table", {
      construct: "recursive",
    });
  for (const side of [rel.base, rel.step])
    if (
      side.output.length !== rel.output.length ||
      side.output.some((col, i) => !samePhysicalType(col.type, rel.output[i]?.type ?? col.type))
    )
      throw new TypeError("Recursive work-table types differ");
  const keptJoins = new Set<number>();
  const visit = (node: Rel): void => {
    if (!readsWorkTable(node, rel.workTable)) return;
    // Its joins are kept, or not, by the inner recursion.
    if (node.op === "recursive") return;
    if (node.op === "join" && keepsBuild(node) && !readsWorkTable(node.right, rel.workTable))
      keptJoins.add(node.id);
    for (const input of childrenOf(node)) visit(input);
  };
  visit(rel.step);
  let node = rel.step;
  for (;;) {
    if (node.op === "project" || node.op === "filter") node = node.input;
    else if (node.op === "join" && keptJoins.has(node.id)) node = node.left;
    else break;
  }
  return { streaming: node.op === "workTableScan" && node.workTable === rel.workTable, keptJoins };
}

/** A sink whose target changes with every level; the end of a level never reaches it. */
export function relay(): { readonly sink: Operator; readonly to: (next: Operator | null) => void } {
  let target: Operator | null = null;
  const current = (): Operator => {
    if (target === null) throw new TypeError("A kept join has no level to write to");
    return target;
  };
  return {
    sink: {
      push: (batch, transfer) => current().push(batch, transfer),
      ready: () => current().ready(),
      finish: () => undefined,
      abort: (reason) => {
        target?.abort(reason);
      },
    },
    to: (next) => {
      target = next;
    },
  };
}

interface RecursionContext {
  readonly streaming: boolean;
  readonly queues: readonly [WorkQueue, WorkQueue];
  /** UNION without ALL. */
  readonly seen: RowSet | null;
  readonly signal: AbortSignal;
  readonly stopped: () => boolean;
  readonly rowsNeeded?: () => number;
}

export class Recursion {
  /** The non-recursive term's sink. */
  readonly base: Operator;
  /** The recursive term's sink: its end is the end of a level, not of the output. */
  readonly step: Operator;
  readonly #selected = new Uint16Array(BATCH_ROWS);
  readonly #slice = new Slice(YIELD_INTERVAL_MS);
  readonly #rounds: Array<() => MaybePromise<void>> = [];
  #current: WorkQueue;
  #next: WorkQueue;
  #pending: Promise<void> | null = null;
  #aborted = false;
  #reason: unknown;
  #spilledLevels = 0;
  levels = 0;

  constructor(
    readonly context: RecursionContext,
    readonly downstream: Operator,
  ) {
    [this.#current, this.#next] = context.queues;
    this.base = this.#sink(() => this.#current);
    this.step = this.#sink(() => this.#next);
  }

  /** Bytes of `Recursion`'s own buffers. */
  static readonly BYTES = BATCH_ROWS * 2 + 4096;

  #sink(queue: () => WorkQueue): Operator {
    return {
      push: (batch, transfer) => {
        let accepted: MaybePromise<void>;
        try {
          accepted = this.#accept(batch, queue());
        } catch (error) {
          transfer?.release();
          throw error;
        }
        if (!isPromise(accepted)) {
          transfer?.release();
          return "ready";
        }
        this.#pending = accepted.finally(() => transfer?.release());
        return "blocked";
      },
      ready: () => {
        const pending = this.#pending ?? Promise.resolve();
        this.#pending = null;
        return pending;
      },
      finish: () => undefined,
      abort: (reason) => {
        this.abort(reason);
      },
    };
  }

  check(): void {
    this.context.signal.throwIfAborted();
    if (this.#aborted) throw this.#reason;
  }

  pace(): Promise<void> | null {
    this.check();
    return this.#slice.due()
      ? yieldTask().then(() => {
          afterYield(this.#slice.clock);
          this.check();
        })
      : null;
  }

  #accept(batch: Batch, queue: WorkQueue): MaybePromise<void> {
    this.check();
    if (this.context.stopped()) return;
    const { seen } = this.context;
    const fresh = seen === null ? batch : seen.add(batch);
    if (isPromise(fresh)) return fresh.then((rows) => this.#keep(rows, queue));
    return this.#keep(fresh, queue);
  }

  #keep(batch: Batch | null, queue: WorkQueue): MaybePromise<void> {
    if (batch === null || (batch.selection?.count ?? batch.length) === 0) return;
    const kept = queue.append(batch);
    if (isPromise(kept)) return kept.then(() => this.#emit(batch));
    return this.#emit(batch);
  }

  #emit(batch: Batch): MaybePromise<void> {
    this.check();
    if (this.downstream.push(batch) === "ready") return;
    return this.downstream.ready().then(() => {
      this.check();
    });
  }

  /** A kept join joins the step: `round` delivers the rows it holds back at a level's end. */
  onRound(round: () => MaybePromise<void>): void {
    this.#rounds.push(round);
  }

  /** Runs the levels. `step` runs the recursive term once: all levels of it when streaming. */
  async run(step: () => MaybePromise<void>): Promise<void> {
    if (this.context.streaming) {
      await step();
      return;
    }
    while (!this.ended()) {
      const paced = this.pace();
      if (paced !== null) await paced;
      await step();
      const swapped = this.#swap();
      if (isPromise(swapped)) await swapped;
    }
  }

  /** Whether no further level runs. */
  ended(): boolean {
    this.check();
    return this.#current.rows === 0 || this.context.stopped();
  }

  /** The step's work table scan. */
  async scan(sink: Operator): Promise<void> {
    if (!this.context.streaming) {
      await this.#level(sink);
      await sink.finish();
      return;
    }
    while (!this.ended()) {
      const paced = this.pace();
      if (paced !== null) await paced;
      const level = this.#level(sink);
      if (isPromise(level)) await level;
      // Later joins registered after the joins they feed: nearest the scan first.
      for (let k = this.#rounds.length - 1; k >= 0; k--) {
        const round = this.#rounds[k]?.();
        if (isPromise(round)) await round;
      }
      const swapped = this.#swap();
      if (isPromise(swapped)) await swapped;
    }
    await sink.finish();
  }

  #level(sink: Operator): MaybePromise<void> {
    if (this.#current.spilled) this.#spilledLevels++;
    return this.#current.each((batch) => this.#push(sink, batch, 0));
  }

  /** A batch of work rows, in slices no larger than the consumer still needs. */
  #push(sink: Operator, batch: Batch, from: number): MaybePromise<boolean> {
    const { stopped, rowsNeeded } = this.context;
    let at = from;
    while (at < batch.length) {
      if (stopped()) return false;
      const paced = this.pace();
      if (paced !== null) {
        const resume = at;
        return paced.then(() => this.#push(sink, batch, resume));
      }
      const count = Math.min(batch.length - at, Math.max(1, rowsNeeded?.() ?? BATCH_ROWS));
      let slice = batch;
      if (count < batch.length) {
        const rows = this.#selected;
        for (let i = 0; i < count; i++) rows[i] = at + i;
        slice = { ...batch, selection: { rows, count } };
      }
      at += count;
      if (sink.push(slice) === "blocked") {
        const resume = at;
        return sink.ready().then(() => this.#push(sink, batch, resume));
      }
    }
    return !stopped();
  }

  /** The next level becomes the current one. */
  #swap(): MaybePromise<void> {
    const done = this.#current;
    this.#current = this.#next;
    this.#next = done;
    this.levels++;
    return done.reset();
  }

  abort(reason: unknown): void {
    if (this.#aborted) return;
    this.#aborted = true;
    this.#reason = reason;
    this.downstream.abort(reason);
  }

  get profile(): { spilledBytes: number; spillPasses: number } {
    const [a, b] = this.context.queues;
    return { spilledBytes: a.spilledBytes + b.spilledBytes, spillPasses: this.#spilledLevels };
  }
}
