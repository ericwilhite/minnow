/**
 * Either-or joins: hashed lookups over a hash join's build rows, one per arm, for ON conditions
 * that are an OR of equalities (`a.phone = b.phone OR a.email = b.email`).
 *
 * Such a condition gives the join no key, so its walk compares every probe row with every build
 * row (of its key, where it has another). The index groups the build rows by each arm's operands
 * instead: a probe row's candidates are the rows of its group in each arm.
 *
 * ## Correctness
 * - The index only narrows. A pair that meets no arm's equalities cannot satisfy the condition;
 *   the join evaluates the whole condition over the pairs offered here. Lowering has checked that
 *   no error is lost with the others (`JoinRel.either`, ir.ts).
 * - Each pair is offered once: by the first arm whose hashes agree. An arm passes over a pair that
 *   an earlier one has offered.
 * - Rows are compared by hash. Equal values hash alike; different values that do only add a pair
 *   for the condition to refuse. NULL equals nothing and has no group.
 *
 * An operand that fails (an overflow, a lazy subquery) stops the index, not the query: PostgreSQL
 * may never evaluate it, so the pair-by-pair condition decides.
 */
import { xxHash32 } from "../hash/xxhash32.js";
import type { ScalarExpr } from "../ir/ir.js";
import { joinEitherShape } from "../ir/join-either.js";
import type { ByteCharge } from "../vector/varlen.js";
import { BATCH_ROWS, type Batch, type Selection, type Vector } from "../vector/vector.js";
import { flatOf, validAt } from "./kernels/vectors.js";
import { fmix32 } from "./join-keys.js";
import { compileOperand, decode, type RangeBuild, type RangeOperand } from "./join-range.js";
import { SLICE_ROWS, type Slice, type SlicedJob } from "./slices.js";

export interface JoinEither {
  readonly arms: ReadonlyArray<
    ReadonlyArray<{ readonly probe: RangeOperand; readonly build: RangeOperand }>
  >;
}

/** The arms of a join condition over probe ++ build columns, operands compiled, or null. */
export function joinEitherOf(
  condition: ScalarExpr,
  left: number,
  compile: (expr: ScalarExpr) => {
    evaluate(batch: Batch, selection: Selection | null): Vector;
  },
): JoinEither | null {
  const shape = joinEitherShape(condition, left);
  if (shape === null) return null;
  const operand = (expr: ScalarExpr): RangeOperand => compileOperand(expr, left, compile);
  return {
    arms: shape.arms.map((arm) =>
      arm.map(({ probe, build }) => ({ probe: operand(probe), build: operand(build) })),
    ),
  };
}

/** Bytes hashed at each end of a value, with its length: a bounded step tells most values apart. */
const HASHED_BYTES = 64;
const NUMBERS = new Float64Array(BATCH_ROWS);
const WORDS = new Int32Array(2);
const DOUBLE = new Float64Array(WORDS.buffer);

/* eslint-disable @typescript-eslint/non-nullable-type-assertion-style */

/** Mixes the hash of `vector`'s value at each row into `out[at + k]`; 0 stands for NULL. */
function mix(
  vector: Vector,
  rows: ArrayLike<number> | null,
  count: number,
  out: Int32Array,
  at: number,
): void {
  const flat = flatOf(vector);
  const data = flat.data;
  const put = (k: number, hash: number): void => {
    const slot = at + k;
    const before = out[slot] as number;
    out[slot] = before === 0 ? 0 : fmix32(Math.imul(before, 31) ^ hash) || 1;
  };
  if (data.layout !== "varlen" && data.layout !== "fixed16" && data.layout !== "bool") {
    decode(vector, rows, count, NUMBERS, 0);
    for (let k = 0; k < count; k++) {
      const value = NUMBERS[k] as number;
      if (value !== value) out[at + k] = 0;
      else {
        DOUBLE[0] = value;
        put(k, (WORDS[0] as number) ^ Math.imul(WORDS[1] as number, 0x9e37_79b1));
      }
    }
    return;
  }
  const outer = vector.form === "dictionary" ? vector.validity : null;
  for (let k = 0; k < count; k++) {
    const row = rows === null ? k : (rows[k] as number);
    const s =
      vector.form === "flat" ? row : vector.form === "constant" ? 0 : (vector.codes[row] as number);
    if (!validAt(outer, row) || !validAt(flat.validity, s)) out[at + k] = 0;
    else if (data.layout === "bool") put(k, data.values[s] as number);
    else if (data.layout === "fixed16") put(k, xxHash32(data.bytes, 0, 16 * s, 16 * s + 16));
    else {
      const from = data.offsets[s] as number;
      const to = data.offsets[s + 1] as number;
      put(k, xxHash32(data.bytes, to - from, from, Math.min(to, from + HASHED_BYTES)));
      if (to - from > HASHED_BYTES) put(k, xxHash32(data.bytes, 0, to - HASHED_BYTES, to));
    }
  }
}

/** Where an `EitherIndex.offer` call stopped: the probe key, its arm and place in that group. */
export interface EitherCursor {
  pk: number;
  arm: number;
  /** Next position in the arm's group, or -1 before it. */
  pos: number;
  /** Candidates looked at. */
  looked: number;
}

/** Test observation of indexes built and of the pairs each call offers; null in production. */
let observer: ((event: "built" | "offered", pairs: number) => void) | null = null;

/** Test-only: reports each index built and the pairs offered, until reset with null. */
export function observeEitherJoins(next: typeof observer): void {
  observer = next;
}

/** The arms' groups of one join table's build rows. */
export class EitherIndex {
  readonly #probes: Int32Array;
  readonly #armPos: Int32Array | null;
  readonly #armEnd: Int32Array | null;

  private constructor(
    readonly either: JoinEither,
    readonly rows: number,
    /** `hashes[a * rows + r]`: build row `r`'s hash in arm `a`, 0 for NULL. */
    readonly hashes: Int32Array,
    /** Build rows by arm and hash bucket: a bucket's rows in build order. */
    readonly members: Int32Array,
    /** `start[a * (mask + 2) + b] … start[… + 1]`: bucket `b` of arm `a` in `members`. */
    readonly start: Int32Array,
    readonly mask: number,
    /** Each build row's chain (its first row + 1), or null: all rows are one chain. */
    readonly chains: Int32Array | null,
    readonly bytes: number,
    readonly oldestFirst: boolean,
  ) {
    this.#probes = new Int32Array(either.arms.length * BATCH_ROWS);
    this.#armPos = oldestFirst ? new Int32Array(either.arms.length) : null;
    this.#armEnd = oldestFirst ? new Int32Array(either.arms.length) : null;
  }

  /** Builds the index in slices; null when the charge refuses its bytes. The caller frees `bytes`. */
  static *buildJob(
    either: JoinEither,
    build: RangeBuild,
    charge: ByteCharge,
    slice: Slice,
    oldestFirst = false,
  ): SlicedJob<EitherIndex | null> {
    const { rows, next } = build;
    const arms = either.arms.length;
    let buckets = 1;
    while (buckets < rows) buckets *= 2;
    const mask = buckets - 1;
    const orderBytes = oldestFirst ? 8 * arms : 0;
    const bytes = 4 * arms * (2 * rows + buckets + 1 + BATCH_ROWS) + 4 * rows + orderBytes;
    if (!charge.allocate(bytes)) return null;
    let kept = false;
    try {
      const hashes = new Int32Array(arms * rows).fill(1);
      for (let chunk = 0; chunk < build.chunkCount; chunk++) {
        const first = chunk * build.chunkRows;
        const count = Math.min(build.chunkRows, rows - first);
        const column = (c: number): Vector => build.chunkVector(c, chunk);
        for (const [a, arm] of either.arms.entries())
          for (const { build: operand } of arm) {
            const vector = operand(column, count, null);
            for (let from = 0; from < count; from += BATCH_ROWS) {
              const size = Math.min(BATCH_ROWS, count - from);
              const ids = from === 0 && size === count ? null : span(from, size);
              mix(vector, ids, size, hashes, a * rows + first + from);
              if (slice.due()) yield;
            }
          }
      }
      const start = new Int32Array(arms * (buckets + 1));
      const members = new Int32Array(arms * rows);
      let at = 0;
      for (let a = 0; a < arms; a++) {
        const base = a * (buckets + 1);
        const own = a * rows;
        for (let from = 0; from < rows; from += SLICE_ROWS) {
          const to = Math.min(rows, from + SLICE_ROWS);
          for (let r = from; r < to; r++) {
            const hash = hashes[own + r] as number;
            if (hash !== 0)
              start[base + (hash & mask)] = (start[base + (hash & mask)] as number) + 1;
          }
          if (slice.due()) yield;
        }
        // Bucket ends, which filling from the last row moves back to the starts.
        for (let b = 0; b < buckets; b++) {
          at += start[base + b] as number;
          start[base + b] = at;
          if ((b & (SLICE_ROWS - 1)) === 0 && slice.due()) yield;
        }
        start[base + buckets] = at;
        for (let r = rows - 1; r >= 0; r--) {
          const hash = hashes[own + r] as number;
          if (hash !== 0) {
            const slot = (start[base + (hash & mask)] as number) - 1;
            start[base + (hash & mask)] = slot;
            members[slot] = r;
          }
          if ((r & (SLICE_ROWS - 1)) === 0 && slice.due()) yield;
        }
      }
      // Each row's chain, from its first row; a single chain needs no test.
      const chains = new Int32Array(rows);
      for (let r = 0; r < rows; r++) {
        const link = next[r] as number;
        if (link !== 0) chains[link - 1] = -1;
      }
      if (slice.due()) yield;
      let count = 0;
      for (let r = 0, work = 0; r < rows; r++) {
        if (chains[r] !== 0) continue;
        count++;
        for (let link = r + 1; link !== 0; link = next[link - 1] as number) {
          chains[link - 1] = r + 1;
          if ((++work & (SLICE_ROWS - 1)) === 0 && slice.due()) yield;
        }
      }
      kept = true;
      observer?.("built", 0);
      return new EitherIndex(
        either,
        rows,
        hashes,
        members,
        start,
        mask,
        count > 1 ? chains : null,
        bytes,
        oldestFirst,
      );
    } finally {
      if (!kept) charge.free(bytes);
    }
  }

  /** Hashes the arms' operands of `count` probe keys. */
  locate(batch: Batch, selection: Selection | null, count: number): void {
    const probes = this.#probes;
    const rows = selection === null ? null : selection.rows;
    const column = (c: number): Vector => batch.columns[c] as Vector;
    probes.fill(1);
    for (const [a, arm] of this.either.arms.entries())
      for (const { probe } of arm)
        mix(probe(column, batch.length, selection), rows, count, probes, a * BATCH_ROWS);
  }

  /**
   * Writes the candidates of probe key `at.pk` from the cursor on into `out[n …]`, at most to
   * `limit`, and looks at about `budget` build rows. Returns the new `n`; `at.arm` is the number
   * of arms once the key has no more.
   */
  offer(
    at: EitherCursor,
    head: number,
    out: Int32Array | Uint32Array,
    n: number,
    limit: number,
    budget: number,
  ): number {
    if (this.oldestFirst) return this.#offerOrdered(at, head, out, n, limit, budget);
    const { hashes, members, start, mask, chains, rows } = this;
    const probes = this.#probes;
    const arms = this.either.arms.length;
    const { pk } = at;
    const first = n;
    if (head === 0) at.arm = arms;
    for (; at.arm < arms && n < limit && at.looked < budget; at.arm++, at.pos = -1) {
      const { arm } = at;
      const hash = probes[arm * BATCH_ROWS + pk] as number;
      if (hash === 0) continue;
      const bucket = arm * (mask + 2) + (hash & mask);
      const end = start[bucket + 1] as number;
      let pos = at.pos < 0 ? (start[bucket] as number) : at.pos;
      const begin = pos;
      for (; pos < end && n < limit && pos - begin < budget; pos++) {
        const row = members[pos] as number;
        if (hashes[arm * rows + row] !== hash) continue;
        if (chains !== null && chains[row] !== head) continue;
        let earlier = 0;
        while (earlier < arm) {
          const other = probes[earlier * BATCH_ROWS + pk] as number;
          if (other !== 0 && other === hashes[earlier * rows + row]) break;
          earlier++;
        }
        if (earlier < arm) continue;
        out[n++] = row;
      }
      at.looked += pos - begin + 1;
      if (pos < end) {
        at.pos = pos;
        break;
      }
    }
    observer?.("offered", n - first);
    return n;
  }

  /** K-way merges the arms' ascending build-row buckets so candidates arrive in build order once each. */
  #offerOrdered(
    at: EitherCursor,
    head: number,
    out: Int32Array | Uint32Array,
    n: number,
    limit: number,
    budget: number,
  ): number {
    const { hashes, members, start, mask, chains, rows } = this;
    const probes = this.#probes;
    const armPos = this.#armPos;
    const armEnd = this.#armEnd;
    if (armPos === null || armEnd === null) throw new TypeError("Missing ordered arm cursors");
    const arms = this.either.arms.length;
    const { pk } = at;
    const first = n;
    if (head === 0) {
      at.arm = arms;
      at.pos = -1;
      at.looked++;
      return n;
    }
    if (at.pos < 0) {
      for (let a = 0; a < arms; a++) {
        const hash = probes[a * BATCH_ROWS + pk] as number;
        if (hash === 0) {
          armPos[a] = 0;
          armEnd[a] = 0;
        } else {
          const bucket = a * (mask + 2) + (hash & mask);
          armPos[a] = start[bucket] as number;
          armEnd[a] = start[bucket + 1] as number;
        }
      }
      at.pos = 0;
    }
    while (n < limit && at.looked < budget) {
      let minRow = 0x7fffffff;
      let stopped = false;
      for (let a = 0; a < arms; a++) {
        let pos = armPos[a] as number;
        const end = armEnd[a] as number;
        if (pos >= end) continue;
        const hash = probes[a * BATCH_ROWS + pk] as number;
        const own = a * rows;
        while (pos < end) {
          const row = members[pos] as number;
          if (hashes[own + row] === hash && (chains === null || chains[row] === head)) break;
          pos++;
          if (++at.looked >= budget) {
            stopped = true;
            break;
          }
        }
        armPos[a] = pos;
        if (stopped) break;
        if (pos < end) {
          const row = members[pos] as number;
          if (row < minRow) minRow = row;
        }
      }
      if (stopped) break;
      if (minRow === 0x7fffffff) {
        at.arm = arms;
        at.pos = -1;
        at.looked++;
        break;
      }
      out[n++] = minRow;
      at.looked++;
      for (let a = 0; a < arms; a++) {
        const pos = armPos[a] as number;
        if (pos < (armEnd[a] as number) && (members[pos] as number) === minRow) armPos[a] = pos + 1;
      }
    }
    observer?.("offered", n - first);
    return n;
  }
}

function span(from: number, count: number): Int32Array {
  const ids = new Int32Array(count);
  for (let k = 0; k < count; k++) ids[k] = from + k;
  return ids;
}
/* eslint-enable @typescript-eslint/non-nullable-type-assertion-style */
