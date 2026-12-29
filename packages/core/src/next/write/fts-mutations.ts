/** Reference-free WAL invalidations. First accepted keyed mutation invalidates append-only
 * acceleration permanently; repeated mutations while that history is pending are idempotent.
 * One prepaid shared commit cell installs all its table flags atomically without allocation.
 */
import type { ByteBudget } from "../storage/extents.js";
import { ParseBudgetError } from "../format/manifest-codec.js";
import { pauseIfDue } from "../task.js";
import type { FtsMutationEffect } from "./fts-undo.js";
export const FTS_MUTATION_BASE_BYTES = 512;
export const FTS_MUTATION_ENTRY_BYTES = 512;
export const FTS_MUTATION_COMMIT_BYTES = 512;
export interface FtsMutationCommit {
  state: "preparing" | "committed" | "cancelled";
  lsn: number;
  refs: number;
  owned: boolean;
  inUse: boolean;
}
interface Entry {
  readonly tableId: number;
  schemaVersion: number;
  commit: FtsMutationCommit | null;
  /** True once a checkpoint `pending()` walk has yielded this entry and may soon cover it. */
  read: boolean;
  previous: Entry | null;
  next: Entry | null;
}
export type FtsMutationSource = () => Iterable<FtsMutationEffect | null>;
export class FtsMutations {
  static create(budget: ByteBudget): FtsMutations {
    if (!budget.allocate(FTS_MUTATION_BASE_BYTES))
      throw new ParseBudgetError(FTS_MUTATION_BASE_BYTES);
    return new FtsMutations(budget);
  }
  readonly #entries = new Map<number, Entry>();
  #bytes = FTS_MUTATION_BASE_BYTES;
  #first: Entry | null = null;
  #last: Entry | null = null;
  #active: FtsMutationCommit | null = null;
  #covered = 0;
  #applied = 0;
  #closed = false;
  #readers = 0;
  #reclaiming: Promise<void> | null = null;
  private constructor(readonly budget: ByteBudget) {}
  get bytes(): number {
    return this.#bytes;
  }
  /**
   * The bytes beyond the base that `reclaim` cannot free now: the records of commits no
   * publication has covered yet (`covered`) or still preparing, and the commit cells they keep.
   * Only a publication covering them lets a reclaim free them. All of it while a preparation or a
   * checkpoint's walk runs, or once closed (`reclaim` frees nothing then).
   */
  get keptBytes(): number {
    // Closed, the base is freed too (`close`): nothing stays.
    const extra = Math.max(0, this.#bytes - FTS_MUTATION_BASE_BYTES);
    if (this.#active || this.#closed || this.#readers > 0) return extra;
    let reclaimable = 0;
    const freedRefs = new Map<FtsMutationCommit, number>();
    for (let e = this.#first; e !== null; e = e.next) {
      const c = e.commit;
      if (c && (c.state === "preparing" || (c.state === "committed" && c.lsn > this.#covered)))
        continue;
      reclaimable += FTS_MUTATION_ENTRY_BYTES;
      if (c) freedRefs.set(c, (freedRefs.get(c) ?? 0) + 1);
    }
    for (const [c, refs] of freedRefs)
      if (c.owned && !c.inUse && refs === c.refs) reclaimable += FTS_MUTATION_COMMIT_BYTES;
    return Math.max(0, extra - reclaimable);
  }
  get appliedLsn(): number {
    return this.#applied;
  }
  /** True when `tableId` already holds an unread, uncovered committed invalidation at `schemaVersion`. */
  hasActive(tableId: number, schemaVersion?: number): boolean {
    if (this.#closed || this.#active !== null || this.#readers > 0) return false;
    const entry = this.#entries.get(tableId);
    if (entry === undefined || entry.read) return false;
    if (schemaVersion !== undefined && entry.schemaVersion !== schemaVersion) return false;
    const commit = entry.commit;
    return commit?.state === "committed" && commit.lsn > this.#covered;
  }
  #needsNewEntry(
    existing: Entry | undefined,
    schemaVersion: number,
    readerActive: boolean,
  ): boolean {
    if (existing === undefined) return true;
    const commit = existing.commit;
    if (commit?.state === "cancelled") return false;
    return (
      existing.read ||
      existing.schemaVersion !== schemaVersion ||
      (commit?.state === "committed" && (commit.lsn <= this.#covered || readerActive))
    );
  }
  #charge(n: number): void {
    if (!this.budget.allocate(n)) throw new ParseBudgetError(n);
    this.#bytes += n;
  }
  #free(n: number): void {
    this.#bytes -= n;
    this.budget.free(n);
  }
  #checkPreparation(): void {
    if (this.#closed || this.#active) throw new Error("FTS mutation preparation is not exclusive");
  }
  async prepare(source: FtsMutationSource, signal?: AbortSignal): Promise<FtsMutationCommit> {
    this.#checkPreparation();
    await this.reclaim();
    this.#checkPreparation();
    signal?.throwIfAborted();
    this.#charge(FTS_MUTATION_COMMIT_BYTES);
    const commit: FtsMutationCommit = {
      state: "preparing",
      lsn: 0,
      refs: 0,
      owned: true,
      inUse: true,
    };
    this.#active = commit;
    let unused = 0;
    try {
      let readerActive = this.#readers > 0;
      let count = 0;
      for (const e of source()) {
        if (e === null) {
          await pauseIfDue(signal ? { signal } : undefined);
          if (this.#readers > 0) readerActive = true;
        } else if (this.#needsNewEntry(this.#entries.get(e.tableId), e.schemaVersion, readerActive))
          count++;
      }
      this.#charge(count * FTS_MUTATION_ENTRY_BYTES);
      unused = count * FTS_MUTATION_ENTRY_BYTES;
      for (const e of source()) {
        if (e === null) {
          await pauseIfDue(signal ? { signal } : undefined);
          if (this.#readers > 0) readerActive = true;
          continue;
        }
        const existing = this.#entries.get(e.tableId);
        if (existing) {
          if (existing.commit?.state === "cancelled") {
            this.#dropCommit(existing);
            existing.schemaVersion = e.schemaVersion;
            existing.commit = commit;
            existing.read = false;
            commit.refs++;
            continue;
          }
          if (!this.#needsNewEntry(existing, e.schemaVersion, readerActive || this.#readers > 0))
            continue;
        }
        if (unused >= FTS_MUTATION_ENTRY_BYTES) unused -= FTS_MUTATION_ENTRY_BYTES;
        else this.#charge(FTS_MUTATION_ENTRY_BYTES);
        const entry: Entry = {
          tableId: e.tableId,
          schemaVersion: e.schemaVersion,
          commit,
          read: false,
          previous: this.#last,
          next: null,
        };
        if (this.#last) this.#last.next = entry;
        else this.#first = entry;
        this.#last = entry;
        this.#entries.set(e.tableId, entry);
        commit.refs++;
      }
      if (unused !== 0) throw new Error("FTS mutation source changed during preparation");
      return commit;
    } catch (error) {
      if (unused) this.#free(unused);
      await this.release(commit);
      throw error;
    }
  }
  /** Actual LSN, no allocation, IO, failure or per-row/per-table loop. */
  commit(commit: FtsMutationCommit, lsn: number): void {
    commit.lsn = lsn;
    commit.state = "committed";
    this.#applied = Math.max(this.#applied, lsn);
    if (this.#active === commit) this.#active = null;
  }
  async release(commit: FtsMutationCommit): Promise<void> {
    if (commit.state === "preparing") commit.state = "cancelled";
    if (this.#active === commit) this.#active = null;
    commit.inUse = false;
    if (commit.refs === 0 && commit.owned) {
      commit.owned = false;
      this.#free(FTS_MUTATION_COMMIT_BYTES);
    }
    if (commit.state === "cancelled") await this.reclaim();
  }
  covered(lsn: number): void {
    this.#covered = Math.max(this.#covered, lsn);
  }
  async *pending(after: number, through: number, signal?: AbortSignal) {
    const bound = Math.min(through, this.#applied),
      end = this.#last;
    this.#readers++;
    try {
      let entry = this.#first;
      while (entry !== null) {
        await pauseIfDue(signal ? { signal } : undefined);
        const c = entry.commit;
        if (c?.state === "committed" && c.lsn > after && c.lsn <= bound) {
          entry.read = true;
          yield { tableId: entry.tableId, schemaVersion: entry.schemaVersion, lsn: c.lsn };
        }
        // A checkpoint visits the prefix it borrowed, never an indefinitely growing tail.
        if (entry === end) break;
        entry = entry.next;
      }
    } finally {
      this.#readers--;
    }
  }
  #dropCommit(entry: Entry): void {
    const commit = entry.commit;
    entry.commit = null;
    if (commit === null) return;
    commit.refs--;
    if (commit.refs === 0 && commit.owned && !commit.inUse) {
      commit.owned = false;
      this.#free(FTS_MUTATION_COMMIT_BYTES);
    }
  }
  reclaim(): Promise<void> {
    if (this.#active || this.#closed || this.#readers > 0) return Promise.resolve();
    if (this.#reclaiming) return this.#reclaiming;
    const run = this.#reclaim();
    this.#reclaiming = run;
    return run.finally(() => {
      if (this.#reclaiming === run) this.#reclaiming = null;
    });
  }
  async #reclaim(): Promise<void> {
    let e = this.#first;
    while (e !== null) {
      await pauseIfDue();
      if (this.#active || this.#closed || this.#readers > 0) return;
      const next = e.next;
      const c = e.commit;
      if (!c || c.state === "preparing" || (c.state === "committed" && c.lsn > this.#covered)) {
        e = next;
        continue;
      }
      if (this.#entries.get(e.tableId) === e) this.#entries.delete(e.tableId);
      if (e.previous) e.previous.next = e.next;
      else this.#first = e.next;
      if (e.next) e.next.previous = e.previous;
      else this.#last = e.previous;
      e.previous = null;
      e.next = null;
      this.#dropCommit(e);
      this.#free(FTS_MUTATION_ENTRY_BYTES);
      e = next;
    }
  }
  async close(): Promise<void> {
    this.#closed = true;
    await this.#reclaiming;
    if (this.#active || this.#readers > 0)
      throw new Error("FTS mutation owner closed before its work drained");
    this.#entries.clear();
    this.#first = null;
    this.#last = null;
    this.#active = null;
    const bytes = this.#bytes;
    this.#bytes = 0;
    this.budget.free(bytes);
  }
}
