/**
 * The memory a heavy operator (hash join, sort) uses for spill progress (track B7):
 *
 * - `Charge`: the operator's charge on its grant, tracking the peak it held.
 * - `Pool`: a sub-budget for transient buffers (staging, page reads, the page encoder, output
 *   chunks) inside the admitted minimum, with progress loans that the pool itself holds.
 *
 * Rules (memory/governor.ts rules 4-5): a step that neither the pool nor the grant can hold
 * borrows exactly its shortfall; the pool allocates the loaned bytes, so no other buffer can take
 * them; the room goes back (the loan repaid) once the step has allocated and its usage has left.
 * One step at a time, so at most one loan at a time.
 */
import type { SpillPageRef } from "../spill/contract.js";
import type { Grant, Loan } from "../memory/governor.js";
import type { PhysicalType } from "../types.js";
import type { ByteCharge } from "../vector/varlen.js";
import type { Vector, FlatVector } from "../vector/vector.js";
import type { ColumnStore } from "./column-store.js";
import { SORT_ROW_VIEW_BYTES, sortRowView } from "./sort-row.js";
import {
  decodePage,
  type DecodedPage,
  PageWriter,
  SpillClosedError,
  type SpillFiles,
  type SpilledRun,
} from "./spill-pages.js";
import { noRoom } from "./errors.js";

/** An operator's charge on its grant, tracking the peak it held. */
export class Charge implements ByteCharge {
  peak = 0;
  constructor(readonly grant: Grant) {}
  allocate(bytes: number): boolean {
    if (!this.grant.allocate(bytes)) return false;
    if (this.grant.held > this.peak) this.peak = this.grant.held;
    return true;
  }
  free(bytes: number): void {
    this.grant.free(bytes);
  }
}

/**
 * The charge of an operator that shares its grant with one that feeds it, such as a window with
 * its sort: `keep` holds the room it was admitted to work in, which the other, taking what the
 * grant has, would leave none of.
 */
export class KeptCharge extends Charge {
  #kept = 0;
  #used = 0;
  /**
   * The grant past the room it keeps, for a pool's progress loan. Room that is kept but not in use
   * would take in part of the loan, and the other could then hold the rest when it is repaid.
   */
  readonly loans: ByteCharge = {
    allocate: (bytes) => super.allocate(bytes),
    free: (bytes) => {
      super.free(bytes);
    },
  };
  /** Holds `bytes`, those in use included, from now on. */
  keep(bytes: number): boolean {
    return this.#set(bytes, this.#used);
  }
  /** Holds `bytes` more than it does now, such as a loan just taken, until the next `keep`. */
  holdMore(bytes: number): boolean {
    return this.#set(Math.max(this.#kept, this.#used) + bytes, this.#used);
  }
  override allocate(bytes: number): boolean {
    return this.#set(this.#kept, this.#used + bytes);
  }
  override free(bytes: number): void {
    if (bytes > this.#used) throw new RangeError("A kept charge was given back more than it lent");
    this.#set(this.#kept, this.#used - bytes);
  }
  #set(kept: number, used: number): boolean {
    const more = Math.max(kept, used) - Math.max(this.#kept, this.#used);
    if (more > 0 && !super.allocate(more)) return false;
    if (more < 0) super.free(-more);
    this.#kept = kept;
    this.#used = used;
    return true;
  }
}

/**
 * The pool: a sub-budget for transient buffers, allocated from the grant inside the admitted
 * minimum. Past it, allocations try the grant. When the grant refuses, `need` makes room for one
 * bounded step (one row, one bounded page) with a progress loan (memory/governor.ts rule 5) that
 * the pool itself allocates, so no other buffer can take those bytes; the pool repays it as soon
 * as its usage falls back below its own size. One step at a time, so one loan at a time.
 */
export class Pool implements ByteCharge {
  #used = 0;
  #overflow = 0;
  #size: number;
  #base: number;
  #loan: Loan | null = null;
  /** Where the loan's bytes are charged. */
  readonly #loans: ByteCharge;
  /** Bytes added to the pool for the current step (from the grant or the loan). */
  #extra = 0;
  /** The part of `#extra` the loan paid for. */
  #lent = 0;
  /** The step allocated since it made room (until then, its room is held, not given back). */
  #consumed = false;
  #steps = 0;
  #pins = 0;
  #trimmed = 0;
  loans = 0;
  largestLoan = 0;
  constructor(
    readonly charge: ByteCharge,
    size: number,
    /** Shared emit workspace charges only the part outside its prepaid envelope. */
    readonly splitOverflow = false,
  ) {
    if (!charge.allocate(size)) throw new RangeError("A join's spill pool must be admitted");
    this.#loans = charge instanceof KeptCharge ? charge.loans : charge;
    this.#size = size;
    this.#base = size;
  }

  /** The pool holds a step's extra bytes: shrink buffers when they are reset. */
  get owes(): boolean {
    return this.#extra > 0;
  }

  get loaned(): boolean {
    return this.#loan !== null;
  }

  /** Live suballocations, including ordinary overflow outside the prepaid pool. */
  get used(): number {
    return this.#used + this.#overflow;
  }

  /** Bytes of the pool's own room not in use. */
  get room(): number {
    return this.#size - this.#used;
  }

  /**
   * Room left without the current step's extra bytes: what a buffer kept past the step may use,
   * so the step can still give its loan back.
   */
  get lastingRoom(): number {
    return this.#base - this.#used;
  }

  /** Adds `bytes` of the grant's room to the pool for the rest of its life, if the grant has them. */
  grow(bytes: number): boolean {
    if (!this.charge.allocate(bytes)) return false;
    this.#size += bytes;
    this.#base += bytes;
    return true;
  }

  /**
   * Takes `bytes` from the pool's room, keeping `keep` bytes of it for other steps; past that
   * from the grant.
   */
  allocate(bytes: number, keep = 0): boolean {
    if (this.#used + bytes <= this.#size - keep) {
      this.#used += bytes;
      if (this.#extra > 0) this.#consumed = true;
      return true;
    }
    if (this.#extra === 0) {
      const pooled = this.splitOverflow ? Math.max(0, this.#size - keep - this.#used) : 0;
      const overflow = bytes - pooled;
      if (this.charge.allocate(overflow)) {
        this.#used += pooled;
        this.#overflow += overflow;
        return true;
      }
    }
    return false;
  }

  /**
   * Gives `bytes` back, overflow first. While a loan is out, the bytes that lie in it go first, so
   * that freeing as much as a step borrowed repays it. Not with `splitOverflow`: there a step
   * prepays all its room, and overflow freed within the step must not return it early.
   *
   * While a step is pinned, the pool's own bytes go first: the step was measured with the room of
   * the buffers it replaces, which would otherwise return to the grant.
   */
  free(bytes: number): void {
    if (bytes > this.used) throw new RangeError("A pool was given back more than it lent");
    const lent =
      this.#pins > 0
        ? this.#used
        : this.#loan === null || this.splitOverflow
          ? 0
          : Math.max(0, this.#used - Math.max(0, this.#size - this.#extra));
    const fromOverflow = Math.min(Math.max(0, bytes - lent), this.#overflow);
    if (fromOverflow > 0) {
      this.charge.free(fromOverflow);
      this.#overflow -= fromOverflow;
    }
    this.#used -= bytes - fromOverflow;
    this.settle();
  }

  /**
   * Room for `bytes` more in the pool for the next step: from the grant if it has them, else a
   * progress loan of exactly the shortfall (rule 5's one bounded step).
   */
  async need(
    bytes: number,
    grant: Grant,
    signal?: AbortSignal,
    privateStep = false,
  ): Promise<void> {
    if (this.#used + bytes <= this.#size) return;
    this.settle();
    const shortfall = this.#used + bytes - this.#size;
    if (shortfall <= 0) return;
    // Within one step the room may grow again (a row, then its page): from the grant, or one
    // loan; everything goes back together when the step's usage has left.
    if (!privateStep && this.charge.allocate(shortfall)) {
      this.#size += shortfall;
      this.#beginStep(shortfall);
      return;
    }
    if (this.#loan !== null) {
      // trimStep returned unused backing, not the active loan's ownership. Refill
      // that same prepaid step without a second borrow or any new admission.
      if (shortfall <= this.#trimmed && this.#loans.allocate(shortfall)) {
        this.#trimmed -= shortfall;
        this.#size += shortfall;
        this.#lent += shortfall;
        this.#beginStep(shortfall);
        return;
      }
      throw noRoom(grant.label, shortfall, "a second progress loan before repaying its first");
    }
    const loan = await grant.borrow(shortfall, signal);
    this.loans++;
    this.largestLoan = Math.max(this.largestLoan, shortfall);
    if (!this.#loans.allocate(shortfall)) {
      // Another holder of the grant took the room before this step ran again. The loan goes back if
      // its bytes are still free, and with the grant otherwise.
      if (grant.held - grant.allocated >= loan.bytes) loan.repay();
      throw noRoom(grant.label, shortfall, "a progress loan that another step used first");
    }
    this.#loan = loan;
    this.#size += shortfall;
    this.#lent = shortfall;
    this.#beginStep(shortfall);
  }

  /**
   * Room for a step whose size is an estimate from above, `wanted`, and at least `atLeast`. An
   * estimate never refuses: when no loan could be that large, the step takes the largest there is,
   * and a row that really needs more is refused by its own request.
   */
  async needUpTo(
    atLeast: number,
    wanted: number,
    grant: Grant,
    signal?: AbortSignal,
  ): Promise<void> {
    if (this.#used + wanted <= this.#size) return;
    this.settle();
    const shortfall = this.#used + wanted - this.#size;
    if (shortfall > 0 && this.charge.allocate(shortfall)) {
      this.#size += shortfall;
      this.#beginStep(shortfall);
      return;
    }
    const loan = this.#loan === null ? (grant.lendable ?? Infinity) : 0;
    const most = this.#size - this.#used + loan;
    await this.need(Math.max(atLeast, Math.min(wanted, most)), grant, signal);
  }

  /** Prepare a complete pool step. Ordinary overflow is independently funded: it
   * cannot subtract from this backing, or freeing it would require a second loan. */
  prepareStep(bytes: number, grant: Grant, signal?: AbortSignal): Promise<void> {
    return this.need(Math.max(0, bytes - this.#used), grant, signal, true);
  }

  #beginStep(extra: number): void {
    this.#extra += extra;
    this.#consumed = false;
  }
  /** A synchronous compound transition may free an old buffer before allocating its
   * replacement. Keep its prepaid step until the entire transition has finished.
   */
  withStep<T>(work: () => T): T {
    this.#steps++;
    try {
      return work();
    } finally {
      this.#steps--;
      this.settle();
    }
  }

  /** Pin a pre-sized multi-buffer step until every simultaneous borrower has left. */
  pinStep(): () => void {
    this.#pins++;
    let released = false;
    return () => {
      if (released) return;
      released = true;
      if (this.#pins > 0) this.#pins--;
      this.settle();
    };
  }

  /**
   * Returns extra bytes once the step has allocated and all live pool usage fits without
   * them. Fixed buffers first created during the step may remain inside the admitted pool.
   *
   * A loan goes back on its own once its bytes are free, even while room the grant gave to an
   * earlier step is still in use (a key encoder keeps its buffers for the operator's life): the
   * next step may need a loan of its own.
   */
  settle(): void {
    if (this.#steps !== 0 || this.#pins > 0 || this.#extra === 0 || !this.#consumed) return;
    const lent = this.#lent;
    if (lent > 0 && lent < this.#extra && this.#trimmed === 0 && this.#used <= this.#size - lent) {
      this.#loans.free(lent);
      this.#size -= lent;
      this.#extra -= lent;
      this.#lent = 0;
      const loan = this.#loan;
      this.#loan = null;
      loan?.repay();
    }
    if (this.#used > this.#size - this.#extra) return;
    this.#loans.free(this.#lent);
    this.charge.free(this.#extra - this.#lent);
    this.#size -= this.#extra;
    this.#extra = 0;
    this.#lent = 0;
    this.#trimmed = 0;
    const loan = this.#loan;
    this.#loan = null;
    loan?.repay();
  }

  /** Return unused temporary backing at an explicit phase boundary. Live buffers and
   * the one-loan ownership fence remain; another helper may use only the returned bytes. */
  trimStep(): void {
    if (this.#steps !== 0 || this.#pins !== 0) throw new Error("Cannot trim a pinned spill step");
    const unused = Math.min(
      this.#extra,
      Math.max(0, this.#size - Math.max(this.#base, this.#used)),
    );
    if (unused > 0) {
      const lent = Math.min(this.#lent, unused);
      this.#loans.free(lent);
      this.charge.free(unused - lent);
      this.#size -= unused;
      this.#extra -= unused;
      this.#lent -= lent;
      if (this.#loan !== null) this.#trimmed += unused;
    }
    if (this.#extra === 0) {
      this.#trimmed = 0;
      const loan = this.#loan;
      this.#loan = null;
      loan?.repay();
    }
  }

  /**
   * Gives everything back to the charge. A buffer closed later (an aborted sort's output) still
   * frees its bytes here, so they stay in `used`, and the charge gets none of them twice.
   */
  close(): void {
    if (this.#overflow > 0) this.charge.free(this.#overflow);
    this.#used += this.#overflow;
    this.#overflow = 0;
    this.#loans.free(this.#lent);
    this.charge.free(this.#size - this.#lent);
    this.#size = this.#base;
    this.#pins = 0;
    this.#trimmed = 0;
    this.#extra = 0;
    this.#lent = 0;
    this.#consumed = false;
    this.#loan = null;
  }
}

/**
 * The charge of what a spilled partition keeps while its other side streams by: the rows of a
 * sub-join or of one chunk, and their table. It takes from the grant first, so that the pool stays
 * free for the steps beside it, and then the pool's idle room but the `keep` bytes those steps need.
 *
 * It never takes a step's room: while the pool holds one (`Pool.owes`), bytes from the grant would
 * lie where the step's loan has to go back.
 */
export class SubCharge implements ByteCharge {
  #fromGrant = 0;
  constructor(
    readonly grant: ByteCharge,
    readonly pool: Pool,
    readonly keep: number,
  ) {}
  allocate(bytes: number): boolean {
    if (!this.pool.owes && this.grant.allocate(bytes)) {
      this.#fromGrant += bytes;
      return true;
    }
    return this.pool.lastingRoom - bytes >= this.keep && this.pool.allocate(bytes);
  }
  /** The grant's bytes go back first: others can use those. */
  free(bytes: number): void {
    const fromGrant = Math.min(bytes, this.#fromGrant);
    if (fromGrant > 0) {
      this.#fromGrant -= fromGrant;
      this.grant.free(fromGrant);
    }
    const fromPool = bytes - fromGrant;
    if (fromPool > 0) this.pool.free(fromPool);
  }
}

/**
 * The room for one row of a loop that gathers rows into buffers, for when not one row fits.
 *
 * The loop empties its buffers, asks here for what the row needs from empty, and comes back for
 * that row alone (`held`). The room is pinned until then: a buffer sized for more rows, or one
 * freed in between (which gives a loan back), would leave the row short again, and the loop would
 * ask for the same room without end. So a row that is refused while its room is held was
 * measured too low, or needs more than there is. It may ask again only for more than before; the
 * same again is refused with SQLSTATE 53200.
 */
export class RowStep {
  #release: (() => void) | null = null;
  /** The pool's usage the last request made room for. */
  #asked = 0;
  constructor(
    readonly io: SpillIo,
    readonly operator: string,
    readonly what: string,
  ) {}

  /** The next row's room is held: take that row alone, into the buffers as they are. */
  get held(): boolean {
    return this.#release !== null;
  }

  /** Room for one row of `bytes`, measured from the emptied buffers. */
  async ask(bytes: number): Promise<void> {
    const total = this.io.pool.used + bytes;
    if (total <= this.#asked) throw noRoom(this.operator, bytes, this.what);
    this.#unpin();
    this.#asked = total;
    await this.io.need(bytes);
    this.#release = this.io.pool.pinStep();
  }

  /** The row was taken (or the loop ends): its room goes back once the buffers leave it. */
  end(): void {
    this.#unpin();
    this.#asked = 0;
  }

  #unpin(): void {
    this.#release?.();
    this.#release = null;
  }
}

/**
 * A staging store's charge. While the pool holds a step, staged rows leave the room their own page
 * will take: the step's one loan is out, so nothing more could be borrowed for that page.
 */
export class StagingCharge implements ByteCharge {
  #held = 0;
  constructor(
    readonly pool: Pool,
    readonly pages: PageWriter,
    readonly columns: number,
  ) {}
  allocate(bytes: number): boolean {
    const page = this.pool.owes ? this.pageBytes(bytes) : 0;
    if (!this.pool.allocate(bytes, page)) return false;
    this.#held += bytes;
    return true;
  }
  free(bytes: number): void {
    this.#held -= bytes;
    this.pool.free(bytes);
  }
  /** The most the page of what is staged, with `more` bytes of buffers, can add to the pool. */
  pageBytes(more: number): number {
    return this.pages.growthBound(this.#held + more, this.columns);
  }
}

/** Room asked for beside a page, for decoding it. */
const DECODE_ROOM = 64 * 1024;

/**
 * Spill page I/O in bounded steps over a pool (shared by the hash join and the sort): page reads
 * charged while held, decoding into views, staging stores flushed to pages, one oversized row at
 * a time.
 */
export class SpillIo {
  constructor(
    readonly pool: Pool,
    readonly files: SpillFiles,
    readonly pages: PageWriter,
    readonly context: {
      readonly grant: Grant;
      readonly queryId: number;
      readonly signal?: AbortSignal;
      readonly need?: (bytes: number) => Promise<void>;
    },
    readonly checkAborted: () => void,
    readonly pace?: () => Promise<void> | null,
  ) {}

  /** Called with each staging chunk before it is encoded as a page (the sort measures pages). */
  onFlush: ((staging: ColumnStore) => void) | null = null;
  /** Scalar page statistics after encoding; does not disable borrowed oversized-row writes. */
  onPage:
    | ((
        run: SpilledRun,
        columns: readonly FlatVector[],
        rows: number,
        header: { run: number; partition: number },
        encodedBytes: number,
        wideDecodeBytes: number,
      ) => void)
    | null = null;

  /** Room in the pool for one bounded step of `bytes` (see `Pool`). */
  need(bytes: number): Promise<void> {
    if (this.context.need !== undefined) return this.context.need(bytes);
    return this.pool.need(bytes, this.context.grant, this.context.signal);
  }

  /** Room for a step estimated from above (see `Pool.needUpTo`). */
  needUpTo(atLeast: number, wanted: number): Promise<void> {
    if (this.context.need !== undefined) return this.context.need(wanted);
    return this.pool.needUpTo(atLeast, wanted, this.context.grant, this.context.signal);
  }

  /** Resets an output or staging store, shrinking its arenas while the pool holds a step. */
  reset(store: ColumnStore): void {
    store.reset(this.pool.owes);
    this.pool.settle();
  }

  /** A close or cancellation can arrive at any asynchronous read/decode resumption. */
  #checkOpen(): void {
    this.checkAborted();
    if (this.files.isClosed) throw new SpillClosedError();
  }

  /** Reads a verified, borrowed page, charged to the pool while held. Never mutate or detach it. */
  async readPage(run: SpilledRun, index: number): Promise<{ bytes: Uint8Array; charged: number }> {
    this.#checkOpen();
    const ref = run.pages[index];
    if (ref === undefined) throw new RangeError("No such spill page");
    return this.readRef(run, ref);
  }
  /** Read a borrowed page referenced by an on-disk tape directory, with the same charge/drain. */
  async readRef(
    run: SpilledRun,
    ref: SpillPageRef,
  ): Promise<{ bytes: Uint8Array; charged: number }> {
    this.#checkOpen();
    const file = run.file;
    if (file === null) throw new RangeError("No such spill page");
    if (!this.pool.allocate(ref.length)) {
      // One loan covers the page and what decoding it adds (an aligned copy of a short buffer, a
      // few BigInts); a second could not be had while the page holds the first.
      await this.needUpTo(ref.length, ref.length + DECODE_ROOM);
      this.#checkOpen();
      if (!this.pool.allocate(ref.length)) throw new RangeError("A spill page could not be read");
    }
    let end: (() => void) | undefined;
    let bytes: Uint8Array | undefined;
    try {
      end = this.files.beginRead(file);
      bytes = await file.read(ref);
      // The backend may return after cancellation. Never hand that page to a decoder.
      this.#checkOpen();
      return { bytes, charged: ref.length };
    } catch (error) {
      // The cancelled result must not remain owned when its charge is released.
      // eslint-disable-next-line no-useless-assignment
      bytes = undefined;
      this.pool.free(ref.length);
      this.checkAborted();
      throw error;
    } finally {
      // Keep the pool/grant alive until failed/cancelled results gave their bytes back.
      end?.();
    }
  }

  releasePage(page: { charged: number }): void {
    this.pool.free(page.charged);
  }

  /** Reads into a caller-owned and caller-charged buffer. Keep the file open until it settles. */
  async readInto(run: SpilledRun, ref: SpillPageRef, target: Uint8Array): Promise<void> {
    this.#checkOpen();
    const file = run.file;
    if (file === null) throw new RangeError("No such spill page");
    const end = this.files.beginRead(file);
    try {
      await file.readInto(ref, target);
      this.#checkOpen();
    } catch (error) {
      this.checkAborted();
      throw error;
    } finally {
      end();
    }
  }

  /** Decodes a held page into views of its bytes (copies charged to the pool). */
  async decode(
    page: { bytes: Uint8Array; charged: number },
    types: readonly PhysicalType[],
  ): Promise<DecodedPage> {
    this.#checkOpen();
    let decoded = decodePage(page.bytes, types, this.pool);
    // An unaligned page is copied before its wide decimals can be sized: each may ask once.
    for (let asked = 0; "needed" in decoded; asked++) {
      if (asked === 2) throw new RangeError("A spill page could not be decoded");
      await this.need(decoded.needed);
      this.#checkOpen();
      decoded = decodePage(page.bytes, types, this.pool);
    }
    if (decoded.alignedBytes !== undefined) {
      // Decoder views now own the aligned copy. Drop the original before giving its charge
      // back, so a merge never pins both representations throughout the following output.
      const previous = page.bytes.byteLength;
      page.bytes = decoded.alignedBytes;
      page.charged -= previous;
      this.pool.free(previous);
    }
    page.charged += decoded.charged;
    return decoded;
  }

  /** Encodes and appends one staging chunk as a page of `run`. */
  async flush(
    staging: ColumnStore,
    run: SpilledRun,
    header: { run: number; partition: number },
  ): Promise<void> {
    if (staging.rows === 0) return;
    this.onFlush?.(staging);
    const columns = staging.vectors();
    const pageHeader = {
      queryId: this.context.queryId,
      run: header.run,
      partition: header.partition,
      sequence: run.pageCount,
    };
    let page = this.pages.encode(pageHeader, columns, staging.rows);
    if (page === null) {
      await this.need(this.pages.growthFor(columns, staging.rows));
      page = this.pages.encode(pageHeader, columns, staging.rows);
      if (page === null) throw new RangeError("A spill page could not be encoded");
    }
    this.onPage?.(run, columns, staging.rows, header, page.length, this.pages.lastWideBytes);
    const oversized = staging.rows === 1 && page.length > staging.targetBytes;
    if (run.write) await run.write(page, staging.rows);
    else await this.files.append(run, page, staging.rows);
    this.pages.shrinkIf(oversized || this.pool.owes);
    this.reset(staging);
  }

  /** Appends rows to a staging store, flushing it as it fills; one oversized row at a time. */
  async stage(
    staging: ColumnStore,
    run: SpilledRun,
    header: { run: number; partition: number },
    vectors: readonly Vector[],
    ids: ArrayLike<number> | null,
    from: number,
    count: number,
  ): Promise<void> {
    let done = 0;
    while (done < count) {
      this.checkAborted();
      const paced = this.pace?.();
      if (paced != null) await paced;
      const row = ids === null ? from + done : (ids[from + done] ?? 0);
      if (
        this.onFlush === null &&
        staging.appendNeed(vectors, row) > Math.max(staging.targetBytes, 64 * 1024)
      ) {
        if (staging.rows > 0) {
          // It may be the arena's next doubling that is large, not the row: ask again once empty.
          await this.flush(staging, run, header);
          continue;
        }
        // The input's payload is already owned. One loan funds the borrowed-row
        // views and page replacement together; no staging arena is copied first.
        const metadata = staging.types.length * SORT_ROW_VIEW_BYTES;
        // Staging what fits its kept arenas asks for nothing, but the row's page is a new buffer.
        const bytes = PageWriter.encodedBytes(
          vectors.slice(0, staging.types.length).map((vector) => sortRowView(vector, row)),
          1,
        );
        await this.need(Math.max(bytes, staging.appendNeed(vectors, row)) + metadata + 64 * 1024);
        const release = this.pool.pinStep();
        try {
          if (!this.pool.allocate(metadata)) throw new RangeError("Spill row views not admitted");
          try {
            // Checkpoint inputs can retain hidden sort keys beyond this schema.
            // Match ColumnStore.append: only the declared prefix is serialized.
            const views = vectors
              .slice(0, staging.types.length)
              .map((vector) => sortRowView(vector, row));
            const page = this.pages.encode(
              { queryId: this.context.queryId, ...header, sequence: run.pageCount },
              views,
              1,
            );
            if (page === null)
              throw noRoom(
                this.context.grant.label,
                this.pages.growthFor(views, 1),
                "a row's page",
              );
            this.onPage?.(run, views, 1, header, page.length, this.pages.lastWideBytes);
            if (run.write) await run.write(page, 1);
            else await this.files.append(run, page, 1);
            this.pages.shrinkIf(true);
          } finally {
            this.pool.free(metadata);
          }
        } finally {
          release();
        }
        done++;
        continue;
      }
      done += staging.append(vectors, ids, from + done, count - done);
      // An oversized row may fit without a loan. Do not retain its arena in one partition
      // while filling the others: together they can pin a loan past this row-sized step.
      if (
        staging.rows === 1 &&
        PageWriter.encodedBytes(staging.vectors(), 1) > staging.targetBytes
      ) {
        await this.flush(staging, run, header);
        continue;
      }
      if (done >= count) break;
      if (staging.rows > 0) {
        await this.flush(staging, run, header);
        continue;
      }
      // Not even one row fits an empty staging chunk: room for exactly that row, which then
      // goes out as a page of its own before the next step.
      // The step is the row and the page it becomes: room for both at once.
      const rowBytes = staging.appendNeed(vectors, row);
      // Both stay until the page is written, even across internal arena frees.
      const pageBytes = this.pages.growthFor(
        vectors.slice(0, staging.types.length).map((vector) => sortRowView(vector, row)),
        1,
      );
      const release = this.pool.pinStep();
      try {
        await this.needUpTo(rowBytes + pageBytes, rowBytes + pageBytes + 64 * 1024);
        const one = staging.append(vectors, ids, from + done, 1);
        if (one === 0) throw noRoom(this.context.grant.label, rowBytes, "a row to spill");
        done += one;
        await this.flush(staging, run, header);
      } finally {
        release();
      }
      // Buffers the row made larger would keep the step's loan out, and the next step needs it.
      if (this.pool.owes) {
        staging.release();
        this.pool.settle();
      }
    }
  }
}
