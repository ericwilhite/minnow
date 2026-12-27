/**
 * What one statement does with stored key forwards (write/key-forwards.ts): it follows old keys in
 * the references it writes, refuses retired primary keys, and records the keys it changes.
 *
 * ## Recording
 * A statement that gives a row another primary key records one forward from the key the row had when
 * the statement began to the key it has at the end. Forwards that ended at the row's key move with
 * it. The writes go with the rows' own steps, so none is held in memory. At the end a forward from
 * a key that a row holds is taken out again: in a swap no key is retired, and in a shift (1 to 2,
 * 2 to 3) only the first.
 *
 * "Stored" below means visible at the statement's start. A key that was in use then has no stored
 * forward from it: whoever puts a row on a key takes the forward from it away. Only a key that a
 * statement sets itself is refused when it is retired. A child gets back what its parent gives it.
 */
import type { TableDef } from "../access/catalog.js";
import { KEY_FORWARDS_TABLE_ID, type ForwardingClock } from "../access/key-forwards.js";
import type { ChangeFeed, StatementRekeys } from "../access/changes.js";
import { keyChangeBytes, KeyChangeRuns } from "../access/key-changes.js";
import type { MaybePromise } from "../access/key-index.js";
import { UniqueViolationError, uniqueViolationNames } from "../access/modify.js";
import { yieldTask, taskClock } from "../task.js";
import type { FlatVector, Vector } from "../vector/vector.js";
import { byteString, need } from "./bytes.js";
import { primaryColumns } from "./key-changes.js";
import {
  eachKey,
  encodeKeyValues,
  followedReferences,
  ForwardView,
  isSpent,
  keyColumns,
  keyRef,
  ledgerRow,
  oneRow,
  primaryIndex,
  refTable,
  sameBytes,
  spentRef,
  withRows,
  type ForwardLedger,
  type KeyRow,
  type NewForward,
  type SettleForwards,
  type StoredForward,
} from "./key-forwards.js";
import type { SnapshotImpl } from "./view.js";

/** Forwards read or written in one step. */
const STEP_FORWARDS = 512;
/** Bytes of keys written in one step (a key may be 16 KiB). */
const STEP_BYTES = 256 * 1024;
/** A changed key that no forward records, besides its bytes. */
const WATCHED_KEY_BYTES = 256;
/** Expired forwards a recording statement clears beyond twice those it adds. */
const CLEANED_FORWARDS = 64;

/** The statement as this module sees it (write/transaction.ts `StatementImpl`). */
export interface MovingStatement {
  /** The database as the statement began. */
  readonly view: SnapshotImpl;
  /** With everything it wrote; made anew for every call. */
  current(): SnapshotImpl;
  forwardView(view: SnapshotImpl, settle?: SettleForwards): ForwardView;
  /** The last row of a table when the statement began; -1 for none. */
  lastRowBefore(tableId: number): number;
  /** How many live rows hold a primary key. */
  holders(table: TableDef, key: Uint8Array): MaybePromise<number>;
  readonly forwardWriter: ForwardWriter;
  /** Where changed keys go that no forward records; null when nobody watches commits. */
  watch(): WatchedKeys | null;
}

export interface WatchedKeys {
  readonly feed: Pick<ChangeFeed, "hold" | "release">;
  /** Belongs to the statement until it ends. */
  readonly rekeys: StatementRekeys;
}

/** A row's key when the statement began, and now. */
interface WatchedKey {
  readonly table: TableDef;
  readonly fromKey: Uint8Array;
  readonly from: Uint8Array;
  to: Uint8Array;
}

/** Writes rows of the forwards table in the statement; each call is one step. */
export interface ForwardWriter {
  insert(rows: readonly NewForward[]): MaybePromise<void>;
  update(rows: readonly ForwardChange[]): MaybePromise<void>;
  delete(rows: readonly StoredForward[]): MaybePromise<void>;
}

export interface ForwardChange {
  readonly old: StoredForward;
  readonly next: NewForward;
}

/** A row's primary key before and after an update. */
export interface ChangedKey {
  readonly rowId: number;
  readonly fromKey: Uint8Array;
  readonly fromRef: Uint8Array;
  readonly from: Uint8Array;
  readonly toRef: Uint8Array;
  readonly to: Uint8Array;
}
export type ChangedKeys = readonly ChangedKey[];

export class KeyMoves {
  readonly #statement: MovingStatement;
  readonly clock: ForwardingClock;
  #before: ForwardView | null = null;
  #ledger: (ForwardLedger & { readonly rowId: number | null }) | null = null;
  /** Ordinals this statement took so far. */
  #given = 0;
  /** The last ordinal of a forward it took from a key that is free again. */
  #lost = 0;
  /** Whether it took a retired key for a row. */
  #spent = false;
  #written = false;
  /** With a retention of 0, by the ref of the key a row has now; undefined before the first. */
  #watched: (WatchedKeys & { readonly keys: Map<string, WatchedKey> }) | null | undefined;

  constructor(statement: MovingStatement, clock: ForwardingClock) {
    this.#statement = statement;
    this.clock = clock;
  }

  /**
   * The forwards stored when the statement began, without those from keys that it gave back to rows
   * since.
   */
  get stored(): ForwardView {
    return (this.#before ??= this.#statement.forwardView(this.#statement.view, async (found) => {
      if (!this.#spent) return found;
      const now = await this.#again(found.filter((forward) => forward !== null));
      const left = new Map(now.map((forward) => [forward.ordinal, forward]));
      return found.map((forward) => {
        const current = forward === null ? undefined : left.get(forward.ordinal);
        return current === undefined || isSpent(current.fromRef) ? null : current;
      });
    }));
  }

  /** The forwards as they are now; one that this statement added only while no row holds its key. */
  #latest(): ForwardView {
    return this.#statement.forwardView(this.#statement.current(), async (found) => {
      const { last } = await this.#start();
      const held = new Map<StoredForward, boolean>();
      for (const forward of found) {
        if (forward === null || forward.ordinal <= last || held.has(forward)) continue;
        const table = need(this.stored.catalog.table(refTable(forward.fromRef)));
        const holders = await this.#statement.holders(table, this.#keyFrom(table, forward));
        held.set(forward, holders > 0);
      }
      return found.map((forward) =>
        forward !== null && held.get(forward) === true ? null : forward,
      );
    });
  }

  /** Whether `finish` has work. */
  get wrote(): boolean {
    return this.#written || this.#watched != null;
  }

  get #follows(): boolean {
    return this.clock.retentionMs > 0;
  }

  #now(): ForwardView {
    return this.#statement.forwardView(this.#statement.current());
  }

  // ── References ───────────────────────────────────────────────────────────────────────────────

  /**
   * The columns of written rows (`columns`: complete rows in catalog order) whose foreign keys name
   * a retired primary key, with the current keys in place; null when there is none. `rows` are the
   * active ones of `length` (null: all). `assigned` limits it to the foreign keys that have one of
   * these columns. An update's rows were `old`. `retired`: `FollowedOptions`, or "take" for rows
   * that `claim` takes keys for. A trigger body's rows are written `after` those of its statement,
   * and may name a key that it has just retired.
   */
  async follow(
    table: TableDef,
    columns: KeyRow,
    length: number,
    rows: Uint16Array | null,
    assigned: ReadonlySet<number> | null,
    old: KeyRow | null,
    retired: "refuse" | "take" | "follow" | "keep" = "refuse",
    after = false,
  ): Promise<Map<number, FlatVector> | null> {
    if (!this.#follows || !(this.stored.any || (after && this.#written))) return null;
    const forwards = after && this.#written ? this.#latest() : this.stored;
    const ids = table.columns.map(({ id }) => id);
    const count = rows?.length ?? length;
    const values = new Map<number, Map<number, Vector>>();
    for (const { parent, positions } of followedReferences(forwards.catalog, table, ids)) {
      if (assigned !== null && !positions.some((c) => assigned.has(need(ids[c])))) continue;
      const key = positions.map((c) => need(columns[c]));
      const current = await forwards.resolve(parent, key, rows, count, this.clock.now);
      for (const [row, found] of current) {
        // The first foreign key that follows a column's value decides it.
        if (positions.some((c) => values.get(c)?.has(row) === true)) continue;
        for (const [k, c] of positions.entries()) {
          let column = values.get(c);
          if (column === undefined) {
            column = new Map<number, Vector>();
            values.set(c, column);
          }
          column.set(row, need(found[k]));
        }
      }
    }
    const primary = primaryIndex(table)?.columnIds.map((id) => ids.indexOf(id)) ?? [];
    if (retired === "refuse") {
      // Nothing shows a key that is retired as given once a reference in it is replaced.
      if (primary.some((c) => values.has(c))) await this.claim(table, columns, rows, count, old);
    } else if (retired !== "take" && primary.length > 0) {
      const key = primary.map((c) => need(columns[c]));
      const current =
        retired === "follow"
          ? await this.stored.resolve(table, key, rows, count, this.clock.now)
          : await this.#asGiven(table, key, rows, count);
      for (const [row, found] of current)
        for (const [k, c] of primary.entries()) {
          const column = values.get(c) ?? new Map<number, Vector>();
          values.set(c, column.set(row, need(found[k])));
        }
    }
    if (values.size === 0) return null;
    return new Map(
      [...values].map(([c, replaced]) => [c, withRows(need(columns[c]), length, replaced)]),
    );
  }

  /** The retired keys among those of the rows, as they are. */
  async #asGiven(
    table: TableDef,
    key: readonly Vector[],
    rows: Uint16Array | null,
    count: number,
  ): Promise<Map<number, readonly Vector[]>> {
    const given = new Map<number, readonly Vector[]>();
    for (const [row, { expiresAt }] of await this.stored.retired(table.id, key, rows, count))
      if (expiresAt > this.clock.now)
        given.set(
          row,
          key.map((vector) => oneRow(vector, row)),
        );
    return given;
  }

  /** The rows whose primary key is retired. */
  async retiredRows(
    table: TableDef,
    columns: KeyRow,
    rows: Uint16Array | null,
    count: number,
  ): Promise<ReadonlySet<number>> {
    const index = primaryIndex(table);
    if (index === undefined || !this.#follows || !this.stored.any) return new Set();
    const key = keyColumns(table, index.columnIds, columns);
    return new Set((await this.#asGiven(table, key, rows, count)).keys());
  }

  // ── Written primary keys ─────────────────────────────────────────────────────────────────────

  /**
   * Refuses rows whose primary key is retired, and drops an old forward from a key that is free
   * again (expired, or forwarding is off). Of an update's rows, only those with another key than in
   * `old`. With `take`, another row gave them their keys (a parent, or `mergeKey`): none is refused,
   * and a retired one names its new row from now on.
   */
  async claim(
    table: TableDef,
    columns: KeyRow,
    active: Uint16Array | null,
    length: number,
    old: KeyRow | null,
    take = false,
  ): Promise<void> {
    const index = primaryIndex(table);
    if (index === undefined || !this.stored.any) return;
    const keys = keyColumns(table, index.columnIds, columns);
    let rows = active;
    if (old !== null) {
      const before = keysOf(keyColumns(table, index.columnIds, old), active, length);
      const changed: number[] = [];
      eachKey(keys, active, length, (row, key) => {
        if (!sameBytes(key, need(before.get(row)))) changed.push(row);
      });
      rows = Uint16Array.from(changed);
    }
    const count = rows?.length ?? length;
    if (count === 0) return;
    const found = await this.stored.retired(table.id, keys, rows, count);
    if (found.size === 0) return;
    const free: StoredForward[] = [];
    const taken: StoredForward[] = [];
    for (const forward of found.values()) {
      if (this.#follows && forward.expiresAt > this.clock.now) {
        if (take) {
          taken.push(forward);
          continue;
        }
        const key = this.stored.keyOf(table.id, forward.from);
        throw new UniqueViolationError(
          table.id,
          index.id,
          key,
          uniqueViolationNames(this.stored.catalog, table.id, index.id),
        );
      }
      free.push(forward);
    }
    const left = await this.#again(free);
    for (const { ordinal } of left) this.#lost = Math.max(this.#lost, ordinal);
    await this.#steps(left, sizeOf, (part) => this.#writer().delete(part));
    if (taken.length > 0) await this.#spend(taken);
  }

  /** Forwards as they are now: the statement may have moved or deleted them since. */
  #again(forwards: readonly StoredForward[]): Promise<StoredForward[]> {
    return this.#now().byOrdinal([...new Set(forwards.map(({ ordinal }) => ordinal))]);
  }

  /** The keys lead nowhere any more; the changes they record stay in the history. */
  async #spend(forwards: readonly StoredForward[]): Promise<void> {
    this.#spent = true;
    await this.#change(
      (await this.#again(forwards)).filter(({ fromRef }) => !isSpent(fromRef)),
      (old) => {
        const ref = spentRef(refTable(old.fromRef), old.ordinal);
        return { ...old, fromRef: ref, toRef: ref, to: old.noticedTo ?? old.to, noticedTo: null };
      },
    );
  }

  /** Rows that left a key again which they took in this statement: it leads to them once more. */
  async #restore(table: TableDef, left: ChangedKeys): Promise<void> {
    const stored = await this.#statement.forwardView(this.#statement.view).from(
      table.id,
      left.map(({ fromKey }) => fromKey),
    );
    for (const [k, forward] of stored.entries()) {
      if (forward === null || forward.expiresAt <= this.clock.now) continue;
      const { fromKey, fromRef, toRef, to } = need(left[k]);
      if ((await this.#statement.holders(table, fromKey)) > 0) continue;
      await this.#change(
        (await this.#again([forward])).filter((now) => isSpent(now.fromRef)),
        (old) => ({ ...old, fromRef, toRef, to, noticedTo: old.to }),
      );
    }
  }

  #change(
    forwards: readonly StoredForward[],
    next: (old: StoredForward) => NewForward,
  ): Promise<void> {
    return this.#steps(
      forwards.map((old) => ({ old, next: next(old) })),
      (change) => sizeOf(change.next),
      (part) => this.#writer().update(part),
    );
  }

  // ── Changed primary keys ─────────────────────────────────────────────────────────────────────

  /**
   * The keys that `next` gives rows `rowIds` (as they were before) in place of `old`; null when no
   * key changed. The vectors are not used after it returns.
   */
  changed(
    table: TableDef,
    old: KeyRow,
    next: KeyRow,
    rowIds: readonly number[],
  ): ChangedKeys | null {
    const index = primaryIndex(table);
    if (index === undefined) return null;
    const from = keyColumns(table, index.columnIds, old);
    const to = keyColumns(table, index.columnIds, next);
    const keys = keysOf(to, null, rowIds.length);
    const changes: ChangedKey[] = [];
    eachKey(from, null, rowIds.length, (row, key) => {
      const now = need(keys.get(row));
      if (sameBytes(key, now)) return;
      changes.push({
        rowId: need(rowIds[row]),
        fromKey: key.slice(),
        fromRef: keyRef(table.id, key),
        from: encodeKeyValues(from, row),
        toRef: keyRef(table.id, now),
        to: encodeKeyValues(to, row),
      });
    });
    return changes.length === 0 ? null : changes;
  }

  /** Records what `changed` found, once the rows are written. */
  async moved(table: TableDef, changes: ChangedKeys): Promise<void> {
    const stored = await this.#start();
    const lastRow = this.#statement.lastRowBefore(table.id);
    // A row this statement wrote already left the key it began with when it was first written.
    const repeated = ({ rowId }: ChangedKey) => rowId > lastRow;
    if (this.stored.any || this.#written) await this.#moveEnds(table, changes, repeated);
    if (this.#spent) await this.#restore(table, changes.filter(repeated));
    if (!this.#follows) {
      this.#watch(table, changes, repeated);
      return;
    }
    const expiresAt = Math.min(Number.MAX_SAFE_INTEGER, this.clock.now + this.clock.retentionMs);
    const added = changes
      .filter((change) => !repeated(change))
      .map(({ fromRef, from, toRef, to }) => ({
        ordinal: stored.last + ++this.#given,
        fromRef,
        from,
        toRef,
        to,
        noticedTo: null,
        expiresAt,
      }));
    await this.#steps(added, sizeOf, (part) => this.#writer().insert(part));
  }

  /** Holds changed keys for live results, which follow their rows without forwards too. */
  #watch(table: TableDef, changes: ChangedKeys, repeated: (change: ChangedKey) => boolean): void {
    if (this.#watched === undefined) {
      const watched = this.#statement.watch();
      this.#watched = watched === null ? null : { ...watched, keys: new Map() };
    }
    if (this.#watched === null || this.#watched.rekeys.runs === null) return;
    const { feed, keys, rekeys } = this.#watched;
    // Keys may change hands within one batch: all leave before any arrives.
    const left = changes.map((change) => {
      const name = byteString(change.fromRef);
      const known = repeated(change) ? keys.get(name) : undefined;
      if (known !== undefined) keys.delete(name);
      return known;
    });
    for (const [k, { fromKey, from, to, toRef }] of changes.entries()) {
      let key = left[k];
      if (key === undefined) {
        const bytes = WATCHED_KEY_BYTES + 2 * (from.length + to.length);
        if (!feed.hold(bytes)) {
          feed.release(rekeys.bytes);
          rekeys.bytes = 0;
          rekeys.runs = null;
          keys.clear();
          return;
        }
        rekeys.bytes += bytes;
        key = { table, fromKey, from, to };
      }
      key.to = to;
      keys.set(byteString(toRef), key);
    }
  }

  /** The keys that no row holds any more, as `finish` keeps forwards. */
  async #endWatch(): Promise<void> {
    if (this.#watched == null || this.#watched.rekeys.runs === null) return;
    const { feed, keys, rekeys } = this.#watched;
    const runs = new KeyChangeRuns();
    for (const { table, fromKey, from, to } of keys.values()) {
      if ((await this.#statement.holders(table, fromKey)) === 0)
        runs.add(table, () => primaryColumns(table), { from, to });
      if (taskClock.due()) await yieldTask();
    }
    keys.clear();
    rekeys.runs = runs.end();
    const kept = Math.min(rekeys.bytes, rekeys.runs.length === 0 ? 0 : keyChangeBytes(rekeys.runs));
    feed.release(rekeys.bytes - kept);
    rekeys.bytes = kept;
  }

  /** The forwards that end at a row's old key end at its new one. */
  async #moveEnds(
    table: TableDef,
    changes: ChangedKeys,
    repeated: (change: ChangedKey) => boolean,
  ): Promise<void> {
    const before = await this.#start();
    const lastForward = this.#statement.lastRowBefore(KEY_FORWARDS_TABLE_ID);
    const ends = await this.#now().endingAt(
      table.id,
      changes.map(({ fromKey }) => fromKey),
    );
    // While keys change hands, a key can be the one a row leaves and the one another took: what
    // this statement brought to the key came with the row it wrote there.
    const moving = changes.flatMap((change, k) =>
      need(ends[k])
        .filter((rowId) => rowId > lastForward === repeated(change))
        .map((rowId) => ({ rowId, change })),
    );
    // A row that moved often has many old keys.
    for (let from = 0; from < moving.length; from += STEP_FORWARDS) {
      const step = moving.slice(from, from + STEP_FORWARDS);
      const now = this.#now();
      const forwards = await now.rows(step.map(({ rowId }) => rowId));
      const moves = forwards.flatMap((old, k): ForwardChange[] => {
        const { fromKey, toRef, to } = need(step[k]).change;
        if (!now.endsAt(table.id, old, fromKey)) return [];
        const own = old.ordinal > before.last;
        const noticedTo = own ? null : (old.noticedTo ?? old.to);
        return [{ old, next: { ...old, toRef, to, noticedTo } }];
      });
      await this.#steps(
        moves,
        ({ next }) => sizeOf(next),
        (part) => this.#writer().update(part),
      );
      await pause();
    }
  }

  // ── The statement's end ──────────────────────────────────────────────────────────────────────

  /** After the statement's last row and its checks. */
  async finish(): Promise<void> {
    await this.#endWatch();
    if (!this.#written) return;
    const before = await this.#start();
    let { last } = before;
    const through = before.last + this.#given;
    for (let from = before.last + 1; from <= through; from += STEP_FORWARDS) {
      const inUse: StoredForward[] = [];
      for (const forward of await this.#now().byOrdinal(range(from, through))) {
        const table = need(this.stored.catalog.table(refTable(forward.fromRef)));
        if ((await this.#statement.holders(table, this.#keyFrom(table, forward))) > 0)
          inUse.push(forward);
        else last = forward.ordinal;
      }
      await this.#steps(inUse, sizeOf, (part) => this.#writer().delete(part));
      await pause();
    }
    const { cleaned, lost } = await this.#clean(before, last, 2 * this.#given + CLEANED_FORWARDS);
    await this.#record({ last, cleaned, lost: Math.max(lost, this.#lost) });
  }

  #keyFrom(table: TableDef, forward: StoredForward): Uint8Array {
    return this.stored.keyOf(table.id, forward.from);
  }

  async #record(ledger: ForwardLedger): Promise<void> {
    const now = this.#now();
    const row = now.any ? (await now.byOrdinal([0]))[0] : undefined;
    const next = ledgerRow(ledger);
    if (row === undefined) await this.#writer().insert([next]);
    else if (row.to.some((byte, k) => byte !== next.to[k]))
      await this.#writer().update([{ old: row, next }]);
  }

  /** Deletes the oldest forwards that have expired, looking at up to `budget` ordinals. */
  async #clean(
    { cleaned, lost }: ForwardLedger,
    last: number,
    budget: number,
  ): Promise<Pick<ForwardLedger, "cleaned" | "lost">> {
    const through = Math.min(last, cleaned + budget);
    while (cleaned < through) {
      const ordinals = range(cleaned + 1, through);
      const forwards = await this.#now().byOrdinal(ordinals);
      const kept = forwards.findIndex(({ expiresAt }) => expiresAt > this.clock.now);
      const expired = kept < 0 ? forwards : forwards.slice(0, kept);
      await this.#steps(expired, sizeOf, (part) => this.#writer().delete(part));
      lost = expired.at(-1)?.ordinal ?? lost;
      cleaned = kept < 0 ? need(ordinals.at(-1)) : need(forwards[kept]).ordinal - 1;
      if (kept >= 0) break;
      await pause();
    }
    return { cleaned, lost };
  }

  /** Deletes expired forwards among the next `budget` ordinals; true when more may follow. */
  async cleanUp(budget: number): Promise<boolean> {
    if (!this.stored.any) return false;
    const before = await this.#start();
    const next = await this.#clean(before, before.last, budget);
    if (next.cleaned === before.cleaned) return false;
    // `finish` records it.
    this.#ledger = { ...before, ...next };
    this.#written = true;
    return next.cleaned - before.cleaned >= budget && next.cleaned < before.last;
  }

  /** The table is dropped, and its forwards with it. */
  async forget(tableId: number): Promise<void> {
    if (!this.stored.any) return;
    const { cleaned, last } = await this.#start();
    for (let from = cleaned + 1; from <= last; from += STEP_FORWARDS) {
      const forwards = await this.#now().byOrdinal(range(from, last));
      const own = forwards.filter(({ fromRef }) => refTable(fromRef) === tableId);
      await this.#steps(own, sizeOf, (part) => this.#writer().delete(part));
      await pause();
    }
  }

  async #start(): Promise<ForwardLedger & { readonly rowId: number | null }> {
    return (this.#ledger ??= await this.stored.ledger());
  }

  #writer(): ForwardWriter {
    this.#written = true;
    return this.#statement.forwardWriter;
  }

  async #steps<T>(
    items: readonly T[],
    size: (item: T) => number,
    write: (part: readonly T[]) => MaybePromise<void>,
  ): Promise<void> {
    for (let from = 0; from < items.length;) {
      let to = from;
      let bytes = 0;
      while (to < items.length && to - from < STEP_FORWARDS && bytes < STEP_BYTES)
        bytes += size(need(items[to++]));
      const done = write(items.slice(from, to));
      if (done instanceof Promise) await done;
      from = to;
    }
  }
}

const sizeOf = (forward: NewForward): number =>
  2 * (forward.from.length + forward.to.length) + (forward.noticedTo?.length ?? 0) + 64;

/** `from` to `through`, at most a step of them. */
const range = (from: number, through: number): number[] =>
  Array.from({ length: Math.min(STEP_FORWARDS, through - from + 1) }, (_, k) => from + k);

/** Copies of the keys of the active rows, by row. */
function keysOf(
  columns: readonly Vector[],
  rows: Uint16Array | null,
  count: number,
): Map<number, Uint8Array> {
  const keys = new Map<number, Uint8Array>();
  eachKey(columns, rows, count, (row, key) => keys.set(row, key.slice()));
  return keys;
}

const pause = async (): Promise<void> => {
  if (taskClock.due()) await yieldTask();
};
