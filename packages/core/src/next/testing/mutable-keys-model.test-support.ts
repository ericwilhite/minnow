/**
 * What primary keys that change must do, as a small model: rows, references, and one forward for
 * each key that no row holds any more. It is written from the documented rules (docs, offline sync
 * and rekeying) and never from the engine's code or answers.
 *
 * - A key is a tuple of small numbers. The world that runs the engine renders them as INTEGER, TEXT,
 *   UUID and so on (mutable-keys-world.test-support.ts).
 * - A forward ends at the key its row has now. So a row that moves takes the ends of all forwards that
 *   lead to it along, also when a swap or a shift leaves its key in use. The row of an old key can
 *   be deleted; the forward then names whatever row takes the key.
 * - A refused statement answers with every rule it breaks. Which one the engine meets first is not
 *   this model's business (referential-first-rule-pglite.test.ts).
 */
export type Key = readonly number[];
export type Cell = number | null;
export type Row = Readonly<Record<string, Cell>>;

export type Action = "FOLLOW" | "CASCADE" | "NO ACTION" | "RESTRICT" | "SET NULL" | "SET DEFAULT";

export interface Reference {
  readonly columns: readonly string[];
  readonly to: string;
  readonly enforced: boolean;
  readonly onUpdate: Action;
  readonly onDelete: Exclude<Action, "FOLLOW">;
}

export interface Table {
  readonly name: string;
  readonly key: readonly string[];
  readonly references: readonly Reference[];
  /** Nullable columns with a unique constraint each. */
  readonly unique: readonly string[];
  /** Every other column, which nothing but a write by value changes. */
  readonly plain: readonly string[];
  /** A CHECK refuses `FORBIDDEN` in the first column of the key. */
  readonly checked: boolean;
  /** Triggers write each change of a row into the log. */
  readonly logged: boolean;
}

/** A key a CHECK refuses, and the key each reference column defaults to. */
export const FORBIDDEN = 99;
export const FALLBACK = 100;

export interface Change {
  readonly table: string;
  readonly from: Key;
  readonly to: Key;
  /** The number of the statement that retired the key. */
  readonly statement: number;
}
export interface Logged {
  readonly event: "insert" | "update" | "delete";
  readonly table: string;
  readonly from: Cell;
  readonly to: Cell;
}
export interface Forward {
  readonly from: Key;
  readonly to: Key;
  readonly until: number;
}

/** SQLSTATEs; `P0002` is `MissingKeyError`. */
export type Refusal = "21000" | "23001" | "23502" | "23503" | "23505" | "23514" | "P0002";
export type Outcome = { readonly affected: number } | { readonly refused: ReadonlySet<Refusal> };

/** `value`, which the caller knows to be there. */
export function sure<T>(value: T | null | undefined): T {
  if (value === null || value === undefined) throw new Error("a value is missing");
  return value;
}

export const token = (key: Key): string => key.join("/");
export const keyOf = (row: Row, columns: readonly string[]): Key | null => {
  const key = columns.map((column) => row[column] ?? null);
  return key.includes(null) ? null : (key as number[]);
};
export const withKey = (row: Row, columns: readonly string[], key: Key | null): Row => ({
  ...row,
  ...Object.fromEntries(columns.map((column, at) => [column, key?.[at] ?? null])),
});

/** SQL's answer to `columns = key`: null where a null column leaves it open. */
export function equal(row: Row, columns: readonly string[], key: Key): boolean | null {
  const cells = columns.map((column) => row[column] ?? null);
  if (cells.some((cell, at) => cell !== null && cell !== key[at])) return false;
  return cells.includes(null) ? null : true;
}

type Moved = ReadonlyMap<string, Key>;
interface Saved {
  readonly rows: ReadonlyArray<readonly [string, Map<string, Row>]>;
  readonly forwards: ReadonlyArray<readonly [string, Map<string, Forward>]>;
  readonly changes: readonly Change[];
  readonly log: readonly Logged[];
}

export class KeyModel {
  readonly rows = new Map<string, Map<string, Row>>();
  readonly forwards = new Map<string, Map<string, Forward>>();
  /** The keys that were retired, in the order of the statements: what a listener is told. */
  changes: Change[] = [];
  log: Logged[] = [];
  now = 0;
  #refused = new Set<Refusal>();
  #statements = 0;
  #retiring: Array<Omit<Change, "statement">> = [];

  /** A `retention` of 0 turns forwarding off: nothing is recorded or followed. */
  constructor(
    readonly tables: readonly Table[],
    public retention: number,
  ) {
    for (const { name } of tables) {
      this.rows.set(name, new Map());
      this.forwards.set(name, new Map());
    }
  }

  table(name: string): Table {
    const table = this.tables.find((one) => one.name === name);
    if (table === undefined) throw new Error(`no table ${name}`);
    return table;
  }
  #rowsOf(name: string): Map<string, Row> {
    return sure(this.rows.get(name));
  }
  protected forwardsOf(name: string): Map<string, Forward> {
    return sure(this.forwards.get(name));
  }
  all(name: string): Row[] {
    return [...this.#rowsOf(name).values()];
  }
  has(name: string, key: Key): boolean {
    return this.#rowsOf(name).has(token(key));
  }

  // ── Which key a key stands for ────────────────────────────────────────────────────────────
  protected active(forward: Forward): boolean {
    return this.retention > 0 && this.now < forward.until;
  }
  /** The active forward from `key`, if it is a retired one. */
  retired(name: string, key: Key): Forward | null {
    const forward = this.forwardsOf(name).get(token(key));
    return forward !== undefined && this.active(forward) ? forward : null;
  }
  /** The key that `key` stands for: its own, or that of the row that held it. */
  current(name: string, key: Key): Key {
    const forward = this.retired(name, key);
    if (forward !== null) return this.current(name, forward.to);
    const table = this.table(name);
    const swapped = keyOf(this.#currentReferences(table, withKey({}, table.key, key)), table.key);
    return swapped === null || token(swapped) === token(key) ? key : this.current(name, swapped);
  }
  /** `row` as it is stored: each reference that `writes` a column of names the current key. */
  #currentReferences(
    table: Table,
    row: Row,
    writes: (column: string) => boolean = () => true,
  ): Row {
    let next = row;
    for (const { columns, to } of table.references) {
      if (!columns.some(writes)) continue;
      const key = keyOf(next, columns);
      if (key !== null) next = withKey(next, columns, this.current(to, key));
    }
    return next;
  }
  /** What a constant stands for where it is compared with `columns` of a table. */
  compared(name: string, columns: readonly string[], key: Key): Key {
    const table = this.table(name);
    if (token2(columns) === token2(table.key)) return this.current(name, key);
    const reference = table.references.find((one) => token2(one.columns) === token2(columns));
    return reference === undefined ? key : this.current(reference.to, key);
  }

  // ── Statements ────────────────────────────────────────────────────────────────────────────
  save(): Saved {
    return {
      rows: [...this.rows].map(([name, rows]) => [name, new Map(rows)]),
      forwards: [...this.forwards].map(([name, all]) => [name, new Map(all)]),
      changes: [...this.changes],
      log: [...this.log],
    };
  }
  restore(saved: Saved): void {
    for (const [name, rows] of saved.rows) this.rows.set(name, new Map(rows));
    for (const [name, all] of saved.forwards) this.forwards.set(name, new Map(all));
    this.changes = [...saved.changes];
    this.log = [...saved.log];
  }
  /** All of `work`, or nothing of it. */
  #statement(work: () => number): Outcome {
    const saved = this.save();
    this.#refused = new Set();
    this.#retiring = [];
    this.#statements++;
    const affected = work();
    for (const { name, references, key, checked } of this.tables)
      for (const row of this.all(name)) {
        if (checked && row[sure(key[0])] === FORBIDDEN) this.#refused.add("23514");
        for (const { enforced, columns, to } of references) {
          const parent = keyOf(row, columns);
          if (enforced && parent !== null && !this.has(to, parent)) this.#refused.add("23503");
        }
      }
    if (this.#refused.size > 0) {
      this.restore(saved);
      return { refused: this.#refused };
    }
    for (const { table, from, to } of this.#retiring)
      if (this.retires(table, from)) this.record(table, from, to);
    for (const { name } of this.tables)
      for (const [key] of this.#rowsOf(name)) this.taken(name, key);
    return { affected };
  }
  /** A live row holds the key: whatever forward it had is over. */
  protected taken(name: string, key: string): void {
    this.forwardsOf(name).delete(key);
  }
  /** Whether the statement leaves `key` without a row. */
  protected retires(name: string, key: Key): boolean {
    return !this.has(name, key);
  }
  protected record(name: string, from: Key, to: Key): void {
    if (this.retention === 0) return;
    this.forwardsOf(name).set(token(from), { from, to, until: this.now + this.retention });
    this.changes.push({ table: name, from, to, statement: this.#statements });
  }

  /**
   * `skip` is ON CONFLICT DO NOTHING; `replace` is an upsert, for the rows `guard` accepts. With
   * `on` the statement names that unique column instead of the key: `replace` then sets `v`.
   */
  insert(
    name: string,
    given: readonly Row[],
    conflict: "refuse" | "skip" | "replace" = "refuse",
    guard: (row: Row) => boolean = () => true,
    on: string | null = null,
  ): Outcome {
    const table = this.table(name);
    return this.#statement(() => {
      const touched = new Set<string>();
      let affected = 0;
      // Only an upsert by the key changes other unique columns.
      this.#checkedLater = conflict === "replace" && on === null ? table : null;
      for (const row of given) {
        if (on !== null) {
          const value = row[on] ?? null;
          const held = value === null ? undefined : this.all(name).find((one) => one[on] === value);
          if (held !== undefined && conflict === "skip") continue;
          if (value !== null && conflict === "replace") {
            if (touched.has(String(value))) this.#refused.add("21000");
            touched.add(String(value));
          }
          if (held !== undefined) {
            if (!guard(held)) continue;
            affected++;
            this.#update(table, [[held, { ...held, v: row.v ?? null }]]);
            continue;
          }
        }
        const asGiven = sure(keyOf(row, table.key));
        const stored = this.#currentReferences(table, row);
        const key = sure(keyOf(stored, table.key));
        if (conflict === "replace" && on === null) {
          const at = this.current(name, asGiven);
          if (touched.has(token(at))) this.#refused.add("21000");
          touched.add(token(at));
          const held = this.#rowsOf(name).get(token(at));
          if (held !== undefined && !guard(held)) continue;
          affected++;
          const next = withKey(stored, table.key, at);
          if (held === undefined) this.#insertRow(table, next);
          else this.#update(table, [[held, next]]);
          continue;
        }
        const taken =
          this.takes(name, asGiven) || this.takes(name, key) || this.#repeats(table, stored);
        if (taken && conflict === "skip" && on === null) continue;
        if (taken) this.#refused.add("23505");
        affected++;
        this.#insertRow(table, stored);
      }
      if (this.#checkedLater !== null) {
        this.#checkedLater = null;
        const rows = this.all(name);
        for (const column of table.unique) {
          const values = rows.map((row) => row[column] ?? null).filter((value) => value !== null);
          if (new Set(values).size < values.length) this.#refused.add("23505");
        }
      }
      return affected;
    });
  }
  /** Whether no new row can get `key`: a row has it, or it is a retired one. */
  protected takes(name: string, key: Key): boolean {
    return this.has(name, key) || this.retired(name, key) !== null;
  }
  #insertRow(table: Table, row: Row): void {
    if (this.#repeats(table, row)) this.#refused.add("23505");
    const key = sure(keyOf(row, table.key));
    this.#rowsOf(table.name).set(token(key), row);
    this.#logs(table, "insert", null, row);
  }
  /** The table whose unique columns are checked when the statement ends. */
  #checkedLater: Table | null = null;
  #repeats(table: Table, row: Row): boolean {
    if (table === this.#checkedLater) return false;
    return table.unique.some(
      (column) =>
        row[column] !== null && this.all(table.name).some((one) => one[column] === row[column]),
    );
  }

  /**
   * `next` gives the row to store, with old keys where the statement wrote old keys. `sets` names
   * the columns it writes, also with the value they had.
   */
  update(
    name: string,
    picked: readonly Row[],
    next: (row: Row) => Row,
    sets: readonly string[] = [],
  ): Outcome {
    const table = this.table(name);
    return this.#statement(() => {
      this.#update(
        table,
        picked.map((row) => {
          const given = next(row);
          const asGiven = sure(keyOf(given, table.key));
          const stored = this.#currentReferences(
            table,
            given,
            (column) => sets.includes(column) || given[column] !== row[column],
          );
          const key = sure(keyOf(stored, table.key));
          if (token(asGiven) !== token(sure(keyOf(row, table.key))))
            if (this.retired(name, asGiven) !== null || this.retired(name, key) !== null)
              this.#refused.add("23505");
          return [row, stored];
        }),
      );
      return picked.length;
    });
  }
  /** Changes rows all at once, then what references them. */
  #update(
    table: Table,
    pairs: ReadonlyArray<readonly [Row, Row]>,
    { silent = false, merging = false } = {},
  ): void {
    const rows = this.#rowsOf(table.name);
    const moved = new Map<string, Key>();
    for (const [old] of pairs) rows.delete(token(sure(keyOf(old, table.key))));
    for (const [old, next] of pairs) {
      const from = sure(keyOf(old, table.key));
      const to = keyOf(next, table.key);
      if (to === null) {
        this.#refused.add("23502");
        continue;
      }
      if (rows.has(token(to)) || this.#repeats(table, next)) this.#refused.add("23505");
      rows.set(token(to), next);
      if (!silent) this.#logs(table, "update", old, next);
      if (token(from) === token(to)) continue;
      moved.set(token(from), to);
      this.#retiring.push({ table: table.name, from, to });
    }
    if (moved.size > 0) this.#follow(table.name, moved, merging);
  }
  /** Takes the forwards that end at a moved row, and the rows that reference it, along. */
  #follow(parent: string, moved: Moved, merging: boolean): void {
    this.moveEnds(parent, moved);
    for (const child of this.tables)
      for (const reference of child.references) {
        if (reference.to !== parent) continue;
        const pairs: Array<readonly [Row, Row]> = [];
        for (const row of this.all(child.name)) {
          const from = keyOf(row, reference.columns);
          const to = from === null ? undefined : moved.get(token(from));
          if (from === null || to === undefined) continue;
          const action = reference.enforced && !merging ? reference.onUpdate : "FOLLOW";
          if (action === "RESTRICT") this.#refused.add("23001");
          else if (action !== "NO ACTION")
            pairs.push([row, withKey(row, reference.columns, this.acted(action, from, to))]);
        }
        this.#update(child, pairs, { merging });
      }
  }
  protected acted(action: Action, _from: Key, to: Key): Key | null {
    if (action === "SET NULL") return null;
    return action === "SET DEFAULT" ? to.map(() => FALLBACK) : to;
  }
  protected moveEnds(name: string, moved: Moved): void {
    const all = this.forwardsOf(name);
    for (const [from, forward] of all)
      all.set(from, { ...forward, to: moved.get(token(forward.to)) ?? forward.to });
  }

  delete(name: string, picked: readonly Row[]): Outcome {
    return this.#statement(() => {
      this.#delete(this.table(name), picked);
      return picked.length;
    });
  }
  #delete(table: Table, picked: readonly Row[]): void {
    const gone = new Set<string>();
    for (const row of picked) {
      const key = token(sure(keyOf(row, table.key)));
      if (!this.#rowsOf(table.name).delete(key)) continue;
      gone.add(key);
      this.#logs(table, "delete", row, null);
    }
    if (gone.size === 0) return;
    for (const child of this.tables)
      for (const { to, enforced, columns, onDelete } of child.references) {
        if (to !== table.name || !enforced) continue;
        const held = this.all(child.name).filter((row) => {
          const key = keyOf(row, columns);
          return key !== null && gone.has(token(key));
        });
        if (onDelete === "RESTRICT" && held.length > 0) this.#refused.add("23001");
        else if (onDelete === "CASCADE") this.#delete(child, held);
        else if (onDelete === "SET NULL" || onDelete === "SET DEFAULT")
          this.#update(
            child,
            held.map((row) => [
              row,
              withKey(row, columns, onDelete === "SET NULL" ? null : columns.map(() => FALLBACK)),
            ]),
          );
      }
  }

  /** The row of `from` disappears into the row of `to`, which takes all references to it. */
  merge(name: string, from: Key, to: Key): Outcome {
    const table = this.table(name);
    return this.#statement(() => {
      const source = this.current(name, from);
      const target = this.current(name, to);
      if (!this.has(name, source) || !this.has(name, target)) {
        this.#refused.add("P0002");
        return 0;
      }
      if (token(source) === token(target)) return 0;
      this.#rowsOf(name).delete(token(source));
      this.#retiring.push({ table: table.name, from: source, to: target });
      this.#follow(name, new Map([[token(source), target]]), true);
      return 1;
    });
  }

  #logs(table: Table, event: Logged["event"], old: Row | null, next: Row | null): void {
    if (!table.logged) return;
    const column = sure(table.key.at(-1));
    this.log.push({
      event,
      table: table.name,
      from: old?.[column] ?? null,
      to: next?.[column] ?? null,
    });
  }
}

const token2 = (columns: readonly string[]): string => columns.join("/");
