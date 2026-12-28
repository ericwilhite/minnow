/**
 * Random schemas and random steps for the mutable-key suites. A step is one thing an app does, told
 * twice: to the model, and to the engine. Keys are drawn from what the model holds, so that steps
 * meet live, retired, expired and free keys often.
 */
import type { KeyInput, Param, Result, SqlExecutor } from "../owner/api.js";
import { mulberry32 } from "../../testing/seeds.js";
import {
  FALLBACK,
  FORBIDDEN,
  keyOf,
  token,
  type Cell,
  type Key,
  type KeyModel,
  type Outcome,
  type Reference,
  type Row,
  sure,
} from "./mutable-keys-model.test-support.js";
import {
  formsFor,
  holding,
  KINDS,
  type Constants,
  type Form,
  type Kind,
} from "./mutable-keys-forms.test-support.js";
import {
  columnsOf,
  kindOf,
  lastKey,
  Values,
  type Shaped,
  type Writing,
} from "./mutable-keys-world.test-support.js";

export type Answer = { readonly affected: number } | { readonly refused: string };
export interface Step {
  readonly text: string;
  /** What it adds to the campaign's reach, once it was accepted. */
  readonly reaches: readonly string[];
  readonly model: (model: KeyModel) => Outcome;
  /** `mergeKey` tells no number of rows. */
  readonly uncounted?: true;
  readonly engine: (on: SqlExecutor) => Promise<Result | null>;
}

/** How a statement reaches the engine. */
const WAYS = ["literals", "parameters", "casts", "negated", "prepared", "batch"] as const;
type Way = (typeof WAYS)[number];

export class Draw {
  readonly #random: () => number;
  constructor(seed: number) {
    this.#random = mulberry32(seed);
  }
  below(n: number): number {
    return Math.floor(this.#random() * n);
  }
  chance(p: number): boolean {
    return this.#random() < p;
  }
  one<T>(from: readonly T[]): T {
    return from[this.below(from.length)] as T;
  }
  some<T>(from: readonly T[], count: number): T[] {
    const left = [...from];
    return Array.from({ length: Math.min(count, left.length) }, () => {
      const [taken] = left.splice(this.below(left.length), 1);
      return taken as T;
    });
  }
}

// ── Schemas ─────────────────────────────────────────────────────────────────────────────────
export function randomTables(draw: Draw): Shaped[] {
  const kind = draw.one(Object.values(KINDS)) as Kind;
  const composite = draw.chance(0.3);
  const shop = (column: string): Record<string, Kind> =>
    composite ? { [`${column}_shop`]: KINDS.integer } : {};
  const pointing = (column: string): string[] =>
    composite ? [`${column}_shop`, column] : [column];
  const enforced = draw.chance(0.4) ? 1 : 0.4;
  const reference = (
    columns: readonly string[],
    to: string,
    onUpdate: ReadonlyArray<Reference["onUpdate"]>,
    onDelete: ReadonlyArray<Reference["onDelete"]>,
  ): Reference => ({
    columns,
    to,
    enforced: draw.chance(enforced),
    onUpdate: draw.chance(0.5) ? "FOLLOW" : draw.one(onUpdate),
    onDelete: draw.one(onDelete),
  });
  const self = draw.chance(0.35);
  const triggers = draw.chance(0.4);
  const parent: Shaped = {
    name: "p",
    key: composite ? ["shop", "id"] : ["id"],
    references: self
      ? [reference(pointing("up"), "p", ["CASCADE", "SET NULL"], ["SET NULL", "CASCADE"])]
      : [],
    unique: draw.chance(0.5) ? ["u"] : [],
    plain: ["n", "v"],
    logged: !self && triggers,
    kinds: { id: kind, ...(self ? { up: kind, ...shop("up") } : {}) },
    indexed: draw.chance(0.5),
    checked: true,
    mark: "flag",
  };
  const child: Shaped = {
    name: "c",
    key: ["id"],
    references: [
      reference(
        pointing("r"),
        "p",
        ["CASCADE", "NO ACTION", "RESTRICT", "RESTRICT", "SET NULL", "SET DEFAULT"],
        ["CASCADE", "NO ACTION", "SET NULL", "SET DEFAULT"],
      ),
    ],
    unique: [],
    plain: ["n", "v"],
    logged: triggers && draw.chance(0.7),
    kinds: { r: kind, ...shop("r") },
    indexed: draw.chance(0.5),
    checked: true,
    mark: "flag",
  };
  // A child's key holds its reference, or is its reference.
  const lineKey = [...pointing("r"), ...(draw.chance(0.7) ? ["line"] : [])];
  const line: Shaped = {
    name: "d",
    key: lineKey,
    references: [
      reference(
        pointing("r"),
        "p",
        ["CASCADE", "NO ACTION", "SET DEFAULT"],
        ["CASCADE", "NO ACTION"],
      ),
    ],
    unique: [],
    plain: ["n", "v"],
    logged: triggers && draw.chance(0.5),
    kinds: { r: kind, ...shop("r") },
    indexed: draw.chance(0.5),
    checked: true,
    mark: "flag",
  };
  const note: Shaped = {
    name: "e",
    key: ["id"],
    references: [reference(lineKey, "d", ["CASCADE"], ["CASCADE", "SET NULL"])],
    unique: [],
    plain: ["n", "v"],
    logged: false,
    kinds: { r: kind, ...shop("r") },
    indexed: draw.chance(0.5),
    checked: true,
    mark: "flag",
  };
  const tables = [
    parent,
    child,
    ...(draw.chance(0.6) ? [line, ...(draw.chance(0.6) ? [note] : [])] : []),
  ];
  const text = draw.chance(0.7);
  return tables.map((table) => ({
    ...table,
    checked: true,
    mark: text && kindOf(table, lastKey(table)).name !== "date" ? "text" : "flag",
  }));
}

/**
 * Whether a MERGE may change a key whatever then happens to the rows that refer to it. The engine
 * still refuses it (0A000) beside an ON UPDATE action and beside a trigger on a table that follows.
 */
const MERGE_FIRES_ACTIONS = false as boolean;
const merges = (tables: readonly Shaped[]): boolean =>
  MERGE_FIRES_ACTIONS ||
  tables.every(({ logged, references }) =>
    references.every(({ enforced, onUpdate }) => !logged && (!enforced || onUpdate === "FOLLOW")),
  );

// ── Steps ───────────────────────────────────────────────────────────────────────────────────
/** What the steps need of the world they run in. */
export interface Setting {
  readonly tables: readonly Shaped[];
  input(table: Shaped, key: Key): KeyInput;
  compact(): Promise<void>;
}

export class History {
  /** Every key a step has named, by table: each keeps being asked for. */
  readonly named = new Map<string, Map<string, Key>>();
  #n = 0;

  constructor(
    readonly world: Setting,
    readonly model: KeyModel,
    readonly draw: Draw,
    /** Only what another database can run too: statements, no methods. */
    private readonly plain = false,
  ) {
    for (const { name } of world.tables) this.named.set(name, new Map());
  }
  /** How often a rekey moves every row of its table. Parents then start with enough rows. */
  wide = 0;
  #wides = 0;

  get tables(): readonly Shaped[] {
    return this.world.tables;
  }
  #name(table: Shaped, key: Key): Key {
    this.named.get(table.name)?.set(token(key), key);
    return key;
  }
  keys(table: Shaped): Key[] {
    return [...sure(this.named.get(table.name)).values()];
  }

  // Keys by what the model says of them.
  #live(table: Shaped, spare = true): Key[] {
    return this.model
      .all(table.name)
      .map((row) => sure(keyOf(row, table.key)))
      .filter((key) => !spare || key.at(-1) !== FALLBACK);
  }
  #retired(table: Shaped): Key[] {
    return this.keys(table).filter((key) => this.model.retired(table.name, key) !== null);
  }
  #free(table: Shaped): Key {
    const { draw } = this;
    for (let tries = 0; ; tries++) {
      const key = table.key.map((column) => {
        if (column === "id") return table.name === "p" ? draw.below(26) - 6 : 1 + draw.below(40);
        if (column === "line") return 1 + draw.below(5);
        // The reference in a child's key names a parent, while one is left without a child.
        if (column === "r") return tries < 20 ? this.#parent() : 30 + draw.below(60);
        return 1 + draw.below(2);
      });
      if (!this.model.has(table.name, key) && this.model.retired(table.name, key) === null)
        return this.#name(table, key);
    }
  }
  /** The last part of a parent's key: often an old one. */
  #parent(): number {
    const parent = sure(this.tables[0]);
    const old = this.#retired(parent);
    const from = old.length > 0 && this.draw.chance(0.35) ? old : this.#live(parent, false);
    return sure(this.draw.one(from).at(-1));
  }
  /** `key`, or a retired key that leads to it. */
  #alias(table: Shaped, key: Key): Key {
    const old = this.#retired(table).filter(
      (one) => token(this.model.current(table.name, one)) === token(key),
    );
    return old.length > 0 && this.draw.chance(0.6) ? this.draw.one(old) : key;
  }
  /** Any key to ask for: live, retired, expired or never used. */
  any(table: Shaped): Key {
    const known = this.keys(table);
    if (known.length === 0 || this.draw.chance(0.1)) return this.#free(table);
    const old = this.#retired(table);
    return this.draw.one(old.length > 0 && this.draw.chance(0.6) ? old : known);
  }

  #row(table: Shaped, key: Key): Row {
    const { draw } = this;
    const row: Record<string, Cell> = Object.fromEntries(
      table.key.map((column, at) => [column, sure(key[at])]),
    );
    for (const reference of table.references) {
      if (reference.columns.every((column) => table.key.includes(column))) continue;
      const parent = sure(this.tables.find(({ name }) => name === reference.to));
      const live = this.#live(parent, false);
      const chosen =
        draw.chance(0.15) || live.length === 0
          ? null
          : !reference.enforced && draw.chance(0.15)
            ? this.#free(parent)
            : draw.chance(0.25)
              ? this.any(parent)
              : this.#alias(parent, draw.one(live));
      reference.columns.forEach((column, at) => (row[column] = chosen?.[at] ?? null));
    }
    for (const column of table.unique) row[column] = draw.chance(0.3) ? null : draw.below(40);
    row.n = ++this.#n;
    row.v = draw.below(6);
    return row;
  }

  start(): Step[] {
    const steps: Step[] = [];
    for (const table of this.tables) {
      const composite = table.key.length - 1;
      const rows: Row[] = [];
      if (table.name === "p")
        rows.push(this.#row(table, [...Array<number>(composite).fill(FALLBACK), FALLBACK]));
      if (table.name === "p" && this.wide > 0) {
        const keys = Array.from({ length: 14 }, () => this.#free(table));
        for (const key of new Map(keys.map((one) => [token(one), one])).values())
          rows.push({
            ...this.#row(table, key),
            ...Object.fromEntries(table.unique.map((column) => [column, null])),
          });
      }
      const step = this.#insert(table, rows, "refuse", null, "literals");
      if (rows.length > 0) steps.push(step);
    }
    return steps;
  }

  next(inTransaction = false): Step {
    const { draw } = this;
    const table = draw.chance(0.5) ? sure(this.tables[0]) : draw.one(this.tables);
    const live = this.#live(table);
    const dice = draw.below(100);
    if (live.length < 2 || dice < 22) return this.#anyInsert(table);
    if (dice < 38) return this.#change(table, live);
    if (dice < 76) return this.#rekey(table, live);
    if (dice < 86) return this.#delete(table);
    if (this.plain) return this.#anyInsert(table);
    if (dice < 97 || inTransaction) return this.#merge(table, live);
    return {
      text: "compact()",
      reaches: ["compacted"],
      model: () => ({ affected: 0 }),
      engine: async () => {
        await this.world.compact();
        return null;
      },
    };
  }

  #way(...without: readonly Way[]): Way {
    return this.draw.one(
      WAYS.filter((way) => !without.includes(way) && !(this.plain && way === "batch")),
    );
  }
  /** Runs `sql(values)` in the given way. */
  #sql(way: Way, sql: (values: Values) => string): Pick<Step, "text" | "engine"> {
    const writing: Writing = way === "prepared" || way === "batch" ? "parameters" : way;
    const values = new Values(writing);
    const text = sql(values);
    return {
      text: `${text}${values.params.length > 0 ? `  ${show(values.params)}` : ""}  [${way}]`,
      engine: async (on) => {
        if (way !== "prepared") return on.execute(text, values.params);
        const prepared = await on.prepare(text);
        try {
          return await prepared.execute(values.params);
        } finally {
          prepared.close();
        }
      },
    };
  }

  #anyInsert(table: Shaped): Step {
    const { draw } = this;
    const conflict = draw.one([
      "refuse",
      "refuse",
      "refuse",
      "skip",
      "replace",
      "replace",
    ] as const);
    const seen = new Set<string>();
    const guard = conflict === "replace" && draw.chance(0.4) ? 1 + draw.below(5) : null;
    const rows: Row[] = [];
    for (let count = 1 + draw.below(3); count > 0; count--) {
      const old = this.#retired(table);
      const held = this.#live(table);
      const key =
        old.length > 0 && draw.chance(conflict === "refuse" ? 0.15 : 0.45)
          ? draw.one(old)
          : held.length > 0 && draw.chance(conflict === "refuse" ? 0.05 : 0.3)
            ? draw.one(held)
            : this.#free(table);
      const at = token(this.model.current(table.name, key));
      // Two rows for one key are refused, whatever a guard would say of the second.
      if (seen.has(at) && (guard !== null || draw.chance(0.4))) continue;
      seen.add(at);
      rows.push(this.#row(table, key));
    }
    if (this.plain) this.#keepValuesApart(table, rows);
    const on = table.unique[0];
    if (on === undefined || conflict === "refuse" || !draw.chance(0.5))
      return this.#insert(table, rows, conflict, guard, this.#way());
    // Every row finds its value, or most do not: a retired key without a conflict refuses them all.
    // As with keys, no two rows for one value where there is a guard.
    const found = draw.chance(0.6);
    let values = this.model
      .all(table.name)
      .map((row) => row[on] ?? null)
      .filter((value) => value !== null);
    const given = rows.map((row) => {
      if (values.length === 0 || !(found || draw.chance(0.3))) return row;
      const value = draw.one(values);
      if (guard !== null || found) values = values.filter((other) => other !== value);
      return { ...row, [on]: value };
    });
    const action = guard === null ? draw.one(["skip", "replace"] as const) : conflict;
    return this.#insert(table, given, action, guard, this.#way("batch"), on);
  }
  /**
   * PostgreSQL checks a unique column after each row, Minnow when the statement ends (docs: ddl). So
   * no row takes a value from another that the statement writes too.
   */
  #keepValuesApart(table: Shaped, rows: Row[]): void {
    const written = new Set(rows.map((row) => token(sure(keyOf(row, table.key)))));
    for (const column of table.unique)
      rows.forEach((row, at) => {
        const holder = this.model
          .all(table.name)
          .find((one) => one[column] !== null && one[column] === row[column]);
        const key = holder === undefined ? null : token(sure(keyOf(holder, table.key)));
        if (key !== null && key !== token(sure(keyOf(row, table.key))) && written.has(key))
          rows[at] = { ...row, [column]: null };
      });
  }
  #insert(
    table: Shaped,
    rows: readonly Row[],
    conflict: "refuse" | "skip" | "replace",
    guard: number | null,
    way: Way,
    /** The unique column that ON CONFLICT names instead of the key. */
    on: string | null = null,
  ): Step {
    const columns = columnsOf(table);
    const others = columns.filter((column) => !table.key.includes(column));
    const retired = rows.some(
      (row) => this.model.retired(table.name, sure(keyOf(row, table.key))) !== null,
    );
    const reaches = [
      ...(retired && conflict !== "refuse"
        ? [`${conflict} by a retired key${on === null ? "" : ", on another column"}`]
        : []),
      ...(retired && guard !== null && on === null ? ["guarded upsert by a retired key"] : []),
      ...(way === "batch" ? [`batch ${conflict}`] : []),
      ...this.#writesOld(table, rows),
    ];
    const model = (m: KeyModel): Outcome =>
      m.insert(table.name, rows, conflict, (row) => guard === null || sure(row.v) < guard, on);
    if (way === "batch")
      return {
        text: `${conflict === "replace" ? "upsert" : "insert"}(${table.name}, ${show(rows)}, ${conflict}${guard === null ? "" : ` where v < ${String(guard)}`})`,
        reaches,
        model,
        engine: (on) => {
          const given = rows.map((row) => this.#values(table, row, columns));
          if (conflict === "replace")
            return on.upsert(
              table.name,
              given,
              guard === null ? {} : { conflictWhere: { column: "v", operator: "<", value: guard } },
            );
          return on.insert(table.name, given, { ignoreConflicts: conflict === "skip" });
        },
      };
    return {
      reaches,
      model,
      ...this.#sql(way, (values) => {
        const lines = rows.map(
          (row) =>
            `(${columns.map((column) => values.put(kindOf(table, column), row[column] ?? null)).join(", ")})`,
        );
        return `INSERT INTO ${table.name} (${columns.join(", ")}) VALUES ${lines.join(", ")}${
          conflict === "refuse"
            ? ""
            : conflict === "skip"
              ? ` ON CONFLICT${on === null ? "" : ` (${on})`} DO NOTHING`
              : ` ON CONFLICT (${on ?? table.key.join(", ")}) DO UPDATE SET ${(on === null
                  ? others
                  : ["v"]
                )
                  .map((column) => `${column} = excluded.${column}`)
                  .join(", ")}${guard === null ? "" : ` WHERE ${table.name}.v < ${String(guard)}`}`
        }`;
      }),
    };
  }
  #values(table: Shaped, row: Row, columns: readonly string[]): Record<string, Param> {
    return Object.fromEntries(
      columns.map((column) => {
        const n = row[column] ?? null;
        return [column, n === null ? null : kindOf(table, column).js(n)];
      }),
    );
  }
  #writesOld(table: Shaped, rows: readonly Row[]): string[] {
    return table.references.some(({ columns, to }) =>
      rows.some((row) => {
        const key = keyOf(row, columns);
        return key !== null && token(this.model.current(to, key)) !== token(key);
      }),
    )
      ? ["reference written by a retired key"]
      : [];
  }

  /** Which rows a statement picks: by a key, or by a reference, in any documented form. */
  #where(
    table: Shaped,
    narrow: boolean,
  ): {
    readonly rows: (m: KeyModel) => Row[];
    readonly sql: (values: Values) => string;
    readonly form: Form;
    readonly old: boolean;
  } {
    const { draw } = this;
    const { columns, kinds, a, b } = this.pick(table);
    const form = draw.one(formsFor(columns).filter(({ wide }) => !narrow || wide === undefined));
    const constants = (values: Values): Constants => values.constants(kinds, a, b);
    return {
      form,
      old: token(this.model.compared(table.name, columns, a)) !== token(a),
      sql: (values) => form.sql(columns, constants(values)),
      rows: (m) =>
        holding(
          m.all(table.name),
          columns,
          form,
          m.compared(table.name, columns, a),
          m.compared(table.name, columns, b),
        ),
    };
  }
  /** Columns of a table that hold a key, and two keys to compare them with. */
  pick(table: Shaped): {
    readonly columns: readonly string[];
    readonly kinds: readonly Kind[];
    readonly a: Key;
    readonly b: Key;
  } {
    const { draw } = this;
    const reference =
      table.references.length > 0 && draw.chance(0.4) ? draw.one(table.references) : null;
    const columns = reference === null ? table.key : reference.columns;
    const of =
      reference === null ? table : sure(this.tables.find(({ name }) => name === reference.to));
    return {
      columns,
      kinds: columns.map((column) => kindOf(table, column)),
      a: this.any(of),
      b: this.any(of),
    };
  }

  #change(table: Shaped, live: readonly Key[]): Step {
    const { draw } = this;
    const way = this.#way();
    const v = draw.below(6);
    const loose = table.references.filter(({ columns }) =>
      columns.every((column) => !table.key.includes(column)),
    );
    const reference = loose.length > 0 && draw.chance(0.5) ? draw.one(loose) : null;
    const set: Record<string, Cell> = { v };
    if (reference !== null) {
      const row = this.#row(table, draw.one(live));
      for (const column of reference.columns) set[column] = row[column] ?? null;
    }
    const written = this.#writesOld(table, [set]);
    if (way === "batch") {
      const picked = draw.some(live, 1 + draw.below(3)).map((key) => this.#alias(table, key));
      return {
        text: `update(${table.name}, keys ${show(picked)}, ${show(set)})`,
        reaches: [
          "batch update",
          ...written,
          ...(picked.some((key) => this.model.retired(table.name, key) !== null)
            ? ["batch update by a retired key"]
            : []),
        ],
        model: (m) =>
          m.update(
            table.name,
            m
              .all(table.name)
              .filter((row) =>
                picked.some(
                  (key) => token(m.current(table.name, key)) === token(sure(keyOf(row, table.key))),
                ),
              ),
            (row) => ({ ...row, ...set }),
            Object.keys(set),
          ),
        engine: (on) =>
          on.update(
            table.name,
            picked.map((key) =>
              this.#values(
                table,
                {
                  ...Object.fromEntries(table.key.map((column, at) => [column, sure(key[at])])),
                  ...set,
                },
                [...table.key, ...Object.keys(set)],
              ),
            ),
          ),
      };
    }
    const where = this.#where(table, draw.chance(0.7));
    return {
      reaches: [...written, ...(where.old ? ["update by a retired key"] : [])],
      model: (m) =>
        m.update(table.name, where.rows(m), (row) => ({ ...row, ...set }), Object.keys(set)),
      ...this.#sql(
        way,
        (values) =>
          `UPDATE ${table.name} SET ${Object.entries(set)
            .map(([column, n]) => `${column} = ${values.put(kindOf(table, column), n)}`)
            .join(", ")} WHERE ${where.sql(values)}`,
      ),
    };
  }

  #delete(table: Shaped): Step {
    const way = this.#way();
    if (way === "batch") {
      const live = this.#live(table);
      const picked = this.draw
        .some(live, 1 + this.draw.below(2))
        .map((key) => this.#alias(table, key));
      return {
        text: `delete(${table.name}, ${show(picked)})`,
        reaches: ["batch delete", "row of an old key deleted"],
        model: (m) =>
          m.delete(
            table.name,
            m
              .all(table.name)
              .filter((row) =>
                picked.some(
                  (key) => token(m.current(table.name, key)) === token(sure(keyOf(row, table.key))),
                ),
              ),
          ),
        engine: (on) =>
          on.delete(
            table.name,
            picked.map((key) =>
              this.#values(
                table,
                Object.fromEntries(table.key.map((column, at) => [column, sure(key[at])])),
                table.key,
              ),
            ),
          ),
      };
    }
    const where = this.#where(table, true);
    const kept = table.name === "p" ? ` AND ${lastKey(table)} <> ` : null;
    return {
      reaches: where.old ? ["delete by a retired key"] : [],
      model: (m) =>
        m.delete(
          table.name,
          where.rows(m).filter((row) => kept === null || row[lastKey(table)] !== FALLBACK),
        ),
      ...this.#sql(
        way,
        (values) =>
          `DELETE FROM ${table.name} WHERE (${where.sql(values)})${
            kept === null ? "" : `${kept}${values.put(kindOf(table, lastKey(table)), FALLBACK)}`
          }`,
      ),
    };
  }

  #merge(table: Shaped, live: readonly Key[]): Step {
    const { draw } = this;
    const [one, other] = draw.some(live, 2) as [Key, Key];
    const from = draw.chance(0.15)
      ? this.any(table)
      : // A key that already leads to the other row is a merge repeated.
        this.#alias(table, draw.chance(0.25) ? other : one);
    const to = draw.chance(0.1) ? this.any(table) : this.#alias(table, other);
    // The row that SET DEFAULT names must stay.
    const spare = (key: Key): boolean => this.model.current(table.name, key).at(-1) === FALLBACK;
    if (spare(from)) return this.#anyInsert(table);
    const twice =
      this.model.has(table.name, this.model.current(table.name, to)) &&
      token(this.model.current(table.name, from)) === token(this.model.current(table.name, to));
    return {
      text: `mergeKey(${table.name}, ${show(from)}, ${show(to)})`,
      reaches: twice ? ["merge repeated"] : ["merged"],
      model: (m) => m.merge(table.name, from, to),
      uncounted: true,
      engine: async (on) => {
        await on.mergeKey(table.name, this.world.input(table, from), this.world.input(table, to));
        return null;
      },
    };
  }

  #rekey(table: Shaped, live: readonly Key[]): Step {
    const { draw } = this;
    const last = lastKey(table);
    const sameGroup = (key: Key): Key[] =>
      live.filter((one) => token(one.slice(0, -1)) === token(key.slice(0, -1)));
    const start = draw.one(live);
    const group = sameGroup(start);
    const kind = kindOf(table, last);
    const shape = draw.one([
      "one",
      "one",
      "one",
      "chain",
      "swap",
      "cycle",
      "shift",
      "far",
    ] as const);

    if (shape === "shift" && kind.step !== undefined && group.length > 1) {
      const from = sure(draw.one(group).at(-1));
      const prefix = start.slice(0, -1);
      const step = draw.chance(0.7) ? 1 : -1;
      const moves = (row: Row): boolean =>
        table.key.slice(0, -1).every((column, at) => row[column] === prefix[at]) &&
        sure(row[last]) >= from &&
        sure(row[last]) < 60;
      for (const key of group) this.#name(table, [...prefix, sure(key.at(-1)) + step]);
      return {
        reaches: ["shift"],
        model: (m) =>
          m.update(table.name, m.all(table.name).filter(moves), (row) => ({
            ...row,
            [last]: sure(row[last]) + step,
          })),
        // A range compares stored keys, and one part of a key alone follows nothing: the prefix is
        // a live row's own. A child's reference is followed, but no live row holds a retired one.
        ...this.#sql(
          this.#way("batch"),
          (values) =>
            `UPDATE ${table.name} SET ${last} = ${last} ${step > 0 ? "+" : "-"} ${sure(kind.step)} WHERE ${[
              ...prefix.map(
                (n, at) =>
                  `${sure(table.key[at])} = ${values.put(kindOf(table, sure(table.key[at])), n)}`,
              ),
              `${last} >= ${values.put(kind, from)}`,
              `${last} < ${values.put(kind, 60)}`,
            ].join(" AND ")}`,
        ),
      };
    }

    const moves = new Map<string, readonly [Key, Key]>();
    const move = (from: Key, to: Key): void => {
      moves.set(token(from), [from, this.#name(table, to)]);
    };
    if (this.wide > 0 && draw.chance(this.wide)) {
      const first = 200 + 40 * this.#wides++;
      live.slice(0, 40).forEach((key, at) => {
        move(key, [...key.slice(0, -1), first + at]);
      });
      return this.#move(table, [...moves.values()], ["rekey"]);
    }
    const [a, b, c] = draw.some(group, 3);
    const near = (key: Key): Key => {
      const old = this.#retired(table);
      if (old.length > 0 && draw.chance(0.1)) return draw.one(old);
      if (draw.chance(0.05)) return draw.one(live);
      if (table.name === "p" && table.checked && draw.chance(0.08)) return key.map(() => FORBIDDEN);
      const free = this.#free(table);
      const kept = [...key.slice(0, -1), sure(free.at(-1))];
      return this.model.has(table.name, kept) || this.model.retired(table.name, kept) !== null
        ? free
        : kept;
    };
    let reach = "rekey";
    if (shape === "swap" && a !== undefined && b !== undefined) {
      move(a, b);
      move(b, a);
      reach = "swap";
    } else if (shape === "cycle" && a !== undefined && b !== undefined && c !== undefined) {
      move(a, b);
      move(b, c);
      move(c, a);
      reach = "cycle";
    } else if (shape === "chain" && a !== undefined && b !== undefined) {
      move(a, b);
      move(b, near(b));
      reach = "chain";
    } else if (shape === "far")
      for (const key of draw.some(live, 1 + draw.below(3))) move(key, near(key));
    else move(start, near(start));
    if ([...moves.values()].every(([from, to]) => token(from) === token(to)))
      return this.#anyInsert(table);
    const leads = [...moves.values()].some(([from, to]) =>
      this.#retired(table).some(
        (old) => token(this.model.current(table.name, old)) === token(from) && moves.has(token(to)),
      ),
    );
    return this.#move(
      table,
      [...moves.values()],
      [reach, ...(leads ? ["retired key of a row that swaps or shifts"] : [])],
    );
  }

  #move(
    table: Shaped,
    moves: ReadonlyArray<readonly [Key, Key]>,
    reaches: readonly string[],
  ): Step {
    const { draw } = this;
    const form = draw.one([
      "case",
      "case",
      "FROM",
      ...(merges(this.tables) ? (["MERGE", "MERGE"] as const) : []),
      ...(this.plain ? [] : (["batch"] as const)),
      ...(moves.length === 1 ? (["one", "one", "one"] as const) : []),
    ] as const);
    const model = (m: KeyModel): Outcome =>
      m.update(
        table.name,
        moves.flatMap(([from]) =>
          m.all(table.name).filter((row) => token(sure(keyOf(row, table.key))) === token(from)),
        ),
        (row) => {
          const to = moves.find(([from]) => token(from) === token(sure(keyOf(row, table.key))));
          return {
            ...row,
            ...Object.fromEntries(table.key.map((column, at) => [column, sure(sure(to?.[1])[at])])),
          };
        },
      );
    const changed = table.key.filter((_, at) => moves.some(([from, to]) => from[at] !== to[at]));
    const step = { reaches: [...reaches, `rekey by ${form}`], model };

    if (form === "batch") {
      const named = moves.map(([from]) => this.#alias(table, from));
      return {
        ...step,
        text: `update(${table.name}, { keys: ${show(named)}, changes: ${show(moves.map(([, to]) => to))} })`,
        engine: (on) =>
          on.update(table.name, {
            keys: named.map((key) => this.world.input(table, key)),
            changes: Object.fromEntries(
              changed.map((column) => [
                column,
                moves.map(([, to]) =>
                  kindOf(table, column).js(sure(to[table.key.indexOf(column)])),
                ),
              ]),
            ),
          }),
      };
    }
    const kinds = table.key.map((column) => kindOf(table, column));
    if (form === "one") {
      const [[from, to]] = moves as [readonly [Key, Key]];
      const named = this.#alias(table, from);
      const by = draw.one(
        formsFor(table.key).filter(({ name }) => /^(=|= turned|= AND =|tuple =)$/.test(name)),
      );
      return {
        ...step,
        ...this.#sql(
          this.#way("batch"),
          (values) =>
            `UPDATE ${table.name} SET ${changed
              .map((column) => {
                const at = table.key.indexOf(column);
                return `${column} = ${values.put(sure(kinds[at]), sure(to[at]))}`;
              })
              .join(", ")} WHERE ${by.sql(table.key, values.constants(kinds, named, named))}`,
        ),
      };
    }
    // A SET expression and a comparison of two columns follow nothing: these name live keys.
    // The source of a MERGE takes no parameters.
    const way = form === "MERGE" ? "literals" : this.#way("batch", "prepared", "negated");
    const typed = (values: Values, at: number, n: number): string =>
      `CAST(${values.put(sure(kinds[at]), n)} AS ${sure(kinds[at]).sql})`;
    if (form === "case")
      return {
        ...step,
        ...this.#sql(way, (values) => {
          const pinned = (key: Key): string =>
            table.key
              .map((column, at) => `${column} = ${values.put(sure(kinds[at]), sure(key[at]))}`)
              .join(" AND ");
          const sets = changed.map((column) => {
            const at = table.key.indexOf(column);
            return `${column} = CASE ${moves
              .map(([from, to]) => `WHEN ${pinned(from)} THEN ${typed(values, at, sure(to[at]))}`)
              .join(" ")} ELSE ${column} END`;
          });
          return `UPDATE ${table.name} SET ${sets.join(", ")} WHERE ${moves
            .map(([from]) => `(${pinned(from)})`)
            .join(" OR ")}`;
        }),
      };
    return {
      ...step,
      ...this.#sql(way, (values) => {
        const pairs = moves
          .map(
            ([from, to]) =>
              `SELECT ${table.key
                .flatMap((column, at) => [
                  `${typed(values, at, sure(from[at]))} AS old_${column}`,
                  `${typed(values, at, sure(to[at]))} AS new_${column}`,
                ])
                .join(", ")}`,
          )
          .join(" UNION ALL ");
        const joined = table.key
          .map((column) => `${table.name}.${column} = m.old_${column}`)
          .join(" AND ");
        const sets = changed.map((column) => `${column} = m.new_${column}`).join(", ");
        return form === "FROM"
          ? `UPDATE ${table.name} SET ${sets} FROM (${pairs}) AS m WHERE ${joined}`
          : `MERGE INTO ${table.name} USING (${pairs}) AS m ON ${joined} WHEN MATCHED THEN UPDATE SET ${sets}`;
      }),
    };
  }
}

export const show = (value: unknown): string =>
  JSON.stringify(value, (_, one: unknown) => (typeof one === "bigint" ? `${String(one)}n` : one));
