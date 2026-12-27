/**
 * Random schemas and random steps for the mutable-key suites. A step is one thing an app does, told
 * twice: to the model, and to the engine. Keys are drawn from what the model holds, so that steps
 * meet live, retired, expired and free keys often.
 */
import type { Param, Result, SqlExecutor } from "../owner/api.js";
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
  type KeyInput,
  type Shaped,
  type Writing,
} from "./mutable-keys-world.test-support.js";

/** What a connection and an open transaction both offer. */
export interface Target extends SqlExecutor {
  resolveKey(table: string, key: KeyInput): Promise<KeyInput>;
  resolveKeys(table: string, keys: readonly KeyInput[]): Promise<KeyInput[]>;
  mergeKey(table: string, from: KeyInput, to: KeyInput): Promise<void>;
}
export const target = (executor: SqlExecutor): Target => executor as unknown as Target;

export type Answer = { readonly affected: number } | { readonly refused: string };
export interface Step {
  readonly text: string;
  /** What it adds to the campaign's reach, once it was accepted. */
  readonly reaches: readonly string[];
  readonly model: (model: KeyModel) => Outcome;
  readonly engine: (on: Target) => Promise<Result | null>;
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
  const reference = (
    columns: readonly string[],
    to: string,
    onUpdate: ReadonlyArray<Reference["onUpdate"]>,
    onDelete: ReadonlyArray<Reference["onDelete"]>,
  ): Reference => ({
    columns,
    to,
    enforced: draw.chance(0.5),
    onUpdate: draw.chance(0.6) ? "FOLLOW" : draw.one(onUpdate),
    onDelete: draw.one(onDelete),
  });
  const self = draw.chance(0.35);
  const parent: Shaped = {
    name: "p",
    key: composite ? ["shop", "id"] : ["id"],
    references: self
      ? [reference(pointing("up"), "p", ["CASCADE", "SET NULL"], ["SET NULL", "CASCADE"])]
      : [],
    unique: draw.chance(0.5) ? ["u"] : [],
    plain: ["n", "v"],
    logged: !self && draw.chance(0.5),
    kinds: { id: kind, ...(self ? { up: kind, ...shop("up") } : {}) },
    indexed: draw.chance(0.5),
  };
  const child: Shaped = {
    name: "c",
    key: ["id"],
    references: [
      reference(
        pointing("r"),
        "p",
        ["CASCADE", "NO ACTION", "RESTRICT", "SET NULL", "SET DEFAULT"],
        ["CASCADE", "NO ACTION", "SET NULL", "SET DEFAULT"],
      ),
    ],
    unique: [],
    plain: ["n", "v"],
    logged: draw.chance(0.4),
    kinds: { r: kind, ...shop("r") },
    indexed: draw.chance(0.5),
  };
  const line: Shaped = {
    name: "d",
    key: [...pointing("r"), "line"],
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
    logged: draw.chance(0.3),
    kinds: { r: kind, ...shop("r") },
    indexed: draw.chance(0.5),
  };
  const note: Shaped = {
    name: "e",
    key: ["id"],
    references: [reference([...pointing("r"), "line"], "d", ["CASCADE"], ["CASCADE", "SET NULL"])],
    unique: [],
    plain: ["n", "v"],
    logged: false,
    kinds: { r: kind, ...shop("r") },
    indexed: draw.chance(0.5),
  };
  return [parent, child, ...(draw.chance(0.6) ? [line, ...(draw.chance(0.6) ? [note] : [])] : [])];
}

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
  ) {
    for (const { name } of world.tables) this.named.set(name, new Map());
  }

  get tables(): readonly Shaped[] {
    return this.world.tables;
  }
  #name(table: Shaped, key: Key): Key {
    this.named.get(table.name)?.set(token(key), key);
    return key;
  }
  keys(table: Shaped): Key[] {
    return [...(this.named.get(table.name) as Map<string, Key>).values()];
  }

  // Keys by what the model says of them.
  #live(table: Shaped, spare = true): Key[] {
    return this.model
      .all(table.name)
      .map((row) => keyOf(row, table.key) as Key)
      .filter((key) => !spare || key.at(-1) !== FALLBACK);
  }
  #retired(table: Shaped): Key[] {
    return this.keys(table).filter((key) => this.model.retired(table.name, key) !== null);
  }
  #free(table: Shaped): Key {
    const { draw } = this;
    for (;;) {
      const last =
        table.name === "p" ? draw.below(26) - 6 : 1 + draw.below(table.name === "d" ? 5 : 40);
      const key = table.key.map((column, at) => {
        if (at === table.key.length - 1) return last;
        // The reference in a child's key names a parent; the shop is one of two.
        return column === "r" ? this.#parent(true) : 1 + draw.below(2);
      });
      if (!this.model.has(table.name, key) && this.model.retired(table.name, key) === null)
        return this.#name(table, key);
    }
  }
  /** The last part of a parent's key: often an old one. */
  #parent(existing: boolean): number {
    const parent = this.tables[0] as Shaped;
    const old = this.#retired(parent);
    if (old.length > 0 && this.draw.chance(0.35)) return this.draw.one(old).at(-1) as number;
    if (!existing && this.draw.chance(0.2)) return 30 + this.draw.below(5);
    return this.draw.one(this.#live(parent, false)).at(-1) as number;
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
      table.key.map((column, at) => [column, key[at] as number]),
    );
    for (const reference of table.references) {
      if (reference.columns.every((column) => table.key.includes(column))) continue;
      const parent = this.tables.find(({ name }) => name === reference.to) as Shaped;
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
      const step = this.#insert(table, rows, "refuse", null, "literals");
      if (rows.length > 0) steps.push(step);
    }
    return steps;
  }

  next(inTransaction = false): Step {
    const { draw } = this;
    const table = draw.chance(0.5) ? (this.tables[0] as Shaped) : draw.one(this.tables);
    const live = this.#live(table);
    const dice = draw.below(100);
    if (live.length < 2 || dice < 22) return this.#anyInsert(table);
    if (dice < 38) return this.#change(table, live);
    if (dice < 76) return this.#rekey(table, live);
    if (dice < 86) return this.#delete(table);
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
    return this.draw.one(WAYS.filter((way) => !without.includes(way)));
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
      if (seen.has(at) && (guard !== null || draw.chance(0.7))) continue;
      seen.add(at);
      rows.push(this.#row(table, key));
    }
    return this.#insert(table, rows, conflict, guard, this.#way());
  }
  #insert(
    table: Shaped,
    rows: readonly Row[],
    conflict: "refuse" | "skip" | "replace",
    guard: number | null,
    way: Way,
  ): Step {
    const columns = columnsOf(table);
    const others = columns.filter((column) => !table.key.includes(column));
    const retired = rows.some(
      (row) => this.model.retired(table.name, keyOf(row, table.key) as Key) !== null,
    );
    const reaches = [
      ...(retired && conflict !== "refuse" ? [`${conflict} by a retired key`] : []),
      ...(retired && guard !== null ? ["guarded upsert by a retired key"] : []),
      ...(way === "batch" ? [`batch ${conflict}`] : []),
      ...this.#writesOld(table, rows),
    ];
    const model = (m: KeyModel): Outcome =>
      m.insert(table.name, rows, conflict, (row) => guard === null || (row.v as number) < guard);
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
              ? " ON CONFLICT DO NOTHING"
              : ` ON CONFLICT (${table.key.join(", ")}) DO UPDATE SET ${others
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
      reference === null
        ? table
        : (this.tables.find(({ name }) => name === reference.to) as Shaped);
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
                  (key) =>
                    token(m.current(table.name, key)) === token(keyOf(row, table.key) as Key),
                ),
              ),
            (row) => ({ ...row, ...set }),
          ),
        engine: (on) =>
          on.update(
            table.name,
            picked.map((key) =>
              this.#values(
                table,
                {
                  ...Object.fromEntries(table.key.map((column, at) => [column, key[at] as number])),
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
      model: (m) => m.update(table.name, where.rows(m), (row) => ({ ...row, ...set })),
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
                  (key) =>
                    token(m.current(table.name, key)) === token(keyOf(row, table.key) as Key),
                ),
              ),
          ),
        engine: (on) =>
          on.delete(
            table.name,
            picked.map((key) =>
              this.#values(
                table,
                Object.fromEntries(table.key.map((column, at) => [column, key[at] as number])),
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
    const from = draw.chance(0.15) ? this.any(table) : this.#alias(table, one);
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
      const from = draw.one(group).at(-1) as number;
      const prefix = start.slice(0, -1);
      const step = draw.chance(0.7) ? 1 : -1;
      const moves = (row: Row): boolean =>
        table.key.slice(0, -1).every((column, at) => row[column] === prefix[at]) &&
        (row[last] as number) >= from &&
        (row[last] as number) < 60;
      for (const key of group) this.#name(table, [...prefix, (key.at(-1) as number) + step]);
      return {
        reaches: ["shift"],
        model: (m) =>
          m.update(table.name, m.all(table.name).filter(moves), (row) => ({
            ...row,
            [last]: (row[last] as number) + step,
          })),
        // A range compares stored keys, and one part of a key alone follows nothing: the prefix is
        // a live row's own. A child's reference is followed, but no live row holds a retired one.
        ...this.#sql(
          this.#way("batch"),
          (values) =>
            `UPDATE ${table.name} SET ${last} = ${last} ${step > 0 ? "+" : "-"} ${kind.step as string} WHERE ${[
              ...prefix.map(
                (n, at) =>
                  `${table.key[at] as string} = ${values.put(kindOf(table, table.key[at] as string), n)}`,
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
    const [a, b, c] = draw.some(group, 3);
    const near = (key: Key): Key => {
      const old = this.#retired(table);
      if (old.length > 0 && draw.chance(0.1)) return draw.one(old);
      if (draw.chance(0.05)) return draw.one(live);
      if (table.name === "p" && draw.chance(0.03)) return key.map(() => FORBIDDEN);
      const free = this.#free(table);
      const kept = [...key.slice(0, -1), free.at(-1) as number];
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
      "MERGE",
      "batch",
      ...(moves.length === 1 ? (["one", "one", "one"] as const) : []),
    ] as const);
    const model = (m: KeyModel): Outcome =>
      m.update(
        table.name,
        moves.flatMap(([from]) =>
          m.all(table.name).filter((row) => token(keyOf(row, table.key) as Key) === token(from)),
        ),
        (row) => {
          const to = moves.find(([from]) => token(from) === token(keyOf(row, table.key) as Key));
          return {
            ...row,
            ...Object.fromEntries(
              table.key.map((column, at) => [column, (to?.[1] as Key)[at] as number]),
            ),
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
          (
            on as unknown as {
              update(table: string, bulk: BulkUpdate): Promise<Result>;
            }
          ).update(table.name, {
            keys: named.map((key) => this.world.input(table, key)),
            changes: Object.fromEntries(
              changed.map((column) => [
                column,
                moves.map(([, to]) =>
                  kindOf(table, column).js(to[table.key.indexOf(column)] as number),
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
                return `${column} = ${values.put(kinds[at] as Kind, to[at] as number)}`;
              })
              .join(", ")} WHERE ${by.sql(table.key, values.constants(kinds, named, named))}`,
        ),
      };
    }
    // A SET expression and a comparison of two columns follow nothing: these name live keys.
    const way = this.#way("batch", "prepared", "negated");
    const typed = (values: Values, at: number, n: number): string =>
      `CAST(${values.put(kinds[at] as Kind, n)} AS ${(kinds[at] as Kind).sql})`;
    if (form === "case")
      return {
        ...step,
        ...this.#sql(way, (values) => {
          const pinned = (key: Key): string =>
            table.key
              .map(
                (column, at) => `${column} = ${values.put(kinds[at] as Kind, key[at] as number)}`,
              )
              .join(" AND ");
          const sets = changed.map((column) => {
            const at = table.key.indexOf(column);
            return `${column} = CASE ${moves
              .map(
                ([from, to]) => `WHEN ${pinned(from)} THEN ${typed(values, at, to[at] as number)}`,
              )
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
                  `${typed(values, at, from[at] as number)} AS old_${column}`,
                  `${typed(values, at, to[at] as number)} AS new_${column}`,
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

/** One call that sets columns of many rows, key columns included. */
export interface BulkUpdate {
  readonly keys: readonly KeyInput[];
  readonly changes: Readonly<Record<string, readonly Param[]>>;
}

export const show = (value: unknown): string =>
  JSON.stringify(value, (_, one: unknown) => (typeof one === "bigint" ? `${String(one)}n` : one));
