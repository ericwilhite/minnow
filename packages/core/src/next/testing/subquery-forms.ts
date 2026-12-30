/**
 * Statements for subquery-forms-pglite.test.ts: a subquery of every form PostgreSQL's grammar takes
 * (SELECT, VALUES, TABLE, set operations, WITH, WITH RECURSIVE, extra parentheses), read by every
 * test and in every place a subquery may stand, with and without a reference to the row around it.
 */
import { mulberry32 } from "../../testing/seeds.js";

/** `wide`: floats and BIGINTs, of which two different ones can equal the same float. */
type Kind = "int" | "text" | "num" | "wide";
const KINDS: readonly Kind[] = ["int", "text", "num", "wide"];

/** The columns of `t`, `u` and `w`, by the kind of value they hold. */
const COLUMNS: Readonly<Record<Kind, readonly string[]>> = {
  int: ["id", "a", "b", "k"],
  text: ["s"],
  num: ["n"],
  wide: ["f", "g"],
};
const WIDE = ["3", "9007199254740992", "9007199254740993"];
export const TABLE_COLUMNS =
  "id INT PRIMARY KEY, a INT, b INT, k INT, n NUMERIC(8,2), s TEXT, f DOUBLE PRECISION, g BIGINT";
/** Only `t` has it, so a subquery over another table reads the outer row's without a qualifier. */
export const ONLY_IN_T = "h";

/** The row a subquery may read: its alias and the columns in reach (a grouped row has fewer). */
interface Outer {
  readonly alias: string;
  readonly columns: Readonly<Record<Kind, readonly string[]>>;
}

export interface Statement {
  readonly sql: string;
  readonly parameters: readonly number[];
  /** Whether the statement orders its rows completely. */
  readonly ordered: boolean;
  /** The table a write changes. */
  readonly writes: "t" | "z" | null;
  /** The view the statement reads, made and dropped around it. */
  readonly view: string | null;
  readonly reached: ReadonlySet<string>;
}

export const SUBQUERY_PLACES = [
  "where",
  "select list",
  "case",
  "having",
  "order by",
  "join on",
  "lateral",
  "left join lateral",
  "aggregate argument",
  "update",
  "delete",
  "insert",
  "view",
] as const;
type Place = (typeof SUBQUERY_PLACES)[number] | "two levels";

export class SubqueryStatements {
  readonly #random: () => number;
  #aliases = 0;
  #parameters: number[] | null = null;
  #reached = new Set<string>();
  /** Whether a subquery may read a column of `t` without a qualifier: the outer rows are rows of `t`. */
  #unqualified = false;

  constructor(seed: number) {
    this.#random = mulberry32(seed);
  }

  /** The rows of one table, small domains and NULLs, so values repeat and match across tables. */
  rows(count: number): string {
    const cell = (value: () => string) => (this.#chance(0.2) ? "NULL" : value());
    return Array.from(
      { length: count },
      (_, at) =>
        `(${[
          String(at + 1),
          cell(() => String(this.#below(6))),
          cell(() => String(this.#below(4) * 10)),
          cell(() => String(this.#below(4))),
          cell(() => this.#pick(["0", "1.5", "2", "2.25"])),
          cell(() => this.#pick(["'x'", "'y'", "'z'"])),
          cell(() => this.#pick(WIDE)),
          cell(() => this.#pick(WIDE)),
        ].join(", ")})`,
    ).join(", ");
  }

  /** One write to a table the statements read. */
  write(): string {
    this.#parameters = null;
    const table = this.#pick(["u", "u", "w", "t"]);
    const id = String(1 + this.#below(14));
    return this.#pick([
      `DELETE FROM ${table} WHERE id IN (SELECT min(id) FROM ${table} UNION SELECT ${id})`,
      `UPDATE ${table} SET a = ${this.#number()}, k = ${this.#number()} WHERE id % 4 = ${this.#number()}`,
      `INSERT INTO ${table} (id, a, b, k, n, s) SELECT max(id) + 1, ${this.#number()}, 10, ${this.#number()}, 1.5, 'x' FROM ${table}`,
    ]);
  }

  next(place: Place): Statement {
    this.#aliases = 0;
    this.#reached = new Set([`place: ${place}`]);
    // Two sources with the column make it ambiguous, which would fail CREATE VIEW.
    this.#unqualified = !["having", "insert", "view"].includes(place);
    this.#parameters = place === "view" || this.#chance(0.7) ? null : [];
    const sql = this.#statement(place);
    if (this.#parameters?.length) this.#reached.add("parameters");
    return {
      sql,
      parameters: this.#parameters ?? [],
      ordered: place === "order by",
      writes: place === "update" || place === "delete" ? "t" : place === "insert" ? "z" : null,
      view: place === "view" ? sql : null,
      reached: this.#reached,
    };
  }

  #statement(place: Place): string {
    const row: Outer = { alias: "o", columns: COLUMNS };
    switch (place) {
      case "where":
        return `SELECT o.id FROM t o WHERE ${this.#condition(row)}`;
      case "select list":
        return `SELECT o.id, ${this.#test(row)} AS v, ${this.#chance(0.5) ? this.#scalar(row, "int") : this.#array(row)} FROM t o`;
      case "case":
        return `SELECT o.id, CASE WHEN ${this.#test(row)} THEN 1 WHEN ${this.#test(row)} THEN ${this.#scalar(row, "int")} ELSE 3 END AS v FROM t o`;
      case "having": {
        const group: Outer = { alias: "o", columns: { int: ["k"], text: [], num: [], wide: [] } };
        return `SELECT o.k, count(*) AS c FROM t o GROUP BY o.k HAVING ${this.#condition(group)}`;
      }
      case "order by":
        return `SELECT o.id FROM t o ORDER BY ${this.#chance(0.5) ? this.#test(row) : this.#scalar(row, "int")} ${this.#pick(["", "DESC", "NULLS FIRST"])}, o.id`;
      case "join on":
        return `SELECT o.id, j.id AS j FROM t o JOIN w j ON o.k = j.k AND ${this.#test(row)}`;
      case "lateral":
        return `SELECT o.id, x.c0, x.c1 FROM t o CROSS JOIN LATERAL (${this.#query(["int", "text"], row, 1)}) x(c0, c1)`;
      case "left join lateral":
        return `SELECT o.id, x.c0 FROM t o LEFT JOIN LATERAL (${this.#query(["num"], row, 1)}) x(c0) ON ${this.#pick(["true", "x.c0 > 1", "o.id > 3"])}`;
      case "aggregate argument":
        return `SELECT o.k, count(*) FILTER (WHERE ${this.#test(row)}) AS c, sum(${this.#scalar(row, "int")}) AS s FROM t o GROUP BY o.k`;
      case "update":
        return `UPDATE t o SET b = ${this.#scalar(row, "int")} WHERE ${this.#test(row)} RETURNING o.id, o.b`;
      case "delete":
        return `DELETE FROM t o WHERE ${this.#test(row)} RETURNING o.id`;
      case "insert": {
        const query = this.#query(["int", "text"], null, 2);
        return `INSERT INTO z (a, s) ${this.#chance(0.5) ? `(${query})` : query} RETURNING a, s`;
      }
      case "view":
        return `SELECT o.id, ${this.#test(row)} AS v FROM t o WHERE ${this.#test(row)}`;
      case "two levels":
        return `SELECT o.id FROM t o WHERE ${this.#pick(["", "NOT "])}EXISTS (SELECT 1 FROM u m WHERE ${this.#chance(0.6) ? `m.id = ${this.#number()} AND ` : ""}${this.#levels()})`;
    }
  }

  /** A test on `m` whose subquery reads the rows of both levels around it, in a join's ON too. */
  #levels(): string {
    const names = ["o", "m", "x", "y"];
    const value = (from: readonly string[]) =>
      `${this.#pick(from)}.${this.#pick(["id", "a", "k"])}`;
    const condition = () =>
      `${value(names)} ${this.#pick(["=", "=", "<=", "<>"])} ${this.#chance(0.3) ? this.#number() : value(names)}`;
    const on = this.#chance(0.4) ? `${condition()} AND ${condition()}` : condition();
    const where = this.#chance(0.4) ? ` WHERE ${condition()}` : "";
    const test = `${value(["m", "m", "o"])} ${this.#pick(["IN", "NOT IN"])}`;
    return `${test} (SELECT ${value(["o", "x", "y"])} FROM w x ${this.#pick(["JOIN", "JOIN", "LEFT JOIN"])} t y ON ${on}${where})`;
  }

  #condition(outer: Outer): string {
    const first = this.#test(outer);
    if (this.#chance(0.6)) return first;
    this.#reached.add("two in one condition");
    return `${this.#chance(0.3) ? "NOT " : ""}(${first}) ${this.#pick(["AND", "OR"])} ${this.#test(outer)}`;
  }

  #test(outer: Outer): string {
    const form = this.#pick(["in", "in", "not in", "row in", "any", "all", "exists", "not exists"]);
    this.#reached.add(`test: ${form}`);
    const kind = this.#pick(KINDS.filter((k) => outer.columns[k].length > 0));
    if (kind === "wide") this.#reached.add("floats beside bigints");
    // Mostly a float tested against BIGINTs: two of them can equal one float.
    const value =
      kind === "wide" && this.#chance(0.8) ? `${outer.alias}.f` : this.#outerValue(outer, kind);
    switch (form) {
      case "in":
        return `${value} IN (${this.#wrapped([kind], outer)})`;
      case "not in":
        return `${value} NOT IN (${this.#wrapped([kind], outer)})`;
      case "row in":
        return `(${value}, ${this.#outerValue(outer, "int")}) IN (${this.#wrapped([kind, "int"], outer)})`;
      case "any":
        return `${value} ${this.#pick(["=", "=", "<>", "<", ">="])} ${this.#pick(["ANY", "SOME"])} (${this.#wrapped([kind], outer)})`;
      case "all":
        return `${value} ${this.#pick(["=", "<>", "<>", "<", ">="])} ALL (${this.#wrapped([kind], outer)})`;
      default:
        return `${form === "exists" ? "" : "NOT "}EXISTS (${this.#wrapped([kind], outer)})`;
    }
  }

  /** One value: an aggregate, the first row in order, or any rows (more than one is 21000). */
  #scalar(outer: Outer, kind: Kind): string {
    this.#reached.add("test: scalar");
    const query = this.#query([kind], outer, 1);
    const shape = this.#below(8);
    if (shape === 0) return `(${query})`;
    const name = this.#alias();
    return shape < 4
      ? `(SELECT max(${name}.c0) FROM (${query}) ${name}(c0))`
      : `((${query}) ORDER BY 1 LIMIT 1)`;
  }

  #array(outer: Outer): string {
    this.#reached.add("test: array");
    if (this.#chance(0.3)) return `ARRAY(${this.#values(["int"], outer)})`;
    if (this.#chance(0.4)) {
      this.#reached.add("test: array_agg of an ordered source");
      const name = this.#alias();
      const source = `(${this.#query(["int"], outer, 1)}) ORDER BY 1 DESC LIMIT 7`;
      const where = this.#chance(0.7)
        ? ` WHERE ${name}.c0 ${this.#pick(["<>", "<", ">="])} ${this.#outerValue(outer, "int")}`
        : "";
      return `(SELECT array_agg(${name}.c0) FROM (${source}) ${name}(c0)${where})`;
    }
    return `ARRAY((${this.#query([this.#pick(["int", "text"] as const)], outer, 1)}) ORDER BY 1)`;
  }

  #wrapped(kinds: readonly Kind[], outer: Outer | null): string {
    const query = this.#query(kinds, outer, 2);
    return this.#chance(0.15) ? `(${query})` : query;
  }

  /** A query of `kinds`, `depth` more levels allowed in it. */
  #query(kinds: readonly Kind[], outer: Outer | null, depth: number): string {
    const form = depth === 0 ? this.#below(5) : this.#below(12);
    if (form < 3) return this.#select(kinds, outer, depth);
    if (form < 5) return this.#values(kinds, outer);
    if (form === 5) return this.#with(kinds, outer, depth);
    if (form === 6 && kinds.length === 1 && kinds[0] === "int") return this.#recursive(outer);
    if (form === 7 && kinds.length === 2 && kinds[0] === "int" && kinds[1] === "text") {
      this.#reached.add("form: table");
      return "TABLE y";
    }
    const compound = this.#compound(kinds, outer, depth);
    if (this.#chance(0.6)) return compound;
    this.#reached.add("form: order by and limit over the whole");
    const order = kinds.map((_, at) => String(at + 1)).join(", ");
    const offset = this.#chance(0.3) ? " OFFSET 1" : "";
    return `${compound} ORDER BY ${order} LIMIT ${String(1 + this.#below(3))}${offset}`;
  }

  #compound(kinds: readonly Kind[], outer: Outer | null, depth: number): string {
    const arms = 2 + (this.#chance(0.3) ? 1 + this.#below(2) : 0);
    if (arms > 2) this.#reached.add("form: several set operations");
    let sql = this.#arm(kinds, outer, depth);
    for (let at = 1; at < arms; at += 1) {
      const operator = this.#pick(["UNION", "UNION ALL", "UNION ALL", "INTERSECT", "EXCEPT"]);
      this.#reached.add(`form: ${operator.toLowerCase()}`);
      sql += ` ${operator} ${this.#arm(kinds, outer, depth)}`;
    }
    return sql;
  }

  #arm(kinds: readonly Kind[], outer: Outer | null, depth: number): string {
    if (depth > 0 && this.#chance(0.2)) {
      this.#reached.add("form: set operation in parentheses");
      return `(${this.#query(kinds, outer, depth - 1)})`;
    }
    return this.#chance(0.2) ? this.#values(kinds, outer) : this.#select(kinds, outer, 0);
  }

  #select(kinds: readonly Kind[], outer: Outer | null, depth: number): string {
    this.#reached.add("form: select");
    if (this.#chance(0.2)) {
      const where =
        outer === null
          ? ""
          : ` WHERE ${this.#outerValue(outer, "int")} ${this.#pick(["=", "<", ">"])} ${this.#number()}`;
      return `SELECT ${kinds.map((kind) => this.#constant(kind)).join(", ")}${where}`;
    }
    const from = this.#alias();
    const source: Outer = { alias: from, columns: COLUMNS };
    const conditions: string[] = [];
    if (outer !== null && this.#chance(0.7)) {
      this.#reached.add("correlated");
      const wide = outer.columns.wide.length > 0 && this.#chance(0.15);
      if (wide) this.#reached.add("a bigint joined to a float");
      conditions.push(
        wide
          ? `${from}.g = ${outer.alias}.f`
          : this.#chance(0.75)
            ? `${from}.k = ${this.#outerValue(outer, "int")}`
            : `${from}.${this.#pick(["id", "a"])} ${this.#pick(["<", ">=", "<>", "IS NOT DISTINCT FROM"])} ${this.#outerValue(outer, "int")}`,
      );
    }
    if (this.#unqualified && this.#chance(0.12)) {
      this.#reached.add("an outer column without its table");
      conditions.push(`${from}.id ${this.#pick(["<>", ">=", "="])} ${ONLY_IN_T}`);
    }
    if (this.#chance(0.4))
      conditions.push(`${from}.id ${this.#pick(["<", ">"])} ${this.#number()}`);
    if (depth > 0 && this.#chance(0.2)) {
      this.#reached.add("form: nested subquery");
      conditions.push(
        `${from}.a IN (${this.#query(["int"], this.#chance(0.5) ? source : outer, depth - 1)})`,
      );
    }
    const where = conditions.length === 0 ? "" : ` WHERE ${conditions.join(" AND ")}`;
    const table = this.#pick(["u", "u", "w", "t"]) + ` ${from}${this.#join(source, outer)}`;
    if (this.#chance(0.12)) {
      this.#reached.add("form: aggregate");
      const values = kinds.map(
        (kind) => `${this.#pick(["min", "max"])}(${this.#outerValue(source, kind)})`,
      );
      return `SELECT ${values.join(", ")} FROM ${table}${where}${this.#chance(0.5) ? ` GROUP BY ${from}.k` : ""}`;
    }
    const values = kinds.map((kind) =>
      outer !== null && outer.columns[kind].length > 0 && this.#chance(0.12)
        ? this.#outerValue(outer, kind)
        : kind === "wide" && this.#chance(0.8)
          ? `${from}.g`
          : this.#outerValue(source, kind),
    );
    return `SELECT ${values.join(", ")} FROM ${table}${where}`;
  }

  /** Sometimes a table joined to `source`, whose condition may also read the outer row. */
  #join(source: Outer, outer: Outer | null): string {
    if (!this.#chance(0.2)) return "";
    this.#reached.add("form: join");
    const joined = this.#alias();
    const kind = this.#pick(["JOIN", "JOIN", "LEFT JOIN"]);
    const more =
      outer !== null && this.#chance(0.25)
        ? ` AND ${joined}.a <> ${this.#outerValue(outer, "int")}`
        : "";
    return ` ${kind} ${this.#pick(["w", "t"])} ${joined} ON ${joined}.id = ${this.#outerValue(source, "int")}${more}`;
  }

  #values(kinds: readonly Kind[], outer: Outer | null): string {
    this.#reached.add("form: values");
    const row = (first: boolean) =>
      `(${kinds
        .map((kind) =>
          outer !== null && outer.columns[kind].length > 0 && this.#chance(0.2)
            ? this.#outerValue(outer, kind)
            : !first && this.#chance(0.1)
              ? "NULL"
              : this.#constant(kind),
        )
        .join(", ")})`;
    return `VALUES ${Array.from({ length: 1 + this.#below(3) }, (_, at) => row(at === 0)).join(", ")}`;
  }

  #with(kinds: readonly Kind[], outer: Outer | null, depth: number): string {
    this.#reached.add("form: with");
    const name = this.#alias();
    const columns = kinds.map((_, at) => `c${String(at)}`).join(", ");
    const read = this.#pick([
      `SELECT ${columns} FROM ${name}`,
      `SELECT DISTINCT ${columns} FROM ${name}`,
      `SELECT ${columns} FROM ${name} UNION ALL SELECT ${columns} FROM ${name}`,
    ]);
    return `WITH ${name}(${columns}) AS (${this.#query(kinds, outer, depth - 1)}) ${read}`;
  }

  #recursive(outer: Outer | null): string {
    this.#reached.add("form: with recursive");
    const name = this.#alias();
    const start =
      outer !== null && this.#chance(0.6) ? this.#outerValue(outer, "int") : this.#constant("int");
    return `WITH RECURSIVE ${name}(c0) AS (SELECT ${start} UNION SELECT ${name}.c0 + 1 FROM ${name} WHERE ${name}.c0 < 4) SELECT c0 FROM ${name}`;
  }

  #constant(kind: Kind): string {
    switch (kind) {
      case "int":
        return this.#number();
      case "num":
        return this.#pick(["0", "1.5", "2.00", "2.25", "7.1"]) + "::numeric(8,2)";
      case "text":
        return this.#pick(["'x'", "'y'", "'q'"]) + "::text";
      case "wide":
        return this.#pick(WIDE) + this.#pick(["::bigint", "::float8"]);
    }
  }

  #number(): string {
    const value = this.#below(6);
    if (this.#parameters === null || this.#chance(0.5)) return String(value);
    this.#parameters.push(value);
    return `$${String(this.#parameters.length)}::int`;
  }

  #outerValue(outer: Outer, kind: Kind): string {
    return `${outer.alias}.${this.#pick(outer.columns[kind])}`;
  }

  #alias(): string {
    this.#aliases += 1;
    return `q${String(this.#aliases)}`;
  }

  #below(count: number): number {
    return Math.floor(this.#random() * count);
  }

  #chance(probability: number): boolean {
    return this.#random() < probability;
  }

  #pick<T>(values: readonly T[]): T {
    const value = values[this.#below(values.length)];
    if (value === undefined) throw new Error("Nothing to pick from");
    return value;
  }
}
