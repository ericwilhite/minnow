/**
 * Statements for name-scopes-pglite.test.ts: queries whose tables, aliases, columns and outputs
 * have names that differ only by case, hold dots or spaces, or spell keywords, and repeat at every
 * level. Each reference is written as PostgreSQL's scoping rules let it be, so the statements are
 * valid, and a reader that confuses two names returns other rows, other labels or an error.
 */
import { mulberry32 } from "../../testing/seeds.js";

/** The tables, by name, with their columns. */
const RELATIONS: Readonly<Record<string, readonly string[]>> = {
  p: ["id", "a", "k"],
  e: ["id", "k", "v"],
  q: ["id", "k"],
  P: ["id", "ID", "k", "K"],
  "x.y": ["id", "x.y", "k", "a b"],
};
const ROWS = {
  p: "INSERT INTO p VALUES (1,10,1),(2,20,2),(3,30,3),(4,40,4),(5,50,1),(6,60,NULL),(7,NULL,5)",
  e: "INSERT INTO e VALUES (1,1,5),(2,1,15),(3,2,25),(4,0,99),(5,NULL,35),(6,3,NULL),(7,2,25)",
  q: "INSERT INTO q VALUES (1,1),(2,2),(3,2),(4,NULL)",
  P: 'INSERT INTO "P" VALUES (1,3,1,2),(2,1,NULL,1),(3,2,3,NULL),(4,NULL,2,5),(5,5,2,1)',
  "x.y": 'INSERT INTO "x.y" VALUES (1,2,3,1),(2,2,1,NULL),(3,NULL,2,4),(4,1,1,2)',
} as const;
/** The views, by name: the query and its columns. */
const VIEWS: Readonly<Record<string, readonly [string, readonly string[]]>> = {
  v: ['SELECT id, k AS "ID", v AS "V" FROM e', ["id", "ID", "V"]],
  V: ['SELECT k AS id, id AS "ID", id + 1 AS "x.y" FROM p', ["id", "ID", "x.y"]],
};
const PLAIN = ["id", "k", "n", "p", "e", "v", "count"] as const;
const CASED = ["ID", "K", "N", "P", "E", "V"] as const;
const ODD = ["x.y", "p.k", "e.id", "a b", "select", "order", "union", 'q"t', "*", "("] as const;

const quoted = (name: string): string => `"${name.replaceAll('"', '""')}"`;

/** What makes the relations and their rows. */
export const NAME_SCOPE_SETUP: readonly string[] = [
  ...Object.entries(RELATIONS).map(
    ([name, columns]) =>
      `CREATE TABLE ${quoted(name)} (${columns.map((column, at) => `${quoted(column)} INT${at === 0 ? " PRIMARY KEY" : ""}`).join(", ")})`,
  ),
  ...Object.values(ROWS),
  ...Object.entries(VIEWS).map(([name, [query]]) => `CREATE VIEW ${quoted(name)} AS ${query}`),
];

interface Source {
  readonly alias: string;
  readonly columns: readonly string[];
}
interface Level {
  readonly sources: readonly Source[];
  readonly outer: Level | null;
}
interface Query {
  readonly sql: string;
  readonly columns: readonly string[];
}

export interface NamedStatement {
  readonly sql: string;
  /** Statements before and after it that make and drop what it reads. */
  readonly before: readonly string[];
  readonly after: readonly string[];
  /** What the statement wrote, read before `after`. */
  readonly written?: string;
  readonly parameters: readonly number[];
  readonly reached: ReadonlySet<string>;
}

export const NAME_PLACES = [
  "query",
  "query",
  "query",
  "view",
  "create table as",
  "insert",
  "update",
  "delete",
] as const;
/** The places of `wide` statements: writes with sources beside the target too. */
export const WIDE_NAME_PLACES = [
  "query",
  "query",
  "update",
  "delete",
  "update from",
  "delete using",
  "delete using",
  "merge",
] as const;
type Place = (typeof NAME_PLACES)[number] | (typeof WIDE_NAME_PLACES)[number];

export class NameStatements {
  readonly #random: () => number;
  #reached = new Set<string>();
  #parameters: number[] | null = null;
  #ctes: Source[] = [];
  /** The aliases of outer queries that the ON conditions of one FROM have read. */
  #outerRead = new Set<string>();

  /**
   * `wide`: up to three entries in a FROM, which often repeat an alias of an outer query, FULL JOIN,
   * `generate_series`, and the places of `WIDE_NAME_PLACES`.
   */
  constructor(
    seed: number,
    readonly wide = false,
  ) {
    this.#random = mulberry32(seed);
  }

  next(place: Place): NamedStatement {
    this.#reached = new Set([`place: ${place}`]);
    this.#parameters =
      place === "view" || place === "create table as" || this.#chance(0.6) ? null : [];
    this.#ctes = [];
    const statement = this.#statement(place);
    // An expression that was made and not used took its parameters with it.
    const parameters: number[] = [];
    const sql = statement.sql.replaceAll(/\$(\d+)/gu, (_, number: string) => {
      parameters.push(this.#parameters?.[Number(number) - 1] ?? 0);
      return `$${String(parameters.length)}`;
    });
    return { ...statement, sql, parameters, reached: this.#reached };
  }

  #statement(place: Place): Omit<NamedStatement, "parameters" | "reached"> {
    switch (place) {
      case "query":
        return { sql: this.#ordered(this.#query(null, 2)), before: [], after: [] };
      case "view":
      case "create table as": {
        const { sql, columns } = this.#query(null, 2);
        const kind = place === "view" ? "VIEW" : "TABLE";
        const [read] = columns;
        const list = this.#pick(["*", columns.map((name) => this.#written(name)).join(", ")]);
        return {
          before: [`CREATE ${kind} "Made" AS ${sql}`],
          sql: `SELECT ${list} FROM "Made" ORDER BY ${this.#written(read ?? "")}, ${positions(columns.length)}`,
          after: [`DROP ${kind} "Made"`],
        };
      }
      case "insert": {
        const { sql, columns } = this.#query(null, 2);
        const names = this.#names(columns.length);
        return {
          before: [`CREATE TABLE z (${names.map((name) => `${quoted(name)} BIGINT`).join(", ")})`],
          sql: `INSERT INTO z ${sql} RETURNING ${this.#returned({ alias: "z", columns: names })}`,
          after: ["DROP TABLE z"],
        };
      }
      case "update":
      case "delete": {
        const alias = this.#pick(["p", "P", "e", "x.y"]);
        const target: Source = { alias, columns: RELATIONS.p ?? [] };
        const from = `p AS ${this.#written(alias)}`;
        const level: Level = { sources: [target], outer: null };
        const where = this.#condition(level, 1);
        const returning = this.#returned(target);
        const value = this.#chance(0.5) ? this.#number() : this.#subquery(level, 1);
        return {
          before: [],
          sql:
            place === "update"
              ? `UPDATE ${from} SET a = ${value} WHERE ${where} RETURNING ${returning}`
              : `DELETE FROM ${from} WHERE ${where} RETURNING ${returning}`,
          after: ["DELETE FROM p", ROWS.p],
        };
      }
      case "update from":
      case "delete using":
      case "merge":
        return {
          before: [],
          sql: this.#withSources(place),
          written: "SELECT id, a, k FROM p",
          after: ["DELETE FROM p", ROWS.p],
        };
    }
  }

  /** A write that joins its target, `p`, with other sources. */
  #withSources(place: "update from" | "delete using" | "merge"): string {
    const target: Source = {
      alias: this.#pick(["p", "P", "t", "x.y"]),
      columns: RELATIONS.p ?? [],
    };
    const alone: Level = { sources: [target], outer: null };
    const into = `p AS ${this.#written(target.alias)}`;
    // One source with one row at most for each of the target: its values may be written.
    const single = place === "merge" || this.#chance(0.6);
    const joined = single ? this.#keyed(target.alias) : this.#from(null, 1, [target.alias]);
    const { from, sources } = joined;
    const all: Level = { sources: [target, ...sources], outer: null };
    const key = `${this.#of(all, target, "id")} = ${this.#of(all, sources[0] ?? target, sources[0]?.columns[0] ?? "id")}`;
    const readable = single ? all : alone;
    if (place === "merge") {
      const source: Level = { sources, outer: null };
      const also = (level: Level): string =>
        this.#chance(0.4) ? ` AND ${this.#condition(level, this.#chance(0.3) ? 1 : 0)}` : "";
      const matched = this.#chance(0.5)
        ? "DELETE"
        : `UPDATE SET a = ${this.#chance(0.3) ? this.#subquery(all, 1) : this.#value(all, 0)}`;
      const inserted = `(${this.#of(source, sources[0] ?? target, sources[0]?.columns[0] ?? "id")} + 100, ${this.#value(source, 0)}, ${this.#number()})`;
      return `MERGE INTO ${into} USING ${from} ON ${key}${also(all)} WHEN MATCHED${also(all)} THEN ${matched} WHEN NOT MATCHED${also(source)} THEN INSERT VALUES ${inserted}`;
    }
    const where = single
      ? `${key}${this.#chance(0.6) ? ` AND ${this.#condition(all, 1)}` : ""}`
      : `${this.#column(all)} = ${this.#column(all)} AND ${this.#condition(all, 1)}`;
    const names = [...target.columns, ...sources.flatMap(({ columns }) => columns)];
    let returning: string;
    if (single && new Set(names).size === names.length && this.#chance(0.7)) {
      returning = "*";
      this.#reached.add("RETURNING * with sources");
    } else {
      // A column of a source is returned by its name alone.
      const own = sources
        .flatMap(({ columns }) => columns)
        .filter((name) => sources.includes(finds(all, name) ?? target));
      const reads = this.#names(2).map((name) => {
        const read = single && own.length > 0 && this.#chance(0.6) ? this.#pick(own) : null;
        if (read !== null) this.#reached.add("RETURNING a column of a source");
        return `${read === null ? this.#of(all, target, this.#pick(target.columns)) : this.#written(read)} AS ${this.#written(name)}`;
      });
      returning = reads.join(", ");
    }
    if (place === "delete using")
      return `DELETE FROM ${into} USING ${from} WHERE ${where} RETURNING ${returning}`;
    const value = this.#chance(0.7) ? this.#value(readable, 0) : this.#subquery(readable, 1);
    return `UPDATE ${into} SET a = ${value} FROM ${from} WHERE ${where} RETURNING ${returning}`;
  }

  /** A table under an alias and, mostly, other column names; the first column is its key. */
  #keyed(taken: string): { from: string; sources: Source[] } {
    const [name, columns] = this.#pick(Object.entries(RELATIONS));
    const alias = this.#name([taken]);
    if (this.#chance(0.3))
      return {
        from: `${this.#written(name)} AS ${this.#written(alias)}`,
        sources: [{ alias, columns }],
      };
    const renamed = this.#listed(columns);
    this.#reached.add("a column list beside the target");
    return {
      from: `${this.#written(name)} AS ${this.#written(alias)} (${renamed.list.map((column) => this.#written(column)).join(", ")})`,
      sources: [{ alias, columns: renamed.columns }],
    };
  }

  /** RETURNING over `target`, under other names than its own. */
  #returned(target: Source): string {
    const level: Level = { sources: [target], outer: null };
    const names = this.#names(2);
    return names.map((name) => `${this.#column(level)} AS ${this.#written(name)}`).join(", ");
  }

  /** `query` in a complete order, so that a limit keeps the same rows everywhere. */
  #ordered({ sql: query, columns }: Query): string {
    const sql = query.startsWith("(") ? `SELECT * FROM (${query}) AS made` : query;
    const rest = positions(columns.length);
    if (this.#chance(0.4)) return `${sql} ORDER BY ${rest}`;
    this.#reached.add("order by an output name");
    const first = this.#written(this.#pick(columns));
    const order = `${sql} ORDER BY ${first}${this.#pick(["", " DESC"])}, ${rest}`;
    return this.#chance(0.5) ? order : `${order} ${this.#page()}`;
  }

  #page(): string {
    return this.#pick([
      `LIMIT ${this.#number("")}`,
      `LIMIT ${this.#number("")} OFFSET 1`,
      `OFFSET ${this.#number("")}`,
      "FETCH FIRST 2 ROWS ONLY",
    ]);
  }

  #query(outer: Level | null, depth: number, width = 1 + this.#below(3)): Query {
    const shape = this.#below(depth === 0 ? 10 : 13);
    if (shape === 10) {
      const left = this.#select(outer, depth - 1, width);
      const right = this.#select(outer, depth - 1, width);
      this.#reached.add("set operation");
      const operator = this.#pick(["UNION", "UNION ALL", "EXCEPT"]);
      return { sql: `${left.sql} ${operator} ${right.sql}`, columns: left.columns };
    }
    if (shape === 11 && outer === null) {
      const kept = this.#ctes;
      const body = this.#query(null, depth - 1);
      const alias = this.#name();
      const listed = this.#chance(0.4);
      const columns = listed ? this.#names(body.columns.length) : body.columns;
      const list = listed ? `(${columns.map((name) => this.#written(name)).join(", ")})` : "";
      this.#ctes = [...kept.filter((cte) => cte.alias !== alias), { alias, columns }];
      this.#reached.add("with");
      const read = this.#select(null, depth - 1, width);
      this.#ctes = kept;
      return {
        sql: `WITH ${this.#written(alias)}${list} AS (${body.sql}) ${read.sql}`,
        columns: read.columns,
      };
    }
    return this.#select(outer, depth, width);
  }

  #select(outer: Level | null, depth: number, width: number): Query {
    const { from, sources } = this.#from(outer, depth);
    const level: Level = { sources, outer };
    const names = this.#names(width);
    const where = this.#chance(0.6) ? ` WHERE ${this.#condition(level, depth)}` : "";
    const items = (expressions: readonly string[]): string =>
      expressions.map((sql, at) => `${sql} AS ${this.#written(names[at] ?? "")}`).join(", ");
    const values = (): string[] => names.map(() => this.#value(level, depth));
    const query = (sql: string): Query => ({ sql, columns: names });
    switch (this.#below(9)) {
      case 0: {
        this.#reached.add("window");
        const over = `(${this.#chance(0.5) ? `PARTITION BY ${this.#column(level)} ` : ""}ORDER BY ${this.#column(level)})`;
        const all = values();
        all[this.#below(all.length)] =
          `${this.#pick(["rank()", "count(*)", `sum(${this.#column(level)})`])} OVER ${over}`;
        return query(`SELECT ${items(all)} FROM ${from}${where}`);
      }
      case 1: {
        this.#reached.add("aggregate");
        const all = names.map(() => this.#aggregate(level));
        const having = this.#chance(0.3) ? ` HAVING ${this.#aggregate(level)} > 1` : "";
        return query(`SELECT ${items(all)} FROM ${from}${where}${having}`);
      }
      case 2:
      case 3: {
        this.#reached.add("group by");
        const outside = this.#outside(level, names);
        if (outside !== null) {
          const all = outside.columns.map((name, at) =>
            at === 0 ? outside.sql : `${this.#aggregate(level)} AS ${this.#written(name)}`,
          );
          this.#reached.add("group by an outer column's name");
          return {
            sql: `SELECT ${all.join(", ")} FROM ${from}${where} GROUP BY ${outside.sql}`,
            columns: outside.columns,
          };
        }
        const key = this.#column(level);
        const all = names.map((_, at) => (at === 0 ? key : this.#aggregate(level)));
        const [first = ""] = names;
        const inFrom = sources.some(({ columns }) => columns.includes(first));
        // GROUP BY reads an input column of the name before the output.
        const group = !inFrom && this.#chance(0.4) ? this.#written(first) : key;
        if (group !== key) this.#reached.add("group by an output name");
        const having = this.#chance(0.3) ? ` HAVING ${key} > 0` : "";
        return query(`SELECT ${items(all)} FROM ${from}${where} GROUP BY ${group}${having}`);
      }
      case 4: {
        this.#reached.add("distinct");
        const outside = this.#outside(level, names);
        if (outside !== null) {
          const all = outside.columns.map((name, at) =>
            at === 0 ? outside.sql : `${this.#column(level)} AS ${this.#written(name)}`,
          );
          this.#reached.add("distinct over an outer column's name");
          return {
            sql: `SELECT DISTINCT ${all.join(", ")} FROM ${from}${where}`,
            columns: outside.columns,
          };
        }
        return query(
          `SELECT DISTINCT ${items(names.map(() => this.#column(level)))} FROM ${from}${where}`,
        );
      }
      case 5: {
        this.#reached.add("distinct on");
        const key = this.#chance(0.5) ? "1" : this.#written(names[0] ?? "");
        return query(
          `(SELECT DISTINCT ON (${key}) ${items(values())} FROM ${from}${where} ORDER BY ${key}, ${positions(width)})`,
        );
      }
      case 6: {
        this.#reached.add("limited");
        const first = this.#chance(0.5) ? this.#written(this.#pick(names)) : this.#column(level);
        return query(
          `(SELECT ${items(values())} FROM ${from}${where} ORDER BY ${first}, ${positions(width)} ${this.#page()})`,
        );
      }
      default:
        return query(`SELECT ${items(values())} FROM ${from}${where}`);
    }
  }

  #from(
    outer: Level | null,
    depth: number,
    also: readonly string[] = [],
  ): { from: string; sources: Source[] } {
    if (this.wide) return this.#wideFrom(outer, depth, also);
    const sources: Source[] = [];
    let from = "";
    const count = this.#chance(0.4) ? 2 : 1;
    for (let at = 0; at < count; at += 1) {
      const taken = sources.map(({ alias }) => alias);
      const lateral = at > 0 && depth > 0 && this.#chance(0.4);
      const { sql, source } = lateral
        ? this.#derived({ sources: [...sources], outer }, depth, taken, "LATERAL ")
        : this.#source(outer, depth, taken);
      if (at === 0) from = sql;
      else {
        const joined: Level = { sources: [...sources, source], outer };
        const on = `${this.#column(joined)} = ${this.#column(joined)}`;
        from += this.#pick([`, ${sql}`, ` JOIN ${sql} ON ${on}`, ` LEFT JOIN ${sql} ON true`]);
        this.#reached.add(lateral ? "lateral" : "join");
      }
      sources.push(source);
    }
    return { from, sources };
  }

  /** Up to three entries. An ON reads those it joins, from the last comma on, and the outer ones. */
  #wideFrom(
    outer: Level | null,
    depth: number,
    also: readonly string[],
  ): { from: string; sources: Source[] } {
    const sources: Source[] = [];
    const read = new Set<string>();
    let from = "";
    let first = 0;
    const count = 1 + this.#below(3);
    for (let at = 0; at < count; at += 1) {
      const taken = [...also, ...sources.map(({ alias }) => alias)];
      const lateral = at > 0 && depth > 0 && this.#chance(0.2);
      let { sql, source } = lateral
        ? this.#derived({ sources: [...sources], outer }, depth, taken, "LATERAL ")
        : this.#source(outer, depth, taken);
      const hidden = [...read].filter((alias) => !taken.includes(alias));
      if (!lateral && hidden.length > 0 && this.#chance(0.6)) {
        // An alias that an ON before it read of an outer query.
        const [name, columns] = this.#pick(Object.entries(RELATIONS));
        const alias = this.#pick(hidden);
        sql = `${this.#written(name)} AS ${this.#written(alias)}`;
        source = { alias, columns };
        this.#reached.add("an alias that an earlier ON reads of an outer query");
      }
      if (at === 0) from = sql;
      else {
        // (Not supported: a FULL JOIN after a comma or beside a target, and most in a correlated query.)
        const full = !lateral && first === 0 && also.length === 0 && this.#chance(outer ? 0.2 : 1);
        const kind = this.#below(full ? 6 : 4);
        if (kind === 0) {
          from += `, ${sql}`;
          first = at;
        } else {
          const left = sources.slice(first);
          const joined: Level = { sources: [...left, source], outer };
          this.#outerRead = new Set();
          const own = (of: Source): string => this.#of(joined, of, this.#pick(of.columns));
          const both = (): string => `${own(this.#pick(left))} = ${own(source)}`;
          if (kind < 3)
            from += ` JOIN ${sql} ON ${this.#chance(0.1) ? "false" : `${this.#column(joined)} = ${this.#column(joined)}`}`;
          else if (kind === 3)
            from += ` LEFT JOIN ${sql} ON ${this.#column(joined)} = ${this.#column(joined)}`;
          else {
            from += ` FULL JOIN ${sql} ON ${both()}`;
            this.#reached.add("full join");
          }
          for (const alias of this.#outerRead) read.add(alias);
        }
        this.#reached.add(lateral ? "lateral" : "join");
      }
      sources.push(source);
    }
    return { from, sources };
  }

  #source(outer: Level | null, depth: number, taken: readonly string[]): Named {
    if (depth > 0 && this.#chance(0.3)) return this.#derived(null, depth, taken, "", outer);
    if (this.wide && this.#chance(0.2)) return this.#series(outer, taken);
    const ctes = this.#ctes.map(({ alias, columns }) => ({ name: alias, columns, cte: true }));
    const relations = [
      ...ctes,
      ...ctes,
      ...Object.entries(RELATIONS).map(([name, columns]) => ({ name, columns, cte: false })),
      ...Object.entries(VIEWS).map(([name, [, columns]]) => ({ name, columns, cte: false })),
    ].filter(({ name, cte }) => cte || !ctes.some((other) => other.name === name));
    const { name, columns, cte } = this.#pick(relations);
    if (cte) this.#reached.add("read a CTE");
    if (this.#chance(0.3) && !taken.includes(name))
      return { sql: this.#written(name), source: { alias: name, columns } };
    const alias = this.#name(taken);
    if (alias.toLowerCase() !== alias) this.#reached.add("an alias in upper case");
    if (alias.includes(".")) this.#reached.add("an alias with a dot");
    if (!this.#chance(0.2))
      return {
        sql: `${this.#written(name)} ${this.#pick(["AS ", ""])}${this.#written(alias)}`,
        source: { alias, columns },
      };
    const renamed = this.#listed(columns, cte);
    this.#reached.add("an alias list");
    return {
      sql: `${this.#written(name)} AS ${this.#written(alias)} (${renamed.list.map((column) => this.#written(column)).join(", ")})`,
      source: { alias, columns: renamed.columns },
    };
  }

  #derived(
    lateral: Level | null,
    depth: number,
    taken: readonly string[],
    word: string,
    outer: Level | null = null,
  ): Named {
    const { sql, columns } = this.#query(lateral ?? outer, depth - 1);
    const alias = this.#name(taken);
    const renamed = this.#chance(0.25) ? this.#names(columns.length) : null;
    const list =
      renamed === null ? "" : ` (${renamed.map((name) => this.#written(name)).join(", ")})`;
    return {
      sql: `${word}(${sql}) AS ${this.#written(alias)}${list}`,
      source: { alias, columns: renamed ?? columns },
    };
  }

  /**
   * New names for the first of `columns`, mostly for all: the others keep theirs. (`whole`: all. A
   * shorter list over a CTE or a subquery is not supported.)
   */
  #listed(columns: readonly string[], whole = false): { list: string[]; columns: string[] } {
    if (whole || columns.length < 2 || !this.#chance(0.3)) {
      const list = this.#names(columns.length);
      return { list, columns: list };
    }
    const rest = columns.slice(1 + this.#below(columns.length - 1));
    let list: string[];
    do list = this.#names(columns.length - rest.length);
    while (list.some((name) => rest.includes(name)));
    this.#reached.add("a list of the first columns");
    return { list, columns: [...list, ...rest] };
  }

  /** `generate_series`, whose column has its alias or a name of its own: often an outer column's. */
  #series(outer: Level | null, taken: readonly string[]): Named {
    const columns = outer?.sources.flatMap((source) => source.columns) ?? [];
    const name = (): string =>
      columns.length > 0 && this.#chance(0.6) ? this.#pick(columns) : this.#name(taken);
    const call = `generate_series(1, ${String(1 + this.#below(3))})`;
    const column = name();
    if (columns.includes(column)) this.#reached.add("a series named like an outer column");
    if (this.#chance(0.5) && !taken.includes(column))
      return {
        sql: `${call} ${this.#written(column)}`,
        source: { alias: column, columns: [column] },
      };
    const alias = this.#name(taken);
    return {
      sql: `${call} AS ${this.#written(alias)} (${this.#written(column)})`,
      source: { alias, columns: [column] },
    };
  }

  #condition(level: Level, depth: number): string {
    const kind = depth > 0 ? this.#below(8) : 7;
    if (kind < 2) {
      const { sql } = this.#query(level, depth - 1);
      this.#reached.add("exists");
      return `${this.#pick(["", "NOT "])}EXISTS (${sql})`;
    }
    if (kind < 4) {
      const { sql } = this.#query(level, depth - 1, 1);
      this.#reached.add("in");
      return `${this.#column(level)} ${this.#pick(["IN", "NOT IN"])} (${sql})`;
    }
    if (kind === 4) return `${this.#column(level)} >= ${this.#subquery(level, depth)}`;
    const left = this.#column(level);
    return this.#chance(0.4)
      ? `${left} ${this.#pick(["=", ">", "<="])} ${this.#number()}`
      : `${left} ${this.#pick(["=", "=", "<>", "<"])} ${this.#column(level)}`;
  }

  #value(level: Level, depth: number): string {
    if (depth > 0 && this.#chance(0.2)) return this.#subquery(level, depth);
    const column = this.#column(level);
    return this.#chance(0.2) ? `${column} + ${this.#number()}` : column;
  }

  /** One value whatever the rows: an aggregate, or the first row of a complete order. */
  #subquery(level: Level, depth: number): string {
    this.#reached.add("scalar subquery");
    if (this.#chance(0.5)) {
      const { from, sources } = this.#from(level, depth - 1);
      const inner: Level = { sources, outer: level };
      const name = this.#name();
      return `(SELECT ${this.#aggregate(inner)} AS ${this.#written(name)} FROM ${from} WHERE ${this.#condition(inner, 0)})`;
    }
    const { sql } = this.#query(level, depth - 1, 1);
    return `(SELECT * FROM (${sql}) AS made ORDER BY 1 LIMIT 1)`;
  }

  #aggregate({ sources }: Level): string {
    const own = this.#column({ sources, outer: null });
    return this.#pick(["count(*)", `count(${own})`, `sum(${own})`, `max(${own})`, `min(${own})`]);
  }

  /** A column in reach of `level`, written so that PostgreSQL finds it and no other. */
  #column(level: Level): string {
    let at = level;
    while (at.outer !== null && this.#chance(0.35)) at = at.outer;
    if (at !== level) this.#reached.add("an outer column");
    const source = this.#pick(at.sources);
    const name = this.#pick(source.columns);
    const text = this.#meaning(level, source, name);
    // Hidden by a source of the same name nearer by, and by a column of the same name.
    if (text === null) return this.#column({ sources: level.sources, outer: null });
    if (at !== level) this.#outerRead.add(source.alias);
    return text;
  }

  /** A column of an outer query by its name alone, as the first output, which has that name too. */
  #outside(level: Level, names: readonly string[]): Query | null {
    if (level.outer === null || !this.#chance(0.4)) return null;
    const free = [...new Set(allColumns(level.outer))].filter((name) => {
      const source = finds(level, name);
      return source !== null && !level.sources.includes(source) && !names.slice(1).includes(name);
    });
    if (free.length === 0) return null;
    const name = this.#pick(free);
    return { sql: this.#written(name), columns: [name, ...names.slice(1)] };
  }

  /** `name` of `source`, which is one of `level`'s own. */
  #of(level: Level, source: Source, name: string): string {
    return (
      this.#meaning(level, source, name) ?? `${this.#written(source.alias)}.${this.#written(name)}`
    );
  }

  /** `name` of `source` in the scope of `level`, or null where nothing written means it. */
  #meaning(level: Level, source: Source, name: string): string | null {
    const near = level.sources.includes(source);
    const bare = finds(level, name) === source ? this.#written(name) : null;
    let named: Level | null = level;
    while (named !== null && !named.sources.some(({ alias }) => alias === source.alias))
      named = named.outer;
    const reachable = named?.sources.includes(source) === true;
    if (bare !== null && (!reachable || this.#chance(0.5))) {
      if (!near) this.#reached.add("an outer column without its source");
      return bare;
    }
    if (!reachable) return null;
    return `${this.#written(source.alias)}.${this.#written(name)}`;
  }

  #written(name: string): string {
    if (!/^[a-z_][a-z_0-9]*$/u.test(name) || KEYWORDS.has(name)) return quoted(name);
    const how = this.#below(8);
    if (how === 0) return quoted(name);
    return how === 1 ? name.toUpperCase() : name;
  }

  #name(taken: readonly string[] = []): string {
    const free = (names: readonly string[]) => names.filter((name) => !taken.includes(name));
    const kind = this.#below(10);
    return this.#pick(free(kind < 5 ? PLAIN : kind < 8 ? CASED : ODD));
  }

  #names(count: number): string[] {
    const names: string[] = [];
    while (names.length < count) {
      const [last] = names;
      // Often the last name again in the other case.
      const other =
        last === undefined
          ? ""
          : last === last.toLowerCase()
            ? last.toUpperCase()
            : last.toLowerCase();
      const name = this.#chance(0.35) && other !== "" ? other : this.#name(names);
      if (!names.includes(name)) names.push(name);
    }
    if (new Set(names.map((name) => name.toLowerCase())).size < count)
      this.#reached.add("outputs that differ by case");
    return names;
  }

  #number(cast = "::int"): string {
    const value = this.#below(5);
    if (this.#parameters === null || this.#chance(0.5)) return String(value);
    this.#parameters.push(value);
    this.#reached.add("parameters");
    return `$${String(this.#parameters.length)}${cast}`;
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

interface Named {
  readonly sql: string;
  readonly source: Source;
}

const KEYWORDS: ReadonlySet<string> = new Set(["select", "order", "union"]);

const positions = (width: number): string =>
  Array.from({ length: width }, (_, at) => String(at + 1)).join(", ");

const allColumns = (level: Level | null): string[] =>
  level === null
    ? []
    : [...level.sources.flatMap(({ columns }) => columns), ...allColumns(level.outer)];

/** The source whose column `name` alone means: the nearest query's that has it, if only one does. */
function finds(level: Level | null, name: string): Source | null {
  for (let at = level; at !== null; at = at.outer) {
    const having = at.sources.filter(({ columns }) => columns.includes(name));
    if (having.length > 0) return having.length === 1 ? (having[0] ?? null) : null;
  }
  return null;
}
