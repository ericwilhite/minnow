/**
 * Statements for repeated-names-pglite.test.ts: three names for all tables, aliases and CTEs, and
 * four for all columns, so that they repeat between the queries of one statement, up to four deep.
 * A reference is aimed at an entry of the query it is in or of one around it. Where a nearer entry
 * has the alias it means that one. A few are written as they come and may mean nothing.
 */
import fc from "fast-check";

/** The tables with their columns. `n` and `"N"` differ by case, and every table has `"Id"` and `n`. */
const TABLES: Readonly<Record<string, readonly string[]>> = {
  p: ["Id", "n", "N"],
  c: ["Id", "n", "Ref"],
  Mix: ["Id", "n", "N", "Ref"],
};
const ROWS: Readonly<Record<string, string>> = {
  p: "(1, 2, 3), (2, 1, 1), (3, NULL, 2), (4, 3, 5)",
  c: "(1, 3, 2), (2, 2, 1), (3, 1, NULL), (5, 4, 2)",
  Mix: "(1, 1, 2, 4), (2, 3, NULL, 1), (4, 2, 4, 2)",
};

/**
 * How the names are written. `mixed` needs quotes for some. `plain` and `quoted` are the same
 * statement over names in lower case, without and with quotes, so they mean the same.
 */
export const SPELLINGS = ["mixed", "plain", "quoted"] as const;
export type Spelling = (typeof SPELLINGS)[number];
const LOWER: Readonly<Record<string, string>> = {
  ...{ p: "a", c: "b", Mix: "m", y: "z", log: "note", w: "wl", g: "gl", f: "fl" },
  ...{ Id: "id", n: "n", N: "k", Ref: "ref", more: "more" },
};
function written(name: string, spelling: Spelling): string {
  if (spelling === "mixed") return name === name.toLowerCase() ? name : `"${name}"`;
  const lower = LOWER[name] ?? name;
  return spelling === "plain" ? lower : `"${lower}"`;
}

/** The names of `plain` and `quoted` are the same. */
const NAMES = (["mixed", "plain"] as const).map(
  (spelling) => (name: string) => written(name, spelling),
);
export const REPEATED_NAMES_SETUP: readonly string[] = NAMES.flatMap((name) => [
  ...Object.entries(TABLES).map(([table, columns]) => {
    const list = columns.map((column) => `${name(column)} INTEGER`).join(", ");
    return `CREATE TABLE ${name(table)} (${list}, PRIMARY KEY (${name("Id")}))`;
  }),
  `CREATE TABLE ${name("log")} (v INTEGER, w INTEGER)`,
]);
/** Puts the rows back. */
export const repeatedNameRows = (spelling: Spelling): readonly string[] => [
  `DELETE FROM ${written("log", spelling)}`,
  ...Object.entries(ROWS).flatMap(([table, rows]) => [
    `DELETE FROM ${written(table, spelling)}`,
    `INSERT INTO ${written(table, spelling)} VALUES ${rows}`,
  ]),
];

/** A column: `up` queries out, then an entry there and a column of it. */
interface Reference {
  readonly up: number;
  readonly entry: number;
  readonly column: number;
  readonly bare: boolean;
  /** Written as it comes, so that the name may be ambiguous or not exist. */
  readonly loose: boolean;
}
type Condition =
  | { readonly kind: "compare"; readonly left: Reference; readonly right: Reference }
  | { readonly kind: "exists"; readonly not: boolean; readonly query: Query }
  | { readonly kind: "in"; readonly left: Reference; readonly query: Query }
  | { readonly kind: "scalar"; readonly left: Reference; readonly query: Query };
interface Entry {
  readonly table: number;
  /** Reads the nearest CTE, if there is one. */
  readonly reads: boolean;
  /** An alias, or none: the table's own name. */
  readonly alias: number;
  readonly join: (typeof JOINS)[number];
  readonly on: Condition;
  readonly derived: Query | null;
}
export interface Query {
  readonly entries: readonly Entry[];
  readonly star: "none" | "all" | "entry";
  readonly items: ReadonlyArray<Reference | { readonly scalar: Query }>;
  readonly where: readonly Condition[];
  readonly grouped: { readonly having: Condition | null } | null;
  readonly order: Reference | { readonly scalar: Query } | null;
  readonly cte: { readonly name: number; readonly query: Query } | null;
  readonly union: Query | null;
}

const JOINS = ["JOIN", "JOIN", "LEFT JOIN", ",", "USING", "LATERAL", "LEFT LATERAL"] as const;
const ALIASES = ["p", "c", "Mix"] as const;
const oneOf = <T>(values: readonly T[]): fc.Arbitrary<T> =>
  fc.nat({ max: values.length - 1 }).map((index) => values[index] as T);
const OUTPUTS = ["Id", "n", "N"] as const;

const REFERENCES = {
  up: fc.constantFrom(0, 0, 0, 1, 1, 2, 3),
  entry: fc.nat({ max: 2 }),
  column: fc.nat({ max: 3 }),
  bare: fc.nat({ max: 3 }).map((drawn) => drawn === 3),
  loose: fc.nat({ max: 39 }).map((drawn) => drawn === 39),
};
const reference: fc.Arbitrary<Reference> = fc.record(REFERENCES);
const compare = fc.record({
  kind: fc.constant("compare" as const),
  left: reference,
  right: reference,
});

/** Mostly the first alias, so that the queries of a statement have the same one. */
const aliases = fc.constantFrom(0, 0, 0, 0, 1, 2, 3, 4);

/** Queries with at most `depth` more inside one another. */
function queries(depth: number): fc.Arbitrary<Query> {
  const inner = depth === 0 ? null : queries(depth - 1);
  const condition: fc.Arbitrary<Condition> =
    inner === null
      ? compare
      : fc.oneof(
          { weight: 4, arbitrary: compare },
          {
            weight: 3,
            arbitrary: fc.record({
              kind: fc.constant("exists" as const),
              not: fc.boolean(),
              query: inner,
            }),
          },
          {
            weight: 1,
            arbitrary: fc.record({
              kind: fc.constantFrom("in" as const, "scalar" as const),
              left: reference,
              query: inner,
            }),
          },
        );
  const seldom = <T>(arbitrary: fc.Arbitrary<T> | null, freq: number): fc.Arbitrary<T | null> =>
    arbitrary === null ? fc.constant(null) : fc.option(arbitrary, { freq, nil: null });
  const some = (freq: number): fc.Arbitrary<Query | null> =>
    inner === null
      ? fc.constant(null)
      : fc
          .tuple(fc.nat({ max: freq }), inner)
          .map(([drawn, query]) => (drawn === freq ? query : null));
  const value =
    inner === null
      ? reference
      : fc.oneof(
          { weight: 9, arbitrary: reference },
          { weight: 1, arbitrary: fc.record({ scalar: inner }) },
        );
  const entry = fc.record({
    table: fc.nat({ max: 7 }),
    reads: fc.boolean(),
    alias: aliases,
    join: oneOf(JOINS),
    on: fc.oneof({ weight: 4, arbitrary: compare }, { weight: 1, arbitrary: condition }),
    derived: some(7),
  });
  return fc.record({
    entries: fc.array(entry, { minLength: 1, maxLength: 2 }),
    star: fc.constantFrom("none", "none", "all", "entry"),
    items: fc.array(value, { minLength: 1, maxLength: 2 }),
    where: fc.array(condition, { maxLength: 2 }),
    grouped: fc
      .tuple(fc.nat({ max: 5 }), seldom(condition, 2))
      .map(([drawn, having]) => (drawn === 5 ? { having } : null)),
    order: seldom(value, 2),
    cte: fc
      .tuple(fc.nat({ max: ALIASES.length - 1 }), some(2))
      .map(([name, query]) => (query === null ? null : { name, query })),
    union: some(12),
  });
}

/**
 * A query with a WITH whose CTE reads a query around it, and a subquery that reads the CTE. The
 * entries of the first query are between the two.
 */
const readsFromInside: fc.Arbitrary<Query> = fc
  .record({
    query: queries(1),
    name: fc.nat({ max: ALIASES.length - 1 }),
    body: queries(1),
    outer: fc.record({ ...REFERENCES, up: fc.constantFrom(1, 1, 2), loose: fc.constant(false) }),
    reader: queries(1),
    not: fc.boolean(),
  })
  .map(({ query, name, body, outer, reader, not }) => ({
    ...query,
    cte: { name, query: { ...body, cte: null, grouped: null, items: [outer] } },
    where: [
      ...query.where.slice(1),
      {
        kind: "exists",
        not,
        query: {
          ...reader,
          cte: null,
          entries: reader.entries.map((entry, at) =>
            at === 0 ? { ...entry, reads: true, derived: null } : entry,
          ),
        },
      },
    ],
  }));
/** `query` with the alias `alias` for its first entry. */
const named = (query: Query, alias: number): Query => ({
  ...query,
  entries: query.entries.map((entry, at) => (at === 0 ? { ...entry, alias } : entry)),
});
/**
 * One of `readsFromInside` below an entry with the alias `alias`: the CTE reads that entry, and the
 * first entry between the CTE and its reader has the same alias.
 */
const captured = (inner: Query, alias: number): Query =>
  inner.cte === null
    ? inner
    : {
        ...named(inner, alias),
        cte: {
          ...inner.cte,
          query: {
            ...named(inner.cte.query, (alias + 1) % ALIASES.length),
            items: [{ up: 1, entry: 0, column: alias % 3, bare: false, loose: false }],
          },
        },
      };
/** The same inside another query. */
const readsFromInsideOne: fc.Arbitrary<Query> = fc
  .record({
    query: queries(0),
    alias: aliases,
    not: fc.boolean(),
    capture: fc.boolean(),
    inner: readsFromInside,
  })
  .map(({ query, alias, not, capture, inner }) => ({
    ...(capture ? named(query, alias) : query),
    where: [
      ...query.where.slice(1),
      { kind: "exists", not, query: capture ? captured(inner, alias) : inner },
    ],
  }));

/** Where a drawn query stands. */
export const REPEATED_NAME_PLACES = {
  reads: ["query", "view", "insert"],
  updates: ["update", "update from"],
  deletes: ["delete", "delete using"],
  sources: ["merge", "trigger"],
} as const;
export type PlaceGroup = keyof typeof REPEATED_NAME_PLACES;
type Place = (typeof REPEATED_NAME_PLACES)[PlaceGroup][number];
export interface Drawn {
  readonly place: Place;
  readonly query: Query;
  /** For the writes: the target's alias, and what they set. */
  readonly alias: number;
  readonly value: Reference;
}
/** The queries of a statement to plan. More test the planner's limits, not its names. */
const MOST_PLANNED = 16;
export const repeatedNames = (group: PlaceGroup): fc.Arbitrary<Drawn> =>
  fc
    .record({
      place: oneOf<Place>(REPEATED_NAME_PLACES[group]),
      query: fc.oneof(
        queries(1),
        queries(2),
        queries(3),
        queries(4),
        readsFromInside,
        readsFromInsideOne,
        readsFromInsideOne,
      ),
      alias: aliases,
      value: reference,
    })
    .filter((drawn) => writeRepeatedNames(drawn).planned <= MOST_PLANNED);

/** One statement, or how each engine writes it. */
export type Statement = string | { readonly minnow: string; readonly postgres: string };
export interface RepeatedNames {
  readonly statements: readonly Statement[];
  /** What removes the objects the statements made. */
  readonly after: readonly Statement[];
  /** How many queries it has, with those of a CTE once more for each reader of it. */
  readonly planned: number;
  /** What the statement is, for the declared reach. */
  readonly reached: ReadonlySet<string>;
}
/** What shows the tables a statement wrote. */
export const writtenRows = (spelling: Spelling): readonly string[] =>
  [...Object.keys(TABLES), "log"].map((table) => `SELECT * FROM ${written(table, spelling)}`);

interface Source {
  readonly alias: string;
  readonly columns: readonly string[];
  /** A trigger's rows, whose columns are never named alone. */
  readonly qualified?: boolean;
}
interface Level {
  readonly sources: readonly Source[];
  readonly outer: Level | null;
  /** The column a grouped query is grouped by, the only one that can be read. */
  readonly key?: { readonly source: Source; readonly name: string };
}
interface Cte {
  readonly columns: readonly string[];
  /** The queries around its WITH, and the aliases its query reads from them. */
  readonly around: Level | null;
  readonly reads: ReadonlySet<string>;
  /** How many sources read it. */
  uses: number;
  /** How many queries are planned for each of them. */
  readonly planned: number;
}
type Ctes = ReadonlyMap<string, Cte>;

const pick = <T>(values: readonly T[], at: number): T => {
  const value = values[at % values.length];
  if (value === undefined) throw new Error("Nothing to pick from");
  return value;
};

/** Writes what was drawn as SQL. */
class Writer {
  readonly reached = new Set<string>();
  planned = 0;
  /** The CTE of each source that reads one. */
  readonly #used: Cte[] = [];
  /** How many queries are around the one being written. */
  #depth = 0;
  /** The CTEs being written, and the aliases read so far from the queries around each. */
  readonly #ctes: Array<{ readonly around: Level | null; readonly reads: Set<string> }> = [];

  constructor(readonly spelling: Spelling) {}

  name(name: string): string {
    return written(name, this.spelling);
  }

  reference({ up, entry, column, bare, loose }: Reference, level: Level): string {
    let at = level;
    for (let out = 0; out < up && at.outer !== null; out += 1) at = at.outer;
    const { alias, columns } = at.key?.source ?? pick(at.sources, entry);
    /** The queries from here on that have the alias, the nearest first. */
    const having: Array<{ level: Level; source: Source }> = [];
    for (let near: Level | null = level; near !== null; near = near.outer) {
      const source = near.sources.find((one) => one.alias === alias);
      if (source !== undefined) having.push({ level: near, source });
    }
    const [nearest] = having;
    if (nearest === undefined) throw new Error("The entry is around the reference");
    const { key } = nearest.level;
    const own = !loose && key?.source === nearest.source ? key.name : undefined;
    const name = own ?? pick(loose ? columns : nearest.source.columns, column);
    if (nearest.level !== level) {
      this.reached.add("an outer column");
      if (having.length > 1) this.reached.add("an alias that two of the queries around have");
      for (const cte of this.#ctes)
        for (let near = cte.around; near !== null; near = near.outer)
          if (near === nearest.level) cte.reads.add(alias);
    }
    if (bare && nearest.source.qualified !== true) {
      let near: Level | null = level;
      const has = (source: Source): boolean => source.columns.includes(name);
      while (near !== null && !near.sources.some(has)) near = near.outer;
      if (loose || (near === nearest.level && near.sources.filter(has).length === 1)) {
        this.reached.add("a column without an alias");
        return this.name(name);
      }
    }
    const qualifier = nearest.source.qualified === true ? alias : this.name(alias);
    return `${qualifier}.${this.name(name)}`;
  }

  condition(condition: Condition, level: Level, ctes: Ctes): string {
    if (condition.kind === "compare")
      return `${this.reference(condition.left, level)} ${condition.left.column === 3 ? "<>" : "="} ${this.reference(condition.right, level)}`;
    if (condition.kind === "exists")
      return `${condition.not ? "NOT " : ""}EXISTS (${this.query(condition.query, level, ctes).sql})`;
    const left = this.reference(condition.left, level);
    return condition.kind === "in"
      ? `${left} IN (${this.query(condition.query, level, ctes, "value").sql})`
      : `${left} >= ${this.scalar(condition.query, level, ctes)}`;
  }

  scalar(query: Query, level: Level, ctes: Ctes): string {
    return `(${this.query(query, level, ctes, "aggregate").sql})`;
  }

  value(value: Reference | { readonly scalar: Query }, level: Level, ctes: Ctes): string {
    return "scalar" in value
      ? this.scalar(value.scalar, level, ctes)
      : this.reference(value, level);
  }

  /**
   * A query and its output names. `value` has one column; `aggregate` has one row too; `named` has
   * no `*` and no name twice.
   */
  query(
    query: Query,
    outer: Level | null,
    ctes: Ctes,
    shape: "any" | "value" | "aggregate" | "named" = "any",
  ): { readonly sql: string; readonly columns: readonly string[] } {
    this.#depth += 1;
    this.planned += 1;
    this.reached.add(`${String(this.#depth)} deep`);
    let cte: Cte | null = null;
    let prefix = "";
    let inBody: readonly Cte[] = [];
    if (query.cte !== null) {
      const name = pick(ALIASES, query.cte.name);
      const reads = new Set<string>();
      const before = this.#used.length;
      const planned = this.planned;
      this.#ctes.push({ around: outer, reads });
      const body = this.query(query.cte.query, outer, ctes, "named");
      this.#ctes.pop();
      prefix = `WITH ${this.name(name)} AS (${body.sql}) `;
      // The last one is the nearest.
      ctes = new Map([...ctes].filter(([other]) => other !== name));
      cte = {
        columns: body.columns,
        around: outer,
        reads,
        uses: 0,
        planned: this.planned - planned,
      };
      inBody = this.#used.splice(before);
      ctes = new Map([...ctes, [name, cte]]);
    }
    const { from, sources } = this.#from(query.entries, outer, ctes);
    let level: Level = { sources, outer };
    const where = query.where.map((condition) => this.condition(condition, level, ctes));
    const tail = ` FROM ${from}${where.length === 0 ? "" : ` WHERE ${where.join(" AND ")}`}`;
    let columns: readonly string[];
    let sql: string;
    const [first] = query.items;
    if (first === undefined) throw new Error("A query has an item");
    if (shape === "aggregate") {
      columns = ["n"];
      // An aggregate over an outer column alone belongs to that query, which is refused.
      const own = "scalar" in first ? REFERENCE : { ...first, up: 0, bare: false };
      sql = `SELECT max(${this.reference(own, level)}) AS ${this.name("n")}${tail}`;
    } else if (query.grouped !== null) {
      const source = pick(sources, "scalar" in first ? 0 : first.entry);
      const name = pick(source.columns, "scalar" in first ? 0 : first.column);
      const key = `${this.name(source.alias)}.${this.name(name)}`;
      const { having } = query.grouped;
      level = { ...level, key: { source, name } };
      columns = shape === "value" ? ["Id"] : ["Id", "n"];
      sql = `SELECT ${key} AS ${this.name("Id")}${shape === "value" ? "" : `, count(*) AS ${this.name("n")}`}${tail} GROUP BY ${key}`;
      if (having !== null) {
        sql += ` HAVING ${this.condition(having, level, ctes)}`;
        this.reached.add("HAVING");
      }
    } else if (shape === "any" && query.star !== "none") {
      const read = query.star === "all" ? sources : [pick(sources, query.items.length)];
      columns = read.flatMap((source) => source.columns);
      const star = query.star === "all" ? "*" : `${this.name(read[0]?.alias ?? "")}.*`;
      const rest = query.items.slice(1).map((item) => this.value(item, level, ctes));
      sql = `SELECT ${[star, ...rest.map((item) => `${item} AS ${this.name("more")}`)].join(", ")}${tail}`;
      if (rest.length > 0) columns = [...columns, "more"];
      this.reached.add(query.star === "all" ? "*" : "t.*");
    } else {
      const items = shape === "value" ? [first] : query.items;
      columns = items.map((_, at) => pick(OUTPUTS, at));
      sql = `SELECT ${items.map((item, at) => `${this.value(item, level, ctes)} AS ${this.name(pick(OUTPUTS, at))}`).join(", ")}${tail}`;
      if (items.some((item) => "scalar" in item)) this.reached.add("a subquery in the select list");
    }
    if (query.union !== null && shape === "value") {
      const other = this.query(query.union, outer, ctes, "value");
      sql = `${sql} UNION ALL (${other.sql})`;
      this.reached.add("a set operation");
    } else if (
      query.order !== null &&
      shape === "any" &&
      query.grouped === null &&
      outer === null
    ) {
      // The keys of every entry make the order complete, so a limit keeps the same rows.
      const keys = sources.map(({ alias, columns: names }) =>
        names.map((name) => `${this.name(alias)}.${this.name(name)}`).join(", "),
      );
      sql += ` ORDER BY ${[this.value(query.order, level, ctes), ...keys].join(", ")} LIMIT 3`;
      this.reached.add("scalar" in query.order ? "a subquery in ORDER BY" : "ORDER BY");
    }
    this.#depth -= 1;
    // Of a CTE that nothing reads, only the names and types are checked.
    if (cte === null || cte.uses > 0) for (const used of inBody) this.#used.push(used);
    else for (const other of inBody) other.uses -= 1;
    return { sql: cte === null || cte.uses > 0 ? prefix + sql : sql, columns };
  }

  #from(
    entries: readonly Entry[],
    outer: Level | null,
    ctes: Ctes,
  ): { readonly from: string; readonly sources: readonly Source[] } {
    const sources: Source[] = [];
    let from = "";
    for (const entry of entries) {
      const lateral = sources.length > 0 && entry.join.includes("LATERAL");
      const { sql, source } = this.entry(
        entry,
        lateral ? { sources: [...sources], outer } : outer,
        ctes,
        sources.map(({ alias }) => alias),
        lateral,
      );
      if (sources.length === 0) from = sql;
      else if (entry.join === ",") from += `, ${sql}`;
      else if (entry.join === "USING") from += ` JOIN ${sql} USING (${this.name("Id")})`;
      else if (lateral)
        from += `${entry.join === "LATERAL" ? " JOIN" : " LEFT JOIN"} ${sql} ON true`;
      else {
        const joined: Level = { sources: [...sources, source], outer };
        from += ` ${entry.join.includes("LEFT") ? "LEFT JOIN" : "JOIN"} ${sql} ON ${this.condition(entry.on, joined, ctes)}`;
        if (entry.on.kind !== "compare") this.reached.add("a subquery in ON");
      }
      sources.push(source);
    }
    return { from, sources };
  }

  entry(
    entry: Pick<Entry, "table" | "alias" | "derived"> & Partial<Entry>,
    outer: Level | null,
    ctes: Ctes,
    taken: readonly string[],
    lateral = false,
  ): { readonly sql: string; readonly source: Source } {
    const free = [...ALIASES, "y"].filter((name) => !taken.includes(name));
    const alias = pick(free, entry.alias);
    if (entry.derived !== null) {
      // A name that the query beside it does not see is refused, so only LATERAL reads its sources.
      const { sql, columns } = this.query(entry.derived, outer, ctes, "named");
      this.reached.add(lateral ? "LATERAL" : "a subquery in FROM");
      return {
        sql: `${lateral ? "LATERAL " : ""}(${sql}) AS ${this.name(alias)}`,
        source: { alias, columns },
      };
    }
    const cte = entry.reads === true ? [...ctes].at(-1) : undefined;
    const tables = Object.entries(TABLES).filter(([table]) => !ctes.has(table));
    const all = [
      ...tables.map(([table, columns]) => [table, { columns }] as const),
      ...[...ctes].map(([table, { columns }]) => [table, { columns }] as const),
    ];
    const [table, { columns }] = cte ?? pick(all, entry.table);
    this.#readsCte(ctes.get(table), outer);
    if (entry.alias >= ALIASES.length && !taken.includes(table))
      return { sql: this.name(table), source: { alias: table, columns } };
    return {
      sql: `${this.name(table)} AS ${this.name(alias)}`,
      source: { alias, columns },
    };
  }

  #readsCte(cte: Cte | undefined, outer: Level | null): void {
    if (cte === undefined) return;
    cte.uses += 1;
    this.planned += cte.planned;
    this.#used.push(cte);
    this.reached.add("a CTE");
    if (cte.reads.size === 0) return;
    this.reached.add("a CTE that reads an outer column");
    // A CTE read in its own WITH query has no entry in between.
    for (let at = outer; at !== null && at !== cte.around; at = at.outer)
      if (at.sources.some(({ alias }) => cte.reads.has(alias))) this.reached.add(BETWEEN);
  }
}

const BETWEEN = "an entry between a CTE and its WITH with an alias it reads";
const REFERENCE: Reference = { up: 0, entry: 0, column: 0, bare: false, loose: false };

export function writeRepeatedNames(
  { place, query, alias, value }: Drawn,
  spelling: Spelling = "mixed",
): RepeatedNames {
  const writer = new Writer(spelling);
  const name = (of: string): string => writer.name(of);
  const none: Ctes = new Map();
  const into = writer.entry({ table: 0, alias, derived: null }, null, none, []);
  const target = into.source;
  const alone: Level = { sources: [target], outer: null };
  const exists = (level: Level): string => `EXISTS (${writer.query(query, level, none).sql})`;
  /** Another entry beside the target. */
  const beside = writer.entry({ table: 1, alias: alias + 1, derived: null }, null, none, [
    target.alias,
  ]);
  const both: Level = { sources: [target, beside.source], outer: null };
  const own = `${name(target.alias)}.${name("Id")}`;
  const key = `${own} = ${name(beside.source.alias)}.${name("Id")}`;
  let after: readonly Statement[] = [];
  const statements = ((): Statement[] => {
    switch (place) {
      case "query":
        return [writer.query(query, null, none).sql];
      case "view":
        after = [`DROP VIEW IF EXISTS ${name("w")}`];
        return [
          `CREATE VIEW ${name("w")} AS ${writer.query(query, null, none, "named").sql}`,
          `SELECT * FROM ${name("p")} WHERE EXISTS (SELECT 1 FROM ${name("w")} AS ${name("p")} WHERE ${name("p")}.${name("Id")} = 1)`,
        ];
      case "insert":
        return [`INSERT INTO ${name("log")} (v) ${writer.query(query, null, none, "value").sql}`];
      case "update":
        return [
          `UPDATE ${into.sql} SET ${name("n")} = ${writer.scalar(query, alone, none)}, ${name("N")} = ${writer.reference(value, alone)} WHERE ${exists(alone)}`,
        ];
      case "update from":
        return [
          `UPDATE ${into.sql} SET ${name("n")} = ${writer.reference(value, both)} FROM ${beside.sql} WHERE ${key} AND ${exists(both)}`,
        ];
      case "delete":
        return [`DELETE FROM ${into.sql} WHERE ${exists(alone)}`];
      case "delete using":
        return [`DELETE FROM ${into.sql} USING ${beside.sql} WHERE ${key} AND ${exists(both)}`];
      case "merge": {
        // Its ON and WHEN take no subquery that reads the row, so the source has the names.
        const source = name(beside.source.alias);
        return [
          `MERGE INTO ${into.sql} USING (SELECT DISTINCT p.i FROM (${writer.query(query, null, none, "value").sql}) AS p (i)) AS ${source} ON ${source}.i = ${own} WHEN MATCHED THEN UPDATE SET ${name("n")} = ${own} + 10`,
        ];
      }
      case "trigger": {
        const rows: Level = {
          sources: ["new", "old"].map((row) => ({
            alias: row,
            columns: TABLES.p ?? [],
            qualified: true,
          })),
          outer: null,
        };
        const [table, trigger] = [name("p"), name("g")];
        const body = `INSERT INTO ${name("log")} (v, w) VALUES (NEW.${name("Id")}, ${writer.scalar(query, rows, none)});`;
        after = [
          {
            minnow: `DROP TRIGGER IF EXISTS ${trigger}`,
            postgres: `DROP TRIGGER IF EXISTS ${trigger} ON ${table}; DROP FUNCTION IF EXISTS ${name("f")}`,
          },
        ];
        return [
          {
            minnow: `CREATE TRIGGER ${trigger} AFTER UPDATE ON ${table} FOR EACH ROW BEGIN ${body} END`,
            postgres: `CREATE FUNCTION ${name("f")}() RETURNS trigger LANGUAGE plpgsql AS $f$ BEGIN ${body} RETURN NULL; END $f$;
              CREATE TRIGGER ${trigger} AFTER UPDATE ON ${table} FOR EACH ROW EXECUTE FUNCTION ${name("f")}()`,
          },
          `UPDATE ${table} SET ${name("n")} = 2 WHERE ${name("n")} IS NULL OR ${name("n")} > 1`,
        ];
      }
    }
  })();
  writer.reached.add(`place: ${place}`);
  if (writer.reached.has(BETWEEN)) writer.reached.add(`${BETWEEN}: ${place}`);
  return { statements, after, planned: writer.planned, reached: writer.reached };
}
