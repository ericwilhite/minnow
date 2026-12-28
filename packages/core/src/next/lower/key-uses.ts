/**
 * Where a statement compares a primary or foreign key with a constant, and the statement with the
 * current keys in place of the retired ones (docs: sql/changing-keys).
 *
 * The statement is read as it was written, before the front end rewrites it, and a retired key is
 * replaced in its text. So everything after the parse (a predicate implied through a join, a
 * constant folded, an index chosen) sees the statement that names the current key, and a statement
 * that names no retired key is not touched.
 *
 * A use is an equality (`=`, `IS NOT DISTINCT FROM`, `IN`, `= ANY(array)`) or its opposite (`<>`,
 * `IS DISTINCT FROM`, `NOT IN`, `<> ALL(array)`) of a key column with an expression that reads no
 * column, no subquery and nothing volatile, anywhere in a WHERE, HAVING, ON or FILTER condition. A
 * column that a subquery, a CTE or a view passes through is the column it passes. A key of several
 * columns is used where one AND pins them all by equality (or one OR, by the opposite: that is the
 * same condition negated).
 */
import { identifierSource, entryName, referenceParts } from "../../engine/identifier-sources.js";
import {
  childExpressions,
  parseOperands,
  type CompiledStatement,
  type ParsedOperands,
} from "../../engine/query.js";
import { NUL } from "../../engine/minted-names.js";
import { expressionHasVolatileOrSequenceCall } from "../../engine/optimizer.js";
import type { CompiledQuery, Expression, Predicate, TableSource } from "../../plan/model.js";
import type {
  CatalogView,
  ColumnDef,
  TableDef,
  ViewDef,
  ViewSourceSchema,
} from "../access/catalog.js";
import type { TriggerBody } from "../access/trigger-def.js";
import type { ScalarExpr } from "../ir/ir.js";
import { operandsOf } from "../ir/operands.js";
import type { PhysicalType } from "../types.js";
import { ParameterTypes, type Typed } from "./coerce.js";
import { lowerExpression, type ExpressionState } from "./expressions.js";

export interface KeyConstant {
  /** The view whose text it is in; null: the statement's. */
  readonly view: string | null;
  readonly start: number;
  readonly end: number;
  /** An array of keys. */
  readonly array: boolean;
  /** The type of the column it is compared with. */
  readonly keyType: PhysicalType;
  /** It, or the array; parameter slots are the statement's, and then the statement's clock. */
  readonly value: ScalarExpr;
  /** Whether a key (column 0, of `keyType`) equals a value of its type or its element's (column 1). */
  readonly equals: ScalarExpr;
}

/** Columns of one table, and the constant each is compared with. */
export interface KeyUse {
  readonly tableId: number;
  readonly columnIds: readonly number[];
  /** Positions in `KeyUses.constants`. */
  readonly constants: readonly number[];
}

export interface KeyUses {
  readonly text: string;
  readonly placeholders: ParsedOperands["placeholders"];
  readonly parameterTypes: readonly PhysicalType[];
  readonly constants: readonly KeyConstant[];
  readonly uses: readonly KeyUse[];
  /** The bodies of the views that some of them are in, by name. */
  readonly views: ReadonlyMap<string, string>;
}

/** A column of a stored table, and the FROM entries it came through. */
interface KeyColumn {
  readonly table: TableDef;
  readonly column: ColumnDef;
  readonly through: readonly object[];
}
interface Output {
  readonly name: string;
  readonly key: KeyColumn | null;
}
interface Names {
  readonly sources: readonly TableSource[];
  readonly outer: Names | null;
}
/** The text that is being read, and where it begins in the statement's or the view's. */
interface Place {
  readonly view: string | null;
  readonly offset: number;
  readonly operands: ParsedOperands;
  /** The columns a view's tables had when it was made: its `*` names no later one. */
  readonly schemas: readonly ViewSourceSchema[];
}
/** `column = constant` or its opposite. */
interface Pin {
  readonly key: KeyColumn;
  readonly constant: Expression;
  readonly array: boolean;
  readonly place: Place;
}

const EQUAL: ReadonlySet<string> = new Set(["=", "IS NOT DISTINCT FROM"]);
const DIFFERENT: ReadonlySet<string> = new Set(["<>", "!=", "IS DISTINCT FROM"]);
const ANY_OF: ReadonlySet<string> = new Set(["= ANY", "<> ALL", "!= ALL"]);

type Condition = Extract<Expression, { kind: "condition" }>;
const conditionOf = (predicate: Predicate): Condition => ({ kind: "condition", ...predicate });

/** The members of one AND, or of one OR. */
function members(expression: Expression, operator: "and" | "or"): Expression[] {
  if (expression.kind === "logical" && expression.operator === operator)
    return [...members(expression.left, operator), ...members(expression.right, operator)];
  // How the parser keeps a condition of a WHERE that is not a comparison.
  if (
    expression.kind === "condition" &&
    expression.operator === "IS NOT DISTINCT FROM" &&
    expression.right.kind === "literal" &&
    expression.right.value === true
  )
    return members(expression.left, operator);
  return [expression];
}

/** The parser tells two outputs of one name apart behind a NUL. */
const spelled = (name: string): string => name.split(NUL, 1)[0] ?? name;

class Reader {
  readonly pins: Pin[][] = [];
  readonly #outputs = new WeakMap<object, readonly Output[] | null>();
  readonly #views = new Map<string, Place>();
  readonly #read = new Set<Place>();
  readonly #through = new Map<object, number>();
  #place: Place;

  constructor(
    readonly catalog: CatalogView,
    operands: ParsedOperands,
  ) {
    this.#place = { view: null, offset: 0, operands, schemas: [] };
  }

  statement(): void {
    const { statement } = this.#place.operands;
    if ("query" in statement) this.#block(statement.query, null);
    else this.#write(statement.write);
  }

  // ── Names ──────────────────────────────────────────────────────────────────────────────────────

  #table(name: string): TableDef | undefined {
    return this.catalog.tableByName(name) ?? this.catalog.tableByName(name.toLowerCase());
  }

  #view(name: string): ViewDef | undefined {
    const { views } = this.catalog;
    return (
      views.find((view) => view.name === name) ??
      views.find((view) => view.name === name.toLowerCase())
    );
  }

  #viewPlace({ name, bodySql, sourceSchemas = [] }: ViewDef): Place {
    let place = this.#views.get(name);
    if (place === undefined) {
      const operands = parseOperands(bodySql);
      place = { view: name, offset: 0, operands, schemas: sourceSchemas };
      this.#views.set(name, place);
    }
    return place;
  }

  /** The columns of a FROM entry; null when they are not known here. */
  #sourceOutputs(source: TableSource): readonly Output[] | null {
    const known = this.#outputs.get(source);
    if (known !== undefined) return known;
    // A recursive step reads its own rows: nothing is known of them while the base is read.
    this.#outputs.set(source, null);
    const own = this.#ownOutputs(source);
    const outputs =
      own?.map(({ name, key }, at) => ({
        name: source.columnAliases?.[at] ?? name,
        key: key === null ? null : { ...key, through: [source, ...key.through] },
      })) ?? null;
    this.#outputs.set(source, outputs);
    return outputs;
  }

  #ownOutputs(source: TableSource): readonly Output[] | null {
    if (source.noFrom === true) return [];
    if (source.derived !== undefined) return this.#blockOutputs(source.derived);
    if (source.cte !== undefined) return this.#blockOutputs(source.cte.body);
    if (source.union !== undefined) return this.#common(source.union.blocks);
    if (source.recursive !== undefined)
      return this.#common([source.recursive.base, source.recursive.step]);
    if (source.windowed !== undefined) {
      const inner = this.#blockOutputs(source.windowed.block);
      if (inner === null) return null;
      return [
        ...inner,
        ...source.windowed.windows.map(({ alias }) => ({ name: alias, key: null })),
      ];
    }
    if (source.workTable === true) return null;
    const table = this.#table(source.table);
    if (table !== undefined) {
      const { schemas } = this.#place;
      const schema = schemas.find(
        ({ kind, objectId }) => kind === "table" && objectId === table.id,
      );
      const columns =
        schema?.kind === "table"
          ? table.columns.filter(({ id }) => schema.columnIds.includes(id))
          : table.columns;
      return columns.map((column) => ({ name: column.name, key: { table, column, through: [] } }));
    }
    const view = this.#view(source.table);
    if (view === undefined) return null;
    const place = this.#viewPlace(view);
    const { statement } = place.operands;
    if (!("query" in statement)) return null;
    const outputs = this.#at(place, () => this.#blockOutputs(statement.query));
    if (outputs === null) return null;
    return outputs.map(({ name, key }, at) => ({ name: view.outputs?.[at]?.name ?? name, key }));
  }

  /** The columns of a set operation: a key column where every member has that column. */
  #common(blocks: readonly CompiledQuery[]): readonly Output[] | null {
    const [first, ...others] = blocks.map((block) => this.#blockOutputs(block));
    if (first == null) return null;
    return first.map(({ name, key }, at) => ({
      name,
      key:
        key !== null && others.every((outputs) => outputs?.[at]?.key?.column === key.column)
          ? key
          : null,
    }));
  }

  #blockOutputs(block: CompiledQuery): readonly Output[] | null {
    const known = this.#outputs.get(block);
    if (known !== undefined) return known;
    this.#outputs.set(block, null);
    const names: Names = { sources: [block.base, ...block.joins], outer: null };
    const outputs: Output[] = [];
    for (const { expression, alias } of block.select) {
      if (expression.kind !== "wildcard") {
        outputs.push({
          name: spelled(alias),
          key: expression.kind === "column" ? this.#resolve(expression, names) : null,
        });
        continue;
      }
      const starred = this.#star(block, expression.table);
      if (starred === null) return null;
      for (const output of starred) outputs.push(output);
    }
    const listed = block.pendingOutputAliases?.columns ?? [];
    const named = outputs.map((output, at) => ({ ...output, name: listed[at] ?? output.name }));
    this.#outputs.set(block, named);
    return named;
  }

  /** The columns of `*`, or of `qualifier.*`: a merged column of a join is first, and once. */
  #star(block: CompiledQuery, qualifier: string | undefined): Output[] | null {
    let columns: Output[] = [];
    for (const [at, source] of [block.base, ...block.joins].entries()) {
      if (qualifier !== undefined && source.alias !== qualifier) continue;
      const own = this.#sourceOutputs(source);
      if (own === null) return null;
      const join = at === 0 || qualifier !== undefined ? undefined : block.joins[at - 1];
      const left = columns;
      const merged =
        join?.using ??
        (join?.natural === true
          ? left
              .map(({ name }) => name)
              .filter((name) => own.some((output) => output.name === name))
          : []);
      const rest = (outputs: readonly Output[]) =>
        outputs.filter(({ name }) => !merged.includes(name));
      columns = [
        ...merged.map((name) => ({
          name,
          key:
            join?.full === true ? null : (left.find((output) => output.name === name)?.key ?? null),
        })),
        ...rest(left),
        ...rest(own),
      ];
    }
    return columns;
  }

  #resolve(column: Extract<Expression, { kind: "column" }>, names: Names): KeyColumn | null {
    const parts = referenceParts(column);
    const quoted = identifierSource(column)?.quoted;
    const is = (part: number, name: string): boolean => {
      const written = parts[part] ?? "";
      return name === written || (quoted?.[part] !== true && name === written.toLowerCase());
    };
    const last = parts.length - 1;
    for (let level: Names | null = names; level !== null; level = level.outer) {
      const sources =
        last === 0
          ? level.sources
          : level.sources.filter(
              ({ alias }) => is(0, alias) || alias === entryName(parts[0] ?? ""),
            );
      if (last > 0 && sources.length === 0) continue;
      const found: Output[] = [];
      for (const source of sources) {
        const outputs = this.#sourceOutputs(source);
        if (outputs === null) return null;
        for (const output of outputs) if (is(last, output.name)) found.push(output);
      }
      if (found.length === 0 && last === 0) continue;
      const [first] = found;
      if (first === undefined) return null;
      // A name of several entries is one merged column (`USING`), or an error of its own.
      const joins = level.sources.slice(1) as CompiledQuery["joins"];
      return found.length > 1 && joins.some(({ full }) => full === true) ? null : first.key;
    }
    return null;
  }

  // ── Conditions ─────────────────────────────────────────────────────────────────────────────────

  #constant(expression: Expression): boolean {
    const reads = (node: Expression): boolean =>
      ["column", "wildcard", "subquery", "exists", "window", "list"].includes(node.kind) ||
      childExpressions(node).some(reads);
    return !reads(expression) && !expressionHasVolatileOrSequenceCall(expression);
  }

  #pin(column: Expression, constant: Expression, names: Names, array = false): Pin | null {
    if (column.kind !== "column" || !this.#constant(constant)) return null;
    const key = this.#resolve(column, names);
    return key === null ? null : { key, constant, array, place: this.#place };
  }

  #comparison({ left, right }: Condition, names: Names): Pin | null {
    return this.#pin(left, right, names) ?? this.#pin(right, left, names);
  }

  /** The members of one AND or OR; those that pin a key column are read together. */
  #chain(chain: readonly Expression[], operators: ReadonlySet<string>, names: Names): void {
    const together: Pin[] = [];
    for (const member of chain) {
      const pin =
        member.kind === "condition" && operators.has(member.operator)
          ? this.#comparison(member, names)
          : null;
      if (pin === null) this.#condition(member, names);
      else together.push(pin);
    }
    if (together.length > 0) this.pins.push(together);
  }

  #condition(expression: Expression, names: Names): void {
    if (expression.kind === "logical") {
      const { operator } = expression;
      this.#chain(members(expression, operator), operator === "and" ? EQUAL : DIFFERENT, names);
      return;
    }
    if (expression.kind === "condition") {
      const { operator, left, right } = expression;
      if (EQUAL.has(operator) || DIFFERENT.has(operator)) {
        const pin = this.#comparison(expression, names);
        if (pin !== null) {
          this.pins.push([pin]);
          return;
        }
      } else if ((operator === "IN" || operator === "NOT IN") && right.kind === "list") {
        for (const item of right.items) {
          const pin = this.#pin(left, item, names);
          if (pin !== null) this.pins.push([pin]);
        }
      } else if (ANY_OF.has(operator)) {
        const pin = this.#pin(left, right, names, true);
        if (pin !== null) this.pins.push([pin]);
      }
    }
    if (expression.kind === "subquery" || expression.kind === "exists") {
      this.#block(expression.block, names);
      return;
    }
    for (const child of childExpressions(expression)) this.#condition(child, names);
  }

  /** An expression that is no condition: only its subqueries and FILTERs have some. */
  #value(expression: Expression, names: Names): void {
    if (this.#place.operands.span(expression)?.filter === true) this.#condition(expression, names);
    else if (expression.kind === "subquery" || expression.kind === "exists")
      this.#block(expression.block, names);
    else for (const child of childExpressions(expression)) this.#value(child, names);
  }

  #all(predicates: readonly Predicate[], names: Names): void {
    this.#chain(
      predicates.flatMap((predicate) => members(conditionOf(predicate), "and")),
      EQUAL,
      names,
    );
  }

  // ── Statements ─────────────────────────────────────────────────────────────────────────────────

  #source(source: TableSource, names: Names | null): void {
    const blocks = [
      source.derived,
      source.cte?.body,
      ...(source.union?.blocks ?? []),
      source.recursive?.base,
      source.recursive?.step,
      source.windowed?.block,
    ];
    for (const block of blocks) if (block !== undefined) this.#block(block, names);
    if (blocks.some((block) => block !== undefined) || source.workTable === true) return;
    if (this.#table(source.table) !== undefined) return;
    const view = this.#view(source.table);
    if (view === undefined) return;
    const place = this.#viewPlace(view);
    if (this.#read.has(place) || !("query" in place.operands.statement)) return;
    this.#read.add(place);
    const { query } = place.operands.statement;
    this.#at(place, () => {
      this.#block(query, null);
    });
  }

  #at<T>(place: Place, read: () => T): T {
    const around = this.#place;
    this.#place = place;
    try {
      return read();
    } finally {
      this.#place = around;
    }
  }

  #sources(sources: readonly TableSource[], outer: Names | null): void {
    for (const [at, source] of sources.entries())
      this.#source(
        source,
        source.lateral === true ? { sources: sources.slice(0, at), outer } : outer,
      );
  }

  /** The parser keeps an ON that is one equality as its two sides. */
  #joined(joins: CompiledQuery["joins"], names: Names): void {
    for (const { on, left, right } of joins)
      this.#chain(
        on === undefined ? [{ kind: "condition", operator: "=", left, right }] : members(on, "and"),
        EQUAL,
        names,
      );
  }

  #block(block: CompiledQuery, outer: Names | null): void {
    const sources = [block.base, ...block.joins];
    const names: Names = { sources, outer };
    this.#sources(sources, outer);
    this.#joined(block.joins, names);
    this.#all(block.predicates, names);
    // A condition that is a grouped expression stays the expression that is grouped.
    const grouped = new Set(
      block.groupBy
        .filter(({ kind }) => kind !== "column")
        .map((expression) => JSON.stringify(expression)),
    );
    this.#all(
      grouped.size === 0
        ? block.having
        : block.having.filter((predicate) => !grouped.has(JSON.stringify(conditionOf(predicate)))),
      names,
    );
    for (const { expression } of block.select) this.#value(expression, names);
    for (const expression of block.groupBy) this.#value(expression, names);
    for (const { expression } of block.orderBy) this.#value(expression, names);
  }

  #write(statement: CompiledStatement): void {
    if (
      statement.kind !== "insert" &&
      statement.kind !== "update" &&
      statement.kind !== "delete" &&
      statement.kind !== "merge"
    )
      return;
    const target: TableSource = {
      table: statement.table,
      alias: statement.alias ?? entryName(statement.table),
    };
    const sources = [target];
    if (statement.kind === "merge") {
      const { source } = statement;
      const { alias, columnAliases, sql } = source;
      const aliases = columnAliases === undefined ? {} : { columnAliases };
      if (sql === undefined) sources.push({ table: source.table ?? "", alias, ...aliases });
      else {
        const operands = parseOperands(sql);
        const { view, offset, operands: around, schemas } = this.#place;
        const from = around.span(source)?.start ?? 0;
        const place: Place = {
          view,
          offset: offset + around.text.indexOf(operands.text, from),
          operands,
          schemas,
        };
        if ("query" in operands.statement) {
          const { query } = operands.statement;
          sources.push({ table: alias, alias, derived: query, ...aliases });
          this.#at(place, () => {
            this.#block(query, null);
          });
        }
      }
    } else if (statement.kind === "insert") {
      if (statement.query !== undefined) this.#block(statement.query, null);
      sources.push({ table: statement.table, alias: "excluded" });
    } else if (statement.from !== undefined) {
      sources.push(statement.from.base);
      for (const join of statement.from.joins) sources.push(join);
      this.#sources(sources.slice(1), null);
    }
    const names: Names = { sources, outer: null };
    const value = (expression: Expression) => {
      this.#value(expression, names);
    };
    if (statement.kind === "merge") {
      this.#chain(members(statement.on, "and"), EQUAL, names);
      for (const { condition, action } of statement.branches) {
        if (condition !== undefined) this.#chain(members(condition, "and"), EQUAL, names);
        if (action.kind === "update")
          for (const { expression } of action.assignments) value(expression);
        else if (action.kind === "insert") action.values.forEach(value);
      }
    } else if (statement.kind === "insert") {
      for (const row of statement.rows)
        for (const cell of row)
          if (cell !== null && typeof cell === "object" && "expression" in cell)
            value(cell.expression);
      const { where, assignments = [] } = statement.onConflict ?? {};
      if (where !== undefined) this.#chain(members(where, "and"), EQUAL, names);
      for (const { expression } of assignments) value(expression);
    } else {
      this.#joined(statement.from?.joins ?? [], names);
      this.#all([...(statement.from?.predicates ?? []), ...statement.predicates], names);
      if (statement.kind === "update")
        for (const { expression } of statement.assignments) value(expression);
    }
    if ("returningItems" in statement)
      for (const { expression } of statement.returningItems ?? []) value(expression);
  }

  // ── Uses ───────────────────────────────────────────────────────────────────────────────────────

  /** The pins of a chain by the row they are on. */
  rows(chain: readonly Pin[]): Pin[][] {
    const rows = new Map<string, Pin[]>();
    for (const pin of chain) {
      const name = [pin.key.table, ...pin.key.through].map((part) => {
        let id = this.#through.get(part);
        if (id === undefined) this.#through.set(part, (id = this.#through.size));
        return id;
      });
      const row = rows.get(name.join());
      if (row === undefined) rows.set(name.join(), [pin]);
      else row.push(pin);
    }
    return [...rows.values()];
  }
}

/** The columns that name a row: a table's own key, and each reference to another's. */
function keysOf(catalog: CatalogView, table: TableDef): ReadonlyArray<readonly number[]> {
  const own = table.indexes.find(({ id }) => id === table.primaryKey);
  return [
    ...(own === undefined ? [] : [own.columnIds]),
    ...table.foreignKeys
      .filter(
        ({ parentTableId, parentIndexId }) =>
          catalog.table(parentTableId)?.primaryKey === parentIndexId,
      )
      .map(({ columnIds }) => columnIds),
  ];
}

class Constants {
  readonly list: KeyConstant[] = [];
  readonly views = new Map<string, string>();
  readonly #known = new Map<string, number | null>();
  readonly #state: ExpressionState;

  constructor(catalog: CatalogView, types: readonly PhysicalType[]) {
    this.#state = {
      parameters: new ParameterTypes(types.length, types),
      catalog,
      clock: () => types.length,
      volatile: false,
      sequences: false,
    };
  }

  /** The position of a pin's constant, or null when it cannot name a key of the column. */
  add({ key, constant, array, place }: Pin): number | null {
    // `ARRAY[1, 2]::int[]` casts each member: the member is what the text has.
    const written =
      place.operands.span(constant) ??
      (constant.kind === "call" && constant.name === "CAST" && constant.arguments[0] !== undefined
        ? place.operands.span(constant.arguments[0])
        : undefined);
    if (written === undefined) return null;
    const start = place.offset + written.start;
    const name = `${place.view ?? ""}\u0000${String(start)}`;
    const known = this.#known.get(name);
    if (known !== undefined) return known;
    const typed = this.#typed(key.column, constant, array);
    let at: number | null = null;
    if (typed !== null) {
      at = this.list.length;
      const { view, offset } = place;
      if (view !== null) this.views.set(view, place.operands.text);
      const { type: keyType } = key.column;
      this.list.push({ view, start, end: offset + written.end, array, keyType, ...typed });
    }
    this.#known.set(name, at);
    return at;
  }

  /** The comparison as lowering types it. */
  #typed(
    { type }: ColumnDef,
    constant: Expression,
    array: boolean,
  ): Pick<KeyConstant, "value" | "equals"> | null {
    const key: Typed = {
      expr: { op: "column", index: 0, type },
      nullable: false,
      big: type.kind === "int64",
    };
    const operator = array ? "= ANY" : "=";
    let expr: ScalarExpr;
    try {
      ({ expr } = lowerExpression(
        {
          kind: "condition",
          operator,
          left: { kind: "column", reference: "key" },
          right: constant,
        },
        { column: () => key },
        this.#state,
      ));
    } catch {
      // The statement itself meets the error, where it has one.
      return null;
    }
    const equals = (left: ScalarExpr, right: PhysicalType): ScalarExpr => ({
      op: "compare",
      cmp: "=",
      left,
      right: { op: "column", index: 1, type: right },
      collation: null,
      type: { kind: "bool" },
    });
    if (!array)
      return expr.op === "compare"
        ? { value: expr.right, equals: equals(expr.left, expr.right.type) }
        : null;
    const [left, value] = expr.op === "call" ? expr.args : [];
    if (left === undefined || value?.type.kind !== "array") return null;
    return { value, equals: equals(left, value.type.element) };
  }
}

/** Null when no constant of `text` can name a row by its key. `types` are its parameters'. */
export function keyUses(
  text: string,
  catalog: CatalogView,
  types: readonly PhysicalType[],
): KeyUses | null {
  const operands = parseOperands(text);
  const reader = new Reader(catalog, operands);
  reader.statement();
  const constants = new Constants(catalog, types);
  const uses: KeyUse[] = [];
  for (const chain of reader.pins)
    for (const pins of reader.rows(chain)) {
      const [first] = pins;
      if (first === undefined) continue;
      const { table } = first.key;
      const byColumn = new Map<number, Pin[]>();
      for (const pin of pins) {
        const same = byColumn.get(pin.key.column.id);
        if (same === undefined) byColumn.set(pin.key.column.id, [pin]);
        else same.push(pin);
      }
      const named = new Set(
        keysOf(catalog, table)
          .filter((columns) => columns.every((id) => byColumn.has(id)))
          .flat(),
      );
      if (named.size === 0) continue;
      const pinned = [...byColumn].filter(([id]) => named.has(id));
      // `id = 1 AND id = 2` names two keys.
      const times = pinned.reduce((most, [, same]) => Math.max(most, same.length), 0);
      for (let time = 0; time < times; time++) {
        const columnIds: number[] = [];
        const at: number[] = [];
        for (const [id, same] of pinned) {
          const pin = same[time] ?? same[0];
          const constant = pin === undefined ? null : constants.add(pin);
          if (constant === null) continue;
          columnIds.push(id);
          at.push(constant);
        }
        if (at.length > 0) uses.push({ tableId: table.id, columnIds, constants: at });
      }
    }
  if (uses.length === 0) return null;
  return {
    text: operands.text,
    placeholders: operands.placeholders,
    parameterTypes: types,
    constants: constants.list,
    uses,
    views: constants.views,
  };
}

const readsParameter = (expr: ScalarExpr, count: number): boolean =>
  (expr.op === "param" && expr.slot < count) ||
  operandsOf(expr).some((operand) => readsParameter(operand, count));

/** `uses` without those that a parameter takes part in; null when none is left. */
export function constantUses(uses: KeyUses): KeyUses | null {
  const count = uses.parameterTypes.length;
  const constant = uses.uses.filter(({ constants }) =>
    constants.every((at) => {
      const known = uses.constants[at];
      return known !== undefined && !readsParameter(known.value, count);
    }),
  );
  return constant.length === 0 ? null : { ...uses, uses: constant };
}

/** The text of a trigger body, and of the views it reads, with other keys for some constants. */
export interface FollowedBody {
  readonly sql: string;
  readonly views: ReadonlyMap<string, string>;
}

/**
 * As `rewritten`, with every current key written into the text: a trigger body has the parameters
 * that its row binds, and no others.
 */
export function rewrittenBody(uses: KeyUses, literals: ReadonlyMap<number, string>): FollowedBody {
  const parts = new Map<string | null, Part[]>();
  for (const [at, text] of literals) {
    const constant = uses.constants[at];
    if (constant === undefined) continue;
    const { view, start, end } = constant;
    const others = parts.get(view) ?? [];
    parts.set(view, others);
    others.push({ start, end, text });
  }
  const views = new Map<string, string>();
  for (const [view, inView] of parts)
    if (view !== null) views.set(view, spliced(uses.views.get(view) ?? "", inView));
  return { sql: spliced(uses.text, parts.get(null) ?? []), views };
}

/** A parameter of a rewritten statement: one of the original's, or a current key. */
export type RewrittenParameter = { readonly parameter: number } | { readonly constant: number };

export interface Rewritten {
  readonly text: string;
  readonly parameters: readonly RewrittenParameter[];
  /** The bodies of the views that name a retired key, with the current one. */
  readonly views: ReadonlyMap<string, string>;
}

/**
 * The statement with other constants in place of those in `replaced`: by position in
 * `KeyUses.constants`, how a view's text writes the value. The statement itself takes a parameter.
 */
export function rewritten(uses: KeyUses, replaced: ReadonlyMap<number, string>): Rewritten {
  const parameters: RewrittenParameter[] = [];
  const known = new Map<number, number>();
  const parts: Part[] = [];
  const inViews = new Map<string, Part[]>();
  for (const [at, literal] of replaced) {
    const constant = uses.constants[at];
    if (constant === undefined) continue;
    const { view, start, end } = constant;
    if (view === null) {
      parameters.push({ constant: at });
      parts.push({ start, end, text: `$${String(parameters.length)}` });
    } else {
      const others = inViews.get(view) ?? [];
      inViews.set(view, others);
      others.push({ start, end, text: literal });
    }
  }
  const covered = [...parts];
  for (const { index, start, end } of uses.placeholders) {
    if (covered.some((part) => part.start <= start && end <= part.end)) continue;
    let number = known.get(index);
    if (number === undefined) {
      parameters.push({ parameter: index });
      known.set(index, (number = parameters.length));
    }
    parts.push({ start, end, text: `$${String(number)}` });
  }
  return {
    text: spliced(uses.text, parts),
    parameters,
    views: new Map(
      [...inViews].map(([name, inView]) => [name, spliced(uses.views.get(name) ?? "", inView)]),
    ),
  };
}

/** `catalog` with other bodies for some of its views. */
export function withViews(catalog: CatalogView, bodies: ReadonlyMap<string, string>): CatalogView {
  if (bodies.size === 0) return catalog;
  const views = catalog.views.map((view) => {
    const bodySql = bodies.get(view.name);
    return bodySql === undefined ? view : { ...view, bodySql };
  });
  return {
    version: catalog.version,
    tables: catalog.tables,
    sequences: catalog.sequences,
    views,
    types: catalog.types,
    fts: catalog.fts,
    triggers: catalog.triggers,
    type: (id) => catalog.type(id),
    typeByName: (name) => catalog.typeByName(name),
    table: (id) => catalog.table(id),
    tableByName: (name) => catalog.tableByName(name),
    sequence: (id) => catalog.sequence(id),
  };
}

/** The bodies that name an old key; the others are as the catalog has them. */
export type FollowedBodies = ReadonlyMap<TriggerBody, FollowedBody>;

/** What a trigger body is lowered from. */
export function followedBody(
  bodies: FollowedBodies | null | undefined,
  body: TriggerBody,
  catalog: CatalogView,
): { readonly sql: string; readonly catalog: CatalogView } {
  const followed = bodies?.get(body);
  return followed === undefined
    ? { sql: body.sql, catalog }
    : { sql: followed.sql, catalog: withViews(catalog, followed.views) };
}

interface Part {
  readonly start: number;
  readonly end: number;
  readonly text: string;
}

function spliced(text: string, parts: readonly Part[]): string {
  let out = "";
  let from = 0;
  for (const part of [...parts].sort((a, b) => a.start - b.start)) {
    // A space on each side: `IN(1)` and `=-1` have none.
    out += `${text.slice(from, part.start)} ${part.text} `;
    from = part.end;
  }
  return out + text.slice(from);
}
