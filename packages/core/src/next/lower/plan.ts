import type { RowLocking, CompiledQuery } from "../../plan/model.js";
/**
 * Building blocks every lowering module shares: the per-statement `PlanBuilder`, lowered
 * relations with their result-descriptor columns, the lazily-collected `TableRead`, scopes over
 * relations, and column remapping for expressions typed against a virtual layout (lower/from.ts).
 */
import { mint } from "../../engine/minted-names.js";
import type { CatalogView, ColumnDef, TableDef } from "../access/catalog.js";
import type { ExecutorCosts } from "../ir/costs.js";
import { columnsRead } from "../ir/columns-read.js";
import type { OutputColumn, Rel, ScalarExpr } from "../ir/ir.js";
import type { PhysicalType } from "../types.js";
import {
  orderCastTagOf,
  orderOriginOf,
  rememberOrderCastTag,
  rememberOrderOrigin,
  rememberUnfoldedExpr,
  unfoldedScalarExpr,
  type ParameterTypes,
  type Typed,
} from "./coerce.js";
import { columnCollation, type Collating } from "./collation.js";
import { PlanningError } from "./errors.js";
import type { ExpressionState, Scope } from "./expressions.js";
import type { PlanningStatistics } from "./statistics.js";
import type { OuterResolver } from "./from.js";
import type { SharedCtes } from "./shared-ctes.js";

/** An output column of a lowered relation, with what result descriptors need. */
export interface RelColumn extends Collating {
  readonly record?: true;
  /** PostgreSQL `varchar` (OID 1043) vs `text` (OID 25) distinction for ORDER BY cast matching. */
  readonly varchar?: true;
  /** Underlying window/pass-through expression identity for ORDER BY alias disambiguation. */
  readonly orderOrigin?: unknown;
  readonly name: string;
  /** SQL display label; name remains the unique internal binding identity. */
  readonly label?: string;
  readonly type: PhysicalType;
  readonly nullable: boolean;
  /** Renders as a JS bigint. */
  readonly big: boolean;
}

/** Normalized block metadata for PostgreSQL `ORDER BY` duplicate-alias / subquery equivalence. */
export interface LoweredOrderSourceMeta {
  readonly alias: string;
  readonly explicitAlias?: true;
  readonly columnAliases?: readonly string[];
  readonly inner?: unknown;
}

export type LoweredOrderMeta =
  | {
      readonly exprs: readonly ScalarExpr[];
      readonly where:
        readonly ScalarExpr[] | { readonly __decorrelatedThunk: () => readonly ScalarExpr[] };
      readonly having: readonly ScalarExpr[];
      readonly sources: readonly LoweredOrderSourceMeta[];
    }
  | {
      readonly __setOp: readonly string[];
      readonly branches: readonly unknown[];
    }
  | {
      readonly __recursive: boolean;
      readonly base: unknown;
      readonly step: unknown;
    }
  | readonly ScalarExpr[];

export interface LoweredRel {
  readonly rel: Rel;
  readonly columns: readonly RelColumn[];
  /** Estimated output rows (planning only; lower/statistics.ts defaults when unknown). */
  readonly rows?: number;
  /**
   * Per output column of a query block, the select item when it is a constant whose type the
   * context decides (PostgreSQL's unknown: NULL, a string literal), before it settled to text.
   * A set operation resolves it against the other side (lower/from.ts `lowerSetOperation`).
   */
  readonly pending?: ReadonlyArray<Typed | undefined>;
  /** 0-based lowered select expressions of a query block (used for windowed ORDER BY matching). */
  readonly orderExprs?: readonly ScalarExpr[];
  /** Full lowered block metadata (select/WHERE/HAVING/sources) for subquery ORDER BY matching. */
  readonly orderMeta?: LoweredOrderMeta;
}

/**
 * Per-statement plan state: operator ids, read tables, parameter slots beyond the placeholders
 * (the statement clock, init plans, `apply` bindings), init plans, recursive work tables, and
 * the statistics and costs the join order is chosen with.
 */
export class PlanBuilder {
  /** Bound source references, before access/optimizer pruning; stable catalog identities. */
  readonly columnDependencies = new Map<number, Set<number>>();
  /** Declaration-only binding; returned relations are discarded, never execution inputs. */
  catalogDeclarations?: (query: CompiledQuery, outer?: OuterResolver) => void;
  /** The CTEs computed once for the statement, whichever builder lowers a reference. */
  ctes: SharedCtes | undefined;
  depend(table: TableDef, columnId: number): void {
    let columns = this.columnDependencies.get(table.id);
    if (columns === undefined) this.columnDependencies.set(table.id, (columns = new Set()));
    columns.add(columnId);
  }
  /** Aggregated while lowering queries, including DML subqueries. */
  rowLocking: RowLocking | undefined;
  #nextId = 1;
  #nextWorkTable = 1;
  #nextSource = 1;
  readonly reads = new Set<number>();
  readonly ftsQueries: ScalarExpr[] = [];
  readonly ftsParameters = new Map<number, number>();
  ftsParameter(source: number): number {
    let slot = this.ftsParameters.get(source);
    if (slot === undefined) {
      slot = this.slot({ kind: "text" });
      this.ftsParameters.set(source, slot);
    }
    return slot;
  }
  readonly rowCounts = new Map<number, number>();
  /**
   * Whether a decision about the plan's shape read statistics (an index range costed against a
   * scan, a join order or build side). False: the shape is the same whatever the counts, and the
   * statement's statistics basis is empty, so the owner skips `statisticsDrifted` on a hit.
   */
  statisticsDependent = false;
  /** Types of the slots after the placeholders, in slot order. */
  readonly slots: PhysicalType[] = [];
  clockSlot: number | null = null;
  readonly initPlans: Array<{ readonly slot: number; readonly plan: Rel }> = [];
  /** Relations, by id, of CTEs that PostgreSQL computes whole (lower/kept-errors.ts). */
  readonly whole = new Set<number>();
  /** Relations, by id, of EXISTS subqueries: PostgreSQL computes a select list it keeps. */
  readonly selected = new Set<number>();
  /** Recursive CTE references in scope → their work table and columns. */
  readonly workTables = new Map<
    string,
    { readonly id: number; readonly columns: readonly RelColumn[] }
  >();
  constructor(
    readonly catalog: CatalogView,
    readonly state: ExpressionState,
    readonly statistics: PlanningStatistics,
    readonly costs: ExecutorCosts,
  ) {}
  get parameters(): ParameterTypes {
    return this.state.parameters;
  }
  id(): number {
    return this.#nextId++;
  }
  workTable(): number {
    return this.#nextWorkTable++;
  }
  /** A statement-wide FROM-entry id (lower/from.ts virtual columns). */
  source(): number {
    return this.#nextSource++;
  }
  /**
   * An uncorrelated scalar subquery as an init plan (ir.ts `initPlans`): `single_value` enforces
   * PostgreSQL's cardinality (more than one row is an error; none is NULL). Returns the slot.
   */
  initPlan(inner: LoweredRel): Typed {
    const [only] = inner.columns;
    if (only === undefined || inner.columns.length !== 1)
      throw new PlanningError("subquery must return only one column", "42601");
    const slot = this.slot(only.type);
    this.initPlans.push({
      slot,
      plan: {
        op: "aggregate",
        id: this.id(),
        input: inner.rel,
        groupBy: [],
        groupingSets: null,
        aggregates: [
          {
            fn: "single_value",
            args: [column(0, only.type)],
            distinct: false,
            filter: null,
            orderBy: [],
            type: only.type,
          },
        ],
        output: [{ name: only.name, type: only.type, nullable: true }],
      },
    });
    return {
      expr: { op: "param", slot, type: only.type },
      nullable: true,
      big: only.big,
      ...(only.varchar ? { varchar: true as const } : {}),
      ...columnCollation(only),
    };
  }
  /** An uncorrelated EXISTS as an init plan: `count(*) > 0` over one row of the subquery. */
  existsInitPlan(rows: Rel): Typed {
    const int8: PhysicalType = { kind: "int64" };
    const bool: PhysicalType = { kind: "bool" };
    const slot = this.slot(bool);
    const counted: Rel = {
      op: "aggregate",
      id: this.id(),
      input: {
        op: "limit",
        id: this.id(),
        input: rows,
        limit: { kind: "const", value: 1 },
        offset: null,
        output: rows.output,
      },
      groupBy: [],
      groupingSets: null,
      aggregates: [
        { fn: "count_star", args: [], distinct: false, filter: null, orderBy: [], type: int8 },
      ],
      output: [{ name: "count", type: int8, nullable: false }],
    };
    const zero: ScalarExpr = {
      op: "literal",
      type: int8,
      value: {
        form: "flat",
        type: int8,
        length: 1,
        validity: null,
        data: { layout: "int64", values: { repr: "safe", values: Float64Array.of(0) } },
      },
    };
    this.initPlans.push({
      slot,
      plan: {
        op: "project",
        id: this.id(),
        input: counted,
        exprs: [
          {
            op: "compare",
            cmp: ">",
            left: column(0, int8),
            right: zero,
            collation: null,
            type: bool,
          },
        ],
        output: [{ name: "exists", type: bool, nullable: false }],
      },
    });
    return { expr: { op: "param", slot, type: bool }, nullable: false, big: false };
  }
  /** A new parameter slot of `type` after the placeholders. */
  slot(type: PhysicalType): number {
    this.slots.push(type);
    return this.parameters.count + this.slots.length - 1;
  }
  /** The statement clock's slot, allocated on first use. */
  clock(): number {
    this.clockSlot ??= this.slot({ kind: "timestamp", zoned: true });
    return this.clockSlot;
  }
  /** Estimated live rows of a table (planning statistics; 1,000 when unknown). */
  rowsOf(tableId: number): number {
    return this.statistics.table(tableId)?.rowCount ?? DEFAULT_TABLE_ROWS;
  }
  /** A shape decision consulted the statistics (see `statisticsDependent`). */
  dependsOnStatistics(): void {
    this.statisticsDependent = true;
  }
  read(table: TableDef): void {
    this.reads.add(table.id);
    this.rowCounts.set(table.id, this.statistics.table(table.id)?.rowCount ?? 0);
  }
}

/** Rows assumed for a table with no statistics (lower/statistics.ts). */
export const DEFAULT_TABLE_ROWS = 1_000;

const outputColumnCache = new WeakMap<RelColumn, OutputColumn>();

export function outputColumns(columns: readonly RelColumn[]): OutputColumn[] {
  const out = new Array<OutputColumn>(columns.length);
  for (let i = 0; i < columns.length; i++) {
    const col = columns[i];
    if (col === undefined) continue;
    let cached = outputColumnCache.get(col);
    if (cached === undefined) {
      cached = { name: col.name, type: col.type, nullable: col.nullable };
      outputColumnCache.set(col, cached);
    }
    out[i] = cached;
  }
  return out;
}

export const column = (index: number, type: PhysicalType): ScalarExpr => ({
  op: "column",
  index,
  type,
});

/** `a` or `t.a` → the column name if the qualifier is one of `qualifiers` (or absent). */
export function unqualified(reference: string, qualifiers: readonly string[]): string | undefined {
  const dot = reference.indexOf(".");
  if (dot === -1) return reference;
  return qualifiers.includes(reference.slice(0, dot)) ? reference.slice(dot + 1) : undefined;
}

interface TableColumnIndex {
  readonly byName: ReadonlyMap<string, ColumnDef>;
  readonly byId: ReadonlyMap<number, ColumnDef>;
}

const tableColumnIndexes = new WeakMap<TableDef, TableColumnIndex>();

function tableIndex(table: TableDef): TableColumnIndex {
  let cached = tableColumnIndexes.get(table);
  if (cached === undefined) {
    const byName = new Map<string, ColumnDef>();
    const byId = new Map<number, ColumnDef>();
    for (const col of table.columns) {
      byName.set(col.name, col);
      byId.set(col.id, col);
    }
    cached = { byName, byId };
    tableColumnIndexes.set(table, cached);
  }
  return cached;
}

export function tableHasColumn(table: TableDef, name: string): boolean {
  return tableIndex(table).byName.has(name);
}

/**
 * A base table read: the columns any expression references, collected on first use, so the scan
 * reads only those (late materialization and key lookups use the same list).
 */
export class TableRead {
  readonly columns: number[] = [];
  readonly #positions = new Map<number, number>();
  readonly #index: TableColumnIndex;
  constructor(
    readonly table: TableDef,
    readonly alias: string,
  ) {
    this.#index = tableIndex(table);
  }
  /** The output position of a catalog column, added on first use. */
  use(def: ColumnDef): number {
    let position = this.#positions.get(def.id);
    if (position === undefined) {
      position = this.columns.length;
      this.columns.push(def.id);
      this.#positions.set(def.id, position);
    }
    return position;
  }
  /** Uses every column, in catalog order (a full row: MERGE's target, subquery scopes). */
  useAll(): void {
    for (const def of this.table.columns) this.use(def);
  }
  columnByName(name: string): ColumnDef | undefined {
    return this.#index.byName.get(name);
  }
  /** Output columns of the scan, in `columns` order (plus the locator when asked). */
  output(locator: boolean): OutputColumn[] {
    const columns: OutputColumn[] = this.columns.map((id) => {
      const def = this.#index.byId.get(id);
      if (def === undefined) throw new PlanningError(`column ${String(id)} vanished`, "XX000");
      return { name: def.name, type: def.type, nullable: def.nullable };
    });
    if (locator)
      columns.push({
        name: mint("locator"),
        type: { kind: "locator", tableId: this.table.id },
        nullable: false,
      });
    return columns;
  }
  scope(): Scope {
    const qualifiers = [this.alias, this.table.name];
    return {
      column: (reference) => {
        const name = unqualified(reference, qualifiers);
        const def = name === undefined ? undefined : this.columnByName(name);
        if (def === undefined) return undefined;
        return {
          expr: column(this.use(def), def.type),
          nullable: def.nullable,
          big: def.type.kind === "int64",
        };
      },
    };
  }
}

export function andOf(conjuncts: readonly Typed[]): ScalarExpr | null {
  if (conjuncts.length === 0) return null;
  if (conjuncts.length === 1) return conjuncts[0]?.expr ?? null;
  return { op: "and", args: conjuncts.map((conjunct) => conjunct.expr), type: { kind: "bool" } };
}

/**
 * Remaps current-block outer-correlation expressions (`__pendingOuter`) inside an `orderOrigin`
 * from virtual column indices to 0-based positions, converting them into `__boundOuter` so
 * enclosing blocks never remap inner 0-based columns.
 */
export function mapOrderOrigin(value: unknown, f: (index: number) => number): unknown {
  return mapOrigin(value, f, new Map());
}

/** `mapOrderOrigin`, each object once: the origins of nested subqueries share what they read. */
function mapOrigin(
  value: unknown,
  f: (index: number) => number,
  done: Map<object, unknown>,
): unknown {
  if (value === null || value === undefined || typeof value !== "object") return value;
  if (ArrayBuffer.isView(value)) return value;
  const known = done.get(value);
  if (known !== undefined) return known;
  const mapped = mapOriginObject(value, f, done);
  done.set(value, mapped);
  return mapped;
}

function mapOriginObject(
  value: object,
  f: (index: number) => number,
  done: Map<object, unknown>,
): object {
  if (Array.isArray(value)) {
    let changed = false;
    const out: unknown[] = new Array(value.length);
    for (let i = 0; i < value.length; i++) {
      const item: unknown = value[i];
      const next = mapOrigin(item, f, done);
      if (next !== item) changed = true;
      out[i] = next;
    }
    return changed ? out : (value as unknown[]);
  }
  const obj = value as Record<string, unknown>;
  if ("__decorrelatedThunk" in obj && typeof obj.__decorrelatedThunk === "function") {
    const prev = obj.__decorrelatedThunk as () => unknown;
    let cached: unknown;
    let computed = false;
    return {
      __decorrelatedThunk: () => {
        if (!computed) {
          cached = mapOrderOrigin(prev(), f);
          computed = true;
        }
        return cached;
      },
    };
  }
  if ("__pendingOuter" in obj) {
    return { __boundOuter: mapColumns(obj.__pendingOuter as ScalarExpr, f) };
  }
  let changed = false;
  const out: Record<string, unknown> = {};
  for (const [key, entry] of Object.entries(obj)) {
    const next = mapOrigin(entry, f, done);
    if (next !== entry) changed = true;
    out[key] = next;
  }
  if (typeof obj.op === "string") {
    const sOrig = obj as unknown as ScalarExpr;
    const tag = orderCastTagOf(sOrig);
    const unf = unfoldedScalarExpr(sOrig);
    const orig = orderOriginOf(sOrig);
    const nextTagInner =
      tag?.inner === undefined ? undefined : (mapOrigin(tag.inner, f, done) as ScalarExpr);
    const nextUnf = unf === sOrig ? sOrig : (mapOrigin(unf, f, done) as ScalarExpr);
    const nextOrig = orig === undefined ? undefined : mapOrigin(orig, f, done);
    if (!changed && nextTagInner === tag?.inner && nextUnf === unf && nextOrig === orig) {
      return value;
    }
    const sOut = out as unknown as ScalarExpr;
    if (tag !== undefined) rememberOrderCastTag(sOut, tag.tag, nextTagInner);
    if (unf !== sOrig) rememberUnfoldedExpr(sOut, nextUnf);
    if (nextOrig !== undefined) rememberOrderOrigin(sOut, nextOrig);
    return out;
  }
  return changed ? out : value;
}

/** `expr` with every column index mapped through `f` (literals and params unchanged). */
export function mapColumns(expr: ScalarExpr, f: (index: number) => number): ScalarExpr {
  const mapped = mapColumnsBody(expr, f);
  const tag = orderCastTagOf(expr);
  const unf = unfoldedScalarExpr(expr);
  const orig = orderOriginOf(expr);
  const mappedOrig = orig === undefined ? undefined : mapOrderOrigin(orig, f);
  if (mapped === expr && mappedOrig === orig) return expr;
  const result = mapped === expr ? { ...expr } : mapped;
  if (tag !== undefined) {
    rememberOrderCastTag(
      result,
      tag.tag,
      tag.inner === undefined ? undefined : mapColumns(tag.inner, f),
    );
  }
  if (unf !== expr) rememberUnfoldedExpr(result, mapColumns(unf, f));
  if (mappedOrig !== undefined) rememberOrderOrigin(result, mappedOrig);
  return result;
}

function mapColumnsBody(expr: ScalarExpr, f: (index: number) => number): ScalarExpr {
  return expr.op === "column"
    ? { ...expr, index: f(expr.index) }
    : mapOperands(expr, (operand) => mapColumns(operand, f));
}

/** `expr` over `exprs`: each column it reads is the expression at the column's index. */
export function substitute(expr: ScalarExpr, exprs: readonly ScalarExpr[]): ScalarExpr {
  return expr.op === "column"
    ? at(exprs, expr.index)
    : mapOperands(expr, (operand) => substitute(operand, exprs));
}

/** `expr` over `map` of each operand (ir/operands.ts); a column, literal or param as it is. */
export function mapOperands(
  expr: ScalarExpr,
  map: (operand: ScalarExpr) => ScalarExpr,
): ScalarExpr {
  switch (expr.op) {
    case "column":
    case "literal":
    case "param":
      return expr;
    case "cast":
      return { ...expr, input: map(expr.input) };
    case "call":
    case "and":
    case "or":
      return { ...expr, args: expr.args.map(map) };
    case "compare":
    case "distinctFrom":
      return { ...expr, left: map(expr.left), right: map(expr.right) };
    case "not":
    case "isNull":
      return { ...expr, arg: map(expr.arg) };
    case "case":
      return {
        ...expr,
        branches: expr.branches.map((branch) => ({
          when: map(branch.when),
          then: map(branch.then),
        })),
        otherwise: expr.otherwise === null ? null : map(expr.otherwise),
      };
    case "inList":
      return { ...expr, arg: map(expr.arg), list: expr.list.map(map) };
    case "like":
      return { ...expr, arg: map(expr.arg), pattern: map(expr.pattern) };
  }
}

/** Every column index `expr` reads, added to `into`. */
export function columnsIn(expr: ScalarExpr, into = new Set<number>()): Set<number> {
  columnsRead([expr], into);
  return into;
}

/** `value`, which the caller's invariant guarantees is present (XX000 when it is not). */
export function required<T>(value: T | null | undefined, what = "a planned value"): T {
  if (value === null || value === undefined) throw new PlanningError(`${what} is missing`, "XX000");
  return value;
}

/** `items[index]`, which the caller's invariant guarantees exists (XX000 when it does not). */
export function at<T>(items: ArrayLike<T>, index: number): T {
  return required(items[index], `item ${String(index)}`);
}

/** The operator `=` as `array_any` and `array_all` take it. */
export const EQUALS: ScalarExpr = {
  op: "literal",
  type: { kind: "text" },
  value: {
    form: "flat",
    type: { kind: "text" },
    length: 1,
    validity: null,
    data: {
      layout: "varlen",
      bytes: new Uint8Array([0x3d]),
      offsets: new Int32Array([0, 1]),
    },
  },
};
