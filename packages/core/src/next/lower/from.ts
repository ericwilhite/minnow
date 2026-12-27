import { rememberRowOutputName } from "../../engine/json-call-sources.js";
import {
  hasExplicitSourceAlias,
  readsWholeCte,
  syntheticProbeBlockKind,
} from "../../engine/query.js";
import { isPreparedQuery, prepareNestedQuery, type OuterNames } from "./frontend.js";
import { rememberIdentifierSource } from "../../engine/identifier-sources.js";
import { isMinted, mint, NUL } from "../../engine/minted-names.js";
import { chargeExactBytes } from "../../engine/copy-meter.js";
import { viewSources } from "./view-sources.js";
/**
 * A FROM clause (`base` + `joins` of a compiled block, or a DML statement's target and sources)
 * as one relation: its sources, the join tree, and the subqueries its expressions attach.
 *
 * ## Virtual columns
 * Every FROM entry gets a statement-wide source id (`PlanBuilder.source()`); its columns are
 * typed as `source × SOURCE_STRIDE + local`. Expressions are typed once against that layout,
 * whatever the join order; `build` remaps them to positions when the tree exists. Ids are unique
 * across the statement, so a correlated subquery's conditions can mix outer and inner columns.
 *
 * ## Join order (lower/statistics.ts)
 * - Inner and cross joins between two barriers (LEFT, FULL, semi and anti joins keep their
 *   place, as they do not commute) are ordered by the cost model: every left-deep connected
 *   order (a cross product only when nothing connects) up to `EXHAUSTIVE_JOIN_LIMIT` relations
 *   (`exhaustiveOrder`), greedy above (`greedyOrder`, no limit). The build side (IR `right`) is the smaller
 *   estimate. Cost = hash build + probe + emitted rows (ir/costs.ts), or the product for a nested
 *   loop with no equality key.
 * - Output estimates: `L × R / max(NDV_L, NDV_R)` per equality, 1/3 per other condition.
 *   Distinct counts come from statistics, else a single-column unique key's table rows, else
 *   PostgreSQL's default of 200; a default never outweighs a known count, so a foreign key
 *   joined to its parent's key estimates the child's rows.
 * - A WHERE conjunct over one source is pushed into it (its access path) unless the source is
 *   null-supplied by an outer join; others apply as soon as their sources are joined.
 *
 * ## Subqueries (lower/expressions.ts `SubqueryRequest`)
 * - `x [NOT] IN (SELECT e FROM … WHERE …)` over a simple block (one select item, no grouping,
 *   ordering, limits or nested subqueries) is a **mark join** (ir.ts): inner-only
 *   WHERE conjuncts filter the build side, correlated equalities become correlation keys, other
 *   correlated conditions go in `filter`; the tested key is `x = e`. NOT IN is NOT over the mark.
 * - Any other subquery is an **apply** over the clause's rows, its correlated references bound to
 *   parameter slots; `memoize` unless the subquery is volatile.
 * - An uncorrelated scalar subquery is an init plan (query.ts `installSubqueries`).
 */
import { FullTextScope } from "./fts.js";
import { coefficientAt, scaleAt, specialAt } from "../vector/vector.js";
import { isAggregateCall } from "../../engine/query.js";
import { constantRows } from "./constant-rows.js";
import { lowerRecursive, WORK_TABLE_ROWS } from "./recursive.js";
import type { TableDef } from "../access/catalog.js";
import type { ExecutorCosts } from "../ir/costs.js";
import type { Rel, ScalarExpr } from "../ir/ir.js";
import { samePhysicalType, type PhysicalType } from "../types.js";
import type { CompiledQuery, Expression, JoinPlan, TableSource } from "../../plan/model.js";
import { isCrossJoinPlan } from "../../plan/model.js";
import { accessPath, selectivityOf } from "./access-path.js";
import {
  baseType,
  canonicalizeRelForOrder,
  coerce,
  commonType,
  comparisonType,
  orderCastTagOf,
  orderOriginOf,
  rememberOrderCastTag,
  rememberOrderOrigin,
  requireKeyType,
  rememberUnfoldedExpr,
  settle,
  unfoldedScalarExpr,
  type Typed,
} from "./coerce.js";
import { evalActiveScalarConst } from "./active-const-eval.js";
import { PlanningError, unsupported } from "./errors.js";
import { outerRowsRefusal } from "./shared-ctes.js";
import {
  asBool,
  lowerCondition,
  lowerPredicate,
  lowerExpression,
  type Scope,
  type SubqueryRequest,
} from "./expressions.js";
import {
  collationOf,
  columnCollation,
  setCollation,
  type Collated,
  type Collating,
} from "./collation.js";
import {
  andOf,
  at,
  column,
  columnsIn,
  DEFAULT_TABLE_ROWS,
  mapColumns,
  outputColumns,
  required,
  TableRead,
  type LoweredRel,
  type PlanBuilder,
  type RelColumn,
} from "./plan.js";
import { EXHAUSTIVE_JOIN_LIMIT } from "./statistics.js";
import { lowerWindowed } from "./windows.js";
import { SetChain } from "./set-chains.js";
import { distinctRows, mixesSpellings } from "./key-spelling.js";
import { rowsForExists, rowTest } from "./quantified.js";
import { aggregateResult, VOLATILE_OR_SEQUENCE_FUNCTIONS } from "../ir/functions.js";
import { byteCollation } from "../ir/join-either.js";
import { boolLiteral, integerLiteral, nullLiteral } from "./literals.js";
import { rowsOf, takeRowsDocument, type RowsRecursion } from "../../engine/json-row-sources.js";
import { jsonRowsColumns, jsonRowsDocument, jsonRowsOver } from "./json-rows.js";

export const SOURCE_STRIDE = 1 << 16;
/** The local index of a table source's row locator. */
const LOCATOR_LOCAL = SOURCE_STRIDE - 1;
const ROW_PRESENCE_LOCAL = SOURCE_STRIDE - 2;

export const virtual = (source: number, local: number): number => source * SOURCE_STRIDE + local;
export const sourceOf = (index: number): number => Math.floor(index / SOURCE_STRIDE);

/** Resolves a name the clause's own sources do not have: an enclosing query's column. */
export type OuterResolver = ((reference: string) => Typed | undefined) & {
  /** Whether an enclosing query has a FROM entry of this name (Scope.knowsQualifier). */
  knowsQualifier?: (qualifier: string) => boolean;
  /** Structured identifier resolution preserving quoted vs qualified parts. */
  columnParts?: (parts: readonly string[]) => Typed | undefined;
  /** Read-only resolution for order-origin canonicalization without mutating `apply` bindings. */
  peek?: (reference: string) => Typed | undefined;
  /** Read-only structured identifier resolution without mutating `apply` bindings. */
  peekParts?: (parts: readonly string[]) => Typed | undefined;
};

/** The names `outer` resolves, for a block that is prepared inside its query. */
export const outerNames = (outer: OuterResolver | undefined): OuterNames | undefined =>
  outer === undefined
    ? undefined
    : {
        column: outer.peek ?? outer,
        ...(outer.knowsQualifier === undefined ? {} : { knowsQualifier: outer.knowsQualifier }),
      };

/** Lowers a whole block (query.ts), passed in so this module needs no import of it. */
export type BlockLowerer = (
  block: CompiledQuery,
  builder: PlanBuilder,
  outer?: OuterResolver,
  /** `setOperand`: a set operation's member, whose untyped `$n` stay unknown for the column
   * matching. */
  options?: { readonly setOperand?: boolean },
) => LoweredRel;

/** A relation of the join tree: its columns' virtual indexes (`layout`) and estimate. */
interface Unit {
  readonly rel: Rel;
  readonly layout: readonly number[];
  readonly columns: readonly RelColumn[];
  readonly rows: number;
  readonly sources: ReadonlySet<number>;
  readonly pointRead: boolean;
  /** Partitioned `LATERAL_KEY_PREFIX` virtual columns not yet validated by their correlation join. */
  readonly uncheckedLateralKeys?: ReadonlySet<number>;
}

type EntryKind = "base" | "inner" | "left" | "semi" | "anti" | "full";

interface Resolved extends Collating {
  readonly label?: string;
  readonly record?: true;
  readonly varchar?: true;
  readonly orderOrigin?: unknown;
  readonly local: number;
  readonly type: PhysicalType;
  readonly nullable: boolean;
  readonly big: boolean;
}

interface Entry {
  readonly source: number;
  readonly kind: EntryKind;
  readonly qualifiers: readonly string[];
  /** Null-supplied by an outer join: its columns read NULL-extended, nothing is pushed into it. */
  readonly nullSupplied: boolean;
  resolve(name: string): Resolved | undefined;
  field(ordinal: number): Resolved | undefined;
  /** Visible column names, for `*`. */
  names(): string[];
  /** The entry's relation over `pushed` conjuncts (typed over its local positions). */
  build(pushed: readonly Typed[], locator: boolean): Unit;
  /** A table read, for its row locator (DML targets). */
  readonly read?: TableRead;
  /** Distinct estimate of a local column, for join estimates. */
  distinct(local: number): number | null;
  /** True when `local` is the leading column of an index on this table. */
  indexedColumn?(local: number): boolean;
  /** Semantic ORDER BY equivalence metadata for derived/union/windowed/recursive sources. */
  readonly orderMeta?: unknown;
  /** A JSON function whose document reads the entries to its left: it has no unit of its own. */
  readonly rows?: RowsRecursion;
}

interface Conjunct {
  readonly typed: Typed;
  readonly sources: ReadonlySet<number>;
  readonly order: number;
  /** From the ON of an inner join, so it is no condition on the rows a later FULL JOIN adds. */
  readonly fromJoinOn: boolean;
  used: boolean;
}

interface Attachment {
  readonly source: number;
  readonly attach: (acc: Unit, position: (index: number) => number) => Rel;
  readonly column: RelColumn;
}

function sourcesOf(expr: ScalarExpr): Set<number> {
  return new Set([...columnsIn(expr)].map(sourceOf));
}

const subset = (a: ReadonlySet<number>, b: ReadonlySet<number>): boolean => {
  for (const item of a) if (!b.has(item)) return false;
  return true;
};

function conjunctsOf(typed: Typed): Typed[] {
  if (typed.expr.op !== "and") return [typed];
  return typed.expr.args.map((arg) => ({ expr: arg, nullable: typed.nullable, big: false }));
}

/** A lowered relation as a FROM entry (derived tables, set operations, recursion, windows). */
function relationEntry(
  source: number,
  kind: EntryKind,
  nullSupplied: boolean,
  qualifiers: readonly string[],
  inner: LoweredRel,
  builder: PlanBuilder,
): Entry {
  const columns = inner.columns;
  let visible: readonly number[] | null = null;
  const field = (local: number): Resolved | undefined => {
    const found = columns[local];
    return found === undefined
      ? undefined
      : {
          local,
          label: found.label ?? found.name,
          type: found.type,
          nullable: found.nullable,
          big: found.big,
          ...(found.varchar ? { varchar: true as const } : {}),
          ...(found.orderOrigin === undefined ? {} : { orderOrigin: found.orderOrigin }),
          ...(found.record ? { record: true as const } : {}),
          ...columnCollation(found),
        };
  };
  return {
    source,
    kind,
    qualifiers,
    nullSupplied,
    ...(inner.orderMeta !== undefined || inner.orderExprs !== undefined
      ? { orderMeta: inner.orderMeta ?? inner.orderExprs }
      : {}),
    resolve: (name) => field(columns.findIndex((candidate) => candidate.name === name)),
    field: (ordinal) => {
      visible ??= columns.flatMap((c, i) => (isMinted(c.name) ? [] : [i]));
      return field(visible[ordinal] ?? -1);
    },
    names: () => columns.map((col) => col.name).filter((name) => !isMinted(name)),
    build: (pushed) => {
      const predicate = andOf(pushed);
      const rel: Rel =
        predicate === null
          ? inner.rel
          : {
              op: "filter",
              id: builder.id(),
              input: inner.rel,
              predicate,
              output: inner.rel.output,
            };
      let uncheckedLateralKeys: Set<number> | undefined;
      if (relHasWindowOrAggregate(inner.rel)) {
        for (let local = 0; local < columns.length; local += 1) {
          if (columns[local]?.name.startsWith(LATERAL_KEY_PREFIX) === true) {
            uncheckedLateralKeys ??= new Set();
            uncheckedLateralKeys.add(virtual(source, local));
          }
        }
      }
      return {
        rel,
        layout: columns.map((_, local) => virtual(source, local)),
        columns,
        rows: Math.max(1, (inner.rows ?? DEFAULT_TABLE_ROWS) * selectivityOf(pushed)),
        sources: new Set([source]),
        pointRead: false,
        ...(uncheckedLateralKeys === undefined ? {} : { uncheckedLateralKeys }),
      };
    },
    distinct: () => null,
  };
}

function tableEntry(
  source: number,
  kind: EntryKind,
  nullSupplied: boolean,
  table: TableDef,
  alias: string,
  explicitAlias: boolean,
  builder: PlanBuilder,
): Entry {
  const read = new TableRead(table, alias);
  let fields: typeof table.columns | null = null;
  const isVarcharDef = (def: TableDef["columns"][number]): boolean => {
    if (def.type.kind !== "text" || def.type.fixed === true) return false;
    if (def.type.maxLength !== undefined) return true;
    const decl = def.declared.declaredTypeName?.toLowerCase();
    return decl === "varchar" || decl === "character varying";
  };
  const qualifiers =
    !explicitAlias && alias !== table.name && alias.toLowerCase() === table.name.toLowerCase()
      ? [alias, table.name]
      : [alias];
  return {
    source,
    kind,
    qualifiers,
    nullSupplied,
    read,
    resolve: (name) => {
      const def = read.columnByName(name);
      if (def === undefined) return undefined;
      builder.depend(table, def.id);
      return {
        local: read.use(def),
        type: def.type,
        nullable: def.nullable,
        big: def.type.kind === "int64",
        ...(isVarcharDef(def) ? { varchar: true as const } : {}),
      };
    },
    field: (ordinal) => {
      const def = (fields ??= table.columns.filter((c) => !isMinted(c.name)))[ordinal];
      if (def !== undefined) builder.depend(table, def.id);
      return def === undefined
        ? undefined
        : {
            local: read.use(def),
            type: def.type,
            nullable: def.nullable,
            big: def.type.kind === "int64",
            ...(isVarcharDef(def) ? { varchar: true as const } : {}),
          };
    },
    names: () => table.columns.map((def) => def.name),
    build: (pushed, locator) => {
      builder.read(table);
      const firstConstErr = pushed.findIndex((c) => analyzeZeroSourceBool(c.expr).hasConstError);
      const access = accessPath(
        read,
        pushed,
        builder,
        locator,
        firstConstErr === -1 ? undefined : firstConstErr + 1,
      );
      const output = read.output(locator);
      return {
        rel: access.rel,
        layout: [
          ...read.columns.map((_, local) => virtual(source, local)),
          ...(locator ? [virtual(source, LOCATOR_LOCAL)] : []),
        ],
        columns: output.map((col) => ({ ...col, big: col.type.kind === "int64" })),
        rows: access.rows,
        sources: new Set([source]),
        pointRead: access.pointRead,
      };
    },
    distinct: (local) => {
      const columnId = read.columns[local];
      if (columnId === undefined) return null;
      const known = builder.statistics.table(table.id)?.column(columnId)?.distinct ?? null;
      if (known !== null) return known;
      // A single-column unique key has as many distinct values as its table has rows.
      const unique = table.indexes.some(
        (index) => index.unique && index.columnIds.length === 1 && index.columnIds[0] === columnId,
      );
      return unique ? builder.rowsOf(table.id) : null;
    },
    indexedColumn: (local) => {
      const columnId = read.columns[local];
      if (columnId === undefined) return false;
      return table.indexes.some((index) => index.columnIds[0] === columnId);
    },
  };
}

export interface FromClause {
  readonly scope: Scope;
  /** Scope restricted to one FROM entry (e.g., MERGE WHEN NOT MATCHED sees only the source). */
  scopeOf(position: number): Scope;
  /** The columns `*` (or `alias.*`) names, as column references. */
  wildcard(qualifier: string | undefined): Expression[];
  /** The virtual index of a table entry's row locator (DML targets). */
  locator(entry: number): number;
  /** The entry ids, in FROM order. */
  readonly sources: readonly number[];
  /** Semantic ORDER BY equivalence metadata per FROM entry (undefined for plain tables). */
  readonly sourceOrderMeta: readonly unknown[];
  /** The table read of a table entry (by FROM position), or undefined. */
  tableRead(position: number): TableRead | undefined;
  /** Names an entry's `*` covers (by FROM position), as `[virtual index, name]`. */
  columnsOf(
    position: number,
  ): Array<{ readonly index: number; readonly name: string; readonly typed: Typed }>;
  /**
   * Takes the ON conditions of inner joins that read a source outside this clause: they are
   * conditions on its rows, as in WHERE. Null when one is under an outer join, and so is not.
   */
  takeOuterConditions(): Typed[] | null;
  /** Builds the tree under the WHERE conjuncts (typed in `scope`). */
  build(where: readonly Typed[]): Unit;
}

export interface FromOptions {
  readonly outer?: OuterResolver;
  /** Entries (by FROM position) that must also output their row locator. */
  readonly locators?: readonly number[];
  /** Table entries (by FROM position) that read every column (a MERGE target's row). */
  readonly fullRows?: readonly number[];
  readonly lowerBlock: BlockLowerer;
}

/** The FROM clause `[base, ...joins]`. */
export function lowerFrom(
  base: TableSource,
  joins: readonly JoinPlan[],
  builder: PlanBuilder,
  options: FromOptions,
): FromClause {
  for (const join of joins) {
    if (join.natural === true)
      throw new PlanningError("unresolved NATURAL join reached lowering", "XX000");
  }
  const lowerInner = options.lowerBlock;
  const fullAt = joins.reduce((last, join, index) => (join.full === true ? index : last), -1);
  const entries: Entry[] = [base, ...joins].map((source, position) => {
    const join = position === 0 ? null : (joins[position - 1] ?? null);
    const kind: EntryKind =
      join === null
        ? "base"
        : join.full === true
          ? "full"
          : join.kind === "inner"
            ? "inner"
            : join.kind;
    // A source before a FULL join is null-supplied too.
    const nullSupplied =
      kind === "left" || kind === "full" || (fullAt !== -1 && position <= fullAt);
    const id = builder.source();
    const qualifiers = [source.alias];
    if (source.lateral === true) throw unsupported("lateral", "LATERAL");
    const derived = (inner: LoweredRel) => {
      const aliases = source.columnAliases;
      const renamed =
        aliases === undefined
          ? inner
          : {
              ...inner,
              columns: inner.columns.map((col, index) => ({
                ...col,
                name: aliases[index] ?? col.name,
                label: aliases[index] ?? col.label ?? col.name,
              })),
            };
      return relationEntry(id, kind, nullSupplied, qualifiers, renamed, builder);
    };
    const rows = rowsOf(source);
    if (rows !== undefined) {
      if (join !== null && takeRowsDocument(join.on).document !== undefined) {
        const columns = jsonRowsColumns(rows, kind === "left");
        const none: Rel = {
          op: "values",
          id: builder.id(),
          rows: [],
          output: outputColumns(columns),
        };
        return { ...derived({ rel: none, columns }), rows };
      }
      const width = jsonRowsColumns(rows, false).length;
      const block = { ...rows.base, select: rows.base.select.slice(width) };
      const input = lowerInner(
        isPreparedQuery(block)
          ? block
          : prepareNestedQuery(block, builder.catalog, undefined, outerNames(options.outer)),
        builder,
        options.outer,
      );
      const [given] = input.columns;
      if (given === undefined) throw new PlanningError("a JSON source without a document", "XX000");
      const document = jsonRowsDocument(
        rows,
        input.pending?.[0] ?? {
          expr: column(0, given.type),
          nullable: given.nullable,
          big: given.big,
        },
        builder,
      );
      const over = jsonRowsOver(rows, { ...input, columns: [], rows: 1 }, document, false, builder);
      return derived(over);
    }
    if (source.derived !== undefined) {
      const inner = lowerInner(source.derived, builder, options.outer);
      if (readsWholeCte(source)) builder.whole.add(inner.rel.id);
      return derived(inner);
    }
    if (source.union !== undefined)
      return derived(lowerSetOperation(source.union, builder, lowerInner, options.outer));
    if (source.recursive !== undefined)
      return derived(lowerRecursive(source.recursive, builder, lowerInner, options.outer));
    if (source.windowed !== undefined)
      return derived(lowerWindowed(source.windowed, builder, lowerInner, options.outer));
    if (source.cte !== undefined) {
      if (builder.ctes === undefined) throw new PlanningError("unbound shared CTE", "XX000");
      return derived(builder.ctes.scan(source.cte, options.outer));
    }
    if (source.workTable) {
      const work = builder.workTables.get(source.table);
      if (!work && builder.ctes?.lowering) throw outerRowsRefusal();
      if (!work) throw new PlanningError("unbound recursive work table", "XX000");
      return derived({
        rel: {
          op: "workTableScan",
          id: builder.id(),
          workTable: work.id,
          output: outputColumns(work.columns),
        },
        columns: work.columns.map((col, index) => {
          const name = source.workColumns?.[index];
          return name === undefined ? col : { ...col, name, label: name };
        }),
        rows: WORK_TABLE_ROWS,
      });
    }
    if (source.noFrom === true)
      return derived({
        rel: { op: "values", id: builder.id(), rows: [[]], output: [] },
        columns: [],
        rows: 1,
      });
    const table =
      builder.catalog.tableByName(source.table) ??
      viewSources(builder.catalog).tables.get(source.table);
    if (table === undefined)
      throw new PlanningError(`relation "${source.table}" does not exist`, "42P01");
    return tableEntry(
      id,
      kind,
      nullSupplied,
      table,
      source.alias,
      hasExplicitSourceAlias(source),
      builder,
    );
  });
  const typedOf = (entry: Entry, found: Resolved): Typed => {
    const expr = column(virtual(entry.source, found.local), found.type);
    if (found.orderOrigin !== undefined) rememberOrderOrigin(expr, found.orderOrigin);
    return {
      expr,
      nullable: found.nullable || entry.nullSupplied,
      big: found.big,
      ...(found.varchar ? { varchar: true as const } : {}),
      ...(found.record ? { record: true as const } : {}),
      ...columnCollation(found),
    };
  };
  const attachments: Attachment[] = [];

  const rowMarkers = new Set<number>();
  const fullText = new FullTextScope(
    builder,
    entries.length === 1 ? entries[0]?.read : undefined,
    () =>
      entries.flatMap((entry) =>
        entry
          .names()
          .filter((name) => !isMinted(name))
          .map((name) => {
            const found = entry.resolve(name);
            if (!found) throw new PlanningError("FTS source column vanished", "XX000");
            return typedOf(entry, found);
          }),
      ),
    base.derived === undefined && base.union === undefined && base.cte === undefined,
  );
  const makeScope = (subset: readonly Entry[]): Scope => {
    const subsetByQualifier = (qualifier: string) =>
      subset.filter((entry) => entry.qualifiers.includes(qualifier));
    const scoped: Scope = {
      fts: (expression, current) => fullText.lower(expression, current),
      rowField: (qualifier, ordinal) => {
        const entry = subsetByQualifier(qualifier)[0];
        const found = entry?.field(ordinal);
        return entry && found ? typedOf(entry, found) : undefined;
      },
      rowPresence: (qualifier) => {
        const entry = subsetByQualifier(qualifier)[0];
        if (!entry?.nullSupplied) return { expr: boolLiteral(true), nullable: false, big: false };
        for (const name of entry.names()) {
          const found = entry.resolve(name);
          if (found && !found.nullable)
            return {
              expr: {
                op: "isNull",
                negated: true,
                arg: typedOf(entry, found).expr,
                type: { kind: "bool" },
              },
              nullable: false,
              big: false,
            };
        }
        rowMarkers.add(entry.source);
        return {
          expr: column(virtual(entry.source, ROW_PRESENCE_LOCAL), { kind: "bool" }),
          nullable: true,
          big: false,
        };
      },
      columnParts: (parts) => {
        const outerParts = (): Typed | undefined =>
          options.outer?.columnParts !== undefined
            ? options.outer.columnParts(parts)
            : options.outer?.(parts.join("."));
        if (parts.length > 1) {
          const qualified = subsetByQualifier(parts[0] ?? "");
          const name = parts.slice(1).join(".");
          if (qualified.length > 0) {
            for (const entry of qualified) {
              const found = entry.resolve(name);
              if (found !== undefined) return typedOf(entry, found);
            }
          }
          return outerParts();
        }
        const name = parts[0] ?? "";
        const matches = subset.flatMap((entry) => {
          const found = entry.resolve(name);
          return found === undefined ? [] : [typedOf(entry, found)];
        });
        if (matches.length > 1)
          throw new PlanningError(`column reference "${name}" is ambiguous`, "42702");
        return matches[0] ?? outerParts();
      },
      column: (reference) => {
        const dot = reference.indexOf(".");
        if (dot !== -1) {
          const qualified = subsetByQualifier(reference.slice(0, dot));
          if (qualified.length > 0) {
            for (const entry of qualified) {
              const found = entry.resolve(reference.slice(dot + 1));
              if (found !== undefined) return typedOf(entry, found);
            }
            return options.outer?.(reference);
          }
        }
        const matches = subset.flatMap((entry) => {
          const found = entry.resolve(reference);
          return found === undefined ? [] : [typedOf(entry, found)];
        });
        if (matches.length > 1)
          throw new PlanningError(`column reference "${reference}" is ambiguous`, "42702");
        return matches[0] ?? options.outer?.(reference);
      },
      knowsQualifier: (qualifier) =>
        subsetByQualifier(qualifier).length > 0 ||
        (options.outer?.knowsQualifier?.(qualifier) ?? false),
      subquery: (request) => attachSubquery(request, scoped),
    };
    return scoped;
  };
  const scope = makeScope(entries);

  /** A subquery attached to this clause's rows (see the module comment). */
  function attachSubquery(request: SubqueryRequest, activeScope: Scope = scope): Typed {
    if (request.kind === "rows") return rowMark(request);
    const mark = request.kind === "quantified" ? markJoin(request) : null;
    if (mark !== null) return mark;
    const bindings: Array<{ readonly slot: number; readonly typed: Typed }> = [];
    const byRef = new Map<string, { readonly slot: number; readonly typed: Typed }>();
    const extraSlots = new Map<number, ScalarExpr>();
    const extraByRef = new Map<string, { readonly slot: number; readonly typed: Typed }>();
    const resolver: OuterResolver = Object.assign(
      (reference: string): Typed | undefined => {
        const cached = byRef.get(reference);
        if (cached !== undefined) {
          return {
            expr: { op: "param", slot: cached.slot, type: cached.typed.expr.type },
            nullable: cached.typed.nullable,
            big: cached.typed.big,
          };
        }
        const outer = activeScope.column(reference);
        if (outer === undefined) return undefined;
        const slot = builder.slot(outer.expr.type);
        const entry = { slot, typed: outer };
        byRef.set(reference, entry);
        bindings.push(entry);
        return {
          expr: { op: "param", slot, type: outer.expr.type },
          nullable: outer.nullable,
          big: outer.big,
        };
      },
      {
        knowsQualifier: (qualifier: string) => activeScope.knowsQualifier?.(qualifier) ?? false,
        columnParts: (parts: readonly string[]): Typed | undefined => {
          const key = `${String(parts.length)}${NUL}${parts.join(NUL)}`;
          const cached = byRef.get(key);
          if (cached !== undefined) {
            return {
              expr: { op: "param", slot: cached.slot, type: cached.typed.expr.type },
              nullable: cached.typed.nullable,
              big: cached.typed.big,
            };
          }
          const outer = activeScope.columnParts?.(parts);
          if (outer === undefined) return undefined;
          const slot = builder.slot(outer.expr.type);
          const entry = { slot, typed: outer };
          byRef.set(key, entry);
          bindings.push(entry);
          return {
            expr: { op: "param", slot, type: outer.expr.type },
            nullable: outer.nullable,
            big: outer.big,
          };
        },
        peek: (reference: string): Typed | undefined => {
          const cached = byRef.get(reference) ?? extraByRef.get(reference);
          if (cached !== undefined) {
            return {
              expr: { op: "param", slot: cached.slot, type: cached.typed.expr.type },
              nullable: cached.typed.nullable,
              big: cached.typed.big,
            };
          }
          const outer = activeScope.column(reference);
          if (outer === undefined) return undefined;
          const slot = -(extraSlots.size + 1);
          extraSlots.set(slot, outer.expr);
          extraByRef.set(reference, { slot, typed: outer });
          return {
            expr: { op: "param", slot, type: outer.expr.type },
            nullable: outer.nullable,
            big: outer.big,
          };
        },
        peekParts: (parts: readonly string[]): Typed | undefined => {
          const key = `${String(parts.length)}${NUL}${parts.join(NUL)}`;
          const cached = byRef.get(key) ?? extraByRef.get(key);
          if (cached !== undefined) {
            return {
              expr: { op: "param", slot: cached.slot, type: cached.typed.expr.type },
              nullable: cached.typed.nullable,
              big: cached.typed.big,
            };
          }
          const outer = activeScope.columnParts?.(parts);
          if (outer === undefined) return undefined;
          const slot = -(extraSlots.size + 1);
          extraSlots.set(slot, outer.expr);
          extraByRef.set(key, { slot, typed: outer });
          return {
            expr: { op: "param", slot, type: outer.expr.type },
            nullable: outer.nullable,
            big: outer.big,
          };
        },
      },
    );
    const state = builder.state;
    const wasVolatile = state.volatile;
    state.volatile = false;
    const block = isPreparedQuery(request.block)
      ? request.block
      : prepareNestedQuery(request.block, builder.catalog, builder.ctes, activeScope);
    const inner = lowerInner(block, builder, resolver);
    const innerVolatile = state.volatile;
    state.volatile ||= wasVolatile;
    if (request.kind !== "exists" && inner.columns.length !== 1)
      throw new PlanningError("subquery must return only one column", "42601");
    if (request.kind === "scalar" && bindings.length === 0) {
      const init = builder.initPlan(inner);
      rememberOrderOrigin(init.expr, {
        __subquery: request.kind,
        rel: canonicalizeRelForOrder(inner.rel, new Map()),
        orderMeta: canonicalizeRelForOrder(inner.orderMeta ?? inner.orderExprs, new Map()),
        labels: inner.columns.map((c) => c.label ?? c.name),
      });
      return init;
    }
    const id = builder.source();
    const innerColumn = inner.columns[0];
    let innerRel = request.kind === "exists" ? rowsForExists(inner.rel, block, builder) : inner.rel;
    let quantified: Extract<Rel, { op: "apply" }>["quantified"] = null;
    if (request.kind === "quantified") {
      if (innerColumn === undefined)
        throw new PlanningError("subquery must return only one column", "42601");
      const innerTyped: Collated = {
        expr: column(0, innerColumn.type),
        nullable: innerColumn.nullable,
        big: innerColumn.big,
        ...columnCollation(innerColumn),
      };
      const type = baseType(
        comparisonType(
          [request.test, innerTyped],
          builder.parameters,
          request.named ?? request.cmp,
        ),
      );
      const test = coerce(request.test, type, "implicit", builder.parameters);
      const cast = coerce(innerTyped, type, "implicit", builder.parameters);
      if (cast.expr.op !== "column")
        innerRel = {
          op: "project",
          id: builder.id(),
          input: innerRel,
          exprs: [cast.expr],
          output: [
            { name: innerColumn.name, type: cast.expr.type, nullable: innerColumn.nullable },
          ],
        };
      quantified = {
        test: test.expr,
        cmp: request.cmp,
        quantifier: request.quantifier,
        collation: collationOf([request.test, innerTyped], "string comparison"),
      };
    }
    const result: RelColumn =
      request.kind === "scalar"
        ? {
            name: mint("subquery"),
            type: innerColumn?.type ?? { kind: "text" },
            nullable: true,
            big: innerColumn?.big ?? false,
            ...(innerColumn?.varchar ? { varchar: true as const } : {}),
            ...columnCollation(innerColumn ?? {}),
          }
        : {
            name: mint("subquery"),
            type: { kind: "bool" },
            nullable: request.kind !== "exists",
            big: false,
          };
    // An uncorrelated EXISTS or IN can materialize its complete inner plan once and
    // test it with a mark join. No executor-side apply or per-row re-execution is needed.
    const directExists = bindings.length === 0 && request.kind === "exists";
    const directIn =
      bindings.length === 0 &&
      request.kind === "quantified" &&
      ((request.cmp === "=" && request.quantifier === "any") ||
        (request.cmp === "<>" && request.quantifier === "all"));
    const hashedIn = byteCollation(quantified?.collation);
    // Any other uncorrelated quantified comparison (`>`, `>=`, `<`, `<=`, `<> ANY`, `= ALL`)
    // reduces its inner relation once into a single `(COUNT(*), COUNT(x), MIN(x), MAX(x))` row
    // and cross-joins it with exact 3-valued SQL logic — zero `apply` nodes.
    const innerValueType = innerRel.output[0]?.type;
    const directAggQuantified =
      bindings.length === 0 &&
      request.kind === "quantified" &&
      !directIn &&
      quantified !== null &&
      innerValueType !== undefined &&
      innerValueType.kind !== "interval" &&
      byteCollation(quantified.collation) &&
      aggregateResult("min", [innerValueType]) !== null;
    const markedInner: Rel = directExists
      ? {
          op: "project",
          id: builder.id(),
          input: innerRel,
          exprs: [boolLiteral(true)],
          output: [{ name: mint("exists row"), type: { kind: "bool" }, nullable: false }],
        }
      : innerRel;
    attachments.push({
      source: id,
      column: result,
      attach: (acc, position) => {
        if (directExists || directIn) {
          return {
            op: "join",
            id: builder.id(),
            kind: "mark",
            algorithm: "hash",
            left: acc.rel,
            right: markedInner,
            leftKeys: [
              directExists || !hashedIn
                ? boolLiteral(true)
                : mapColumns(required(quantified).test, position),
            ],
            rightKeys: [
              directIn && !hashedIn
                ? boolLiteral(true)
                : column(0, required(markedInner.output[0]).type),
            ],
            nullSafe: [false],
            correlated: 0,
            filter: null,
            residual:
              directIn && !hashedIn
                ? {
                    op: "compare",
                    cmp: "=",
                    left: mapColumns(required(quantified).test, position),
                    right: column(acc.columns.length, required(markedInner.output[0]).type),
                    collation: required(quantified).collation,
                    type: { kind: "bool" },
                  }
                : null,
            publishes: [],
            output: [...outputColumns(acc.columns), ...outputColumns([result])],
          };
        }
        if (directAggQuantified && quantified !== null) {
          const INT8: PhysicalType = { kind: "int64" };
          const BOOL: PhysicalType = { kind: "bool" };
          const xCol = column(0, innerValueType);
          const aggOutput = [
            { name: mint("subquery", 1), type: INT8, nullable: false },
            { name: mint("subquery", 2), type: INT8, nullable: false },
            { name: mint("subquery", 3), type: innerValueType, nullable: true },
            { name: mint("subquery", 4), type: innerValueType, nullable: true },
          ];
          const aggRel: Rel = {
            op: "aggregate",
            id: builder.id(),
            input: innerRel,
            groupBy: [],
            groupingSets: null,
            aggregates: [
              {
                fn: "count_star",
                args: [],
                distinct: false,
                filter: null,
                orderBy: [],
                type: INT8,
              },
              { fn: "count", args: [xCol], distinct: false, filter: null, orderBy: [], type: INT8 },
              {
                fn: "min",
                args: [xCol],
                distinct: false,
                filter: null,
                orderBy: [],
                type: innerValueType,
              },
              {
                fn: "max",
                args: [xCol],
                distinct: false,
                filter: null,
                orderBy: [],
                type: innerValueType,
              },
            ],
            output: aggOutput,
          };
          const baseWidth = acc.columns.length;
          const accOut = outputColumns(acc.columns);
          const leftExpr = mapColumns(quantified.test, position);
          const leftOut = { name: mint("subquery"), type: leftExpr.type, nullable: true };
          const leftRel: Rel = {
            op: "project",
            id: builder.id(),
            input: acc.rel,
            exprs: [...acc.columns.map((col, idx) => column(idx, col.type)), leftExpr],
            output: [...accOut, leftOut],
          };
          const crossed: Rel = {
            op: "join",
            id: builder.id(),
            kind: "cross",
            algorithm: "nestedLoop",
            left: leftRel,
            right: aggRel,
            leftKeys: [],
            rightKeys: [],
            nullSafe: [],
            residual: null,
            publishes: [],
            output: [...accOut, leftOut, ...aggOutput],
          };
          const testCol = column(baseWidth, leftExpr.type);
          const cntCol = column(baseWidth + 1, INT8);
          const nnCol = column(baseWidth + 2, INT8);
          const minCol = column(baseWidth + 3, innerValueType);
          const maxCol = column(baseWidth + 4, innerValueType);
          const zero = required(integerLiteral(0n, INT8));
          const isEmpty: ScalarExpr = {
            op: "compare",
            cmp: "=",
            left: cntCol,
            right: zero,
            collation: null,
            type: BOOL,
          };
          const noNonNull: ScalarExpr = {
            op: "compare",
            cmp: "=",
            left: nnCol,
            right: zero,
            collation: null,
            type: BOOL,
          };
          const hasNull: ScalarExpr = {
            op: "compare",
            cmp: ">",
            left: cntCol,
            right: nnCol,
            collation: null,
            type: BOOL,
          };
          const leftIsNull: ScalarExpr = {
            op: "isNull",
            arg: testCol,
            negated: false,
            type: BOOL,
          };
          const cmpBound = (
            cmp: "=" | "<>" | "<" | "<=" | ">" | ">=",
            bound: ScalarExpr,
          ): ScalarExpr => ({
            op: "compare",
            cmp,
            left: testCol,
            right: bound,
            collation: quantified.collation,
            type: BOOL,
          });
          let matched: ScalarExpr;
          if (quantified.quantifier === "all") {
            const holdsAll: ScalarExpr =
              quantified.cmp === ">" || quantified.cmp === ">="
                ? cmpBound(quantified.cmp, maxCol)
                : quantified.cmp === "<" || quantified.cmp === "<="
                  ? cmpBound(quantified.cmp, minCol)
                  : {
                      op: "and",
                      args: [cmpBound("=", minCol), cmpBound("=", maxCol)],
                      type: BOOL,
                    };
            matched = {
              op: "case",
              branches: [
                { when: isEmpty, then: boolLiteral(true) },
                { when: leftIsNull, then: nullLiteral(BOOL) },
                { when: noNonNull, then: nullLiteral(BOOL) },
                {
                  when: holdsAll,
                  then: {
                    op: "case",
                    branches: [{ when: hasNull, then: nullLiteral(BOOL) }],
                    otherwise: boolLiteral(true),
                    type: BOOL,
                  },
                },
              ],
              otherwise: boolLiteral(false),
              type: BOOL,
            };
          } else {
            const holdsAny: ScalarExpr =
              quantified.cmp === ">" || quantified.cmp === ">="
                ? cmpBound(quantified.cmp, minCol)
                : quantified.cmp === "<" || quantified.cmp === "<="
                  ? cmpBound(quantified.cmp, maxCol)
                  : {
                      op: "or",
                      args: [cmpBound("<>", minCol), cmpBound("<>", maxCol)],
                      type: BOOL,
                    };
            matched = {
              op: "case",
              branches: [
                { when: isEmpty, then: boolLiteral(false) },
                { when: leftIsNull, then: nullLiteral(BOOL) },
                { when: noNonNull, then: nullLiteral(BOOL) },
                { when: holdsAny, then: boolLiteral(true) },
                { when: hasNull, then: nullLiteral(BOOL) },
              ],
              otherwise: boolLiteral(false),
              type: BOOL,
            };
          }
          return {
            op: "project",
            id: builder.id(),
            input: crossed,
            exprs: [...acc.columns.map((col, idx) => column(idx, col.type)), matched],
            output: [...accOut, ...outputColumns([result])],
          };
        }
        return {
          op: "apply",
          id: builder.id(),
          mode: request.kind,
          outer: acc.rel,
          inner: innerRel,
          bindings: bindings.map(({ slot, typed }) => ({
            slot,
            expr: mapColumns(typed.expr, position),
          })),
          quantified:
            quantified === null
              ? null
              : { ...quantified, test: mapColumns(quantified.test, position) },
          memoize: !innerVolatile,
          output: [...outputColumns(acc.columns), ...outputColumns([result])],
        };
      },
    });
    const colExpr = column(virtual(id, 0), result.type);
    const expr: ScalarExpr =
      directIn && request.quantifier === "all"
        ? { op: "not", arg: colExpr, type: { kind: "bool" } }
        : colExpr;
    const slotMap = new Map<number, ScalarExpr>([
      ...bindings.map((b) => [b.slot, b.typed.expr] as const),
      ...extraSlots,
    ]);
    rememberOrderOrigin(
      expr,
      request.kind === "quantified"
        ? {
            __subquery: request.kind,
            rel: canonicalizeRelForOrder(inner.rel, slotMap),
            orderMeta: canonicalizeRelForOrder(inner.orderMeta ?? inner.orderExprs, slotMap),
            labels: inner.columns.map((c) => c.label ?? c.name),
            test: { __pendingOuter: request.test.expr },
            cmp: request.cmp,
            quantifier: request.quantifier,
          }
        : {
            __subquery: request.kind,
            rel: canonicalizeRelForOrder(inner.rel, slotMap),
            orderMeta: canonicalizeRelForOrder(inner.orderMeta ?? inner.orderExprs, slotMap),
            labels: inner.columns.map((c) => c.label ?? c.name),
          },
    );
    return {
      expr,
      nullable: result.nullable,
      big: result.big,
      ...(result.varchar ? { varchar: true as const } : {}),
      ...columnCollation(result),
    };
  }

  /** `(a, b) op ANY|ALL (subquery)` as a mark join over the subquery's rows. */
  function rowMark(request: Extract<SubqueryRequest, { kind: "rows" }>): Typed {
    const block = isPreparedQuery(request.block)
      ? request.block
      : prepareNestedQuery(request.block, builder.catalog, undefined, scope);
    const test = rowTest(request, lowerInner(block, builder), builder);
    const id = builder.source();
    const mark: RelColumn = {
      name: mint("mark"),
      type: { kind: "bool" },
      nullable: true,
      big: false,
    };
    attachments.push({
      source: id,
      column: mark,
      attach: (acc, position) => test.join(acc, position, mark),
    });
    const found: ScalarExpr = column(virtual(id, 0), mark.type);
    return {
      expr: test.negated ? { op: "not", arg: found, type: mark.type } : found,
      nullable: true,
      big: false,
    };
  }

  /** `x [NOT] IN (simple subquery)` as a mark join, or null when the block is not simple. */
  function markJoin(request: Extract<SubqueryRequest, { kind: "quantified" }>): Typed | null {
    const block = request.block;
    const simple =
      ((request.cmp === "=" && request.quantifier === "any") ||
        (request.cmp === "<>" && request.quantifier === "all")) &&
      block.select.length === 1 &&
      block.groupBy.length === 0 &&
      block.having.length === 0 &&
      block.orderBy.length === 0 &&
      block.limit === undefined &&
      block.limitParameter === undefined &&
      block.offset === undefined &&
      block.offsetParameter === undefined &&
      !hasSubqueryOrAggregate(block);
    if (!simple) return null;
    // Outer references are typed directly (virtual ids are statement-wide): conditions over both.
    const inner = lowerFrom(block.base, block.joins, builder, {
      outer: Object.assign((reference: string) => scope.column(reference), {
        knowsQualifier: (qualifier: string) => scope.knowsQualifier?.(qualifier) ?? false,
        columnParts: (parts: readonly string[]) => scope.columnParts?.(parts),
      }),
      lowerBlock: lowerInner,
    });
    const state = builder.state;
    const conditions = inner.takeOuterConditions();
    if (conditions === null) return null;
    const where = [
      ...conditions,
      ...block.predicates.map((predicate) =>
        asBool(lowerPredicate(predicate, inner.scope, state), state),
      ),
    ];
    const selected = block.select[0];
    if (selected === undefined) return null;
    const tested = settle(
      lowerExpression(selected.expression, inner.scope, state),
      builder.parameters,
    );
    const innerSources = new Set(inner.sources);
    const outerOnly = (expr: ScalarExpr) =>
      [...sourcesOf(expr)].every((source) => !innerSources.has(source));
    const innerOnly = (expr: ScalarExpr) => subset(sourcesOf(expr), innerSources);
    if (!innerOnly(tested.expr) || !outerOnly(request.test.expr)) return null;
    const type = baseType(
      comparisonType([request.test, tested], builder.parameters, request.named ?? request.cmp),
    );
    const probeKey = coerce(request.test, type, "implicit", builder.parameters);
    const buildKey = coerce(tested, type, "implicit", builder.parameters);
    const collation = collationOf([request.test, tested], "string comparison");
    const hashedTest = byteCollation(collation);
    const correlated: Array<{ probe: ScalarExpr; build: ScalarExpr }> = [];
    const filter: ScalarExpr[] = [];
    const pushed: Typed[] = [];
    for (const conjunct of where.flatMap(conjunctsOf)) {
      const expr = conjunct.expr;
      if (innerOnly(expr)) {
        pushed.push(conjunct);
        continue;
      }
      if (expr.op === "compare" && expr.cmp === "=" && byteCollation(expr.collation)) {
        if (outerOnly(expr.left) && innerOnly(expr.right)) {
          correlated.push({ probe: expr.left, build: expr.right });
          continue;
        }
        if (innerOnly(expr.left) && outerOnly(expr.right)) {
          correlated.push({ probe: expr.right, build: expr.left });
          continue;
        }
      }
      filter.push(expr);
    }
    const build = inner.build(pushed);
    const id = builder.source();
    const result: RelColumn = {
      name: mint("mark"),
      type: { kind: "bool" },
      nullable: true,
      big: false,
    };
    attachments.push({
      source: id,
      column: result,
      attach: (acc, position) => {
        const buildPosition = (index: number) => {
          const found = build.layout.indexOf(index);
          if (found === -1) throw new PlanningError("mark join column vanished", "XX000");
          return found;
        };
        const both = (index: number) =>
          innerSources.has(sourceOf(index))
            ? acc.columns.length + buildPosition(index)
            : position(index);
        return {
          op: "join",
          id: builder.id(),
          kind: "mark",
          algorithm: "hash",
          left: acc.rel,
          right: build.rel,
          leftKeys: [
            ...correlated.map((key) => mapColumns(key.probe, position)),
            hashedTest ? mapColumns(probeKey.expr, position) : boolLiteral(true),
          ],
          rightKeys: [
            ...correlated.map((key) => mapColumns(key.build, buildPosition)),
            hashedTest ? mapColumns(buildKey.expr, buildPosition) : boolLiteral(true),
          ],
          nullSafe: [...correlated.map(() => false), false],
          correlated: correlated.length,
          filter:
            filter.length === 0
              ? null
              : mapColumns(
                  required(andOf(filter.map((expr) => ({ expr, nullable: true, big: false })))),
                  both,
                ),
          residual: hashedTest
            ? null
            : {
                op: "compare",
                cmp: "=",
                left: mapColumns(probeKey.expr, position),
                right: mapColumns(
                  buildKey.expr,
                  (index) => acc.columns.length + buildPosition(index),
                ),
                collation,
                type: { kind: "bool" },
              },
          publishes: [],
          output: [...outputColumns(acc.columns), ...outputColumns([result])],
        };
      },
    });
    const mark: ScalarExpr = column(virtual(id, 0), result.type);
    const expr: ScalarExpr =
      request.quantifier === "all" ? { op: "not", arg: mark, type: { kind: "bool" } } : mark;
    const buildPositions = new Map(build.layout.map((idx, pos) => [idx, pos]));
    const markOrderExpr = (e: ScalarExpr): unknown => {
      if (e.op === "column" && !innerSources.has(sourceOf(e.index))) {
        return { __pendingOuter: e };
      }
      const mapped = (() => {
        switch (e.op) {
          case "column":
            return { ...e, index: buildPositions.get(e.index) ?? e.index };
          case "literal":
          case "param":
            return e;
          case "cast":
            return { ...e, input: markOrderExpr(e.input) };
          case "call":
          case "and":
          case "or":
            return { ...e, args: e.args.map(markOrderExpr) };
          case "compare":
          case "distinctFrom":
            return { ...e, left: markOrderExpr(e.left), right: markOrderExpr(e.right) };
          case "not":
          case "isNull":
            return { ...e, arg: markOrderExpr(e.arg) };
          case "case":
            return {
              ...e,
              branches: e.branches.map((branch) => ({
                when: markOrderExpr(branch.when),
                then: markOrderExpr(branch.then),
              })),
              otherwise: e.otherwise === null ? null : markOrderExpr(e.otherwise),
            };
          case "inList":
            return { ...e, arg: markOrderExpr(e.arg), list: e.list.map(markOrderExpr) };
          case "like":
            return { ...e, arg: markOrderExpr(e.arg), pattern: markOrderExpr(e.pattern) };
        }
      })();
      if (mapped !== e) {
        const sOut = mapped as ScalarExpr;
        const tag = orderCastTagOf(e);
        if (tag !== undefined) {
          rememberOrderCastTag(
            sOut,
            tag.tag,
            tag.inner === undefined ? undefined : (markOrderExpr(tag.inner) as ScalarExpr),
          );
        }
        const unf = unfoldedScalarExpr(e);
        if (unf !== e) rememberUnfoldedExpr(sOut, markOrderExpr(unf) as ScalarExpr);
        const orig = orderOriginOf(e);
        if (orig !== undefined) rememberOrderOrigin(sOut, orig);
      }
      return mapped;
    };
    rememberOrderOrigin(expr, {
      __markSubquery: request.kind,
      rel: canonicalizeRelForOrder(build.rel, new Map()),
      selected: markOrderExpr(tested.expr),
      label: selected.alias,
      where: where.map((w) => markOrderExpr(w.expr)),
      sources: [block.base, ...block.joins].map((s, i) => ({
        alias: isMinted(s.alias) ? NUL : s.alias,
        ...(hasExplicitSourceAlias(s) ? { explicitAlias: true as const } : {}),
        ...(s.columnAliases === undefined ? {} : { columnAliases: s.columnAliases }),
        ...(inner.sourceOrderMeta[i] === undefined ? {} : { inner: inner.sourceOrderMeta[i] }),
      })),
      correlated: correlated.map((k) => ({
        probe: { __pendingOuter: k.probe },
        build: markOrderExpr(k.build),
      })),
      filter: filter.map(markOrderExpr),
      test: { __pendingOuter: request.test.expr },
      cmp: request.cmp,
      quantifier: request.quantifier,
    });
    return {
      expr,
      nullable: true,
      big: false,
    };
  }

  // Join conditions, typed once every entry exists.
  const joinConditions = new Map<number, Typed[]>();
  /** For each FULL JOIN, how many attachments the conditions of the joins before it have made. */
  const attachedBefore = new Map<number, number>();
  const documents = new Map<number, Typed>();
  for (const [position, given] of joins.entries()) {
    const entry = entries[position + 1];
    if (entry === undefined) continue;
    let join = given;
    if (entry.rows !== undefined) {
      const { on, ...rest } = given;
      const taken = takeRowsDocument(on);
      if (taken.document === undefined)
        throw new PlanningError("a JSON source without a document", "XX000");
      join = taken.on === undefined ? rest : { ...rest, on: taken.on };
      // As an outer join's ON below: a correlated subquery would need its apply before this join.
      const left: Scope = { ...makeScope(entries.slice(0, position + 1)) };
      delete left.subquery;
      documents.set(
        entry.source,
        jsonRowsDocument(entry.rows, lowerExpression(taken.document, left, builder.state), builder),
      );
    }
    if (entry.kind === "full") attachedBefore.set(entry.source, attachments.length);
    const conditions: Typed[] = [];
    if (!isCrossJoinPlan(join)) {
      const keyed = !(
        join.left.kind === "literal" &&
        join.left.value === null &&
        join.right.kind === "literal" &&
        join.right.value === null
      );
      if (keyed) {
        if (
          join.left.kind === "call" &&
          join.left.name === "MINNOW_TUPLE_KEY" &&
          join.right.kind === "call" &&
          join.right.name === "MINNOW_TUPLE_KEY" &&
          join.left.arguments.length === join.right.arguments.length
        ) {
          for (let i = 0; i < join.left.arguments.length; i++) {
            const leftArg = join.left.arguments[i];
            const rightArg = join.right.arguments[i];
            if (leftArg !== undefined && rightArg !== undefined)
              conditions.push(
                asBool(
                  lowerCondition("=", leftArg, rightArg, undefined, scope, builder.state),
                  builder.state,
                ),
              );
          }
        } else {
          conditions.push(
            asBool(
              lowerCondition("=", join.left, join.right, undefined, scope, builder.state),
              builder.state,
            ),
          );
        }
      }
      if (join.on !== undefined) {
        // Outer joins (including MERGE's LEFT JOIN) evaluate ON inside the join before any
        // FROM-level subquery apply columns exist: drop only `subquery` so FTS/row hooks stay
        // intact, uncorrelated scalar subqueries lower to initPlans, and EXISTS/IN/correlated
        // subqueries refuse with 0A000.
        let onScope: Scope = scope;
        if (join.kind !== "inner") {
          const copy: Scope = { ...scope };
          delete copy.subquery;
          onScope = copy;
        }
        for (const condition of conjunctsOf(
          asBool(lowerExpression(join.on, onScope, builder.state), builder.state),
        )) {
          conditions.push(condition);
          const info = analyzeZeroSourceBool(condition.expr);
          if (!info.hasCol && info.hasVolatile !== true && info.value === false) break;
        }
      }
    }
    joinConditions.set(entry.source, conditions);
  }

  const sources = entries.map((entry) => entry.source);
  for (const position of options.fullRows ?? []) entries[position]?.read?.useAll();
  const locators = new Set(
    (options.locators ?? []).map((position) => entries[position]?.source ?? -1),
  );

  return {
    scope,
    scopeOf: (position) => {
      const entry = entries[position];
      return makeScope(entry === undefined ? [] : [entry]);
    },
    sources,
    sourceOrderMeta: entries.map((entry) => entry.orderMeta),
    locator: (position) => virtual(entries[position]?.source ?? -1, LOCATOR_LOCAL),
    tableRead: (position) => entries[position]?.read,
    columnsOf: (position) => {
      const entry = entries[position];
      if (entry === undefined) return [];
      return entry.names().flatMap((name) => {
        const found = entry.resolve(name);
        if (found === undefined) return [];
        const typed = typedOf(entry, found);
        return [{ index: virtual(entry.source, found.local), name, typed }];
      });
    },
    wildcard: (qualifier) =>
      entries
        .filter(
          (entry) =>
            entry.kind !== "semi" &&
            entry.kind !== "anti" &&
            (qualifier === undefined || entry.qualifiers.includes(qualifier)),
        )
        .flatMap((entry) =>
          entry.names().map((name): Expression => {
            const qualifierName = entry.qualifiers[0] ?? "";
            const expression: Expression = {
              kind: "column",
              reference: `${qualifierName}.${name}`,
            };
            rememberIdentifierSource(expression, [qualifierName, name], [true, true]);
            rememberRowOutputName(expression, entry.resolve(name)?.label ?? name);
            return expression;
          }),
        ),
    takeOuterConditions: () => {
      const own = new Set(sources);
      const taken: Typed[] = [];
      for (const [source, conditions] of joinConditions) {
        const kept = conditions.filter(({ expr }) => subset(sourcesOf(expr), own));
        if (kept.length === conditions.length) continue;
        const entry = entries.find((candidate) => candidate.source === source);
        if (entry?.kind !== "inner" || fullAt !== -1) return null;
        for (const condition of conditions) if (!kept.includes(condition)) taken.push(condition);
        joinConditions.set(source, kept);
      }
      return taken;
    },
    build: (where) => {
      const fullTextWhere = fullText.used ? where : [];
      if (fullText.used) where = [];
      const pool: Conjunct[] = [];
      let nextOrder = 0;
      const add = (typed: Typed, fromJoinOn = false) => {
        for (const part of conjunctsOf(typed))
          pool.push({
            typed: part,
            sources: sourcesOf(part.expr),
            order: nextOrder++,
            fromJoinOn,
            used: false,
          });
      };
      // WHERE sees the completed outer-join tree. Any conjunct reading a null-supplied
      // source stays above every barrier, even if an earlier inner group already covers it.
      const nullableSources = new Set(
        entries.filter((entry) => entry.nullSupplied).map((entry) => entry.source),
      );
      const deferred: Array<{ readonly typed: Typed; readonly order: number }> = [];
      const isCorrelatedProbeBlock = syntheticProbeBlockKind(base.derived) === "correlation-probes";
      const isGuardedConstFalse = (expr: ScalarExpr): boolean => {
        if (!isCorrelatedProbeBlock || expr.op !== "distinctFrom" || !expr.negated) return false;
        const isTrueLit = (e: ScalarExpr): boolean =>
          e.op === "literal" &&
          e.value.validity === null &&
          e.value.data.layout === "bool" &&
          e.value.data.values[0] !== 0;
        const caseSide = isTrueLit(expr.right)
          ? expr.left
          : isTrueLit(expr.left)
            ? expr.right
            : null;
        if (caseSide?.op !== "case" || caseSide.branches.length !== 1) return false;
        const branch = at(caseSide.branches, 0);
        const isSelfAnchor =
          branch.when.op === "distinctFrom" &&
          branch.when.negated &&
          branch.when.left.op === "column" &&
          branch.when.right.op === "column" &&
          branch.when.left.index === branch.when.right.index;
        if (!isSelfAnchor) return false;
        const isConstFalseOrNull = (e: ScalarExpr): boolean => {
          const info = analyzeZeroSourceBool(e);
          return (
            !info.hasCol &&
            info.hasVolatile !== true &&
            (info.value === false || info.value === null)
          );
        };
        return (
          isConstFalseOrNull(branch.then) &&
          (caseSide.otherwise === null || isConstFalseOrNull(caseSide.otherwise))
        );
      };
      for (const typed of where) {
        let shortCircuited = false;
        for (const part of conjunctsOf(typed)) {
          if ([...sourcesOf(part.expr)].some((source) => nullableSources.has(source)))
            deferred.push({ typed: part, order: nextOrder++ });
          else add(part);
          if (isGuardedConstFalse(part.expr)) {
            shortCircuited = true;
            break;
          }
        }
        if (shortCircuited) break;
      }
      const initialInitSlots =
        builder.initPlans.length === 0 ? null : new Set(builder.initPlans.map((item) => item.slot));
      promoteZeroSourceErrors(pool, initialInitSlots);
      const equivalences = deriveSameSourceEquivalences(
        entries,
        pool,
        joinConditions,
        initialInitSlots,
      );
      const derivedEquivalences = equivalences.bySource;
      const unitOf = (entry: Entry, extra: readonly Typed[]): Unit => {
        const initSlots =
          builder.initPlans.length === 0
            ? null
            : new Set(builder.initPlans.map((item) => item.slot));
        const hasConstantFalse = pool.some(
          (c) =>
            !c.used &&
            (isConstantFalseExpr(c.typed.expr) ||
              (c.sources.size === 0 && analyzeZeroSourceBool(c.typed.expr).value === false)),
        );
        const hasProvenFalse = pool.some(
          (c) =>
            !c.used && c.sources.size === 0 && analyzeZeroSourceBool(c.typed.expr).value === false,
        );
        const pushed: Typed[] = [...(derivedEquivalences.get(entry.source) ?? []), ...extra];
        if (!entry.nullSupplied) {
          let priorNonVolatileZeroSource = false;
          let priorVolatileNonZero = false;
          let pushedHasVolatile = pushed.some((p) => exprMayBeVolatile(p.expr));
          let priorZeroBarrier = false;
          let priorZeroFalse = false;
          let priorZeroMayBeFalse = false;
          let priorZeroInitPlan = false;
          let priorZeroNull = false;
          const leadingZeroGuards: Typed[] = [];
          let leadingZeroHasVolatile = false;
          let leadingZeroHasInitPlan = false;
          let guardsPrepended = 0;
          const isIndexedColInitEq = (expr: ScalarExpr): boolean => {
            if (expr.op !== "compare" || expr.cmp !== "=" || entry.indexedColumn === undefined) {
              return false;
            }
            const unwrapCast = (e: ScalarExpr): ScalarExpr => {
              let cur = e;
              while (cur.op === "cast") cur = cur.input;
              return cur;
            };
            const check = (colSide: ScalarExpr, valSide: ScalarExpr): boolean => {
              const col = unwrapCast(colSide);
              if (
                col.op !== "column" ||
                sourceOf(col.index) !== entry.source ||
                entry.indexedColumn?.(col.index % SOURCE_STRIDE) !== true
              ) {
                return false;
              }
              const target = unwrapCast(valSide);
              return target.op === "param" && initSlots?.has(target.slot) === true;
            };
            return check(expr.left, expr.right) || check(expr.right, expr.left);
          };
          for (const conjunct of pool) {
            if (conjunct.used) continue;
            const conjunctVolatile = exprMayBeVolatile(conjunct.typed.expr);
            if (conjunct.sources.size === 0) {
              const analysis = analyzeZeroSourceBool(conjunct.typed.expr);
              const usesInit = exprUsesInitPlan(conjunct.typed.expr, initSlots);
              const isHardBarrier =
                analysis.value === false ||
                (analysis.mayError && (!conjunctVolatile || analysis.hasConstError));
              if (!conjunctVolatile || analysis.hasConstError) {
                priorNonVolatileZeroSource = true;
              }
              if (analysis.value === false) {
                priorZeroFalse = true;
                priorZeroBarrier = true;
                priorZeroMayBeFalse = true;
              } else if (isHardBarrier) {
                priorZeroBarrier = true;
              } else if (conjunctVolatile) {
                priorZeroMayBeFalse = true;
              }
              if (analysis.value === null) {
                priorZeroNull = true;
              } else if (analysis.value === undefined) {
                if (usesInit && !conjunctVolatile) priorZeroInitPlan = true;
                else priorZeroMayBeFalse = true;
              }
              if (!priorZeroFalse && analysis.value !== true && analysis.value !== null) {
                leadingZeroGuards.push(conjunct.typed);
                leadingZeroHasVolatile ||= conjunctVolatile;
                leadingZeroHasInitPlan ||= usesInit;
              }
              continue;
            }
            if (conjunct.sources.size !== 1 || !conjunct.sources.has(entry.source)) {
              if (conjunctVolatile) priorVolatileNonZero = true;
              continue;
            }
            const analysis = analyzeZeroSourceBool(conjunct.typed.expr);
            const usesInit = exprUsesInitPlan(conjunct.typed.expr, initSlots);
            if (
              usesInit &&
              (priorNonVolatileZeroSource ||
                hasConstantFalse ||
                (entries.length > 1 &&
                  (priorVolatileNonZero || pushedHasVolatile) &&
                  !isIndexedColInitEq(conjunct.typed.expr)))
            ) {
              if (conjunctVolatile) priorVolatileNonZero = true;
              continue;
            }
            if (hasProvenFalse && analysis.mayError && !analysis.hasConstError) {
              if (conjunctVolatile) priorVolatileNonZero = true;
              continue;
            }
            if (priorZeroFalse) {
              if (conjunctVolatile) priorVolatileNonZero = true;
              continue;
            }
            if (priorZeroNull && analysis.mayError && !analysis.hasConstError) {
              if (conjunctVolatile) priorVolatileNonZero = true;
              continue;
            }
            const blockedByInitPlan =
              priorZeroInitPlan && analysis.mayError && !analysis.hasConstError;
            if (
              priorZeroBarrier ||
              (priorZeroMayBeFalse && analysis.mayError) ||
              blockedByInitPlan
            ) {
              // On multi-table queries where leading zero-source predicates (e.g. `(SELECT TRUE)`,
              // `(SELECT FALSE)`, `ABS(1)=1`, `'a' LIKE 'a'`, `2 IN (1,2)`) precede a fallible
              // single-source predicate, prepend any newly accumulated zero-source guards to this
              // unit's filter so FALSE short-circuits at runtime while TRUE still evaluates the
              // fallible filter before nonmatching joins.
              if (
                entries.length > 1 &&
                analysis.mayError &&
                leadingZeroGuards.length > 0 &&
                !leadingZeroHasVolatile &&
                (!leadingZeroHasInitPlan || (!priorVolatileNonZero && !pushedHasVolatile))
              ) {
                if (guardsPrepended < leadingZeroGuards.length) {
                  for (let i = guardsPrepended; i < leadingZeroGuards.length; i++) {
                    pushed.push(at(leadingZeroGuards, i));
                  }
                  guardsPrepended = leadingZeroGuards.length;
                }
                conjunct.used = true;
                pushed.push(conjunct.typed);
                pushedHasVolatile ||= conjunctVolatile;
              }
              if (conjunctVolatile) priorVolatileNonZero = true;
              continue;
            }
            conjunct.used = true;
            pushed.push(conjunct.typed);
            pushedHasVolatile ||= conjunctVolatile;
            if (conjunctVolatile) priorVolatileNonZero = true;
          }
        }
        const local = pushed.map((typed) => ({
          ...typed,
          expr: mapColumns(typed.expr, (index) => index - entry.source * SOURCE_STRIDE),
        }));
        const unit = entry.build(local, locators.has(entry.source));
        if (!rowMarkers.has(entry.source)) return unit;
        const columns: RelColumn[] = [
          ...unit.columns,
          { name: mint("row presence"), type: { kind: "bool" }, nullable: false, big: false },
        ];
        return {
          ...unit,
          columns,
          layout: [...unit.layout, virtual(entry.source, ROW_PRESENCE_LOCAL)],
          rel: {
            op: "project",
            id: builder.id(),
            input: unit.rel,
            exprs: [...unit.columns.map((c, i) => column(i, c.type)), boolLiteral(true)],
            output: outputColumns(columns),
          },
        };
      };
      let attached = 0;
      /** `unit` with the columns of the first `count` attachments. */
      const attach = (unit: Unit, count: number): Unit => {
        let current = unit;
        for (; attached < count; attached++) {
          const attachment = at(attachments, attached);
          current = {
            rel: attachment.attach(current, positionIn(current.layout)),
            layout: [...current.layout, virtual(attachment.source, 0)],
            columns: [...current.columns, attachment.column],
            rows: current.rows,
            sources: new Set([...current.sources, attachment.source]),
            pointRead: false,
          };
        }
        return current;
      };
      let acc: Unit | null = null;
      let group: Unit[] = [];
      for (let entryIndex = 0; entryIndex < entries.length; entryIndex++) {
        const entry = at(entries, entryIndex);
        const document = documents.get(entry.source);
        if (entry.rows !== undefined && document !== undefined) {
          const conditions = joinConditions.get(entry.source) ?? [];
          const keepEmpty = entry.kind === "left";
          if (!keepEmpty) for (const typed of conditions) add(typed, true);
          else if (!conditions.every((typed) => analyzeZeroSourceBool(typed.expr).value === true))
            throw unsupported(
              "lateral",
              "LEFT JOIN to a JSON function of the row before it, with a condition other than TRUE",
            );
          const input = orderInner(
            acc === null ? group : [acc, ...group],
            pool,
            builder,
            entries,
            !entries.slice(entryIndex).some((item) => item.kind === "full"),
          );
          group = [];
          const position = positionIn(input.layout);
          const over = jsonRowsOver(
            entry.rows,
            input,
            { ...document, expr: mapColumns(document.expr, position) },
            keepEmpty,
            builder,
          );
          acc = {
            rel: over.rel,
            layout: [
              ...input.layout,
              ...over.columns
                .slice(input.columns.length)
                .map((_, local) => virtual(entry.source, local)),
            ],
            columns: over.columns,
            rows: over.rows ?? input.rows,
            sources: new Set([...input.sources, entry.source]),
            pointRead: false,
          };
          continue;
        }
        if (entry.kind === "base" || entry.kind === "inner") {
          // An INNER ON belongs to this group. A later one-sided condition must not filter
          // the input of an earlier FULL/LEFT join before that join supplies its NULL rows.
          for (const typed of joinConditions.get(entry.source) ?? []) add(typed, true);
          group.push(unitOf(entry, []));
          continue;
        }
        const hasLaterFullJoin = entries.slice(entryIndex).some((item) => item.kind === "full");
        acc = orderInner(
          acc === null ? group : [acc, ...group],
          pool,
          builder,
          entries,
          !hasLaterFullJoin,
        );
        group = [];
        if (entry.kind === "full") {
          const unread = pool.filter((conjunct) => conjunct.fromJoinOn && !conjunct.used);
          for (const conjunct of unread) conjunct.used = true;
          acc = filterUnit(
            attach(acc, attachedBefore.get(entry.source) ?? 0),
            unread.map(({ typed }) => typed),
            builder,
          );
        }
        const conditions = joinConditions.get(entry.source) ?? [];
        const own = conditions.filter((typed) => {
          if (entry.kind === "full") return false;
          const srcs = sourcesOf(typed.expr);
          return (
            srcs.size === 1 &&
            srcs.has(entry.source) &&
            !exprMayBeVolatile(typed.expr) &&
            !exprUsesInitPlan(typed.expr, initialInitSlots)
          );
        });
        // For LEFT and SEMI joins, unmatched RHS rows never affect the output, so constant /
        // range / IN predicates known on preserved-side equi-join keys (including transitively
        // through equivalence classes) can safely prune the RHS scan / enable RHS index access.
        const propagatedRhs =
          entry.kind === "left" || entry.kind === "semi"
            ? equivalences.forOuterJoinRhs(entry.source, acc.sources, conditions)
            : [];
        const unit = unitOf(entry, propagatedRhs.length === 0 ? own : [...own, ...propagatedRhs]);
        const rest = conditions.filter((typed) => !own.includes(typed));
        acc = outerJoin(acc, unit, entry.kind, rest, builder);
      }
      acc = orderInner(acc === null ? group : [acc, ...group], pool, builder, entries, true);
      acc = attach(acc, attachments.length);
      const remaining = pool.filter((conjunct) => !conjunct.used);
      for (const conjunct of remaining) conjunct.used = true;
      const deferredConstErr: Array<{ readonly typed: Typed; readonly order: number }> = [];
      const deferredRowOnly: Typed[] = [];
      for (const item of deferred) {
        if (analyzeZeroSourceBool(item.typed.expr).hasConstError) {
          deferredConstErr.push(item);
        } else {
          deferredRowOnly.push(item.typed);
        }
      }
      const orderedPrefix = [
        ...remaining.map((conjunct) => ({ typed: conjunct.typed, order: conjunct.order })),
        ...deferredConstErr,
      ]
        .sort((a, b) => a.order - b.order)
        .map((entry) => entry.typed);
      const result = filterUnit(acc, [...orderedPrefix, ...deferredRowOnly], builder);
      return fullText.used ? fullText.finish(result, fullTextWhere) : result;
    },
  };
}

function hasSubqueryOrAggregate(block: CompiledQuery): boolean {
  const walk = (expression: Expression): boolean => {
    switch (expression.kind) {
      case "subquery":
      case "exists":
      case "window":
        return true;
      case "call":
        return isAggregateCall(expression) || expression.arguments.some(walk);
      case "binary":
      case "condition":
      case "logical":
        return walk(expression.left) || walk(expression.right);
      case "not":
        return walk(expression.operand);
      case "case":
        return (
          expression.branches.some((branch) => walk(branch.when) || walk(branch.then)) ||
          (expression.otherwise !== undefined && walk(expression.otherwise))
        );
      case "list":
        return expression.items.some(walk);
      default:
        return false;
    }
  };
  return (
    block.select.some((item) => walk(item.expression)) ||
    block.predicates.some((predicate) => walk(predicate.left) || walk(predicate.right)) ||
    [block.base, ...block.joins].some(
      (source) =>
        source.derived !== undefined ||
        source.union !== undefined ||
        source.recursive !== undefined ||
        source.windowed !== undefined ||
        source.cte !== undefined,
    )
  );
}

/** Position of a virtual index in a layout. */
function positionIn(layout: readonly number[]): (index: number) => number {
  const positions = new Map(layout.map((index, position) => [index, position]));
  return (index) => {
    const position = positions.get(index);
    if (position === undefined)
      throw new PlanningError(`column ${String(index)} is not in this relation`, "XX000");
    return position;
  };
}

const UTF8_DECODER_KEEP_BOM = new TextDecoder("utf-8", { ignoreBOM: true });
interface ZeroSourceBoolAnalysis {
  readonly value: boolean | null | undefined;
  readonly mayError: boolean;
  readonly hasCol: boolean;
  readonly hasConstError: boolean;
  readonly hasVolatile?: boolean;
}

function hasTrailingLikeEscape(expr: ScalarExpr): boolean {
  if (
    expr.op !== "literal" ||
    expr.value.validity !== null ||
    expr.value.data.layout !== "varlen"
  ) {
    return false;
  }
  const start = expr.value.data.offsets[0] ?? 0;
  const end = expr.value.data.offsets[1] ?? start;
  let slashes = 0;
  for (let i = end - 1; i >= start && expr.value.data.bytes[i] === 0x5c; i--) {
    slashes++;
  }
  return slashes % 2 === 1;
}

interface ScalarDeps {
  readonly hasCol: boolean;
  readonly hasVolatile: boolean;
}

function scanScalarDeps(expr: ScalarExpr, memo?: Map<ScalarExpr, ScalarDeps>): ScalarDeps {
  const cached = memo?.get(expr);
  if (cached !== undefined) return cached;
  let result: ScalarDeps;
  switch (expr.op) {
    case "literal":
      result = { hasCol: false, hasVolatile: false };
      break;
    case "param":
    case "column":
      result = { hasCol: true, hasVolatile: false };
      break;
    case "call": {
      let hasCol = false;
      let hasVolatile = VOLATILE_OR_SEQUENCE_FUNCTIONS.has(expr.fn);
      for (const arg of expr.args) {
        const d = scanScalarDeps(arg, memo);
        hasCol ||= d.hasCol;
        hasVolatile ||= d.hasVolatile;
      }
      result = { hasCol, hasVolatile };
      break;
    }
    case "not":
    case "isNull":
      result = scanScalarDeps(expr.arg, memo);
      break;
    case "cast":
      result = scanScalarDeps(expr.input, memo);
      break;
    case "and":
    case "or": {
      let hasCol = false;
      let hasVolatile = false;
      for (const arg of expr.args) {
        const d = scanScalarDeps(arg, memo);
        hasCol ||= d.hasCol;
        hasVolatile ||= d.hasVolatile;
      }
      result = { hasCol, hasVolatile };
      break;
    }
    case "compare":
    case "distinctFrom": {
      const l = scanScalarDeps(expr.left, memo);
      const r = scanScalarDeps(expr.right, memo);
      result = { hasCol: l.hasCol || r.hasCol, hasVolatile: l.hasVolatile || r.hasVolatile };
      break;
    }
    case "case": {
      let hasCol = false;
      let hasVolatile = false;
      for (const branch of expr.branches) {
        const w = scanScalarDeps(branch.when, memo);
        const t = scanScalarDeps(branch.then, memo);
        hasCol ||= w.hasCol || t.hasCol;
        hasVolatile ||= w.hasVolatile || t.hasVolatile;
      }
      if (expr.otherwise !== null) {
        const o = scanScalarDeps(expr.otherwise, memo);
        hasCol ||= o.hasCol;
        hasVolatile ||= o.hasVolatile;
      }
      result = { hasCol, hasVolatile };
      break;
    }
    case "like": {
      const a = scanScalarDeps(expr.arg, memo);
      const p = scanScalarDeps(expr.pattern, memo);
      result = { hasCol: a.hasCol || p.hasCol, hasVolatile: a.hasVolatile || p.hasVolatile };
      break;
    }
    case "inList": {
      const a = scanScalarDeps(expr.arg, memo);
      let hasCol = a.hasCol;
      let hasVolatile = a.hasVolatile;
      for (const item of expr.list) {
        const d = scanScalarDeps(item, memo);
        hasCol ||= d.hasCol;
        hasVolatile ||= d.hasVolatile;
      }
      result = { hasCol, hasVolatile };
      break;
    }
  }
  memo?.set(expr, result);
  return result;
}

/**
 * Analyzes an IR scalar expression for its constant SQL 3-valued boolean result (when provably
 * error-free), whether evaluating it left-to-right may raise an error, whether it reads any
 * column/parameter, and whether it contains a column/parameter-free constant error. Delegates
 * pure-constant subtrees directly to the injected 1.0 scalar kernel evaluator.
 */
function analyzeZeroSourceBool(
  expr: ScalarExpr,
  depsMemo = new Map<ScalarExpr, ScalarDeps>(),
): ZeroSourceBoolAnalysis {
  if (expr.op === "literal") {
    if (expr.value.validity !== null) {
      return { value: null, mayError: false, hasCol: false, hasConstError: false };
    }
    return {
      value: expr.value.data.layout === "bool" ? expr.value.data.values[0] !== 0 : undefined,
      mayError: false,
      hasCol: false,
      hasConstError: false,
    };
  }
  if (expr.op === "param" || expr.op === "column") {
    return { value: undefined, mayError: false, hasCol: true, hasConstError: false };
  }
  const deps = scanScalarDeps(expr, depsMemo);
  if (!deps.hasCol && !deps.hasVolatile) {
    const res = evalActiveScalarConst(expr);
    if (res !== undefined) {
      if (res.ok) {
        return {
          value: res.isNull ? null : res.bool,
          mayError: false,
          hasCol: false,
          hasConstError: false,
        };
      }
      return {
        value: undefined,
        mayError: true,
        hasCol: false,
        hasConstError: res.mayError,
      };
    }
  }
  switch (expr.op) {
    case "call": {
      if (expr.fn === "coalesce") {
        let sawUnknown = false;
        let sawError = false;
        let hasCol = false;
        let hasConstError = false;
        let hasVolatile = false;
        for (const arg of expr.args) {
          const a = analyzeZeroSourceBool(arg, depsMemo);
          hasCol ||= a.hasCol;
          hasConstError ||= a.hasConstError;
          hasVolatile ||= a.hasVolatile === true;
          if (a.mayError) {
            sawError = true;
            if (!a.hasCol && !a.hasVolatile) hasConstError = true;
            continue;
          }
          if (sawError || sawUnknown) continue;
          if (a.value === null) continue;
          if (a.value === true || a.value === false) {
            return { value: a.value, mayError: false, hasCol, hasConstError, hasVolatile };
          }
          sawUnknown = true;
        }
        return sawError
          ? {
              value: undefined,
              mayError: true,
              hasCol,
              hasConstError: hasConstError || (!hasCol && !hasVolatile),
              hasVolatile,
            }
          : {
              value: sawUnknown ? undefined : null,
              mayError: false,
              hasCol,
              hasConstError,
              hasVolatile,
            };
      }
      let hasCol = false;
      let hasConstError = false;
      let hasVolatile = VOLATILE_OR_SEQUENCE_FUNCTIONS.has(expr.fn);
      for (const arg of expr.args) {
        const a = analyzeZeroSourceBool(arg, depsMemo);
        hasCol ||= a.hasCol;
        hasConstError ||= a.hasConstError;
        hasVolatile ||= a.hasVolatile === true;
      }
      return {
        value: undefined,
        mayError: true,
        hasCol,
        hasConstError: hasConstError || (!hasCol && !hasVolatile),
        hasVolatile,
      };
    }
    case "not": {
      const inner = analyzeZeroSourceBool(expr.arg, depsMemo);
      if (inner.mayError) {
        return {
          value: undefined,
          mayError: true,
          hasCol: inner.hasCol,
          hasConstError: inner.hasConstError,
          hasVolatile: inner.hasVolatile === true,
        };
      }
      return {
        value: inner.value === undefined ? undefined : inner.value === null ? null : !inner.value,
        mayError: false,
        hasCol: inner.hasCol,
        hasConstError: inner.hasConstError,
        hasVolatile: inner.hasVolatile === true,
      };
    }
    case "and":
    case "or": {
      const shortVal = expr.op === "and" ? false : true;
      let sawNull = false;
      let sawUnknown = false;
      let sawError = false;
      let hasCol = false;
      let hasConstError = false;
      let hasVolatile = false;
      for (const arg of expr.args) {
        const a = analyzeZeroSourceBool(arg, depsMemo);
        hasCol ||= a.hasCol;
        hasConstError ||= a.hasConstError;
        hasVolatile ||= a.hasVolatile === true;
        if (a.mayError) {
          sawError = true;
          if (!a.hasCol && !a.hasVolatile) hasConstError = true;
          continue;
        }
        if (!sawError && a.value === shortVal) {
          return { value: shortVal, mayError: false, hasCol, hasConstError, hasVolatile };
        }
        if (a.value === undefined) sawUnknown = true;
        else if (a.value === null) sawNull = true;
      }
      if (sawError) {
        return {
          value: undefined,
          mayError: true,
          hasCol,
          hasConstError: hasConstError || (!hasCol && !hasVolatile),
          hasVolatile,
        };
      }
      return {
        value: sawUnknown ? undefined : sawNull ? null : !shortVal,
        mayError: false,
        hasCol,
        hasConstError,
        hasVolatile,
      };
    }
    case "cast": {
      const inner = analyzeZeroSourceBool(expr.input, depsMemo);
      const hasVolatile = inner.hasVolatile === true;
      if (inner.mayError) {
        return {
          value: undefined,
          mayError: true,
          hasCol: inner.hasCol,
          hasConstError: inner.hasConstError || (!inner.hasCol && !hasVolatile),
          hasVolatile,
        };
      }
      return {
        value: undefined,
        mayError: true,
        hasCol: inner.hasCol,
        hasConstError: inner.hasConstError || (!inner.hasCol && !hasVolatile),
        hasVolatile,
      };
    }
    case "isNull": {
      const inner = analyzeZeroSourceBool(expr.arg, depsMemo);
      if (inner.mayError) {
        return {
          value: undefined,
          mayError: true,
          hasCol: inner.hasCol,
          hasConstError: inner.hasConstError,
          hasVolatile: inner.hasVolatile === true,
        };
      }
      return {
        value: undefined,
        mayError: false,
        hasCol: inner.hasCol,
        hasConstError: inner.hasConstError,
        hasVolatile: inner.hasVolatile === true,
      };
    }
    case "compare":
    case "distinctFrom": {
      const l = analyzeZeroSourceBool(expr.left, depsMemo);
      const r = analyzeZeroSourceBool(expr.right, depsMemo);
      const hasCol = l.hasCol || r.hasCol;
      const hasVolatile = l.hasVolatile === true || r.hasVolatile === true;
      const hasConstError = l.hasConstError || r.hasConstError;
      return {
        value: undefined,
        mayError: l.mayError || r.mayError,
        hasCol,
        hasConstError,
        hasVolatile,
      };
    }
    case "case": {
      let sawUnknownWhen = false;
      let sawError = false;
      let hasCol = false;
      let hasConstError = false;
      let hasVolatile = false;
      let hitAlwaysTrue = false;
      for (const branch of expr.branches) {
        const w = analyzeZeroSourceBool(branch.when, depsMemo);
        hasCol ||= w.hasCol;
        hasConstError ||= w.hasConstError;
        hasVolatile ||= w.hasVolatile === true;
        if (w.mayError) {
          sawError = true;
          if (!w.hasCol && !w.hasVolatile) hasConstError = true;
        }
        if (!sawError && (w.value === false || w.value === null)) continue;
        const t = analyzeZeroSourceBool(branch.then, depsMemo);
        hasCol ||= t.hasCol;
        hasConstError ||= t.hasConstError;
        hasVolatile ||= t.hasVolatile === true;
        if (!sawError && w.value === true && !sawUnknownWhen) {
          return {
            value: t.value,
            mayError: t.mayError,
            hasCol,
            hasConstError: hasConstError || (!hasCol && !hasVolatile && t.mayError),
            hasVolatile,
          };
        }
        if (t.mayError) {
          sawError = true;
          if (!t.hasCol && !t.hasVolatile) hasConstError = true;
        }
        if (!sawError && w.value === true) {
          hitAlwaysTrue = true;
          break;
        }
        sawUnknownWhen = true;
      }
      if (!hitAlwaysTrue && expr.otherwise !== null) {
        const o = analyzeZeroSourceBool(expr.otherwise, depsMemo);
        hasCol ||= o.hasCol;
        hasConstError ||= o.hasConstError;
        hasVolatile ||= o.hasVolatile === true;
        if (o.mayError) {
          sawError = true;
          if (!o.hasCol && !o.hasVolatile) hasConstError = true;
        }
        if (!sawError && !sawUnknownWhen) {
          return {
            value: o.value,
            mayError: o.mayError,
            hasCol,
            hasConstError: hasConstError || (!hasCol && !hasVolatile && o.mayError),
            hasVolatile,
          };
        }
      }
      if (sawError) {
        return {
          value: undefined,
          mayError: true,
          hasCol,
          hasConstError: hasConstError || (!hasCol && !hasVolatile),
          hasVolatile,
        };
      }
      return {
        value: sawUnknownWhen ? undefined : null,
        mayError: false,
        hasCol,
        hasConstError,
        hasVolatile,
      };
    }
    case "like": {
      const a = analyzeZeroSourceBool(expr.arg, depsMemo);
      const p = analyzeZeroSourceBool(expr.pattern, depsMemo);
      const trailingEscape = hasTrailingLikeEscape(expr.pattern);
      const hasCol = a.hasCol || p.hasCol;
      const hasVolatile = a.hasVolatile === true || p.hasVolatile === true;
      const mayError = a.mayError || p.mayError || trailingEscape;
      return {
        value: undefined,
        mayError,
        hasCol,
        hasConstError:
          a.hasConstError || p.hasConstError || (!hasCol && !hasVolatile && trailingEscape),
        hasVolatile,
      };
    }
    case "inList": {
      const a = analyzeZeroSourceBool(expr.arg, depsMemo);
      let hasCol = a.hasCol;
      let hasConstError = a.hasConstError;
      let hasVolatile = a.hasVolatile === true;
      let mayError = a.mayError;
      for (const item of expr.list) {
        const r = analyzeZeroSourceBool(item, depsMemo);
        hasCol ||= r.hasCol;
        hasConstError ||= r.hasConstError;
        hasVolatile ||= r.hasVolatile === true;
        mayError ||= r.mayError;
      }
      return { value: undefined, mayError, hasCol, hasConstError, hasVolatile };
    }
  }
}

function isConstantFalseExpr(expr: ScalarExpr): boolean {
  return (
    expr.op === "literal" &&
    (expr.value.validity !== null ||
      (expr.value.data.layout === "bool" && expr.value.data.values[0] === 0))
  );
}

/**
 * Derives same-source implied column equalities (`c.v = c.id` from `b.id = c.v AND b.id = c.id`)
 * across non-null-supplied inner/base sources via byte-collated equivalence classes, matching
 * PostgreSQL's EquivalenceClass closure. Skipped if any conjunct in the group has a constant error
 * so derived row filters cannot suppress plan-time constant errors.
 */
type ConstantColumnFact =
  | {
      readonly kind: "compare";
      readonly cmp: "=" | "<" | "<=" | ">" | ">=";
      readonly value: ScalarExpr;
      readonly type: PhysicalType;
      readonly key: string;
    }
  | {
      readonly kind: "inList";
      readonly list: readonly ScalarExpr[];
      readonly type: PhysicalType;
      readonly key: string;
    };

function isPurePropagatableConstant(
  expr: ScalarExpr,
  initSlots: ReadonlySet<number> | null,
): boolean {
  if (expr.op === "literal") return expr.value.validity === null;
  if (expr.op === "param") return !initSlots?.has(expr.slot);
  return false;
}

const MAX_CONSTANT_VARLEN_KEY_BYTES = 128;

function bytesToHexKey(bytes: Uint8Array): string {
  let hex = "";
  for (const byte of bytes) {
    hex += byte.toString(16).padStart(2, "0");
  }
  return hex;
}

function constantExprKey(expr: ScalarExpr): string | null {
  if (expr.op === "param") return `p:${String(expr.slot)}`;
  if (expr.op === "literal") {
    const data = expr.value.data;
    switch (data.layout) {
      case "bool":
      case "i32":
      case "f32":
      case "f64":
        return `${data.layout}:${String(data.values[0])}`;
      case "int64":
        return `i64:${String(data.values.values[0])}`;
      case "varlen": {
        const start = data.offsets[0] ?? 0;
        const end = data.offsets[1] ?? 0;
        if (end - start > MAX_CONSTANT_VARLEN_KEY_BYTES) return null;
        return `v:${bytesToHexKey(data.bytes.subarray(start, end))}`;
      }
      case "fixed16":
        return `u:${bytesToHexKey(data.bytes.subarray(0, 16))}`;
      case "decimal": {
        const coeffKey =
          data.coefficients.repr === "int128"
            ? `${String(data.coefficients.limbs[0])},${String(data.coefficients.limbs[1])},${String(data.coefficients.limbs[2])},${String(data.coefficients.limbs[3])}`
            : String(data.coefficients.values[0]);
        return `d:${String(data.scale ?? data.scales?.[0] ?? 0)}:${coeffKey}:${String(data.specials?.[0] ?? 0)}`;
      }
      case "interval":
        return `iv:${String(data.months[0])}:${String(data.days[0])}:${String(data.micros.values[0])}`;
      default: {
        const _: never = data;
        return _;
      }
    }
  }
  return null;
}

function materializeConstantFact(
  col: Extract<ScalarExpr, { op: "column" }>,
  fact: ConstantColumnFact,
): Typed {
  if (fact.kind === "compare") {
    return {
      expr: {
        op: "compare",
        cmp: fact.cmp,
        left: col,
        right: fact.value,
        collation: null,
        type: { kind: "bool" },
      },
      nullable: true,
      big: false,
    };
  }
  return {
    expr: {
      op: "inList",
      arg: col,
      list: fact.list,
      negated: false,
      collation: null,
      type: { kind: "bool" },
    },
    nullable: true,
    big: false,
  };
}

interface EquivalencePropagation {
  readonly bySource: Map<number, Typed[]>;
  readonly forOuterJoinRhs: (
    rhsSource: number,
    accSources: ReadonlySet<number>,
    joinConds: readonly Typed[],
  ) => Typed[];
}

const FLIP_RANGE_CMP = {
  "=": "=",
  "<": ">",
  "<=": ">=",
  ">": "<",
  ">=": "<=",
} as const;

function deriveSameSourceEquivalences(
  entries: readonly Entry[],
  pool: readonly Conjunct[],
  joinConditions: ReadonlyMap<number, readonly Typed[]>,
  initSlots: ReadonlySet<number> | null,
): EquivalencePropagation {
  const bySource = new Map<number, Typed[]>();
  const empty: EquivalencePropagation = { bySource, forOuterJoinRhs: () => [] };
  const nonNullSources = new Set(
    entries
      .filter((e) => !e.nullSupplied && (e.kind === "base" || e.kind === "inner"))
      .map((e) => e.source),
  );
  if (nonNullSources.size === 0) return empty;
  const all: Typed[] = [];
  for (const c of pool) {
    if (!c.used) all.push(c.typed);
  }
  for (const source of nonNullSources) {
    for (const c of joinConditions.get(source) ?? []) all.push(c);
  }
  if (all.some((c) => analyzeZeroSourceBool(c.expr).hasConstError)) return empty;

  const parent = new Map<number, number>();
  const colExpr = new Map<number, Extract<ScalarExpr, { op: "column" }>>();
  const existingPairs = new Set<string>();
  const factsByCol = new Map<number, ConstantColumnFact[]>();
  const factKeysByCol = new Map<number, Set<string>>();
  const find = (x: number): number => {
    let r = x;
    while (parent.get(r) !== r) r = parent.get(r) ?? r;
    let cur = x;
    while (cur !== r) {
      const next = parent.get(cur) ?? r;
      parent.set(cur, r);
      cur = next;
    }
    return r;
  };
  const registerCol = (col: Extract<ScalarExpr, { op: "column" }>): void => {
    if (!parent.has(col.index)) {
      parent.set(col.index, col.index);
      colExpr.set(col.index, col);
    }
  };
  const recordFact = (
    col: Extract<ScalarExpr, { op: "column" }>,
    fact: ConstantColumnFact,
  ): void => {
    registerCol(col);
    let keys = factKeysByCol.get(col.index);
    if (keys === undefined) {
      keys = new Set<string>();
      factKeysByCol.set(col.index, keys);
    }
    if (keys.has(fact.key)) return;
    keys.add(fact.key);
    let list = factsByCol.get(col.index);
    if (list === undefined) {
      list = [];
      factsByCol.set(col.index, list);
    }
    list.push(fact);
  };

  for (const c of all) {
    const e = c.expr;
    if (exprMayBeVolatile(e) || exprUsesInitPlan(e, initSlots)) continue;
    if (e.op === "compare" && byteCollation(e.collation)) {
      if (
        e.cmp === "=" &&
        e.left.op === "column" &&
        e.right.op === "column" &&
        e.left.index !== e.right.index &&
        samePhysicalType(e.left.type, e.right.type) &&
        nonNullSources.has(sourceOf(e.left.index)) &&
        nonNullSources.has(sourceOf(e.right.index))
      ) {
        const lo = Math.min(e.left.index, e.right.index);
        const hi = Math.max(e.left.index, e.right.index);
        existingPairs.add(`${String(lo)}:${String(hi)}`);
        registerCol(e.left);
        registerCol(e.right);
        const ra = find(e.left.index);
        const rb = find(e.right.index);
        if (ra !== rb) parent.set(ra, rb);
        continue;
      }
      if (e.cmp !== "<>") {
        if (
          e.left.op === "column" &&
          nonNullSources.has(sourceOf(e.left.index)) &&
          isPurePropagatableConstant(e.right, initSlots) &&
          samePhysicalType(e.left.type, e.right.type)
        ) {
          const valKey = constantExprKey(e.right);
          if (valKey !== null) {
            recordFact(e.left, {
              kind: "compare",
              cmp: e.cmp,
              value: e.right,
              type: e.left.type,
              key: `cmp:${e.cmp}:${valKey}`,
            });
          }
        } else if (
          e.right.op === "column" &&
          nonNullSources.has(sourceOf(e.right.index)) &&
          isPurePropagatableConstant(e.left, initSlots) &&
          samePhysicalType(e.right.type, e.left.type)
        ) {
          const valKey = constantExprKey(e.left);
          if (valKey !== null) {
            const cmp = FLIP_RANGE_CMP[e.cmp];
            recordFact(e.right, {
              kind: "compare",
              cmp,
              value: e.left,
              type: e.right.type,
              key: `cmp:${cmp}:${valKey}`,
            });
          }
        }
      }
    } else if (
      e.op === "inList" &&
      !e.negated &&
      byteCollation(e.collation) &&
      e.arg.op === "column" &&
      nonNullSources.has(sourceOf(e.arg.index)) &&
      e.list.length > 0 &&
      e.list.every(
        (item) =>
          isPurePropagatableConstant(item, initSlots) && samePhysicalType(item.type, e.arg.type),
      )
    ) {
      const itemKeys: string[] = [];
      let allKeyed = true;
      for (const item of e.list) {
        const itemKey = constantExprKey(item);
        if (itemKey === null) {
          allKeyed = false;
          break;
        }
        itemKeys.push(itemKey);
      }
      if (allKeyed) {
        recordFact(e.arg, {
          kind: "inList",
          list: e.list,
          type: e.arg.type,
          key: `in:${itemKeys.join("|")}`,
        });
      }
    }
  }
  if (parent.size === 0) return empty;

  const classes = new Map<number, number[]>();
  for (const idx of parent.keys()) {
    const root = find(idx);
    const list = classes.get(root);
    if (list === undefined) classes.set(root, [idx]);
    else list.push(idx);
  }
  const classFacts = new Map<number, ConstantColumnFact[]>();
  for (const [root, members] of classes) {
    // 1. Same-source column-to-column equalities (existing closure).
    const bySrc = new Map<number, number[]>();
    const combinedFacts: ConstantColumnFact[] = [];
    const combinedKeys = new Set<string>();
    for (const idx of members) {
      const src = sourceOf(idx);
      const list = bySrc.get(src);
      if (list === undefined) bySrc.set(src, [idx]);
      else list.push(idx);
      for (const fact of factsByCol.get(idx) ?? []) {
        if (combinedKeys.has(fact.key)) continue;
        combinedKeys.add(fact.key);
        combinedFacts.push(fact);
      }
    }
    if (combinedFacts.length > 0) classFacts.set(root, combinedFacts);
    for (const [src, cols] of bySrc) {
      if (cols.length >= 2) {
        cols.sort((a, b) => a - b);
        const firstIdx = at(cols, 0);
        const first = colExpr.get(firstIdx);
        if (first !== undefined) {
          const derived = bySource.get(src) ?? [];
          for (let i = 1; i < cols.length; i += 1) {
            const otherIdx = at(cols, i);
            if (existingPairs.has(`${String(firstIdx)}:${String(otherIdx)}`)) continue;
            const other = colExpr.get(otherIdx);
            if (other === undefined || !samePhysicalType(first.type, other.type)) continue;
            derived.push({
              expr: {
                op: "compare",
                cmp: "=",
                left: first,
                right: other,
                collation: null,
                type: { kind: "bool" },
              },
              nullable: true,
              big: false,
            });
          }
          if (derived.length > 0) bySource.set(src, derived);
        }
      }
    }
    // 2. Transitive constant / range / IN propagation across every member of the equivalence class.
    if (combinedFacts.length > 0 && members.length >= 2) {
      for (const idx of members) {
        const targetCol = colExpr.get(idx);
        if (targetCol === undefined) continue;
        const already = factKeysByCol.get(idx);
        const src = sourceOf(idx);
        let derived = bySource.get(src);
        for (const fact of combinedFacts) {
          if (already?.has(fact.key) === true) continue;
          if (!samePhysicalType(targetCol.type, fact.type)) continue;
          if (derived === undefined) {
            derived = [];
            bySource.set(src, derived);
          }
          derived.push(materializeConstantFact(targetCol, fact));
        }
      }
    }
  }

  const forOuterJoinRhs = (
    rhsSource: number,
    accSources: ReadonlySet<number>,
    joinConds: readonly Typed[],
  ): Typed[] => {
    const out: Typed[] = [];
    const seen = new Set<string>();
    for (const c of joinConds) {
      const e = c.expr;
      if (
        e.op !== "compare" ||
        e.cmp !== "=" ||
        !byteCollation(e.collation) ||
        e.left.op !== "column" ||
        e.right.op !== "column" ||
        !samePhysicalType(e.left.type, e.right.type)
      ) {
        continue;
      }
      const leftSrc = sourceOf(e.left.index);
      const rightSrc = sourceOf(e.right.index);
      let lhsCol: Extract<ScalarExpr, { op: "column" }> | null = null;
      let rhsCol: Extract<ScalarExpr, { op: "column" }> | null = null;
      if (rightSrc === rhsSource && accSources.has(leftSrc) && nonNullSources.has(leftSrc)) {
        lhsCol = e.left;
        rhsCol = e.right;
      } else if (
        leftSrc === rhsSource &&
        accSources.has(rightSrc) &&
        nonNullSources.has(rightSrc)
      ) {
        lhsCol = e.right;
        rhsCol = e.left;
      }
      if (lhsCol === null || rhsCol === null || !parent.has(lhsCol.index)) continue;
      const facts = classFacts.get(find(lhsCol.index));
      if (facts === undefined) continue;
      for (const fact of facts) {
        if (!samePhysicalType(rhsCol.type, fact.type)) continue;
        const dedupeKey = `${String(rhsCol.index)}:${fact.key}`;
        if (seen.has(dedupeKey)) continue;
        seen.add(dedupeKey);
        out.push(materializeConstantFact(rhsCol, fact));
      }
    }
    return out;
  };

  return { bySource, forOuterJoinRhs };
}

/**
 * Promotes unused zero-source conjuncts up through the last zero-source error candidate before any
 * constant-FALSE, init-plan, or column-bearing constant-error barrier to the front of `pool`,
 * preserving their exact left-to-right SQL order. Skips known TRUE and NULL constants so
 * `FilterOperator` never drops rows on NULL before a promoted error executes.
 */
function promoteZeroSourceErrors(pool: Conjunct[], initSlots: ReadonlySet<number> | null): void {
  let firstBarrierIdx = -1;
  let lastErrIdx = -1;
  for (let i = 0; i < pool.length; i++) {
    const c = pool[i];
    if (c === undefined || c.used) continue;
    if (c.sources.size > 0) {
      if (
        analyzeZeroSourceBool(c.typed.expr).hasConstError ||
        exprUsesInitPlan(c.typed.expr, initSlots)
      ) {
        firstBarrierIdx = i;
        break;
      }
      continue;
    }
    if (exprUsesInitPlan(c.typed.expr, initSlots) || exprMayBeVolatile(c.typed.expr)) {
      firstBarrierIdx = i;
      break;
    }
    const analysis = analyzeZeroSourceBool(c.typed.expr);
    if (analysis.value === false) {
      firstBarrierIdx = i;
      break;
    }
    if (analysis.mayError) {
      lastErrIdx = i;
    }
  }
  if (lastErrIdx === -1) return;
  const promoted: Conjunct[] = [];
  const rest: Conjunct[] = [];
  for (let i = 0; i < pool.length; i++) {
    const c = pool[i];
    if (c === undefined) continue;
    const withinWindow = i <= lastErrIdx && (firstBarrierIdx === -1 || i < firstBarrierIdx);
    if (
      withinWindow &&
      !c.used &&
      c.sources.size === 0 &&
      !exprUsesInitPlan(c.typed.expr, initSlots)
    ) {
      const analysis = analyzeZeroSourceBool(c.typed.expr);
      if (analysis.mayError || analysis.value === undefined) {
        promoted.push(c);
        continue;
      }
    }
    rest.push(c);
  }
  if (promoted.length === 0) return;
  pool.length = 0;
  for (const c of promoted) pool.push(c);
  for (const c of rest) pool.push(c);
}

function exprMayBeVolatile(expr: ScalarExpr): boolean {
  switch (expr.op) {
    case "literal":
    case "param":
    case "column":
      return false;
    case "not":
    case "isNull":
      return exprMayBeVolatile(expr.arg);
    case "cast":
      return exprMayBeVolatile(expr.input);
    case "compare":
    case "distinctFrom":
      return exprMayBeVolatile(expr.left) || exprMayBeVolatile(expr.right);
    case "and":
    case "or":
      return expr.args.some(exprMayBeVolatile);
    case "call":
      return VOLATILE_OR_SEQUENCE_FUNCTIONS.has(expr.fn) || expr.args.some(exprMayBeVolatile);
    case "case":
      return (
        expr.branches.some((b) => exprMayBeVolatile(b.when) || exprMayBeVolatile(b.then)) ||
        (expr.otherwise !== null && exprMayBeVolatile(expr.otherwise))
      );
    case "inList":
      return exprMayBeVolatile(expr.arg) || expr.list.some(exprMayBeVolatile);
    case "like":
      return exprMayBeVolatile(expr.arg) || exprMayBeVolatile(expr.pattern);
  }
}

function exprUsesInitPlan(expr: ScalarExpr, initSlots: ReadonlySet<number> | null): boolean {
  if (initSlots === null) return false;
  switch (expr.op) {
    case "param":
      return initSlots.has(expr.slot);
    case "literal":
    case "column":
      return false;
    case "cast":
      return exprUsesInitPlan(expr.input, initSlots);
    case "not":
    case "isNull":
      return exprUsesInitPlan(expr.arg, initSlots);
    case "compare":
    case "distinctFrom":
      return exprUsesInitPlan(expr.left, initSlots) || exprUsesInitPlan(expr.right, initSlots);
    case "and":
    case "or":
    case "call":
      return expr.args.some((arg) => exprUsesInitPlan(arg, initSlots));
    case "case":
      return (
        expr.branches.some(
          (b) => exprUsesInitPlan(b.when, initSlots) || exprUsesInitPlan(b.then, initSlots),
        ) ||
        (expr.otherwise !== null && exprUsesInitPlan(expr.otherwise, initSlots))
      );
    case "inList":
      return (
        exprUsesInitPlan(expr.arg, initSlots) ||
        expr.list.some((item) => exprUsesInitPlan(item, initSlots))
      );
    case "like":
      return exprUsesInitPlan(expr.arg, initSlots) || exprUsesInitPlan(expr.pattern, initSlots);
  }
}

function filterUnit(unit: Unit, conjuncts: readonly Typed[], builder: PlanBuilder): Unit {
  if (conjuncts.length === 0) return unit;
  const position = positionIn(unit.layout);
  const front: Typed[] = [];
  const rest: Typed[] = [];
  let hasPriorConstError = false;
  let hasPriorMayError = false;
  for (const c of conjuncts) {
    const analysis = analyzeZeroSourceBool(c.expr);
    if (!hasPriorConstError && !analysis.hasCol && analysis.value === false) {
      front.push(c);
      continue;
    }
    if (!hasPriorMayError && isConstantFalseExpr(c.expr)) {
      front.push(c);
      continue;
    }
    if (analysis.hasConstError) hasPriorConstError = true;
    if (analysis.mayError) hasPriorMayError = true;
    rest.push(c);
  }
  const ordered = front.length > 0 ? [...front, ...rest] : conjuncts;
  const predicate = andOf(
    ordered.map((typed) => ({ ...typed, expr: mapColumns(typed.expr, position) })),
  );
  if (predicate === null) return unit;
  return {
    ...unit,
    rel: { op: "filter", id: builder.id(), input: unit.rel, predicate, output: unit.rel.output },
    rows: Math.max(1, unit.rows * selectivityOf(conjuncts)),
    pointRead: false,
  };
}

/** One equality between a join's sides; `nullSafe` is IS NOT DISTINCT FROM. */
interface JoinKey {
  readonly left: ScalarExpr;
  readonly right: ScalarExpr;
  readonly nullSafe: boolean;
}

/** Whether a hash join can key on both operands (exec/join-keys.ts). */
function hashableKeys(expr: { readonly left: ScalarExpr; readonly right: ScalarExpr }): boolean {
  const left = expr.left.type;
  return (
    left.kind === expr.right.type.kind &&
    left.kind !== "locator" &&
    (left.kind !== "json" || left.binary)
  );
}

/** Equality conditions between `left` and `right` (as key pairs) and the rest. */
function splitConditions(
  conditions: readonly Typed[],
  left: ReadonlySet<number>,
  right: ReadonlySet<number>,
): { keys: JoinKey[]; rest: Typed[] } {
  const keys: JoinKey[] = [];
  const rest: Typed[] = [];
  for (const typed of conditions) {
    const expr = typed.expr;
    const nullSafe = expr.op === "distinctFrom" && expr.negated;
    if (
      (nullSafe || (expr.op === "compare" && expr.cmp === "=" && byteCollation(expr.collation))) &&
      hashableKeys(expr)
    ) {
      const l = sourcesOf(expr.left);
      const r = sourcesOf(expr.right);
      if (l.size > 0 && r.size > 0 && subset(l, left) && subset(r, right)) {
        keys.push({ left: expr.left, right: expr.right, nullSafe });
        continue;
      }
      if (l.size > 0 && r.size > 0 && subset(l, right) && subset(r, left)) {
        keys.push({ left: expr.right, right: expr.left, nullSafe });
        continue;
      }
    }
    rest.push(typed);
  }
  return { keys, rest };
}

const JOIN_KINDS = {
  left: "left",
  semi: "semi",
  anti: "anti",
  full: "full",
  inner: "inner",
} as const;

/** Per input column of one join: position-map entries, layout slots, column and output records. */
const JOIN_COLUMN_BYTES = 512;

function isSafeSkipProbeExpr(expr: ScalarExpr, initSlots: ReadonlySet<number> | null): boolean {
  return !exprMayBeVolatile(expr) && !exprUsesInitPlan(expr, initSlots);
}

/**
 * True when `rel` is a simple scan/filter/project pipeline with no volatile expressions or
 * initPlans, so an inner/semi hash join with an empty build side can skip probing `rel` after
 * validating reachable pure-constant subexpressions (matching PostgreSQL's `ExecHashJoinImpl`
 * empty-inner shortcut without hiding plan-time constant errors).
 */
function isSimpleSafeProbeRel(rel: Rel, initSlots: ReadonlySet<number> | null): boolean {
  const safeExpr = (expr: ScalarExpr) => isSafeSkipProbeExpr(expr, initSlots);
  switch (rel.op) {
    case "scan":
      return rel.filter === null || safeExpr(rel.filter);
    case "filter":
      return safeExpr(rel.predicate) && isSimpleSafeProbeRel(rel.input, initSlots);
    case "project":
      return rel.exprs.every(safeExpr) && isSimpleSafeProbeRel(rel.input, initSlots);
    default:
      return false;
  }
}

/** True when `expr` contains an AND-conjunct that mixes both a volatile call and an initPlan. */
function exprHasSameConjunctVolatileInit(
  expr: ScalarExpr,
  initSlots: ReadonlySet<number>,
): boolean {
  if (expr.op === "and") {
    return expr.args.some((arg) => exprHasSameConjunctVolatileInit(arg, initSlots));
  }
  return exprMayBeVolatile(expr) && exprUsesInitPlan(expr, initSlots);
}

/**
 * True when `rel` is a simple scan/filter/project pipeline with a single conjunct carrying both a
 * volatile call and an initPlan (e.g. `b.id + (SELECT 0) = nextval('s')`). PostgreSQL prices that
 * combined filter above an indexed or selective peer and skips probing it when the peer is empty.
 */
function hasSameConjunctVolatileInit(rel: Rel, initSlots: ReadonlySet<number> | null): boolean {
  if (initSlots === null || initSlots.size === 0) return false;
  let found = false;
  let cur: Rel = rel;
  for (;;) {
    switch (cur.op) {
      case "scan":
        if (cur.filter !== null && exprHasSameConjunctVolatileInit(cur.filter, initSlots)) {
          found = true;
        }
        return found;
      case "filter":
        if (exprHasSameConjunctVolatileInit(cur.predicate, initSlots)) found = true;
        cur = cur.input;
        break;
      case "project":
        for (const expr of cur.exprs) {
          if (exprHasSameConjunctVolatileInit(expr, initSlots)) found = true;
        }
        cur = cur.input;
        break;
      default:
        return false;
    }
  }
}

/** True when `rel` is a scan/filter/project pipeline (eligible for empty-build probe skipping). */
function isSimpleScanPipeline(rel: Rel): boolean {
  let cur: Rel = rel;
  for (;;) {
    switch (cur.op) {
      case "scan":
        return true;
      case "filter":
      case "project":
        cur = cur.input;
        break;
      default:
        return false;
    }
  }
}

/** True when `rel` is a single-key indexed point-lookup (`keyLookup` with 1 key and no arrayKeys). */
function isSinglePointLookupRel(rel: Rel): boolean {
  let cur: Rel = rel;
  for (;;) {
    switch (cur.op) {
      case "keyLookup":
        return cur.keys.length === 1 && cur.arrayKeys === undefined;
      case "filter":
      case "project":
        cur = cur.input;
        break;
      default:
        return false;
    }
  }
}

/**
 * Estimates whether a scan/filter/project probe produces strictly more than 1 row under
 * PostgreSQL's unanalyzed default selectivity constants (`selfuncs.h`: 2260 rows, `=` 0.005,
 * unique `=` 1/2260, single-sided inequality 1/3, two-sided same-column range 0.005, `IN` k*0.005).
 * When > 1, a single-key point-lookup peer (`rows = 1`) beats this scan in PostgreSQL's NestLoop.
 */
function probeExceedsSingleLookupRows(rel: Rel, builder: PlanBuilder): boolean {
  const PG_DEFAULT_ROWS = 2260;
  const DEFAULT_EQ_SEL = 0.005;
  const DEFAULT_INEQ_SEL = 1 / 3;
  const DEFAULT_RANGE_INEQ_SEL = 0.005;
  const filters: ScalarExpr[] = [];
  let scan: Extract<Rel, { op: "scan" }> | null = null;
  let cur: Rel = rel;
  for (;;) {
    if (cur.op === "scan") {
      scan = cur;
      if (cur.filter !== null) filters.push(cur.filter);
      break;
    }
    if (cur.op === "filter") {
      filters.push(cur.predicate);
      cur = cur.input;
      continue;
    }
    if (cur.op === "project") {
      cur = cur.input;
      continue;
    }
    return false;
  }
  const uniqueColIds = new Set<number>();
  const table = builder.catalog.table(scan.tableId);
  if (table !== undefined) {
    for (const idx of table.indexes) {
      if (idx.unique && idx.columnIds.length === 1) {
        const colId = idx.columnIds[0];
        if (colId !== undefined) uniqueColIds.add(colId);
      }
    }
  }
  const colIndexOf = (expr: ScalarExpr): number | null => {
    let e = expr;
    while (e.op === "cast") e = e.input;
    return e.op === "column" ? e.index : null;
  };
  const isUniqueCol = (idx: number | null): boolean => {
    if (idx === null) return false;
    const colId = scan.columns[idx];
    return colId !== undefined && uniqueColIds.has(colId);
  };
  const NEGATE_CMP = { "=": "<>", "<>": "=", "<": ">=", "<=": ">", ">": "<=", ">=": "<" } as const;
  const boolLiteralValue = (expr: ScalarExpr): boolean | null =>
    expr.op === "literal" && expr.value.validity === null && expr.value.data.layout === "bool"
      ? expr.value.data.values[0] !== 0
      : null;
  const normalizeExpr = (expr: ScalarExpr): ScalarExpr => {
    let cur = expr;
    let negated = false;
    for (;;) {
      if (cur.op === "not") {
        negated = !negated;
        cur = cur.arg;
        continue;
      }
      // Unwrap `IS [NOT] DISTINCT FROM TRUE/FALSE` wrappers emitted by `asBool` for OR/CASE/etc.
      if (
        cur.op === "distinctFrom" &&
        cur.left.type.kind === "bool" &&
        cur.right.type.kind === "bool"
      ) {
        const rb = boolLiteralValue(cur.right);
        const lb = rb === null ? boolLiteralValue(cur.left) : null;
        const boolVal = rb ?? lb;
        if (boolVal !== null) {
          const inner = rb !== null ? cur.left : cur.right;
          if (cur.negated !== boolVal) negated = !negated;
          cur = inner;
          continue;
        }
      }
      break;
    }
    if (!negated) return cur;
    if (cur.op === "compare") return { ...cur, cmp: NEGATE_CMP[cur.cmp] };
    if (
      cur.op === "isNull" ||
      cur.op === "inList" ||
      cur.op === "distinctFrom" ||
      cur.op === "like"
    )
      return { ...cur, negated: !cur.negated };
    return { op: "not", arg: cur, type: expr.type };
  };
  const hasColumnRef = (expr: ScalarExpr): boolean => columnsIn(expr).size > 0;
  const isPseudoConstant = (expr: ScalarExpr): boolean =>
    !hasColumnRef(expr) && !exprMayBeVolatile(expr);
  const typeTag = (t: PhysicalType): string => {
    switch (t.kind) {
      case "int32":
        return `int${String(t.bits)}`;
      case "decimal":
        return `dec(${String(t.precision)},${String(t.scale)})`;
      case "timestamp":
        return t.zoned ? "timestamptz" : "timestamp";
      case "text":
        return t.maxLength === undefined
          ? "text"
          : `${t.fixed === true ? "char" : "varchar"}(${String(t.maxLength)})`;
      case "json":
        return t.binary ? "jsonb" : "json";
      case "enum":
        return `enum:${JSON.stringify(t.name)}`;
      case "array":
        return `array(${typeTag(t.element)})`;
      case "locator":
        return `locator:${String(t.tableId)}`;
      case "bool":
      case "int64":
      case "float64":
      case "float32":
      case "date":
      case "time":
      case "interval":
      case "bytes":
      case "uuid":
        return t.kind;
    }
  };
  const isCrossTypeImplicitCast = (from: ScalarExpr["type"], to: ScalarExpr["type"]): boolean => {
    const isInt = (k: string) => k === "int32" || k === "int64";
    const isFlt = (k: string) => k === "float32" || k === "float64";
    return (
      (isInt(from.kind) && isInt(to.kind)) ||
      (isFlt(from.kind) && isFlt(to.kind)) ||
      (from.kind === "date" && to.kind === "timestamp")
    );
  };
  const isNullLiteralExpr = (expr: ScalarExpr): boolean =>
    expr.op === "literal" &&
    expr.value.validity !== null &&
    ((expr.value.validity[0] ?? 0) & 1) === 0;
  const bytesHex = (bytes: Uint8Array, start: number, end: number): string => {
    let hex = "";
    for (let i = start; i < end; i++) {
      hex += (bytes[i] ?? 0).toString(16).padStart(2, "0");
    }
    return hex;
  };
  const literalKey = (expr: Extract<ScalarExpr, { op: "literal" }>): string => {
    const tag = typeTag(expr.type);
    if (isNullLiteralExpr(expr)) return `null:${tag}`;
    const d = expr.value.data;
    switch (d.layout) {
      case "bool":
      case "i32":
        return `lit:${tag}:${String(d.values[0])}`;
      case "f32":
      case "f64": {
        const n = d.values[0] ?? 0;
        return `lit:${tag}:${Object.is(n, -0) ? "-0" : String(n)}`;
      }
      case "int64":
        return `lit:${tag}:${String(d.values.values[0])}`;
      case "decimal":
        return `lit:${tag}:${String(specialAt(d, 0))}:${String(scaleAt(d, 0))}:${String(coefficientAt(d, 0))}`;
      case "varlen": {
        const s = d.offsets[0] ?? 0;
        const e = d.offsets[1] ?? s;
        return `lit:${tag}:${bytesHex(d.bytes, s, e)}`;
      }
      case "fixed16":
        return `lit:${tag}:${bytesHex(d.bytes, 0, Math.min(16, d.bytes.length))}`;
      case "interval":
        return `lit:${tag}:${String(d.months[0])}:${String(d.days[0])}:${String(d.micros.values[0])}`;
    }
  };
  const normalizeLikePattern = (pattern: string, escape: string | null): string | null => {
    if (escape === null || escape === "\\") return pattern;
    if (escape.length === 0) return pattern.replaceAll("\\", "\\\\");
    const escChars = Array.from(escape);
    if (escChars.length !== 1) return null;
    const esc = escChars[0] ?? "";
    const chars = Array.from(pattern);
    let out = "";
    for (let i = 0; i < chars.length; i++) {
      const ch = chars[i] ?? "";
      if (ch === esc) {
        if (i + 1 >= chars.length) {
          out += "\\";
        } else {
          out += `\\${chars[i + 1] ?? ""}`;
          i += 1;
        }
      } else if (ch === "\\") {
        out += "\\\\";
      } else {
        out += ch;
      }
    }
    return out;
  };
  const exprKey = (expr: ScalarExpr): string => {
    switch (expr.op) {
      case "column":
        return `c:${String(expr.index)}`;
      case "param":
        return `p:${String(expr.slot)}`;
      case "literal":
        return literalKey(expr);
      case "cast":
        if (expr.implicit === true && isCrossTypeImplicitCast(expr.input.type, expr.type)) {
          return exprKey(expr.input);
        }
        return `cast:${typeTag(expr.type)}:${expr.assignment === true ? "1" : "0"}(${exprKey(expr.input)})`;
      case "call":
        return `call:${expr.fn}:${typeTag(expr.type)}(${expr.args.map(exprKey).join(",")})`;
      case "not":
        return `not(${exprKey(expr.arg)})`;
      case "isNull":
        return `isNull:${expr.negated ? "1" : "0"}(${exprKey(expr.arg)})`;
      case "compare":
        return `cmp:${expr.cmp}:${JSON.stringify(expr.collation)}(${exprKey(expr.left)},${exprKey(expr.right)})`;
      case "distinctFrom":
        return `df:${expr.negated ? "1" : "0"}(${exprKey(expr.left)},${exprKey(expr.right)})`;
      case "and":
      case "or":
        return `${expr.op}(${expr.args.map(exprKey).join(",")})`;
      case "inList":
        return `in:${expr.negated ? "1" : "0"}:${JSON.stringify(expr.collation)}(${exprKey(expr.arg)};${expr.list.map(exprKey).join(",")})`;
      case "like": {
        if (
          expr.mode !== "similar" &&
          expr.pattern.op === "literal" &&
          expr.pattern.value.validity === null &&
          expr.pattern.value.data.layout === "varlen"
        ) {
          const s = expr.pattern.value.data.offsets[0] ?? 0;
          const e = expr.pattern.value.data.offsets[1] ?? s;
          const rawPat = UTF8_DECODER_KEEP_BOM.decode(expr.pattern.value.data.bytes.subarray(s, e));
          const normPat = normalizeLikePattern(rawPat, expr.escape);
          if (normPat !== null) {
            return `like:${expr.mode}:${expr.negated ? "1" : "0"}:${JSON.stringify(expr.collation ?? null)}:norm(${exprKey(expr.arg)},${JSON.stringify(normPat)})`;
          }
        }
        return `like:${expr.mode}:${expr.negated ? "1" : "0"}:${JSON.stringify(expr.collation ?? null)}:${JSON.stringify(expr.escape)}(${exprKey(expr.arg)},${exprKey(expr.pattern)})`;
      }
      case "case":
        return `case(${expr.branches.map((b) => `${exprKey(b.when)}=>${exprKey(b.then)}`).join(",")};${expr.otherwise === null ? "" : exprKey(expr.otherwise)})`;
    }
  };
  const rangeKeyOf = (expr: ScalarExpr): string | null =>
    hasColumnRef(expr) && !exprMayBeVolatile(expr) ? exprKey(expr) : null;
  const likeSelectivity = (
    pattern: string,
    escape: string | null,
    caseInsensitive: boolean,
  ): number => {
    const esc = escape ?? "\\";
    let sel = 1;
    let pos = 0;
    let hasPrefix = false;
    while (pos < pattern.length) {
      const ch = pattern[pos] ?? "";
      if (ch === esc && pos + 1 < pattern.length) {
        const escaped = pattern[pos + 1] ?? "";
        if (caseInsensitive && escaped.toLowerCase() !== escaped.toUpperCase()) break;
        hasPrefix = true;
        pos += 2;
        continue;
      }
      if (ch === "%" || ch === "_") break;
      if (caseInsensitive && ch.toLowerCase() !== ch.toUpperCase()) break;
      hasPrefix = true;
      pos += 1;
    }
    if (hasPrefix) sel *= DEFAULT_MATCH_SEL;
    while (pos < pattern.length && (pattern[pos] === "%" || pattern[pos] === "_")) {
      pos += 1;
    }
    let tail = 1;
    while (pos < pattern.length) {
      const ch = pattern[pos];
      if (ch === esc && pos + 1 < pattern.length) {
        tail *= 0.2;
        pos += 2;
      } else if (ch === "%") {
        tail *= 5.0;
        pos += 1;
      } else if (ch === "_") {
        tail *= 0.9;
        pos += 1;
      } else {
        tail *= 0.2;
        pos += 1;
      }
    }
    return Math.min(1, sel * Math.min(1, tail));
  };
  const DEFAULT_UNK_SEL = 0.005;
  const DEFAULT_MATCH_SEL = 0.005;
  const DEFAULT_BOOL_SEL = 0.5;
  const estimateClauseSel = (raw: ScalarExpr): number => {
    const expr = normalizeExpr(raw);
    switch (expr.op) {
      case "and":
        return estimateAndSel(expr.args);
      case "or": {
        let complement = 1;
        for (const arg of expr.args) complement *= 1 - estimateClauseSel(arg);
        return 1 - complement;
      }
      case "not":
        return 1 - estimateClauseSel(expr.arg);
      case "compare": {
        const eqSel =
          isUniqueCol(colIndexOf(expr.left)) || isUniqueCol(colIndexOf(expr.right))
            ? 1 / PG_DEFAULT_ROWS
            : DEFAULT_EQ_SEL;
        if (expr.cmp === "=") return eqSel;
        if (expr.cmp === "<>") return 1 - eqSel;
        return DEFAULT_INEQ_SEL;
      }
      case "distinctFrom": {
        const eqSel =
          isUniqueCol(colIndexOf(expr.left)) || isUniqueCol(colIndexOf(expr.right))
            ? 1 / PG_DEFAULT_ROWS
            : DEFAULT_EQ_SEL;
        return expr.negated ? eqSel : 1 - eqSel;
      }
      case "isNull":
        return expr.negated ? 1 - DEFAULT_UNK_SEL : DEFAULT_UNK_SEL;
      case "inList": {
        const eqSel = isUniqueCol(colIndexOf(expr.arg)) ? 1 / PG_DEFAULT_ROWS : DEFAULT_EQ_SEL;
        let nonNullCount = 0;
        let hasNull = false;
        for (const item of expr.list) {
          if (isNullLiteralExpr(item)) hasNull = true;
          else nonNullCount += 1;
        }
        const sumSel = nonNullCount * eqSel;
        if (expr.negated) {
          if (hasNull) return 0;
          return sumSel < 1 ? 1 - sumSel : Math.pow(1 - eqSel, nonNullCount);
        }
        return sumSel < 1 ? sumSel : 1 - Math.pow(1 - eqSel, nonNullCount);
      }
      case "like": {
        let matchSel = DEFAULT_MATCH_SEL;
        if (
          expr.mode !== "similar" &&
          expr.pattern.op === "literal" &&
          expr.pattern.value.validity === null &&
          expr.pattern.value.data.layout === "varlen"
        ) {
          const start = expr.pattern.value.data.offsets[0] ?? 0;
          const end = expr.pattern.value.data.offsets[1] ?? start;
          const pattern = UTF8_DECODER_KEEP_BOM.decode(
            expr.pattern.value.data.bytes.subarray(start, end),
          );
          matchSel = likeSelectivity(pattern, expr.escape, expr.mode === "ilike");
        }
        return expr.negated ? 1 - matchSel : matchSel;
      }
      case "literal":
        return expr.value.validity === null &&
          expr.value.data.layout === "bool" &&
          expr.value.data.values[0] !== 0
          ? 1
          : 0;
      default:
        return DEFAULT_BOOL_SEL;
    }
  };
  const estimateAndSel = (roots: readonly ScalarExpr[]): number => {
    const conjuncts: ScalarExpr[] = [];
    const collect = (raw: ScalarExpr): void => {
      const expr = normalizeExpr(raw);
      if (expr.op === "and") {
        for (const arg of expr.args) collect(arg);
      } else {
        conjuncts.push(expr);
      }
    };
    for (const root of roots) collect(root);
    // Match PostgreSQL's `clauselist_selectivity_ext` RangeQuery grouping: only pseudoconstant
    // bounds (no column refs, no volatile calls) on the exact same LHS expression (including casts)
    // combine into one RangeQuery (`DEFAULT_RANGE_INEQ_SEL` when both sides bounded, else `1/3`).
    const lowerBoundKeys = new Set<string>();
    const upperBoundKeys = new Set<string>();
    const rangeExprs = new Set<ScalarExpr>();
    for (const expr of conjuncts) {
      if (expr.op !== "compare") continue;
      const lk = rangeKeyOf(expr.left);
      const rk = rangeKeyOf(expr.right);
      if (lk !== null && isPseudoConstant(expr.right)) {
        if (expr.cmp === ">" || expr.cmp === ">=") {
          lowerBoundKeys.add(lk);
          rangeExprs.add(expr);
        } else if (expr.cmp === "<" || expr.cmp === "<=") {
          upperBoundKeys.add(lk);
          rangeExprs.add(expr);
        }
      } else if (rk !== null && isPseudoConstant(expr.left)) {
        if (expr.cmp === "<" || expr.cmp === "<=") {
          lowerBoundKeys.add(rk);
          rangeExprs.add(expr);
        } else if (expr.cmp === ">" || expr.cmp === ">=") {
          upperBoundKeys.add(rk);
          rangeExprs.add(expr);
        }
      }
    }
    let sel = 1;
    const boundedKeys = new Set<string>([...lowerBoundKeys, ...upperBoundKeys]);
    for (const key of boundedKeys) {
      sel *=
        lowerBoundKeys.has(key) && upperBoundKeys.has(key)
          ? DEFAULT_RANGE_INEQ_SEL
          : DEFAULT_INEQ_SEL;
    }
    for (const expr of conjuncts) {
      if (rangeExprs.has(expr)) continue;
      sel *= estimateClauseSel(expr);
    }
    return sel;
  };
  return Math.round(PG_DEFAULT_ROWS * estimateAndSel(filters)) > 1;
}

function minSourceOf(sources: ReadonlySet<number>): number {
  let min = Infinity;
  for (const s of sources) {
    if (s < min) min = s;
  }
  return min;
}

const LATERAL_KEY_PREFIX = `${NUL}lateral key `;

function relHasWindowOrAggregate(rel: Rel): boolean {
  switch (rel.op) {
    case "window":
    case "aggregate":
      return true;
    case "filter":
    case "project":
    case "sort":
    case "limit":
    case "distinct":
    case "fetch":
    case "series":
    case "jsonRows":
      return relHasWindowOrAggregate(rel.input);
    case "join":
      return relHasWindowOrAggregate(rel.left) || relHasWindowOrAggregate(rel.right);
    case "setOp":
      return rel.inputs.some(relHasWindowOrAggregate);
    case "apply":
      return relHasWindowOrAggregate(rel.outer) || relHasWindowOrAggregate(rel.inner);
    case "recursive":
      return relHasWindowOrAggregate(rel.base) || relHasWindowOrAggregate(rel.step);
    default:
      return false;
  }
}

function sameLateralPartitionKeyType(a: PhysicalType, b: PhysicalType): boolean {
  if ((a.kind === "int32" || a.kind === "int64") && (b.kind === "int32" || b.kind === "int64")) {
    return true;
  }
  if (a.kind !== b.kind) return false;
  if (a.kind === "text" && b.kind === "text") return a.fixed === b.fixed;
  if (a.kind === "timestamp" && b.kind === "timestamp") return a.zoned === b.zoned;
  if (a.kind === "enum" && b.kind === "enum") return a.name === b.name;
  if (a.kind === "json" && b.kind === "json") return a.binary === b.binary;
  if (a.kind === "array" && b.kind === "array") {
    return sameLateralPartitionKeyType(a.element, b.element);
  }
  return true;
}

function unwrapScalarCast(expr: ScalarExpr): ScalarExpr {
  return expr.op === "cast" ? unwrapScalarCast(expr.input) : expr;
}

function assertSafeLateralCorrelationKeys(
  left: Unit,
  right: Unit,
  conditions: readonly Typed[],
): ReadonlySet<number> | undefined {
  const unchecked = new Set<number>();
  if (left.uncheckedLateralKeys !== undefined) {
    for (const v of left.uncheckedLateralKeys) unchecked.add(v);
  }
  if (right.uncheckedLateralKeys !== undefined) {
    for (const v of right.uncheckedLateralKeys) unchecked.add(v);
  }
  if (unchecked.size === 0) return undefined;
  const satisfied = new Set<number>();
  for (const typed of conditions) {
    let touchesKey = false;
    for (const v of columnsIn(typed.expr)) {
      if (unchecked.has(v)) {
        touchesKey = true;
        satisfied.add(v);
      }
    }
    if (!touchesKey) continue;
    const expr = typed.expr;
    if (
      expr.op !== "compare" ||
      expr.cmp !== "=" ||
      !byteCollation(expr.collation) ||
      !sameLateralPartitionKeyType(
        unwrapScalarCast(expr.left).type,
        unwrapScalarCast(expr.right).type,
      )
    ) {
      throw unsupported(
        "lateral",
        "Correlated LATERAL queries with grouping, ORDER BY, or LIMIT across mixed correlation key types or non-byte collations",
      );
    }
  }
  for (const v of satisfied) unchecked.delete(v);
  return unchecked.size === 0 ? undefined : unchecked;
}

function joinUnits(
  left: Unit,
  right: Unit,
  kind: "inner" | "left" | "semi" | "anti" | "full",
  conditions: readonly Typed[],
  rows: number,
  builder: PlanBuilder,
): Unit {
  const keep = kind === "semi" || kind === "anti";
  const uncheckedLateralKeys = assertSafeLateralCorrelationKeys(left, right, conditions);
  // Every join node lists every column of its inputs (layouts, position maps, output schema),
  // so a left-deep chain's plan grows with joins x columns. Under a preparation meter
  // (engine/copy-meter.ts) charge this join's per-column share before building it.
  chargeExactBytes(JOIN_COLUMN_BYTES * (left.layout.length + right.layout.length) + 1024);
  const { keys, rest } = splitConditions(conditions, left.sources, right.sources);
  const leftPosition = positionIn(left.layout);
  const rightPosition = positionIn(right.layout);
  const bothLayout = [...left.layout, ...right.layout];
  const both = positionIn(bothLayout);
  const residual = andOf(rest.map((typed) => ({ ...typed, expr: mapColumns(typed.expr, both) })));
  const nullable = (columns: readonly RelColumn[], extended: boolean) =>
    extended ? columns.map((col) => ({ ...col, nullable: true })) : columns;
  const columns = keep
    ? left.columns
    : [
        ...nullable(left.columns, kind === "full"),
        ...nullable(right.columns, kind === "left" || kind === "full"),
      ];
  const initSlots =
    builder.initPlans.length === 0 ? null : new Set(builder.initPlans.map((item) => item.slot));
  const leftKeys = keys.map((key) => mapColumns(key.left, leftPosition));
  const rightKeys = keys.map((key) => mapColumns(key.right, rightPosition));
  const skipEmptyProbe =
    (kind === "inner" || kind === "semi") &&
    ((keys.length > 0 && isSimpleSafeProbeRel(left.rel, initSlots)) ||
      hasSameConjunctVolatileInit(left.rel, initSlots) ||
      (isSinglePointLookupRel(right.rel) &&
        isSimpleScanPipeline(left.rel) &&
        (minSourceOf(right.sources) < minSourceOf(left.sources) ||
          probeExceedsSingleLookupRows(left.rel, builder))));
  return {
    rel: {
      op: "join",
      id: builder.id(),
      kind: kind === "inner" && keys.length === 0 && residual === null ? "cross" : JOIN_KINDS[kind],
      algorithm: keys.length > 0 ? "hash" : "nestedLoop",
      left: left.rel,
      right: right.rel,
      leftKeys,
      rightKeys,
      nullSafe: keys.map((key) => key.nullSafe),
      ...(skipEmptyProbe ? { skipEmptyProbe: true as const } : {}),
      residual,
      publishes: [],
      output: outputColumns(columns),
    },
    layout: keep ? left.layout : bothLayout,
    columns,
    rows: Math.max(1, rows),
    sources: keep ? left.sources : new Set([...left.sources, ...right.sources]),
    pointRead: false,
    ...(uncheckedLateralKeys === undefined ? {} : { uncheckedLateralKeys }),
  };
}

function outerJoin(
  acc: Unit,
  unit: Unit,
  kind: "left" | "semi" | "anti" | "full" | "base" | "inner",
  conditions: readonly Typed[],
  builder: PlanBuilder,
): Unit {
  if (kind === "base" || kind === "inner") throw new PlanningError("not an outer join", "XX000");
  const estimate = Math.max(1, (acc.rows * unit.rows) / Math.max(acc.rows, unit.rows));
  const rows =
    kind === "left"
      ? Math.max(acc.rows, estimate)
      : kind === "full"
        ? acc.rows + unit.rows
        : Math.max(1, acc.rows / 2);
  return joinUnits(acc, unit, kind, conditions, rows, builder);
}

/** PostgreSQL's DEFAULT_NUM_DISTINCT: distinct values assumed for a column with no statistics. */
const DEFAULT_NUM_DISTINCT = 200;

/**
 * Distinct estimate of one side of an equality: statistics, else a unique key's table rows,
 * else PostgreSQL's default of 200 (never more than the side's rows). So a foreign key joined to
 * its parent's key estimates the child's rows, as `L × R / R_parent`.
 */
function distinctOf(
  expr: ScalarExpr,
  unitCovering: (sources: ReadonlySet<number>) => Unit | undefined,
  entries: readonly Entry[],
): { readonly distinct: number; readonly known: boolean } {
  const unit = unitCovering(sourcesOf(expr));
  const rows = unit?.rows ?? DEFAULT_TABLE_ROWS;
  const fallback = { distinct: Math.min(rows, DEFAULT_NUM_DISTINCT), known: false };
  if (expr.op !== "column") return fallback;
  const entry = entries.find((candidate) => candidate.source === sourceOf(expr.index));
  const distinct = entry?.distinct(expr.index - entry.source * SOURCE_STRIDE) ?? null;
  return distinct === null ? fallback : { distinct: Math.max(1, distinct), known: true };
}

/**
 * Selectivity of an equality: `1 / max(NDV_L, NDV_R)`, except that a side whose distinct count
 * is only the default never outweighs a known one (a foreign key's values are the key's).
 */
function equalitySelectivity(
  left: ReturnType<typeof distinctOf>,
  right: ReturnType<typeof distinctOf>,
): number {
  if (left.known && !right.known) return 1 / left.distinct;
  if (right.known && !left.known) return 1 / right.distinct;
  return 1 / Math.max(left.distinct, right.distinct, 1);
}

/**
 * Joins `units` with inner joins in the cheapest order the cost model finds, applying every
 * pool conjunct as soon as its sources are joined (see the module comment).
 */
function orderInner(
  units: readonly Unit[],
  pool: Conjunct[],
  builder: PlanBuilder,
  entries: readonly Entry[],
  allowZeroAttach: boolean,
): Unit {
  if (units.length === 0) throw new PlanningError("empty FROM", "XX000");
  // Units read disjoint sources, so each source names at most one unit. Conjuncts are matched to
  // units through this map, never by scanning the pool per unit or per step (quadratic in a chain).
  const unitOfSource = new Map<number, number>();
  units.forEach((unit, index) => {
    for (const source of unit.sources) unitOfSource.set(source, index);
  });
  /** The one unit reading every source in `sources` (the first unit for none), if any. */
  const unitIndexCovering = (sources: ReadonlySet<number>): number | undefined => {
    let found: number | undefined;
    for (const source of sources) {
      const unit = unitOfSource.get(source);
      if (unit === undefined || (found !== undefined && unit !== found)) return undefined;
      found = unit;
    }
    return found ?? 0;
  };
  // A conjunct whose sources one unit covers filters that unit, in pool order.
  const initSlots =
    builder.initPlans.length === 0 ? null : new Set(builder.initPlans.map((item) => item.slot));
  promoteZeroSourceErrors(pool, initSlots);
  const hasConstantFalse = pool.some(
    (c) =>
      !c.used &&
      (isConstantFalseExpr(c.typed.expr) ||
        (c.sources.size === 0 && analyzeZeroSourceBool(c.typed.expr).value === false)),
  );
  const hasProvenFalse = pool.some(
    (c) => !c.used && c.sources.size === 0 && analyzeZeroSourceBool(c.typed.expr).value === false,
  );
  const coveredBy: Typed[][] = units.map(() => []);
  let priorNonVolatileZeroSource = false;
  let priorVolatileNonZero = false;
  let priorZeroBarrier = false;
  let priorUnattachedZeroBarrier = false;
  let priorZeroMayBeFalse = false;
  let priorUnattachedZeroMayBeFalse = false;
  let priorUnattachedInitPlanZero = false;
  let priorZeroNull = false;
  let priorUnattachedZeroNull = false;
  let seenNonZero = false;
  const unattachedInitGuards: Typed[] = [];
  const initGuardsPrepended = units.map(() => 0);
  const unitHasVolatile = units.map(() => false);
  for (const conjunct of pool) {
    const conjunctVolatile = exprMayBeVolatile(conjunct.typed.expr);
    if (conjunct.used) {
      if (conjunct.sources.size > 0) {
        seenNonZero = true;
        if (conjunctVolatile) priorVolatileNonZero = true;
      }
      continue;
    }
    if (conjunct.sources.size === 0) {
      const analysis = analyzeZeroSourceBool(conjunct.typed.expr);
      const usesInit = exprUsesInitPlan(conjunct.typed.expr, initSlots);
      const isHardBarrier =
        analysis.value === false ||
        (analysis.mayError && (!conjunctVolatile || analysis.hasConstError));
      if (!conjunctVolatile || analysis.hasConstError) {
        priorNonVolatileZeroSource = true;
      }
      const attach =
        allowZeroAttach &&
        units.length > 1 &&
        !seenNonZero &&
        analysis.value !== null &&
        !usesInit &&
        !conjunctVolatile;
      if (attach) {
        conjunct.used = true;
        at(coveredBy, 0).push(conjunct.typed);
      }
      if (isHardBarrier) {
        priorZeroBarrier = true;
        if (!attach) priorUnattachedZeroBarrier = true;
      } else if (conjunctVolatile) {
        priorZeroMayBeFalse = true;
        if (!attach) priorUnattachedZeroMayBeFalse = true;
      }
      if (analysis.value === null) {
        priorZeroNull = true;
        if (!attach) priorUnattachedZeroNull = true;
      } else if (analysis.value === false || analysis.value === undefined) {
        if (usesInit && !conjunctVolatile) {
          priorUnattachedInitPlanZero = true;
          unattachedInitGuards.push(conjunct.typed);
        } else {
          priorZeroMayBeFalse = true;
          if (!attach) priorUnattachedZeroMayBeFalse = true;
        }
      }
      continue;
    }
    const unit = unitIndexCovering(conjunct.sources);
    if (
      (priorNonVolatileZeroSource ||
        hasConstantFalse ||
        (units.length > 1 &&
          (priorVolatileNonZero || (unit !== undefined && at(unitHasVolatile, unit))))) &&
      exprUsesInitPlan(conjunct.typed.expr, initSlots)
    ) {
      seenNonZero = true;
      if (conjunctVolatile) priorVolatileNonZero = true;
      continue;
    }
    const analysis = analyzeZeroSourceBool(conjunct.typed.expr);
    const blockedByProvenFalse = hasProvenFalse && analysis.mayError && !analysis.hasConstError;
    const blockedByBarrier =
      priorUnattachedZeroBarrier ||
      (priorZeroBarrier &&
        (units.length === 1 || unit !== 0 || (seenNonZero && analysis.mayError)));
    const blockedByUncertainOrNull =
      analysis.mayError &&
      (priorUnattachedZeroMayBeFalse ||
        (priorZeroMayBeFalse && (units.length === 1 || unit !== 0 || seenNonZero)) ||
        (!analysis.hasConstError &&
          (priorUnattachedZeroNull || (priorZeroNull && (units.length === 1 || unit !== 0)))));
    if (
      unit === undefined ||
      blockedByProvenFalse ||
      blockedByBarrier ||
      blockedByUncertainOrNull
    ) {
      seenNonZero = true;
      if (conjunctVolatile) priorVolatileNonZero = true;
      continue;
    }
    if (priorUnattachedInitPlanZero && analysis.mayError && !analysis.hasConstError) {
      if (
        units.length > 1 &&
        unattachedInitGuards.length > 0 &&
        !priorVolatileNonZero &&
        !at(unitHasVolatile, unit)
      ) {
        const already = at(initGuardsPrepended, unit);
        if (already < unattachedInitGuards.length) {
          const target = at(coveredBy, unit);
          for (let i = already; i < unattachedInitGuards.length; i++) {
            target.push(at(unattachedInitGuards, i));
          }
          initGuardsPrepended[unit] = unattachedInitGuards.length;
        }
        conjunct.used = true;
        at(coveredBy, unit).push(conjunct.typed);
      } else {
        seenNonZero = true;
      }
      if (conjunctVolatile) priorVolatileNonZero = true;
      continue;
    }
    conjunct.used = true;
    at(coveredBy, unit).push(conjunct.typed);
    if (conjunctVolatile) {
      unitHasVolatile[unit] = true;
      priorVolatileNonZero = true;
    }
  }
  const ready = units.map((unit, index) => filterUnit(unit, at(coveredBy, index), builder));
  if (ready.length === 1) return at(ready, 0);
  // Join order and build sides come from the estimates.
  builder.dependsOnStatistics();
  const n = ready.length;
  const unitCovering = (sources: ReadonlySet<number>): Unit | undefined => {
    const index = unitIndexCovering(sources);
    return index === undefined ? undefined : at(ready, index);
  };
  /** The units covering `sources`, or null when one is outside this group (never applies). */
  const unitsOf = (sources: ReadonlySet<number>): number[] | null => {
    const units = new Set<number>();
    for (const source of sources) {
      const unit = unitOfSource.get(source);
      if (unit === undefined) return null;
      units.add(unit);
    }
    return [...units];
  };
  const planned: PlannedConjunct[] = [];
  const keys: PlannedKey[] = [];
  // The open conjuncts over this group's units, by pool position, and those mentioning each unit:
  // a step checks only the conjuncts of the unit it joins.
  const open: Array<{ readonly conjunct: Conjunct; readonly position: number; units: number[] }> =
    [];
  const openAt: number[][] = Array.from({ length: n }, () => []);
  let unusedGuard: boolean | undefined;
  const hasUnusedNonVolatileGuard = (): boolean =>
    (unusedGuard ??= pool.some(
      (c) =>
        !c.used &&
        !c.fromJoinOn &&
        !exprMayBeVolatile(c.typed.expr) &&
        (c.sources.size === 0 || unitsOf(c.sources) !== null),
    ));
  let priorZeroBarrierOpen = false;
  for (const [position, conjunct] of pool.entries()) {
    if (conjunct.used) continue;
    if (conjunct.sources.size === 0) {
      const analysis = analyzeZeroSourceBool(conjunct.typed.expr);
      if (analysis.mayError || analysis.value !== true) {
        priorZeroBarrierOpen = true;
      }
      continue;
    }
    if (hasProvenFalse) {
      const analysis = analyzeZeroSourceBool(conjunct.typed.expr);
      if (analysis.mayError && !analysis.hasConstError) continue;
    }
    if (priorZeroBarrierOpen) {
      const expr = conjunct.typed.expr;
      const analysis = analyzeZeroSourceBool(expr);
      // Correlation and JOIN ON predicates belong to FROM and must join before a volatile WHERE
      // filter runs; non-fallible, non-volatile join predicates also never change error semantics.
      // A fallible JOIN ON must not jump ahead of an unused non-volatile WHERE guard.
      const safeToJoin =
        (!analysis.mayError && !exprMayBeVolatile(expr)) ||
        (conjunct.fromJoinOn && !exprMayBeVolatile(expr) && !hasUnusedNonVolatileGuard());
      if (!safeToJoin) continue;
    }
    const units = unitsOf(conjunct.sources);
    if (units === null) continue;
    if (units.length > 0) {
      for (const unit of units) at(openAt, unit).push(open.length);
      open.push({ conjunct, position, units });
    }
    const expr = conjunct.typed.expr;
    // `IS NOT DISTINCT FROM` is a hash key as `=` is, and what a rewritten LATERAL joins by.
    const equality =
      (expr.op === "compare" && expr.cmp === "=") || (expr.op === "distinctFrom" && expr.negated);
    planned.push({
      units,
      selectivity: equality
        ? equalitySelectivity(
            distinctOf(expr.left, unitCovering, entries),
            distinctOf(expr.right, unitCovering, entries),
          )
        : 1 / 3,
    });
    if (!equality) continue;
    const left = unitsOf(sourcesOf(expr.left));
    const right = unitsOf(sourcesOf(expr.right));
    if (left !== null && right !== null && left.length > 0 && right.length > 0)
      keys.push({ left, right });
  }
  const steps =
    n <= EXHAUSTIVE_JOIN_LIMIT
      ? exhaustiveOrder(ready, planned, keys, builder.costs)
      : greedyOrder(ready, planned, keys, builder.costs);
  const [first, ...rest] = steps;
  let acc = at(ready, first?.unit ?? 0);
  const joined = new Uint8Array(n);
  joined[first?.unit ?? 0] = 1;
  for (const step of rest) {
    const unit = at(ready, step.unit);
    joined[step.unit] = 1;
    // Newly covered: open conjuncts of this unit whose units are now all joined, in pool order.
    const covered: Array<{ readonly conjunct: Conjunct; readonly position: number }> = [];
    for (const id of at(openAt, step.unit)) {
      const item = at(open, id);
      if (item.conjunct.used || !item.units.every((other) => joined[other] === 1)) continue;
      item.conjunct.used = true;
      covered.push(item);
    }
    covered.sort((a, b) => a.position - b.position);
    const conditions = covered.map((item) => item.conjunct.typed);
    // Prefer placing a single-key indexed point-lookup or non-volatile peer on build (IR `right`)
    // when paired with a scan/volatile+initPlan probe so an empty peer skips probing; else smaller.
    const accLookup = isSinglePointLookupRel(acc.rel);
    const unitLookup = isSinglePointLookupRel(unit.rel);
    const accVolInit = hasSameConjunctVolatileInit(acc.rel, initSlots);
    const unitVolInit = hasSameConjunctVolatileInit(unit.rel, initSlots);
    const rightIsUnit =
      accLookup !== unitLookup
        ? unitLookup
        : accVolInit !== unitVolInit
          ? !unitVolInit
          : unit.rows <= acc.rows;
    acc = rightIsUnit
      ? joinUnits(acc, unit, "inner", conditions, step.rows, builder)
      : joinUnits(unit, acc, "inner", conditions, step.rows, builder);
  }
  return acc;
}

/** An open conjunct as join ordering sees it: the units it reads and its selectivity. */
interface PlannedConjunct {
  readonly units: readonly number[];
  readonly selectivity: number;
}

/** An equality whose sides read disjoint units: a hash key once each side is on one side. */
interface PlannedKey {
  readonly left: readonly number[];
  readonly right: readonly number[];
}

/** One step of a left-deep order: the unit joined and the estimated rows after it. */
interface JoinStep {
  readonly unit: number;
  readonly rows: number;
}

/** Cost of joining `left` rows with `right` rows into `out`: hash when keyed, else nested loop. */
function stepCost(
  left: number,
  right: number,
  out: number,
  keyed: boolean,
  costs: ExecutorCosts,
): number {
  return keyed
    ? Math.min(left, right) * costs.hashBuildPerRow +
        Math.max(left, right) * costs.hashProbePerRow +
        out * costs.emitPerValue
    : left * right * costs.filterPerRow + out * costs.emitPerValue;
}

/**
 * The cheapest left-deep order of at most `EXHAUSTIVE_JOIN_LIMIT` units, by dynamic programming
 * over unit sets (as bit masks). Only connected extensions are taken while one exists, so a cross
 * product appears only when nothing connects (design-joins-agg-spill.md).
 */
function exhaustiveOrder(
  ready: readonly Unit[],
  planned: readonly PlannedConjunct[],
  keys: readonly PlannedKey[],
  costs: ExecutorCosts,
): JoinStep[] {
  const n = ready.length;
  const maskOf = (units: readonly number[]) => units.reduce((mask, unit) => mask | (1 << unit), 0);
  const conjuncts = planned.map((conjunct) => ({
    mask: maskOf(conjunct.units),
    selectivity: conjunct.selectivity,
  }));
  const keyMasks = keys.map((key) => ({ left: maskOf(key.left), right: maskOf(key.right) }));
  const within = (inner: number, outer: number) => (inner & ~outer) === 0;
  const full = (1 << n) - 1;
  const rows = new Float64Array(full + 1);
  for (let mask = 1; mask <= full; mask += 1) {
    let estimate = 1;
    for (let index = 0; index < n; index += 1)
      if ((mask & (1 << index)) !== 0) estimate *= at(ready, index).rows;
    for (const conjunct of conjuncts)
      if (within(conjunct.mask, mask)) estimate *= conjunct.selectivity;
    rows[mask] = Math.max(1, estimate);
  }
  const connects = (mask: number, bit: number) =>
    keyMasks.some(
      (key) =>
        (within(key.left, mask) && within(key.right, bit)) ||
        (within(key.right, mask) && within(key.left, bit)),
    );
  const cost = new Float64Array(full + 1).fill(Infinity);
  const last = new Int8Array(full + 1).fill(-1);
  for (let index = 0; index < n; index += 1) {
    cost[1 << index] = 0;
    last[1 << index] = index;
  }
  const outside: number[] = [];
  const connected: number[] = [];
  for (let mask = 1; mask <= full; mask += 1) {
    if (at(last, mask) === -1) continue;
    const current = at(cost, mask);
    outside.length = 0;
    connected.length = 0;
    for (let index = 0; index < n; index += 1) {
      const bit = 1 << index;
      if ((mask & bit) !== 0) continue;
      outside.push(index);
      if (connects(mask, bit)) connected.push(index);
    }
    const keyed = connected.length > 0;
    for (const index of keyed ? connected : outside) {
      const next = mask | (1 << index);
      const total =
        current + stepCost(at(rows, mask), at(ready, index).rows, at(rows, next), keyed, costs);
      // An estimate over deep joins or CTE chains can overflow to Infinity; keep the first valid step.
      if (at(last, next) === -1 || total < at(cost, next)) {
        cost[next] = total;
        last[next] = index;
      }
    }
  }
  const steps: JoinStep[] = [];
  for (let mask = full; mask !== 0;) {
    const unit = at(last, mask);
    steps.push({ unit, rows: at(rows, mask) });
    mask &= ~(1 << unit);
  }
  return steps.reverse();
}

/**
 * A left-deep order of any number of units, greedily: start from the smallest, then repeatedly
 * join the cheapest connected unit (a cross product only when nothing connects). Row estimates
 * are kept incrementally, and each candidate reads only the conjuncts and keys that mention it,
 * so a step costs O(n + conjuncts touching the open units) and allocates nothing per candidate.
 */
function greedyOrder(
  ready: readonly Unit[],
  planned: readonly PlannedConjunct[],
  keys: readonly PlannedKey[],
  costs: ExecutorCosts,
): JoinStep[] {
  const n = ready.length;
  const placed = new Uint8Array(n);
  /** Whether every unit in `units` is placed or is `extra`. */
  const within = (units: readonly number[], extra: number): boolean => {
    for (const unit of units) if (unit !== extra && placed[unit] !== 1) return false;
    return true;
  };
  /** Whether every unit in `units` is `index`. */
  const alone = (units: readonly number[], index: number): boolean => {
    for (const unit of units) if (unit !== index) return false;
    return true;
  };
  // The conjuncts and keys mentioning each unit, in their original order (so selectivities
  // multiply in the same order as a scan of all of them would).
  const conjunctsAt: PlannedConjunct[][] = Array.from({ length: n }, () => []);
  for (const conjunct of planned)
    for (const unit of new Set(conjunct.units)) at(conjunctsAt, unit).push(conjunct);
  const keysAt: PlannedKey[][] = Array.from({ length: n }, () => []);
  for (const key of keys)
    for (const unit of new Set([...key.left, ...key.right])) at(keysAt, unit).push(key);
  const start = ready.reduce(
    (min, unit, index) => (unit.rows < at(ready, min).rows ? index : min),
    0,
  );
  placed[start] = 1;
  // Conjuncts over no unit, or only the start, apply from the first step.
  let rows = at(ready, start).rows;
  for (const conjunct of planned) if (within(conjunct.units, start)) rows *= conjunct.selectivity;
  rows = Math.max(1, rows);
  const steps: JoinStep[] = [{ unit: start, rows }];
  while (steps.length < n) {
    let choice = -1;
    let choiceCost = Infinity;
    let choiceRows = 0;
    for (let index = 0; index < n; index += 1) {
      if (placed[index] === 1) continue;
      // A key whose one side is all placed and other side is only `index` mentions `index`.
      let keyed = false;
      for (const key of at(keysAt, index))
        if (
          (within(key.left, -1) && alone(key.right, index)) ||
          (within(key.right, -1) && alone(key.left, index))
        ) {
          keyed = true;
          break;
        }
      let out = rows * at(ready, index).rows;
      for (const conjunct of at(conjunctsAt, index))
        if (within(conjunct.units, index)) out *= conjunct.selectivity;
      out = Math.max(1, out);
      const cost =
        stepCost(rows, at(ready, index).rows, out, keyed, costs) +
        (keyed ? 0 : Number.MAX_SAFE_INTEGER / 4);
      // The estimate of a long enough cross product is infinite.
      if (choice === -1 || cost < choiceCost) {
        choice = index;
        choiceCost = cost;
        choiceRows = out;
      }
    }
    placed[choice] = 1;
    rows = choiceRows;
    steps.push({ unit: choice, rows });
  }
  return steps;
}

/** UNION / INTERSECT / EXCEPT [ALL] of blocks, left to right, columns unified by type. */
export function lowerSetOperation(
  union: NonNullable<TableSource["union"]>,
  builder: PlanBuilder,
  lowerInner: BlockLowerer,
  outer: OuterResolver | undefined,
): LoweredRel {
  const [first, ...rest] = union.blocks.map((block) =>
    lowerInner(block, builder, outer, { setOperand: true }),
  );
  // VALUES (…), (…) is a UNION ALL of one-row members to the front end; PostgreSQL's messages
  // name it VALUES. A set operation's name drops ALL ("UNION types integer and boolean …").
  const values = union.values === true;
  if (first === undefined) throw new PlanningError("empty set operation", "XX000");
  let acc: LoweredRel = first;
  const chain = new SetChain(() => builder.id());
  // PostgreSQL resolves each pair of a set operation: an unknown-typed constant (NULL, a
  // string literal) of one side takes the other side's type, and two unknowns are text. So an
  // arm's unknowns are resolved here, against its partner, never settled first.
  const side = (rel: LoweredRel, position: number): Typed => {
    const col = at(rel.columns, position);
    return (
      rel.pending?.[position] ?? {
        expr: column(position, col.type),
        nullable: col.nullable,
        big: col.big,
      }
    );
  };
  // The rows of VALUES are typed together instead: unknowns above a typed value take its type.
  const members = [first, ...rest];
  const valueTypes =
    values && rest.every(({ columns }) => columns.length === first.columns.length)
      ? first.columns.map((_, position) =>
          commonType(
            members.map((member) => side(member, position)),
            "VALUES",
          ),
        )
      : null;
  for (const [index, next] of rest.entries()) {
    const op = union.ops[index] ?? "union";
    if (next.columns.length !== acc.columns.length)
      throw new PlanningError(
        `each ${op.toUpperCase()} query must have the same number of columns`,
        "42601",
      );
    if (
      op.startsWith("except") &&
      [...acc.columns, ...next.columns].some(
        (col) => col.type.kind === "text" && col.type.fixed === true,
      )
    )
      throw unsupported("setOp", "EXCEPT blank-padded CHAR equality");
    const context = values ? "VALUES" : (op.split(" ")[0] ?? op).toUpperCase();
    const types =
      valueTypes ??
      acc.columns.map((_, position) =>
        commonType([side(acc, position), side(next, position)], context),
      );
    const conform = (input: LoweredRel): LoweredRel => {
      const casts = input.columns.map((_, position) =>
        coerce(side(input, position), at(types, position), "implicit", builder.parameters),
      );
      if (casts.every((cast) => cast.expr.op === "column")) return input;
      const columns = input.columns.map((col, position) => ({
        ...col,
        type: casts[position]?.expr.type ?? col.type,
      }));
      return {
        rel: {
          op: "project",
          id: builder.id(),
          input: input.rel,
          exprs: casts.map((cast) => cast.expr),
          output: outputColumns(columns),
        },
        columns,
        ...(input.rows === undefined ? {} : { rows: input.rows }),
      };
    };
    const left = conform(acc);
    const right = conform(next);
    const columns = left.columns.map((col, position) => {
      const leftSide = side(acc, position);
      const rightSide = side(next, position);
      const firstKnown =
        leftSide.pending === undefined
          ? acc.columns[position]
          : rightSide.pending === undefined
            ? next.columns[position]
            : undefined;
      const unifiedType = types[position] ?? col.type;
      const isVarchar =
        unifiedType.kind === "text" &&
        unifiedType.fixed !== true &&
        (unifiedType.maxLength !== undefined || firstKnown?.varchar === true);
      const collation = setCollation(col, right.columns[position] ?? {}, op !== "union all");
      return {
        name: col.name,
        ...(col.label === undefined ? {} : { label: col.label }),
        ...(col.record ? { record: true as const } : {}),
        ...(col.orderOrigin === undefined ? {} : { orderOrigin: col.orderOrigin }),
        type: unifiedType,
        nullable: col.nullable || (right.columns[position]?.nullable ?? true),
        big: col.big || (right.columns[position]?.big ?? false),
        ...(isVarchar ? { varchar: true as const } : {}),
        // All the rows of VALUES are of one query; another set operation's column is a new one.
        ...(values ? collation : columnCollation(collation)),
      };
    });
    const [kind, all] = op.split(" ") as ["union" | "intersect" | "except", string | undefined];
    // Every set operation but UNION ALL compares rows, and json has no equality operator.
    if (!(kind === "union" && all === "all"))
      for (const type of types) requireKeyType(type, "equality");
    const respelled = kind === "union" && all !== "all" && mixesSpellings(types);
    acc = {
      rel: chain.apply(
        kind,
        all === "all",
        left.rel,
        right.rel,
        outputColumns(columns),
        respelled ? (rel) => distinctRows({ rel, columns }, builder) : undefined,
      ),
      columns,
      rows:
        (left.rows ?? DEFAULT_TABLE_ROWS) +
        (kind === "union" ? (right.rows ?? DEFAULT_TABLE_ROWS) : 0),
    };
  }
  const orderMeta = {
    __setOp: union.ops,
    branches: [first, ...rest].map((member) => member.orderMeta ?? member.orderExprs),
  };
  const rows = constantRows(acc.rel);
  return rows === null
    ? { ...acc, orderMeta }
    : {
        ...acc,
        rel: { op: "values", id: builder.id(), rows, output: outputColumns(acc.columns) },
        orderMeta,
      };
}
