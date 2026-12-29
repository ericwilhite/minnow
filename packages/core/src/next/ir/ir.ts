/**
 * The typed operator IR the executor consumes. Lowering produces it from the front end's
 * optimized `CompiledQuery` (lower/lowerer.ts); the executor runs it. Nothing else creates or
 * interprets it.
 *
 * ## Invariants
 * - **Fully typed.** Every scalar expression carries its result `PhysicalType`; every relational
 *   operator lists its output columns. Function and operator overloads are resolved by lowering:
 *   the executor looks up a kernel by (`fn`, argument types) and never infers a type from a value.
 * - **Positional.** Expressions reference input columns by index into the input operator's
 *   `output`. There are no names below `PhysicalPlan.columns`.
 * - **Plain data.** No functions, classes or cycles: a plan can be cached per (statement text,
 *   catalog version), compared structurally, and structured-cloned to a helper.
 * - **Bound once.** Placeholders and the statement clock are parameter slots (`param`), filled per
 *   execution. Uncorrelated scalar subqueries are `initPlans`, each filling one slot lazily: it
 *   runs on the first read of its slot during execution, once per query, never before the root
 *   needs the value. A query whose rows never reach the read (WHERE false, LIMIT 0, a
 *   CASE branch not taken) never runs it and never raises its errors (21000, 22012, …), as in
 *   PostgreSQL. A plan never changes shape with parameter values.
 * - **Semantics stay in the front end's laws.** SQL NULL, three-valued logic, PostgreSQL overflow
 *   errors and rounding are the kernels' job; the IR only names them. Where the front end
 *   rewrote SQL (decorrelation, view expansion, NATURAL/USING), the IR receives the rewritten
 *   form and must not undo it.
 */
import type { PhysicalType } from "../types.js";
import type { FlatVector } from "../vector/vector.js";

/**
 * A collation name as written (`"C"`, `"default"`, an ICU locale); null is the default, which is
 * byte (code point) order, PostgreSQL's C collation. An ICU collation orders by
 * query-wide ranks from `Intl.Collator` when the distinct values fit the grant, else by an
 * external comparison sort; ties are broken by bytes, so peers and equality stay byte equality.
 */
export type Collation = string | null;

export type ScalarExpr =
  | { readonly op: "column"; readonly index: number; readonly type: PhysicalType }
  /** A constant: `value` is a flat vector of length 1 (vector.ts), null via its validity. */
  | { readonly op: "literal"; readonly value: FlatVector; readonly type: PhysicalType }
  | { readonly op: "param"; readonly slot: number; readonly type: PhysicalType }
  /**
   * A resolved function or operator: `fn` names the kernel family (`"add"`, `"upper"`,
   * `"date_trunc"`, `"nextval"`…), `args` are already cast to the kernel's parameter types.
   */
  | {
      readonly op: "call";
      readonly fn: string;
      readonly args: readonly ScalarExpr[];
      readonly type: PhysicalType;
    }
  /**
   * A cast to `type`. Explicit casts (`CAST`, `::`) follow PostgreSQL's explicit rules: a text
   * value longer than a `text` type's `maxLength` is truncated. `assignment`
   * marks PostgreSQL's assignment cast, which lowering puts on every value written to a column
   * (INSERT values, UPDATE SET, ON CONFLICT and MERGE assignments, defaults, generated columns):
   * there a value longer than `maxLength` is SQLSTATE 22001 (string_data_right_truncation), and
   * numeric range and precision errors are raised as for an explicit cast.
   */
  | {
      readonly op: "cast";
      readonly input: ScalarExpr;
      readonly type: PhysicalType;
      readonly assignment?: true;
      /** Internal: cast inserted by implicit coercion (not an explicit SQL CAST/::). */
      readonly implicit?: true;
      /** Private executor proof: canonical JSONB bytes can transfer as TEXT. Recomputed at preparation. */
      readonly jsonCanonical?: true;
    }
  | {
      readonly op: "compare";
      readonly cmp: "=" | "<>" | "<" | "<=" | ">" | ">=";
      readonly left: ScalarExpr;
      readonly right: ScalarExpr;
      readonly collation: Collation;
      readonly type: PhysicalType;
    }
  | {
      readonly op: "distinctFrom";
      readonly negated: boolean;
      readonly left: ScalarExpr;
      readonly right: ScalarExpr;
      readonly type: PhysicalType;
    }
  | {
      readonly op: "and" | "or";
      readonly args: readonly ScalarExpr[];
      readonly type: PhysicalType;
    }
  | { readonly op: "not"; readonly arg: ScalarExpr; readonly type: PhysicalType }
  | {
      readonly op: "isNull";
      readonly negated: boolean;
      readonly arg: ScalarExpr;
      readonly type: PhysicalType;
    }
  | {
      readonly op: "case";
      readonly branches: ReadonlyArray<{ readonly when: ScalarExpr; readonly then: ScalarExpr }>;
      readonly otherwise: ScalarExpr | null;
      readonly type: PhysicalType;
    }
  /** `arg [NOT] IN (list)` with SQL's three-valued result. */
  | {
      readonly op: "inList";
      readonly negated: boolean;
      readonly arg: ScalarExpr;
      readonly list: readonly ScalarExpr[];
      readonly collation: Collation;
      readonly type: PhysicalType;
    }
  | {
      readonly op: "like";
      /** Default LIKE byte order; ILIKE uses pinned C.UTF-8 simple lowercase.
       * Explicit C/POSIX folds ASCII only. Future database ctype belongs here. */
      readonly mode: "like" | "ilike" | "similar";
      readonly collation?: Collation;
      readonly negated: boolean;
      readonly arg: ScalarExpr;
      readonly pattern: ScalarExpr;
      readonly escape: string | null;
      readonly type: PhysicalType;
    };

/**
 * LIMIT/OFFSET: a constant or a parameter slot. `end`: `times` the rows up to the end of the page
 * that `limit` and `offset` name, and `plus` more; for a page one of whose bounds is a parameter.
 */
export type Bound =
  | { readonly kind: "const"; readonly value: number }
  | { readonly kind: "param"; readonly slot: number }
  | {
      readonly kind: "end";
      readonly limit: Bound;
      readonly offset: Bound | null;
      readonly times: number;
      readonly plus: number;
    };

/** What tells whether a plan of some outer rows gave a whole page (`PhysicalPlan.sharedPlans`). */
export interface PageAttempt {
  readonly limit: Bound;
  readonly outer: number;
  readonly outerLimit: Bound;
}

/** Rows of an ordered index between two bounds, on the leading `keys` of its columns. */
export interface IndexBound {
  readonly keys: readonly ScalarExpr[];
  readonly inclusive: boolean;
}

/**
 * The one consumer of a table's rows is a top-N whose order an index has (lower/ordered-page.ts).
 * The source may read the rows at that end of the index and leave out any row that is not among
 * the sort's first `offset + limit`, however ties are broken; or ignore this and read every row.
 *
 * It names catalog columns, not the source's output, so rewrites of the source keep it as it is.
 */
export interface OrderedPage {
  /** Names the bounds (`QueryRuntime.bounds`). */
  readonly id: number;
  readonly limit: Bound;
  readonly offset: Bound | null;
  readonly indexId: number;
  readonly lower: IndexBound | null;
  readonly upper: IndexBound | null;
  readonly descending: boolean;
  /** Read both ends of the index range (one row each, plus ties), for `min(x), max(x)` together. */
  readonly bothEnds?: boolean;
  /** Leading index columns that decide a row's place: those held equal, then the sort's. */
  readonly width: number;
  /** The index holds every row between the bounds. Else those it lacks sort after all it holds. */
  readonly whole: boolean;
  /** What a row between the bounds must also satisfy, over `columns` (catalog ids). */
  readonly residual: ScalarExpr | null;
  readonly columns: readonly number[];
  /**
   * The source reads another index's rows, which may be few: the page is only tried where a scan
   * would stand in for them. Its `residual` includes that index's keys or bounds.
   */
  readonly instead?: true;
}

export interface SortKey {
  readonly expr: ScalarExpr;
  readonly direction: "asc" | "desc";
  readonly nulls: "first" | "last";
  readonly collation: Collation;
}

export interface OutputColumn {
  readonly name: string;
  readonly type: PhysicalType;
  readonly nullable: boolean;
}

export type AggregateFn =
  | "count_star"
  | "count"
  | "sum"
  | "avg"
  | "var_pop"
  | "var_samp"
  | "stddev_pop"
  | "stddev_samp"
  | "min"
  | "max"
  | "bool_and"
  | "bool_or"
  | "string_agg"
  | "array_agg"
  | "json_agg"
  | "jsonb_agg"
  | "json_object_agg"
  | "jsonb_object_agg"
  | "percentile_cont"
  | "percentile_disc"
  | "mode"
  /** Enforces scalar-subquery cardinality (front end's MINNOW_SINGLE_VALUE). */
  | "single_value";

/** The variance finals, over N, sum(x) and sum(x²). */
export type VarianceFn = Extract<
  AggregateFn,
  "var_pop" | "var_samp" | "stddev_pop" | "stddev_samp"
>;

export interface AggregateCall {
  readonly fn: AggregateFn;
  readonly args: readonly ScalarExpr[];
  readonly distinct: boolean;
  readonly filter: ScalarExpr | null;
  readonly orderBy: readonly SortKey[];
  readonly type: PhysicalType;
  readonly json?: {
    readonly skipNulls: boolean;
    readonly unique: boolean;
    readonly record: boolean;
  };
  /**
   * SUM, AVG and the variances over floats: a group whose running total passes the type's range
   * gives NULL instead of 22003. The plan tells it from a group without values by a count, and
   * raises the error for the groups the statement needs (lower/kept-errors.ts).
   */
  readonly overflow?: "null";
}

export interface WindowFrameBound {
  readonly kind:
    "unbounded-preceding" | "preceding" | "current-row" | "following" | "unbounded-following";
  /** ROWS/GROUPS use int8; RANGE uses its btree in_range offset type, possibly wider than the key. */
  readonly offset: ScalarExpr | null;
}

export interface WindowCall {
  /** A ranking/navigation function or an `AggregateFn`. */
  readonly fn: string;
  readonly args: readonly ScalarExpr[];
  readonly frame: {
    readonly unit: "rows" | "range" | "groups";
    readonly start: WindowFrameBound;
    readonly end: WindowFrameBound;
    readonly exclude: "no-others" | "current-row" | "group" | "ties";
  } | null;
  readonly type: PhysicalType;
}

/** A Bloom/min-max filter one join's build side publishes into a probe-side scan. */
export interface RuntimeFilter {
  readonly id: number;
  /** Scan output column it filters. */
  readonly column: number;
}

/**
 * `mark` (a decorrelated [NOT] IN / ANY / ALL with SQL's three-valued result):
 * the output is the probe (left) columns plus one `bool` column, last, one row per probe
 * row. Two kinds of condition decide it:
 * - **Participation.** A build row takes part when its correlation keys (`join.correlated`
 *   leading keys, `=`: a NULL key matches none) equal the probe row's and `join.filter` (the
 *   subquery's own WHERE, including correlated conditions such as `b.z > p.w`) is TRUE: with
 *   WHERE semantics, FALSE and NULL both exclude the row.
 * - **The comparison.** Over the participating rows, the tested keys (the keys after the
 *   correlation keys) and `join.residual` (only the quantified comparison itself and any extra
 *   comparison columns) give the mark: TRUE if the comparison is TRUE for any row; else UNKNOWN
 *   (NULL) if it is UNKNOWN for any; else FALSE. No participating row gives FALSE. A composite
 *   tested key compares per column, so `(1, 2) IN (SELECT 3, NULL)` is FALSE.
 * PostgreSQL (verified in PGlite): p(x = 1, w = 0), b(y = 1, z = NULL):
 * `x NOT IN (SELECT y FROM b WHERE b.z > p.w)` is TRUE, since b's row does not participate.
 */
export type JoinKind = "inner" | "left" | "right" | "full" | "semi" | "anti" | "mark" | "cross";

interface RelBase {
  /** Unique within the plan; operator diagnostics and runtime filters refer to it. */
  readonly id: number;
  readonly output: readonly OutputColumn[];
}

/**
 * On an operator whose rows other parts of the statement need too: the plan that computes them
 * once (`PhysicalPlan.sharedPlans`), and its columns that are this operator's output. Only a hint.
 * The operator and its inputs are complete, and run whenever the executor does not hold the rows.
 */
interface Shareable {
  readonly shared?: { readonly slot: number; readonly columns: readonly number[] };
}

/** A snapshot-corpus BM25 scan pass. Input is unfiltered; appended columns are scores. */
export interface FtsScanCall {
  readonly columns: readonly number[];
  readonly query: ScalarExpr;
}

/**
 * Of the rows of each key a lookup is given (for `indexRange`, of its one range), the plan above
 * uses only the first `rows` in the index's order, or the last ones when `descending`, and those
 * that tie with the last of them on the index's first `tied` columns (0: any will do). The
 * executor may leave out the others and need not (lower/key-ends.ts). Only on an `ordered` index.
 */
export interface KeyEnds {
  readonly rows: number;
  readonly descending: boolean;
  readonly tied: number;
}

/** Pre-packed columnar literal batch for multi-row `VALUES` (`<= BATCH_ROWS` rows). */
export interface ValuesChunk {
  readonly length: number;
  readonly columns: readonly FlatVector[];
}

export type Rel =
  | (RelBase & {
      readonly op: "scan";
      readonly tableId: number;
      /** Catalog column ids to read, in output order. */
      readonly columns: readonly number[];
      /** Conjuncts over this scan's output, evaluated first (late materialization, pruning). */
      readonly filter: ScalarExpr | null;
      readonly runtimeFilters: readonly RuntimeFilter[];
      /**
       * Late materialization: also output a row-locator column (type `locator`, last), so a
       * later `fetch` can read the columns this scan deferred.
       */
      readonly emitLocator: boolean;
      readonly page?: OrderedPage;
    })
  /**
   * Late materialization (vector/locator.ts): appends `columns` of `tableId`, read through the
   * locator column `locator` of the input, to the input's columns. A null locator (an outer
   * join's null-extended row) yields nulls. Batched: one fetch reads each needed page once.
   * Lowering makes none and the executor refuses one; a sort that reads its wide columns last does
   * so inside its own operator (exec/late-fetch.ts).
   */
  | (RelBase & {
      readonly op: "fetch";
      readonly input: Rel;
      readonly tableId: number;
      readonly locator: number;
      readonly columns: readonly number[];
    })
  | (RelBase & {
      readonly op: "keyLookup";
      readonly tableId: number;
      /** The key index, or a secondary index id. */
      readonly indexId: number;
      /**
       * One tuple of key expressions (constants or params) per probe, each already of the key
       * column's exact type (lowering casts or drops a constant that does not fit). A constant
       * may also be a pure `cast` of a literal or param (`DATE '…'`). Such casts may be repeated
       * for validation and bounded duplicate checks; row-dependent or volatile expressions are
       * not key inputs. A tuple with a NULL key matches nothing (`=` never matches NULL);
       * duplicate tuples return a row once.
       */
      readonly keys: ReadonlyArray<readonly ScalarExpr[]>;
      /**
       * Optional dynamic array key source (additive): expands the array expression at runtime
       * into one probe per non-NULL leaf element (in row-major order, matching PostgreSQL's
       * `= ANY(array)`), appended to any leading equality prefix in `keys[0]` (empty `keys` for
       * the leading index column). Its element type matches the target index column's base type.
       * A NULL or empty array matches nothing; duplicate elements emit each matching row once.
       */
      readonly arrayKeys?: ScalarExpr;
      /**
       * With `arrayKeys`: a NULL array matches every row (of the prefix in `keys[0]`) instead of
       * nothing. Set when the array is a join's key slot (`keySlots`), whose NULL means "not
       * known", never for a written `= ANY(...)`.
       */
      readonly nullArrayReadsAll?: true;
      /**
       * Original `indexRange` replaced by `pageFirst` when switching to page-key lookup: if
       * `arrayKeys` exceeds the adaptive row budget (skewed page keys), execution probes this
       * range within the same budget before falling back to a full table scan. Valid only when
       * `nullArrayReadsAll` is true.
       */
      readonly fallbackRange?: {
        readonly indexId: number;
        readonly lower: IndexBound | null;
        readonly upper: IndexBound | null;
        readonly equal?: number;
      };
      readonly columns: readonly number[];
      /**
       * Key columns that are not output, but that the scan reads which execution may run instead
       * of reading many rows by the index. Memory is reserved for them.
       */
      readonly scanOnly?: ReadonlyArray<{ readonly id: number; readonly type: PhysicalType }>;
      /** Also output a row locator (type `locator`, last), as `scan.emitLocator` (additive). */
      readonly emitLocator?: boolean;
      readonly page?: OrderedPage;
      readonly ends?: KeyEnds;
    })
  /**
   * Rows of an `ordered` index between two bounds. Their order is open: no plan
   * relies on it, and the executor reads the rows in storage order when it can. `lower` and
   * `upper` are key prefixes (constants or params of the key columns' exact types, as for
   * `keyLookup`), `inclusive` per bound; null is unbounded. Equality on a prefix is
   * `lower = upper`, both inclusive. Lowering uses it only for an `ordered` index and comparisons
   * under the default byte-order collation. A null bound value (a NULL parameter) selects
   * nothing. `descending` returns the rows in reverse key order (for ORDER BY … DESC LIMIT).
   */
  | (RelBase & {
      readonly op: "indexRange";
      readonly tableId: number;
      readonly indexId: number;
      readonly lower: IndexBound | null;
      readonly upper: IndexBound | null;
      /** How many leading keys the two bounds share: columns held equal. Default 0. */
      readonly equal?: number;
      readonly descending: boolean;
      readonly columns: readonly number[];
      /** As in `keyLookup`. */
      readonly scanOnly?: ReadonlyArray<{ readonly id: number; readonly type: PhysicalType }>;
      readonly emitLocator: boolean;
      readonly page?: OrderedPage;
      readonly ends?: KeyEnds;
    })
  /**
   * The rows of a client batch write, supplied with the execution rather than read from storage:
   * its `output` columns, in order, are the client's columns already converted
   * to these types by the executor's bind (`ExecuteRequest`). At most one per
   * plan. Lowering builds batch writes (`Lowerer.lowerWrite`) on it, so defaults, generated
   * columns, casts and RETURNING are the same plan as SQL INSERT.
   */
  | (RelBase & { readonly op: "input" })
  | (RelBase & {
      readonly op: "values";
      readonly rows: ReadonlyArray<readonly ScalarExpr[]>;
      /** Pre-packed columnar literal chunks (`rows` is empty when present). */
      readonly chunks?: readonly ValuesChunk[];
    })
  | (RelBase & {
      readonly op: "fts";
      readonly input: Rel;
      readonly calls: readonly FtsScanCall[];
    })
  | (RelBase & { readonly op: "filter"; readonly input: Rel; readonly predicate: ScalarExpr })
  | (RelBase &
      Shareable & {
        readonly op: "project";
        readonly input: Rel;
        readonly exprs: readonly ScalarExpr[];
        /** Internal: synthetic projection trimming hidden ORDER BY columns for this query block. */
        readonly hiddenTrim?: true;
      })
  | (RelBase & {
      readonly op: "join";
      readonly kind: JoinKind;
      readonly algorithm: "hash" | "nestedLoop";
      /** Probe side. */
      readonly left: Rel;
      /** Build side. */
      readonly right: Rel;
      readonly leftKeys: readonly ScalarExpr[];
      readonly rightKeys: readonly ScalarExpr[];
      /** Per key: `IS NOT DISTINCT FROM` instead of `=`. */
      readonly nullSafe: readonly boolean[];
      /**
       * When true on an inner/semi hash join whose probe side has no constant-error or volatile
       * expressions, an empty build side skips scanning `left` (matching PostgreSQL's
       * `ExecHashJoinImpl` empty-inner shortcut).
       */
      readonly skipEmptyProbe?: true;
      /**
       * A join of a recursive term whose build side (projections, filters and groups over one table
       * scan) can be read through index `indexId`: `keys` are positions of `leftKeys`, in the order of
       * the index's leading columns. Only a hint: it changes no row (exec/join-lookup.ts).
       */
      readonly lookup?: { readonly indexId: number; readonly keys: readonly number[] };
      /**
       * Mark joins: how many leading keys are correlation keys; absent is 0. Never set on
       * other kinds.
       */
      readonly correlated?: number;
      /**
       * Mark joins: the participation condition over left output ++ right output, with WHERE
       * semantics (see `JoinKind`). Absent or null: every build row with matching
       * correlation keys participates. Never set on other kinds, whose `residual` is the whole
       * remaining ON condition.
       */
      readonly filter?: ScalarExpr | null;
      /**
       * Remaining ON conditions, over left output ++ right output, after the key match. On a mark
       * join, only the quantified comparison, evaluated three-valued.
       */
      readonly residual: ScalarExpr | null;
      /**
       * Inner and left joins: the operators above use, of each left row's pairs, only the `rows`
       * with the lowest or highest build operand of the residual's range (ir/join-range.ts
       * `JoinRangeShape.key`) and every pair that ties with them. The executor may leave out the
       * others and need not (lower/nearest-rows.ts).
       */
      readonly nearest?: { readonly end: "lowest" | "highest"; readonly rows: number };
      /**
       * Not on mark joins: `residual` holds an OR of equalities between the sides
       * (ir/join-either.ts), and nothing in it can fail for a pair that meets none of them. The
       * executor may look the equalities up and never form those pairs.
       */
      readonly either?: true;
      /** Filters this join's build side publishes into scans under `left`. */
      readonly publishes: readonly RuntimeFilter[];
      /**
       * Hash joins: parameter slots this join fills when its build side is complete, before it
       * runs its probe side. `slot` (type: array of the key's type) gets the distinct non-NULL
       * build values of key `key`, in no given order; or NULL when the join does not hold them all
       * (too many, or no memory). Only relations under `left` may read the slot, and a NULL must
       * keep every row there: the keys only narrow what the probe side reads, and the join still
       * compares every row.
       */
      readonly keySlots?: ReadonlyArray<{ readonly slot: number; readonly key: number }>;
    })
  | (RelBase &
      Shareable & {
        readonly op: "aggregate";
        readonly input: Rel;
        /** Group keys as input column indexes (lowering projects expressions first). */
        readonly groupBy: readonly number[];
        /** GROUPING SETS as subsets of `groupBy` positions; null is one set of all keys. */
        readonly groupingSets: ReadonlyArray<readonly number[]> | null;
        readonly aggregates: readonly AggregateCall[];
      })
  | (RelBase &
      Shareable & {
        readonly op: "window";
        readonly input: Rel;
        readonly partitionBy: readonly number[];
        readonly orderBy: readonly SortKey[];
        readonly functions: readonly WindowCall[];
      })
  | (RelBase & {
      readonly op: "sort";
      readonly input: Rel;
      readonly keys: readonly SortKey[];
      /** Set for top-N; `withTies` extends the last group of peers. */
      readonly limit: Bound | null;
      readonly offset: Bound | null;
      readonly withTies: boolean;
    })
  | (RelBase & {
      readonly op: "limit";
      readonly input: Rel;
      readonly limit: Bound | null;
      readonly offset: Bound | null;
    })
  | (RelBase & Shareable & { readonly op: "distinct"; readonly input: Rel })
  | (RelBase & {
      readonly op: "setOp";
      readonly kind: "union" | "intersect" | "except";
      readonly all: boolean;
      readonly inputs: readonly Rel[];
    })
  /** GENERATE_SERIES arguments are evaluated once before NULL/step/range admission. The
   * input holds argument rows [start, stop, step]; output carries these three columns, advancing start.
   * A FROM wrapper projects the visible series column. Streaming has no implicit row cap. */
  | (RelBase & {
      readonly op: "series";
      readonly kind: "integer" | "timestamp";
      readonly input: Rel;
    })
  /**
   * A set-returning JSON function (`jsonb_array_elements`, `jsonb_each`, `jsonb_object_keys`, …)
   * over the last input column, a document. Output: the other input columns, then the function's:
   * the key (members, keys) and the value (elements, members), and with `ordinality` the member's
   * position from 1. A NULL or empty document has no rows; `keepEmpty` gives it one, NULL in the
   * function's columns (LEFT JOIN LATERAL … ON TRUE).
   */
  | (RelBase & {
      readonly op: "jsonRows";
      readonly input: Rel;
      readonly rows: "elements" | "members" | "keys";
      /** The value as text (`…_text`): a string's content, and SQL NULL for a JSON null. */
      readonly text: boolean;
      readonly ordinality: boolean;
      readonly keepEmpty: boolean;
    })
  | (RelBase & {
      readonly op: "recursive";
      readonly workTable: number;
      readonly all: boolean;
      readonly base: Rel;
      readonly step: Rel;
    })
  | (RelBase & { readonly op: "workTableScan"; readonly workTable: number })
  /** The rows of a CTE that is computed once (`PhysicalPlan.ctePlans`), in the order it gave them. */
  | (RelBase & { readonly op: "cteScan"; readonly slot: number })
  /**
   * A correlated subquery the decorrelator left in place. For each outer row, `bindings` write
   * outer expressions into parameter slots and `inner` runs. Output: the outer columns plus one:
   * - `scalar`: inner's single column; null when inner is empty; more than one row is the
   *   cardinality error (PostgreSQL's "more than one row returned by a subquery").
   * - `exists`: true iff inner has a row (never null). NOT EXISTS is `not` over it.
   * - `quantified`: `test cmp ANY|ALL (inner)` with SQL's three-valued result. ANY: true if some
   *   comparison is true; else null if some comparison is null (a null test value with a non-empty
   *   inner, or a null inner value); else false; an empty inner gives false. ALL: false if some
   *   comparison is false; else null if some is null; else true; an empty inner gives true.
   *   `x IN (q)` is `= ANY`; `x NOT IN (q)` is `<> ALL`. Comparison uses `collation`.
   * - `memoize`: lowering sets it only when the inner subplan has no volatile function, sequence
   *   call or other observable side effect; then inner runs once per distinct binding tuple
   *   (bindings compared by equality keys, null-safe). Otherwise inner runs once per outer row, in
   *   outer order: how many times a volatile expression is evaluated is observable.
   */
  | (RelBase & {
      readonly op: "apply";
      readonly mode: "scalar" | "exists" | "quantified";
      readonly outer: Rel;
      readonly inner: Rel;
      readonly bindings: ReadonlyArray<{ readonly slot: number; readonly expr: ScalarExpr }>;
      readonly quantified: {
        readonly test: ScalarExpr;
        readonly cmp: "=" | "<>" | "<" | "<=" | ">" | ">=";
        readonly quantifier: "any" | "all";
        readonly collation: Collation;
      } | null;
      readonly memoize: boolean;
    })
  /**
   * What `modify`'s expressions read. "Table row" means every column of
   * the table in catalog order (access/catalog.ts `TableDef.columns`), complete.
   * - `onConflict.assignments` and `onConflict.where`: the existing (conflicting) table row, then
   *   the proposed row (PostgreSQL's EXCLUDED), so column `i` is existing and `n + i` proposed.
   *   Assignments are evaluated in list order, each once per row, and assignment `j` may also
   *   read column `2n + i` for `i < j`: the value assignment `i` produced. Lowering recomputes a
   *   stored generated column from those values, so a volatile assigned expression is evaluated
   *   once. Snapshotted parameter/passthrough values follow
   *   all assignment slots at `2n + assignments.length`.
   * - `returning`: the affected table row (new values for insert, update and upsert; old values
   *   for delete), then the input's passthrough columns (`passthrough`, below).
   * - `merge` actions: see `MergeAction`.
   */
  | (RelBase & {
      readonly op: "modify";
      /**
       * `truncate` (TRUNCATE): removes every row of the table, statement-atomic; the input is an
       * empty `values` the executor never reads, and there is no RETURNING. Lowering refuses a
       * table another table's foreign key references (PostgreSQL's 0A000 without CASCADE).
       */
      readonly kind: "insert" | "update" | "delete" | "upsert" | "merge" | "truncate";
      readonly tableId: number;
      /**
       * Rows to write (insert/upsert): every table column in catalog order, then any
       * passthrough columns (including snapshotted RETURNING parameters). Defaults and
       * generated columns filled, each of exactly its column's type. Update: the row locator,
       * then one column per `assigned` column, in that order. Delete: the row locator. Merge: see
       * `merge`. For update, delete and merge, the last `passthrough` input columns follow (values
       * RETURNING reads that are not table columns, such as UPDATE … FROM's source columns).
       */
      readonly input: Rel;
      /** Trailing input columns that only RETURNING reads (additive; absent is 0). */
      readonly passthrough?: number;
      /** UPDATE/DELETE input carries the complete pre-statement row after assigned values,
       * before passthrough. It supplies RETURNING without fetching a locator after mutation. */
      readonly oldRow?: boolean;
      /** Generated placeholders are filled by the statement-bound row-rule scope, before checks. */
      readonly deferGenerated?: boolean;
      readonly usesRules?: boolean;
      /**
       * UPDATE: the catalog column ids the statement assigns, in input order after the locator
       * (access/ `TableWriteOptions.assigned`). Empty for insert, upsert and delete.
       */
      readonly assigned: readonly number[];
      /**
       * A second update or delete of the same row in this statement: `"error"` raises PostgreSQL's
       * cardinality violation, SQLSTATE 21000 (MERGE, ON CONFLICT DO UPDATE; `db.update()` reports
       * it as its own `TypeError`); `"first"` keeps the
       * first and skips the repeat (UPDATE … FROM, DELETE … USING, as PostgreSQL does).
       * (access/ `TableWriteOptions.onRepeat`.)
       */
      readonly onRepeat: "error" | "first";
      /** Lowering proves a single-table scan/probe emits each original target at most once. */
      readonly uniqueTargets?: boolean;
      readonly onConflict: {
        /**
         * The unique indexes a proposed row conflicts on, tried in order (access/
         * `TableWriter.conflicts`); empty means every unique index (a bare ON CONFLICT DO
         * NOTHING). `indexId` is kept and equals `arbiters[0]`, or −1 when
         * `arbiters` is empty.
         */
        readonly arbiters: readonly number[];
        readonly indexId: number;
        readonly action: "nothing" | "update";
        readonly assignments: ReadonlyArray<{ readonly column: number; readonly expr: ScalarExpr }>;
        readonly where: ScalarExpr | null;
      } | null;
      readonly returning: readonly ScalarExpr[] | null;
      /** TRUNCATE … RESTART IDENTITY: reset owned sequences to their start value (additive). */
      readonly restartIdentity?: boolean;
      /**
       * A DELETE of every row: no WHERE, no USING, no RETURNING (additive). Execution may then
       * drop the table's storage in one step where nothing needs the rows one at a time
       * (exec/modify-truncate.ts `clearTable`); the input still names them for when it may not.
       */
      readonly everyRow?: boolean;
      /** Present iff `kind` is `"merge"`. */
      readonly merge?: MergeSpec;
    });

/**
 * MERGE. The modify input is the source LEFT JOIN target on the match
 * condition: the source columns, then the target's row locator (null when no target row
 * matched), then the target row's columns in catalog order (null-extended), then passthrough
 * columns. For each input row the first action whose `when` matches (a locator present for
 * `matched`) and whose `condition` is true (null `condition` is true) runs; a row no action
 * takes is skipped. A target row matched by two source rows is SQLSTATE 21000 (`onRepeat:
 * "error"`). Conditions and values read the input columns.
 */
export interface MergeSpec {
  /** Number of leading source columns; the locator is input column `sourceColumns`. */
  readonly sourceColumns: number;
  readonly actions: readonly MergeAction[];
}

export type MergeAction =
  | {
      readonly when: "matched";
      readonly condition: ScalarExpr | null;
      /** Update: assigned table column ids and their values (assignment-cast to the columns). */
      readonly action:
        | {
            readonly kind: "update";
            readonly assigned: readonly number[];
            readonly values: readonly ScalarExpr[];
          }
        | { readonly kind: "delete" }
        | { readonly kind: "nothing" };
    }
  | {
      readonly when: "notMatched";
      readonly condition: ScalarExpr | null;
      /** Insert: one value per table column in catalog order (defaults filled), or nothing. */
      readonly action:
        | { readonly kind: "insert"; readonly values: readonly ScalarExpr[] }
        | { readonly kind: "nothing" };
    };

export interface PhysicalPlan {
  readonly root: Rel;
  /** Validated per execution even when no row reaches an FTS expression. */
  readonly ftsQueries?: readonly ScalarExpr[];
  /** Execution-owned raw text copies: FTS must not search a coerced numeric parameter. */
  readonly ftsParameters?: ReadonlyArray<{ readonly source: number; readonly slot: number }>;
  /** SQL locking intent excludes access-route shortcuts; it does not implement row locks. */
  readonly hasRowLocking?: boolean;
  /** Visible output: names and types, in order. */
  readonly columns: readonly OutputColumn[];
  /** Type of every parameter slot: user placeholders first, then lowering's own slots. */
  readonly parameters: readonly PhysicalType[];
  /** How many leading slots are the statement's `$n` placeholders. */
  readonly placeholderCount: number;
  /** Slot of the statement clock (CURRENT_TIMESTAMP and friends), or null. */
  readonly clockSlot: number | null;
  /**
   * Uncorrelated scalar subqueries, each filling one slot on the first read of that slot, once
   * per query (see the module comment). An init plan may read the slots of others.
   */
  readonly initPlans: ReadonlyArray<{ readonly slot: number; readonly plan: Rel }>;
  /**
   * Plans several operators of the statement would each compute (lower/shared-rows.ts). The first
   * operator that names `slot` and runs computes `plan` once, and all of them read its rows.
   * Absent when there are none. `slot` is no value: no expression reads it. Keeping the rows takes
   * at least `leastBytes`, an estimate from statistics: 0 when nothing is known.
   *
   * With `attempt`, one operator names `slot`, a page, and `plan` computes the page from only the
   * first rows of its outer side (lower/page-first.ts). Its rows are that page if there are as many
   * as `limit` allows, or if operator `outer` of `plan` gave fewer rows than `outerLimit`: then
   * there are no others. Otherwise they are not kept, and the operator runs.
   */
  readonly sharedPlans?: ReadonlyArray<{
    readonly slot: number;
    readonly plan: Rel;
    readonly leastBytes: number;
    readonly attempt?: PageAttempt;
  }>;
  /**
   * CTEs that call a volatile function and are read more than once (lower/shared-ctes.ts). The
   * first `cteScan` of `slot` that runs has `plan` computed to its end, once for the statement,
   * and every `cteScan` of the slot reads those rows: never computed again, whatever they take.
   * Absent when there are none. `slot` is no value: no expression reads it. The plan of a CTE may
   * read others, but not itself.
   */
  readonly ctePlans?: ReadonlyArray<{ readonly slot: number; readonly plan: Rel }>;
  /** Catalog version the plan was lowered against; a mismatch means re-lower. */
  readonly catalogVersion: number;
  /**
   * Volatile functions or sequence calls anywhere in the plan: never cached by result, never
   * reordered, and every `apply` over a volatile inner has `memoize: false`.
   */
  readonly volatile: boolean;
}
