/**
 * General-purpose relational-algebra rewrites over the typed lowering IR:
 *
 * 1. **Redundant `DISTINCT` / `Aggregate(aggs=[])` elimination under `semi`/`anti`/`mark` joins.**
 *    A `semi`, `anti`, or `mark` join with no `residual` and no `filter` depends only on the *set*
 *    of build-side key tuples (including NULLs), never their multiplicity. Any `distinct` or
 *    `aggregate(groupBy.length > 0, groupingSets = null, aggregates = [])` directly beneath pure
 *    column-passthrough projections on the build side is unwrapped, remapping `rightKeys`.
 *
 * 2. **Dead aggregate pruning.**
 *    When a `project` (through zero or more pure column-passthrough projections) consumes an
 *    `aggregate` without referencing one or more of its aggregate outputs, pure non-throwing
 *    unused aggregates are removed and consumer column references are remapped. Grouping keys are
 *    never removed, and ungrouped scalar aggregates (`groupBy.length === 0`) always keep at least
 *    one aggregate to preserve empty-input 1-row semantics.
 *
 * 3. **Uniqueness & Functional Dependency (FD) propagation + aggregate pushdown across unique
 *    inner joins.**
 *    Computes provable unique key sets (`uniqueKeys` for non-null tuples, `strictUniqueKeys`
 *    under `IS NOT DISTINCT FROM`) and FDs (`lhs -> rhs`) bottom-up from catalog primary keys,
 *    unique indexes, projections, aggregates, and inner joins. Iteratively pushes an `aggregate`
 *    (with `groupBy.length > 0`, `groupingSets === null`, pure non-throwing aggregates reading
 *    only one side `F`) beneath an unfiltered unique-key `inner` join `F ⋈ D` whenever every
 *    join key of `F` is functionally determined by the grouping keys (including via join-key
 *    equivalences `K_D <-> K_F`).
 *
 * ## Soundness & Plan-Shape Laws
 * - **Zero multiplicity:** `K_D` must cover a provable unique key of `D`, with `nullSafe[i] === false`
 *   and `samePhysicalType(K_F[i], K_D[i])`, `residual === null`, and `(filter ?? null) === null`.
 * - **Error & volatility preservation:** Pushed aggregates and pruned dead aggregates must be pure
 *   and non-throwing (no volatile/sequence calls, no lazy `initPlan` slots, no division/casts/
 *   potentially-overflowing arithmetic; `sum`/`avg` pushdown restricted to `float64`, alongside
 *   `count_star`, `count`, `min`, `max`). A float total itself can overflow, for a group that the
 *   join drops: it keeps that error, which is raised above the join (float-totals.ts).
 * - **Star & EXISTS preservation:** Never alters `EXISTS` subtrees needed by
 *   `directExistsPreventsSimplify`, never alters `keyLookup` point-read shapes, and skips
 *   aggregate pushdown on `starDictionaryShape` candidates (all-text keys & groups).
 */
import { mint } from "../../engine/minted-names.js";
import type { CatalogView } from "../access/catalog.js";
import { VOLATILE_OR_SEQUENCE_FUNCTIONS } from "../ir/functions.js";
import type { AggregateCall, OutputColumn, Rel, ScalarExpr } from "../ir/ir.js";
import { samePhysicalType, type PhysicalType } from "../types.js";
import { groupDistinctArguments } from "./distinct-aggregates.js";
import { keepOverflow } from "./float-totals.js";
import { integerLiteralValue } from "./literals.js";
import { column, columnsIn, mapColumns, substitute } from "./plan.js";
import { conjunctsOf } from "./tree.js";

type JoinRel = Extract<Rel, { op: "join" }>;
type AggregateRel = Extract<Rel, { op: "aggregate" }>;
type ProjectRel = Extract<Rel, { op: "project" }>;

/** Functions that never throw on any valid typed input (assuming non-throwing args). */
const NON_THROWING_CALL_FNS: ReadonlySet<string> = new Set(["coalesce", "nullif"]);

/**
 * Whether SQL equality (`=` / `IS NOT DISTINCT FROM`) on `type` implies bit-for-bit
 * indistinguishable values under every pure expression.
 *
 * Types with equal-but-distinguishable representations MUST return `false`:
 * - `float32` / `float64`: `0.0 = -0.0`, yet `CAST(x AS text)` gives `'0'` vs `'-0'`.
 * - `decimal`: `1.0 = 1.00`, yet `CAST(x AS text)` gives `'1.0'` vs `'1.00'`.
 * - `interval`: `INTERVAL '1 day' = INTERVAL '24 hours'`, yet `EXTRACT(DAY FROM x)` differs.
 * - `json` / `array` / `locator`: raw/composite/internal representations may carry non-canonical detail.
 */
export function hasCanonicalEquality(type: PhysicalType): boolean {
  switch (type.kind) {
    case "bool":
    case "int32":
    case "int64":
    case "date":
    case "time":
    case "timestamp":
    case "text":
    case "bytes":
    case "uuid":
    case "enum":
      return true;
    case "float32":
    case "float64":
    case "decimal":
    case "interval":
    case "json":
    case "array":
    case "locator":
      return false;
  }
}

interface FunctionalDep {
  /** Non-empty determinant column indices. */
  readonly lhs: readonly number[];
  /** Dependent column indices. */
  readonly rhs: readonly number[];
}

interface RelFacts {
  /**
   * Output column sets unique among rows where every key column is NOT NULL.
   * Guarantees at-most-1 match in an inner join with `nullSafe[i] === false`.
   */
  readonly uniqueKeys: ReadonlyArray<readonly number[]>;
  /**
   * Output column sets unique across all rows under `IS NOT DISTINCT FROM`
   * (no duplicate NULL tuples either: PK, NOT-NULL UNIQUE, `aggregate.groupBy`, `distinct`).
   */
  readonly strictUniqueKeys: ReadonlyArray<readonly number[]>;
  /** Functional dependencies `lhs -> rhs` under `IS NOT DISTINCT FROM`. */
  readonly fds: readonly FunctionalDep[];
  /** Output columns that hold a `row_number()`: 1 or more, and never NULL. */
  readonly rowNumbers?: readonly number[];
  /** Whether this subtree contains any row-filtering predicate / limit / range / lookup. */
  readonly hasFilter: boolean;
}

const EMPTY_FACTS: RelFacts = {
  uniqueKeys: [],
  strictUniqueKeys: [],
  fds: [],
  hasFilter: true,
};

export function isPureNonVolatileExpr(expr: ScalarExpr, initSlots: ReadonlySet<number>): boolean {
  switch (expr.op) {
    case "column":
    case "literal":
      return true;
    case "param":
      return !initSlots.has(expr.slot);
    case "cast":
      return isPureNonVolatileExpr(expr.input, initSlots);
    case "not":
    case "isNull":
      return isPureNonVolatileExpr(expr.arg, initSlots);
    case "compare":
    case "distinctFrom":
      return (
        isPureNonVolatileExpr(expr.left, initSlots) && isPureNonVolatileExpr(expr.right, initSlots)
      );
    case "like":
      return (
        isPureNonVolatileExpr(expr.arg, initSlots) && isPureNonVolatileExpr(expr.pattern, initSlots)
      );
    case "and":
    case "or":
      return expr.args.every((arg) => isPureNonVolatileExpr(arg, initSlots));
    case "call":
      return (
        !VOLATILE_OR_SEQUENCE_FUNCTIONS.has(expr.fn) &&
        expr.args.every((arg) => isPureNonVolatileExpr(arg, initSlots))
      );
    case "case":
      return (
        expr.branches.every(
          (b) =>
            isPureNonVolatileExpr(b.when, initSlots) && isPureNonVolatileExpr(b.then, initSlots),
        ) &&
        (expr.otherwise === null || isPureNonVolatileExpr(expr.otherwise, initSlots))
      );
    case "inList":
      return (
        isPureNonVolatileExpr(expr.arg, initSlots) &&
        expr.list.every((item) => isPureNonVolatileExpr(item, initSlots))
      );
  }
}

/**
 * Conservative proof that evaluating `expr` on any row cannot raise a SQL runtime error
 * (no division, arithmetic overflow, cast failure, regex/JSON/date_trunc error, volatile call,
 * or lazy `initPlan` evaluation).
 */
export function isNonThrowingPureExpr(expr: ScalarExpr, initSlots: ReadonlySet<number>): boolean {
  switch (expr.op) {
    case "column":
    case "literal":
      return true;
    case "param":
      return !initSlots.has(expr.slot);
    case "not":
    case "isNull":
      return isNonThrowingPureExpr(expr.arg, initSlots);
    case "compare":
    case "distinctFrom":
      return (
        isNonThrowingPureExpr(expr.left, initSlots) && isNonThrowingPureExpr(expr.right, initSlots)
      );
    case "and":
    case "or":
      return expr.args.every((arg) => isNonThrowingPureExpr(arg, initSlots));
    case "case":
      return (
        expr.branches.every(
          (b) =>
            isNonThrowingPureExpr(b.when, initSlots) && isNonThrowingPureExpr(b.then, initSlots),
        ) &&
        (expr.otherwise === null || isNonThrowingPureExpr(expr.otherwise, initSlots))
      );
    case "inList":
      return (
        isNonThrowingPureExpr(expr.arg, initSlots) &&
        expr.list.every((item) => isNonThrowingPureExpr(item, initSlots))
      );
    case "call":
      return (
        NON_THROWING_CALL_FNS.has(expr.fn) &&
        expr.args.every((arg) => isNonThrowingPureExpr(arg, initSlots))
      );
    case "cast":
    case "like":
      return false;
  }
}

function isPureColumnProject(node: Rel): node is ProjectRel {
  return node.op === "project" && node.exprs.every((e) => e.op === "column");
}

function isExistsMarkRight(node: JoinRel): boolean {
  return (
    node.kind === "mark" &&
    node.residual === null &&
    node.right.op === "project" &&
    node.right.exprs.length === 1 &&
    node.right.exprs[0]?.op === "literal"
  );
}

/**
 * Mirrors `exec/star-shape.ts` eligibility without importing `exec/` (respecting next/ layer rules)
 * so aggregate pushdown never disturbs `starDictionaryShape` plans.
 */
function isStarDictionaryCandidate(rel: AggregateRel): boolean {
  if (
    rel.groupingSets !== null ||
    rel.groupBy.length === 0 ||
    rel.groupBy.length > 8 ||
    !rel.aggregates.every(
      (a) =>
        !a.distinct &&
        a.overflow === undefined &&
        a.filter === null &&
        a.orderBy.length === 0 &&
        ((a.fn === "count_star" && a.args.length === 0) ||
          ((a.fn === "sum" || a.fn === "avg" || a.fn === "min" || a.fn === "max") &&
            a.args.length === 1 &&
            a.args[0]?.op === "column" &&
            a.args[0].type.kind === "float64")),
    )
  ) {
    return false;
  }
  for (const idx of rel.groupBy) {
    if (rel.input.output[idx]?.type.kind !== "text") return false;
  }
  let joins = 0;
  let scans = 0;
  const visit = (node: Rel): boolean => {
    if (node.op === "scan") {
      if (node.emitLocator || node.runtimeFilters.length !== 0) return false;
      scans += 1;
      return true;
    }
    if (node.op === "project") {
      return node.exprs.every((e) => e.op === "column") && visit(node.input);
    }
    if (node.op === "join") {
      if (
        node.kind !== "inner" ||
        node.algorithm !== "hash" ||
        node.residual !== null ||
        (node.filter ?? null) !== null ||
        node.nullSafe.some(Boolean) ||
        node.leftKeys.length === 0 ||
        node.leftKeys.length !== node.rightKeys.length
      ) {
        return false;
      }
      for (let i = 0; i < node.leftKeys.length; i += 1) {
        const l = node.leftKeys[i];
        const r = node.rightKeys[i];
        if (l?.op !== "column" || r?.op !== "column") return false;
        if (l.type.kind !== "text" || r.type.kind !== "text") return false;
      }
      joins += 1;
      return visit(node.left) && visit(node.right);
    }
    return false;
  };
  return visit(rel.input) && joins >= 1 && joins <= 8 && scans === joins + 1;
}

/** Substitutes `column(i)` in `expr` with `subst[i]`. Returns `null` on out-of-bounds index. */
function substituteExpr(expr: ScalarExpr, subst: readonly ScalarExpr[]): ScalarExpr | null {
  switch (expr.op) {
    case "column":
      return subst[expr.index] ?? null;
    case "literal":
    case "param":
      return expr;
    case "cast": {
      const input = substituteExpr(expr.input, subst);
      return input === null ? null : { ...expr, input };
    }
    case "not":
    case "isNull": {
      const arg = substituteExpr(expr.arg, subst);
      return arg === null ? null : { ...expr, arg };
    }
    case "compare":
    case "distinctFrom": {
      const left = substituteExpr(expr.left, subst);
      const right = substituteExpr(expr.right, subst);
      return left === null || right === null ? null : { ...expr, left, right };
    }
    case "like": {
      const arg = substituteExpr(expr.arg, subst);
      const pattern = substituteExpr(expr.pattern, subst);
      return arg === null || pattern === null ? null : { ...expr, arg, pattern };
    }
    case "and":
    case "or": {
      const args: ScalarExpr[] = [];
      for (const a of expr.args) {
        const mapped = substituteExpr(a, subst);
        if (mapped === null) return null;
        args.push(mapped);
      }
      return { ...expr, args };
    }
    case "call": {
      const args: ScalarExpr[] = [];
      for (const a of expr.args) {
        const mapped = substituteExpr(a, subst);
        if (mapped === null) return null;
        args.push(mapped);
      }
      return { ...expr, args };
    }
    case "case": {
      const branches: Array<{ readonly when: ScalarExpr; readonly then: ScalarExpr }> = [];
      for (const b of expr.branches) {
        const when = substituteExpr(b.when, subst);
        const then = substituteExpr(b.then, subst);
        if (when === null || then === null) return null;
        branches.push({ when, then });
      }
      let otherwise: ScalarExpr | null = null;
      if (expr.otherwise !== null) {
        otherwise = substituteExpr(expr.otherwise, subst);
        if (otherwise === null) return null;
      }
      return { ...expr, branches, otherwise };
    }
    case "inList": {
      const arg = substituteExpr(expr.arg, subst);
      if (arg === null) return null;
      const list: ScalarExpr[] = [];
      for (const item of expr.list) {
        const mapped = substituteExpr(item, subst);
        if (mapped === null) return null;
        list.push(mapped);
      }
      return { ...expr, arg, list };
    }
  }
}

function coversAnyKey(
  candidate: ReadonlySet<number>,
  keys: ReadonlyArray<readonly number[]>,
): boolean {
  for (const key of keys) {
    if (key.length === 0) continue;
    let covered = true;
    for (const col of key) {
      if (!candidate.has(col)) {
        covered = false;
        break;
      }
    }
    if (covered) return true;
  }
  return false;
}

/**
 * Whether `rel` holds at most one row matching each row of the other side of a join: its key
 * columns in `pairs` cover a unique key of `rel`. A key compared by IS NOT DISTINCT FROM needs a key
 * that is unique counting NULL as a value.
 */
export function atMostOneMatch(
  rel: Rel,
  pairs: ReadonlyArray<{ readonly right: ScalarExpr; readonly nullSafe: boolean }>,
  catalog: CatalogView,
  initSlots: ReadonlySet<number>,
): boolean {
  const facts = analyzeFacts(rel, catalog, initSlots, new WeakMap());
  const columnsOf = (keys: typeof pairs): Set<number> =>
    new Set(keys.flatMap(({ right }) => (right.op === "column" ? [right.index] : [])));
  return (
    coversAnyKey(columnsOf(pairs), facts.strictUniqueKeys) ||
    coversAnyKey(columnsOf(pairs.filter(({ nullSafe }) => !nullSafe)), facts.uniqueKeys)
  );
}

function fdClosure(seed: ReadonlySet<number>, fds: readonly FunctionalDep[]): Set<number> {
  const closed = new Set<number>(seed);
  let changed = true;
  while (changed) {
    changed = false;
    for (const fd of fds) {
      if (fd.lhs.length === 0) continue;
      let holds = true;
      for (const col of fd.lhs) {
        if (!closed.has(col)) {
          holds = false;
          break;
        }
      }
      if (!holds) continue;
      for (const col of fd.rhs) {
        if (!closed.has(col)) {
          closed.add(col);
          changed = true;
        }
      }
    }
  }
  return closed;
}

function tableScanFacts(
  tableId: number,
  scanColumns: readonly number[],
  outputLen: number,
  hasFilter: boolean,
  catalog: CatalogView,
): RelFacts {
  const table = catalog.table(tableId);
  if (table === undefined) return { uniqueKeys: [], strictUniqueKeys: [], fds: [], hasFilter };

  const colPositions = new Map<number, number[]>();
  for (let outIdx = 0; outIdx < scanColumns.length; outIdx += 1) {
    const cid = scanColumns[outIdx];
    if (cid === undefined) continue;
    let list = colPositions.get(cid);
    if (list === undefined) {
      list = [];
      colPositions.set(cid, list);
    }
    list.push(outIdx);
  }

  const colById = new Map(table.columns.map((c) => [c.id, c]));
  const allCols = Array.from({ length: outputLen }, (_, i) => i);
  const uniqueKeys: number[][] = [];
  const strictUniqueKeys: number[][] = [];
  const fds: FunctionalDep[] = [];

  // Duplicate projected copies of the same table column are pairwise equivalent.
  for (const positions of colPositions.values()) {
    if (positions.length > 1) {
      const first = positions[0];
      if (first !== undefined) {
        fds.push({ lhs: [first], rhs: positions.slice(1) });
        for (let i = 1; i < positions.length; i += 1) {
          const p = positions[i];
          if (p !== undefined) fds.push({ lhs: [p], rhs: [first] });
        }
      }
    }
  }

  for (const index of table.indexes) {
    if (!index.unique || index.invalid === true || index.columnIds.length === 0) continue;
    const keyCols: number[] = [];
    let allPresent = true;
    let allNotNull = true;
    for (const cid of index.columnIds) {
      const pos = colPositions.get(cid)?.[0];
      if (pos === undefined) {
        allPresent = false;
        break;
      }
      keyCols.push(pos);
      const colDef = colById.get(cid);
      if (colDef === undefined || colDef.nullable) {
        allNotNull = false;
      }
    }
    if (!allPresent) continue;
    uniqueKeys.push(keyCols);
    if (allNotNull) {
      strictUniqueKeys.push(keyCols);
      fds.push({ lhs: keyCols, rhs: allCols });
    }
  }

  return { uniqueKeys, strictUniqueKeys, fds, hasFilter };
}

/** Which of `rowNumbers` are 1 in every row that satisfies `predicate`. */
function firstRowsOnly(predicate: ScalarExpr, rowNumbers: readonly number[]): Set<number> {
  const first = new Set<number>();
  for (const expr of conjunctsOf(predicate)) {
    if (expr.op !== "compare" || expr.left.op !== "column") continue;
    if (!rowNumbers.includes(expr.left.index)) continue;
    const bound = integerLiteralValue(expr.right);
    if (bound === (expr.cmp === "<" ? 2n : expr.cmp === "<=" || expr.cmp === "=" ? 1n : null))
      first.add(expr.left.index);
  }
  return first;
}

/**
 * Bottom-up uniqueness and functional-dependency analysis over `Rel`.
 * Memoized by `Rel` object identity per optimization pass.
 */
function analyzeFacts(
  node: Rel,
  catalog: CatalogView,
  initSlots: ReadonlySet<number>,
  cache: WeakMap<Rel, RelFacts>,
): RelFacts {
  const cached = cache.get(node);
  if (cached !== undefined) return cached;

  const result = computeFacts(node, catalog, initSlots, cache);
  cache.set(node, result);
  return result;
}

function computeFacts(
  node: Rel,
  catalog: CatalogView,
  initSlots: ReadonlySet<number>,
  cache: WeakMap<Rel, RelFacts>,
): RelFacts {
  switch (node.op) {
    case "scan":
      return tableScanFacts(
        node.tableId,
        node.columns,
        node.output.length,
        node.filter !== null || node.runtimeFilters.length > 0,
        catalog,
      );
    case "keyLookup":
    case "indexRange":
      return tableScanFacts(node.tableId, node.columns, node.output.length, true, catalog);
    case "filter": {
      const inner = analyzeFacts(node.input, catalog, initSlots, cache);
      const first = firstRowsOnly(node.predicate, inner.rowNumbers ?? []);
      const without = (keys: RelFacts["uniqueKeys"]) =>
        first.size === 0 ? keys : keys.map((key) => key.filter((index) => !first.has(index)));
      return {
        ...inner,
        uniqueKeys: without(inner.uniqueKeys),
        strictUniqueKeys: without(inner.strictUniqueKeys),
        hasFilter: true,
      };
    }
    case "window": {
      // Every input row, its columns first. A partition numbers its rows apart.
      const inner = analyzeFacts(node.input, catalog, initSlots, cache);
      const width = node.input.output.length;
      const rowNumbers = node.functions.flatMap(({ fn }, at) =>
        fn === "row_number" ? [width + at] : [],
      );
      const numbered = rowNumbers.map((index) => [...node.partitionBy, index]);
      return {
        ...inner,
        uniqueKeys: [...inner.uniqueKeys, ...numbered],
        strictUniqueKeys: [...inner.strictUniqueKeys, ...numbered],
        rowNumbers: [...(inner.rowNumbers ?? []), ...rowNumbers],
      };
    }
    case "limit": {
      const inner = analyzeFacts(node.input, catalog, initSlots, cache);
      return { ...inner, hasFilter: true };
    }
    case "sort": {
      const inner = analyzeFacts(node.input, catalog, initSlots, cache);
      return {
        ...inner,
        hasFilter: inner.hasFilter || node.limit !== null || node.offset !== null,
      };
    }
    case "distinct": {
      const inner = analyzeFacts(node.input, catalog, initSlots, cache);
      const allCols = Array.from({ length: node.output.length }, (_, i) => i);
      return {
        uniqueKeys: [...inner.uniqueKeys, allCols],
        strictUniqueKeys: [...inner.strictUniqueKeys, allCols],
        fds: inner.fds,
        rowNumbers: inner.rowNumbers ?? [],
        hasFilter: inner.hasFilter,
      };
    }
    case "aggregate": {
      const inner = analyzeFacts(node.input, catalog, initSlots, cache);
      if (node.groupingSets !== null) {
        return { uniqueKeys: [], strictUniqueKeys: [], fds: [], hasFilter: inner.hasFilter };
      }
      if (node.groupBy.length === 0) {
        return { uniqueKeys: [], strictUniqueKeys: [], fds: [], hasFilter: inner.hasFilter };
      }
      const gbOut = Array.from({ length: node.groupBy.length }, (_, i) => i);
      const allCols = Array.from({ length: node.output.length }, (_, i) => i);
      return {
        uniqueKeys: [gbOut],
        strictUniqueKeys: [gbOut],
        fds: [{ lhs: gbOut, rhs: allCols }],
        hasFilter: inner.hasFilter,
      };
    }
    case "project": {
      const inner = analyzeFacts(node.input, catalog, initSlots, cache);
      const inToOut = new Map<number, number[]>();
      for (let outIdx = 0; outIdx < node.exprs.length; outIdx += 1) {
        const expr = node.exprs[outIdx];
        if (expr?.op === "column") {
          let list = inToOut.get(expr.index);
          if (list === undefined) {
            list = [];
            inToOut.set(expr.index, list);
          }
          list.push(outIdx);
        }
      }

      const mapKey = (key: readonly number[]): number[] | null => {
        const mapped: number[] = [];
        for (const inCol of key) {
          const outCol = inToOut.get(inCol)?.[0];
          if (outCol === undefined) return null;
          mapped.push(outCol);
        }
        return mapped;
      };

      const uniqueKeys: number[][] = [];
      for (const uk of inner.uniqueKeys) {
        const mapped = mapKey(uk);
        if (mapped !== null) uniqueKeys.push(mapped);
      }

      const strictUniqueKeys: number[][] = [];
      for (const suk of inner.strictUniqueKeys) {
        const mapped = mapKey(suk);
        if (mapped !== null) strictUniqueKeys.push(mapped);
      }

      const fds: FunctionalDep[] = [];
      // Identical copies of the same input column determine each other.
      for (const positions of inToOut.values()) {
        if (positions.length > 1) {
          const first = positions[0];
          if (first !== undefined) {
            fds.push({ lhs: [first], rhs: positions.slice(1) });
            for (let i = 1; i < positions.length; i += 1) {
              const p = positions[i];
              if (p !== undefined) fds.push({ lhs: [p], rhs: [first] });
            }
          }
        }
      }

      // Surviving input FDs map directly onto projected bare columns.
      for (const fd of inner.fds) {
        const mappedLhs = mapKey(fd.lhs);
        if (mappedLhs === null) continue;
        const mappedRhs: number[] = [];
        for (const inCol of fd.rhs) {
          const outs = inToOut.get(inCol);
          if (outs !== undefined) {
            for (const o of outs) mappedRhs.push(o);
          }
        }
        if (mappedRhs.length > 0) fds.push({ lhs: mappedLhs, rhs: mappedRhs });
      }

      // Pure deterministic computed expressions are determined by their input dependencies
      // and by any surviving strict unique key of `input` (e.g., `cohorts.cohort_month`).
      const pureComputedCols: number[] = [];
      for (let outIdx = 0; outIdx < node.exprs.length; outIdx += 1) {
        const expr = node.exprs[outIdx];
        if (expr === undefined || expr.op === "column") continue;
        if (!isPureNonVolatileExpr(expr, initSlots)) continue;
        pureComputedCols.push(outIdx);
        const deps = new Set<number>();
        columnsIn(expr, deps);
        if (deps.size > 0) {
          let canonical = true;
          for (const dep of deps) {
            const depCol = node.input.output[dep];
            if (depCol === undefined || !hasCanonicalEquality(depCol.type)) {
              canonical = false;
              break;
            }
          }
          if (canonical) {
            const mappedDeps = mapKey([...deps]);
            if (mappedDeps !== null) fds.push({ lhs: mappedDeps, rhs: [outIdx] });
          }
        }
      }
      if (pureComputedCols.length > 0) {
        for (const suk of strictUniqueKeys) {
          fds.push({ lhs: suk, rhs: pureComputedCols });
        }
      }

      const rowNumbers = (inner.rowNumbers ?? []).flatMap((index) => inToOut.get(index) ?? []);
      return { uniqueKeys, strictUniqueKeys, fds, rowNumbers, hasFilter: inner.hasFilter };
    }
    case "join": {
      const left = analyzeFacts(node.left, catalog, initSlots, cache);
      const right = analyzeFacts(node.right, catalog, initSlots, cache);
      const lw = node.left.output.length;
      const rw = node.right.output.length;

      if (node.kind === "semi" || node.kind === "anti" || node.kind === "mark") {
        return {
          uniqueKeys: left.uniqueKeys,
          strictUniqueKeys: left.strictUniqueKeys,
          fds: left.fds,
          hasFilter: left.hasFilter || node.kind !== "mark",
        };
      }

      const equiPairs: Array<{ readonly l: number; readonly r: number }> = [];
      if (node.leftKeys.length === node.rightKeys.length) {
        for (let i = 0; i < node.leftKeys.length; i += 1) {
          const lk = node.leftKeys[i];
          const rk = node.rightKeys[i];
          if (
            lk?.op === "column" &&
            rk?.op === "column" &&
            node.nullSafe[i] === false &&
            samePhysicalType(lk.type, rk.type)
          ) {
            equiPairs.push({ l: lk.index, r: rk.index });
          }
        }
      }
      const leftKeySet = new Set(equiPairs.map((p) => p.l));
      const rightKeySet = new Set(equiPairs.map((p) => p.r));
      const rightKeyUnique = coversAnyKey(rightKeySet, right.uniqueKeys);
      const leftKeyUnique = coversAnyKey(leftKeySet, left.uniqueKeys);

      if (node.kind === "left") {
        return {
          uniqueKeys: rightKeyUnique ? left.uniqueKeys : [],
          strictUniqueKeys: rightKeyUnique ? left.strictUniqueKeys : [],
          fds: left.fds,
          hasFilter: left.hasFilter,
        };
      }

      if (node.kind === "inner") {
        const shift = (cols: readonly number[]): number[] => cols.map((c) => lw + c);
        const uniqueKeys: Array<readonly number[]> = [];
        const strictUniqueKeys: Array<readonly number[]> = [];
        if (rightKeyUnique) {
          for (const uk of left.uniqueKeys) uniqueKeys.push(uk);
          for (const suk of left.strictUniqueKeys) strictUniqueKeys.push(suk);
        }
        if (leftKeyUnique) {
          for (const uk of right.uniqueKeys) uniqueKeys.push(shift(uk));
          for (const suk of right.strictUniqueKeys) strictUniqueKeys.push(shift(suk));
        }

        const fds: FunctionalDep[] = [...left.fds];
        for (const fd of right.fds) {
          fds.push({ lhs: shift(fd.lhs), rhs: shift(fd.rhs) });
        }
        // Surviving inner-join rows satisfy `L[l] = R[r]` (both non-null, identical types).
        for (const pair of equiPairs) {
          fds.push({ lhs: [pair.l], rhs: [lw + pair.r] });
          fds.push({ lhs: [lw + pair.r], rhs: [pair.l] });
        }
        // Because `nullSafe === false`, any matched row has non-null join keys; when those keys
        // cover a unique key of `R` (or `L`), they functionally determine all columns of `R` (`L`).
        if (rightKeyUnique) {
          const allRight = Array.from({ length: rw }, (_, i) => lw + i);
          const rkShifted = [...rightKeySet].map((c) => lw + c);
          if (rkShifted.length > 0) fds.push({ lhs: rkShifted, rhs: allRight });
        }
        if (leftKeyUnique) {
          const allLeft = Array.from({ length: lw }, (_, i) => i);
          const lkList = [...leftKeySet];
          if (lkList.length > 0) fds.push({ lhs: lkList, rhs: allLeft });
        }

        return {
          uniqueKeys,
          strictUniqueKeys,
          fds,
          hasFilter:
            left.hasFilter ||
            right.hasFilter ||
            node.residual !== null ||
            (node.filter ?? null) !== null,
        };
      }

      return EMPTY_FACTS;
    }
    default:
      return EMPTY_FACTS;
  }
}

// ---------------------------------------------------------------------------
// Rewrite 3: Redundant DISTINCT / Aggregate(aggs=[]) under semi / anti / mark
// ---------------------------------------------------------------------------

/**
 * Unwraps any `distinct` or `aggregate(aggs=[], groupingSets=null, groupBy.length>0)` beneath pure
 * column-passthrough projects on the build side of a `semi`, `anti`, or `mark` join with no
 * `residual` and no `filter`.
 */
function eliminateSemiAntiMarkDistinct(
  join: JoinRel,
  nextId: () => number,
  initSlots: ReadonlySet<number>,
): JoinRel {
  if (
    (join.kind !== "semi" && join.kind !== "anti" && join.kind !== "mark") ||
    join.residual !== null ||
    (join.filter ?? null) !== null ||
    isExistsMarkRight(join) ||
    !join.rightKeys.every((k) => isPureNonVolatileExpr(k, initSlots))
  ) {
    return join;
  }

  let currentRight = join.right;
  let currentRightKeys = join.rightKeys;
  let changed = false;

  for (;;) {
    // Walk through zero or more pure column-passthrough projections.
    let colMap = Array.from({ length: currentRight.output.length }, (_, i) => i);
    let cur: Rel = currentRight;
    let mapValid = true;
    while (isPureColumnProject(cur)) {
      const nextMap: number[] = [];
      for (const idx of colMap) {
        const expr = cur.exprs[idx];
        if (expr?.op !== "column") {
          mapValid = false;
          break;
        }
        nextMap.push(expr.index);
      }
      if (!mapValid) break;
      colMap = nextMap;
      cur = cur.input;
    }
    if (!mapValid) break;

    let unwrappedInput: Rel | null = null;
    let finalMap: number[] | null = null;

    if (cur.op === "distinct") {
      unwrappedInput = cur.input;
      finalMap = colMap;
    } else if (
      cur.op === "aggregate" &&
      cur.aggregates.length === 0 &&
      cur.groupingSets === null &&
      cur.groupBy.length > 0
    ) {
      const mapped: number[] = [];
      let ok = true;
      for (const idx of colMap) {
        const src = cur.groupBy[idx];
        if (src === undefined) {
          ok = false;
          break;
        }
        mapped.push(src);
      }
      if (ok) {
        unwrappedInput = cur.input;
        finalMap = mapped;
      }
    }

    if (unwrappedInput === null || finalMap === null) break;

    // Remap every rightKey expression to reference `unwrappedInput` directly.
    const remappedKeys: ScalarExpr[] = [];
    let keysValid = true;
    for (const k of currentRightKeys) {
      const refCols = new Set<number>();
      columnsIn(k, refCols);
      for (const idx of refCols) {
        const target = finalMap[idx];
        if (target === undefined || target >= unwrappedInput.output.length) {
          keysValid = false;
          break;
        }
      }
      if (!keysValid) break;
      remappedKeys.push(mapColumns(k, (idx) => finalMap[idx] ?? idx));
    }
    if (!keysValid) break;

    // Keep the hash-join build `ColumnStore` narrow: if `unwrappedInput` carries unreferenced
    // columns, insert a minimal column-trim project over only the referenced key columns.
    const used = new Set<number>();
    for (const k of remappedKeys) columnsIn(k, used);
    if (used.size > 0 && used.size < unwrappedInput.output.length) {
      const kept = [...used].sort((a, b) => a - b);
      const compact = new Map<number, number>(kept.map((orig, pos) => [orig, pos]));
      const trimExprs: ScalarExpr[] = [];
      const trimOut: OutputColumn[] = [];
      for (const orig of kept) {
        const col = unwrappedInput.output[orig];
        if (col === undefined) {
          keysValid = false;
          break;
        }
        trimExprs.push(column(orig, col.type));
        trimOut.push(col);
      }
      if (!keysValid) break;
      currentRight = {
        op: "project",
        id: nextId(),
        input: unwrappedInput,
        exprs: trimExprs,
        output: trimOut,
      };
      currentRightKeys = remappedKeys.map((k) => mapColumns(k, (idx) => compact.get(idx) ?? idx));
    } else {
      currentRight = unwrappedInput;
      currentRightKeys = remappedKeys;
    }
    changed = true;
  }

  return changed ? { ...join, right: currentRight, rightKeys: currentRightKeys } : join;
}

// ---------------------------------------------------------------------------
// Rewrite 2: Dead Aggregate Pruning
// ---------------------------------------------------------------------------

/** Checks whether an aggregate call is pure and non-throwing given resolved input expressions. */
function isSafeAggregateCall(
  agg: AggregateCall,
  resolve: (expr: ScalarExpr) => ScalarExpr | null,
  initSlots: ReadonlySet<number>,
  allowBoolAggs: boolean,
): boolean {
  if (agg.filter !== null) {
    const resolvedFilter = resolve(agg.filter);
    if (resolvedFilter === null || !isNonThrowingPureExpr(resolvedFilter, initSlots)) return false;
  }
  for (const key of agg.orderBy) {
    const resolvedKey = resolve(key.expr);
    if (resolvedKey === null || !isNonThrowingPureExpr(resolvedKey, initSlots)) return false;
  }
  switch (agg.fn) {
    case "count_star":
      return agg.args.length === 0;
    case "count":
    case "min":
    case "max": {
      if (agg.args.length !== 1) return false;
      const arg = agg.args[0];
      if (arg === undefined) return false;
      const resolved = resolve(arg);
      return resolved !== null && isNonThrowingPureExpr(resolved, initSlots);
    }
    case "bool_and":
    case "bool_or": {
      if (!allowBoolAggs || agg.args.length !== 1) return false;
      const arg = agg.args[0];
      if (arg === undefined) return false;
      const resolved = resolve(arg);
      return resolved !== null && isNonThrowingPureExpr(resolved, initSlots);
    }
    case "sum":
    case "avg": {
      if (agg.args.length !== 1) return false;
      const arg = agg.args[0];
      if (arg === undefined) return false;
      const resolved = resolve(arg);
      return (
        resolved !== null &&
        resolved.type.kind === "float64" &&
        isNonThrowingPureExpr(resolved, initSlots)
      );
    }
    default:
      return false;
  }
}

/**
 * When `project` (possibly through pure column-passthrough projections) reads an `aggregate`
 * without referencing some of its pure non-throwing aggregate outputs, prunes those dead
 * aggregates and remaps the consumer projection.
 */
function pruneDeadAggregates(
  project: ProjectRel,
  initSlots: ReadonlySet<number>,
  preserveExistsRoot: boolean,
): ProjectRel {
  if (preserveExistsRoot) return project;

  // Walk downward through zero or more pure column-passthrough projections to locate `aggregate`.
  let colMap = Array.from({ length: project.input.output.length }, (_, i) => i);
  let cur: Rel = project.input;
  while (isPureColumnProject(cur)) {
    const nextMap: number[] = [];
    for (const idx of colMap) {
      const expr = cur.exprs[idx];
      if (expr?.op !== "column") return project;
      nextMap.push(expr.index);
    }
    colMap = nextMap;
    cur = cur.input;
  }
  if (cur.op !== "aggregate" || cur.aggregates.length === 0 || cur.groupingSets !== null) {
    return project;
  }

  const agg = cur;
  const usedInProject = new Set<number>();
  for (const expr of project.exprs) columnsIn(expr, usedInProject);

  const usedOnAgg = new Set<number>();
  for (const idx of usedInProject) {
    const mapped = colMap[idx];
    if (mapped === undefined) return project;
    usedOnAgg.add(mapped);
  }

  const resolveInAggInput = (expr: ScalarExpr): ScalarExpr | null => {
    if (agg.input.op === "project") {
      return substituteExpr(expr, agg.input.exprs);
    }
    return expr;
  };

  const groupCount = agg.groupBy.length;
  const keepAgg: boolean[] = [];
  let prunedCount = 0;
  let keptCount = 0;
  for (let j = 0; j < agg.aggregates.length; j += 1) {
    const call = agg.aggregates[j];
    const outIdx = groupCount + j;
    if (call === undefined) return project;
    if (usedOnAgg.has(outIdx)) {
      keepAgg.push(true);
      keptCount += 1;
    } else if (isSafeAggregateCall(call, resolveInAggInput, initSlots, true)) {
      keepAgg.push(false);
      prunedCount += 1;
    } else {
      keepAgg.push(true);
      keptCount += 1;
    }
  }

  if (prunedCount === 0) return project;

  // For ungrouped scalar aggregates (`groupBy.length === 0`), keep at least one aggregate so
  // empty-input 1-row semantics are preserved identically.
  if (groupCount === 0 && keptCount === 0) {
    keepAgg[0] = true;
    prunedCount -= 1;
    if (prunedCount === 0) return project;
  }

  const newAggs: AggregateCall[] = [];
  const newAggOutput: OutputColumn[] = agg.output.slice(0, groupCount);
  const aggRemap = new Map<number, number>();
  for (let i = 0; i < groupCount; i += 1) aggRemap.set(i, i);
  for (let j = 0; j < agg.aggregates.length; j += 1) {
    if (!keepAgg[j]) continue;
    const call = agg.aggregates[j];
    const outCol = agg.output[groupCount + j];
    if (call === undefined || outCol === undefined) return project;
    aggRemap.set(groupCount + j, groupCount + newAggs.length);
    newAggs.push(call);
    newAggOutput.push(outCol);
  }

  // If `agg.input` is a `project`, also trim now-unreferenced pure non-throwing columns from it.
  let newAggInput = agg.input;
  let newGroupBy = agg.groupBy;
  let finalAggs = newAggs;
  if (newAggInput.op === "project") {
    const neededInputCols = new Set<number>(newGroupBy);
    for (const call of finalAggs) {
      for (const a of call.args) columnsIn(a, neededInputCols);
      if (call.filter !== null) columnsIn(call.filter, neededInputCols);
      for (const k of call.orderBy) columnsIn(k.expr, neededInputCols);
    }
    const keptIn: number[] = [];
    let trimmed = false;
    for (let i = 0; i < newAggInput.exprs.length; i += 1) {
      const expr = newAggInput.exprs[i];
      if (expr === undefined) return project;
      if (neededInputCols.has(i) || !isNonThrowingPureExpr(expr, initSlots)) {
        keptIn.push(i);
      } else {
        trimmed = true;
      }
    }
    if (trimmed && keptIn.length > 0) {
      const inRemap = new Map<number, number>(keptIn.map((orig, pos) => [orig, pos]));
      const remapIn = (idx: number): number => inRemap.get(idx) ?? idx;
      const trimmedExprs: ScalarExpr[] = [];
      const trimmedOutput: OutputColumn[] = [];
      for (const orig of keptIn) {
        const e = newAggInput.exprs[orig];
        const o = newAggInput.output[orig];
        if (e === undefined || o === undefined) return project;
        trimmedExprs.push(e);
        trimmedOutput.push(o);
      }
      newAggInput = {
        ...newAggInput,
        exprs: trimmedExprs,
        output: trimmedOutput,
      };
      newGroupBy = newGroupBy.map(remapIn);
      finalAggs = finalAggs.map((call) => ({
        ...call,
        args: call.args.map((a) => mapColumns(a, remapIn)),
        filter: call.filter === null ? null : mapColumns(call.filter, remapIn),
        orderBy: call.orderBy.map((k) => ({ ...k, expr: mapColumns(k.expr, remapIn) })),
      }));
    }
  }

  const prunedAgg: AggregateRel = {
    ...agg,
    input: newAggInput,
    groupBy: newGroupBy,
    aggregates: finalAggs,
    output: newAggOutput,
  };

  for (const idx of usedInProject) {
    const aggIdx = colMap[idx];
    if (aggIdx === undefined || !aggRemap.has(aggIdx)) return project;
  }
  const remappedProjectExprs = project.exprs.map((expr) =>
    mapColumns(expr, (idx) => aggRemap.get(colMap[idx] ?? -1) ?? idx),
  );

  return {
    ...project,
    input: prunedAgg,
    exprs: remappedProjectExprs,
  };
}

// ---------------------------------------------------------------------------
// Rewrite 1: Uniqueness & FD Aggregate Pushdown Across Unique Inner Joins
// ---------------------------------------------------------------------------

interface JoinAggregateView {
  readonly join: JoinRel;
  /** Expression for each column of `agg.input`, written in terms of `join`'s output columns. */
  readonly resolvedInputExprs: readonly ScalarExpr[];
}

/**
 * Peels zero or more `project` nodes between `agg` and an inner `join`, resolving each column of
 * `agg.input` into an expression over `join`'s output columns.
 *
 * Requires at most one non-column `project` (the pre-aggregation projection) over zero or more
 * pure column-passthrough projections so no expression is ever duplicated.
 */
function peelToInnerJoin(agg: AggregateRel): JoinAggregateView | null {
  const projects: ProjectRel[] = [];
  let cur: Rel = agg.input;
  while (cur.op === "project") {
    projects.push(cur);
    cur = cur.input;
  }
  if (cur.op !== "join") return null;

  // Every project except possibly the topmost (`projects[0]`) must be bare column passthroughs
  // so composing them onto `join` never duplicates computed subexpressions.
  for (let i = 1; i < projects.length; i += 1) {
    const p = projects[i];
    if (p === undefined || !isPureColumnProject(p)) return null;
  }

  let exprs: ScalarExpr[] = cur.output.map((col, idx) => column(idx, col.type));
  for (let i = projects.length - 1; i >= 0; i -= 1) {
    const p = projects[i];
    if (p === undefined) return null;
    const next: ScalarExpr[] = [];
    for (const e of p.exprs) {
      const sub = substituteExpr(e, exprs);
      if (sub === null) return null;
      next.push(sub);
    }
    exprs = next;
  }
  return { join: cur, resolvedInputExprs: exprs };
}

function classifyColumns(
  expr: ScalarExpr,
  fStart: number,
  fEnd: number,
  dStart: number,
  dEnd: number,
): "fact" | "dim" | "const" | "mixed" {
  const cols = new Set<number>();
  columnsIn(expr, cols);
  if (cols.size === 0) return "const";
  let hasFact = false;
  let hasDim = false;
  for (const c of cols) {
    if (c >= fStart && c < fEnd) hasFact = true;
    else if (c >= dStart && c < dEnd) hasDim = true;
    else return "mixed";
  }
  if (hasFact && hasDim) return "mixed";
  return hasFact ? "fact" : "dim";
}

function tryPushSide(
  agg: AggregateRel,
  join: JoinRel,
  resolvedInputExprs: readonly ScalarExpr[],
  aggSide: "left" | "right",
  catalog: CatalogView,
  nextId: () => number,
  initSlots: ReadonlySet<number>,
  factsCache: WeakMap<Rel, RelFacts>,
): Rel | null {
  const lw = join.left.output.length;
  const factRel = aggSide === "left" ? join.left : join.right;
  const dimRel = aggSide === "left" ? join.right : join.left;
  const fStart = aggSide === "left" ? 0 : lw;
  const fEnd = fStart + factRel.output.length;
  const dStart = aggSide === "left" ? lw : 0;
  const dEnd = dStart + dimRel.output.length;

  const factKeyCols: number[] = [];
  const dimKeyCols: number[] = [];
  for (let i = 0; i < join.leftKeys.length; i += 1) {
    const lk = join.leftKeys[i];
    const rk = join.rightKeys[i];
    if (
      lk?.op !== "column" ||
      rk?.op !== "column" ||
      join.nullSafe[i] !== false ||
      !samePhysicalType(lk.type, rk.type)
    ) {
      return null;
    }
    if (aggSide === "left") {
      factKeyCols.push(lk.index);
      dimKeyCols.push(rk.index);
    } else {
      factKeyCols.push(rk.index);
      dimKeyCols.push(lk.index);
    }
  }

  // Soundness rule #3: `K_D` must cover a provable unique key of `D`.
  const dimFacts = analyzeFacts(dimRel, catalog, initSlots, factsCache);
  if (!coversAnyKey(new Set(dimKeyCols), dimFacts.uniqueKeys)) return null;

  // Cost guard: never push down when the unique dimension `D` is filtered.
  if (dimFacts.hasFilter) return null;

  const resolve = (expr: ScalarExpr): ScalarExpr | null => substituteExpr(expr, resolvedInputExprs);

  // Soundness rule #4: every aggregate must be pure, non-throwing, and read ONLY columns of `F`.
  const resolvedAggCalls: Array<{
    readonly orig: AggregateCall;
    readonly args: readonly ScalarExpr[];
    readonly filter: ScalarExpr | null;
    readonly orderBy: ReadonlyArray<{
      readonly expr: ScalarExpr;
      readonly direction: "asc" | "desc";
      readonly nulls: "first" | "last";
      readonly collation: string | null;
    }>;
  }> = [];

  for (const call of agg.aggregates) {
    if (!isSafeAggregateCall(call, resolve, initSlots, false)) return null;
    const rArgs: ScalarExpr[] = [];
    for (const a of call.args) {
      const ra = resolve(a);
      if (ra === null) return null;
      const side = classifyColumns(ra, fStart, fEnd, dStart, dEnd);
      if (side !== "fact" && side !== "const") return null;
      rArgs.push(ra);
    }
    let rFilter: ScalarExpr | null = null;
    if (call.filter !== null) {
      rFilter = resolve(call.filter);
      if (rFilter === null) return null;
      const side = classifyColumns(rFilter, fStart, fEnd, dStart, dEnd);
      if (side !== "fact" && side !== "const") return null;
    }
    const rOrderBy: Array<{
      readonly expr: ScalarExpr;
      readonly direction: "asc" | "desc";
      readonly nulls: "first" | "last";
      readonly collation: string | null;
    }> = [];
    for (const key of call.orderBy) {
      const rk = resolve(key.expr);
      if (rk === null) return null;
      const side = classifyColumns(rk, fStart, fEnd, dStart, dEnd);
      if (side !== "fact" && side !== "const") return null;
      rOrderBy.push({ ...key, expr: rk });
    }
    resolvedAggCalls.push({ orig: call, args: rArgs, filter: rFilter, orderBy: rOrderBy });
  }

  // Classify every original `groupBy` expression into pure-`F` or pure-`D`/const.
  // Also collect `knownFactCols` (fact columns directly grouped + fact join keys equated to
  // directly-grouped dimension join keys).
  const dimKeyToFactKeys = new Map<number, number[]>();
  for (let i = 0; i < dimKeyCols.length; i += 1) {
    const dk = dimKeyCols[i];
    const fk = factKeyCols[i];
    if (dk === undefined || fk === undefined) return null;
    let list = dimKeyToFactKeys.get(dk);
    if (list === undefined) {
      list = [];
      dimKeyToFactKeys.set(dk, list);
    }
    list.push(fk);
  }

  const knownFactCols = new Set<number>();
  const groupEntries: Array<
    | { readonly side: "fact"; readonly expr: ScalarExpr; readonly origOut: OutputColumn }
    | { readonly side: "dim"; readonly expr: ScalarExpr; readonly origOut: OutputColumn }
  > = [];

  for (let gPos = 0; gPos < agg.groupBy.length; gPos += 1) {
    const gInIdx = agg.groupBy[gPos];
    const origOut = agg.output[gPos];
    if (gInIdx === undefined || origOut === undefined) return null;
    const gExpr = resolvedInputExprs[gInIdx];
    if (gExpr === undefined || !isPureNonVolatileExpr(gExpr, initSlots)) return null;
    const cls = classifyColumns(gExpr, fStart, fEnd, dStart, dEnd);
    if (cls === "mixed") return null;

    if (cls === "fact") {
      // Evaluating a fact-side grouping expression before the join must not throw on unmatched rows.
      if (!isNonThrowingPureExpr(gExpr, initSlots)) return null;
      if (gExpr.op === "column") knownFactCols.add(gExpr.index - fStart);
      groupEntries.push({ side: "fact", expr: gExpr, origOut });
    } else {
      // `dim` or `const`: evaluated in the post-join projection (only on matched rows!).
      if (gExpr.op === "column") {
        const dCol = gExpr.index - dStart;
        const equivFactKeys = dimKeyToFactKeys.get(dCol);
        if (equivFactKeys !== undefined) {
          for (const fk of equivFactKeys) knownFactCols.add(fk);
        }
      }
      groupEntries.push({ side: "dim", expr: gExpr, origOut });
    }
  }

  // Soundness rule #5 (generalized FD grouping theorem):
  // Every `K_F[i]` must be in the FD closure of `knownFactCols` on `F`.
  const factFacts = analyzeFacts(factRel, catalog, initSlots, factsCache);
  const closure = fdClosure(knownFactCols, factFacts.fds);
  for (const fk of factKeyCols) {
    if (!closure.has(fk)) return null;
  }

  // Build the pushed pre-aggregate `project` and `aggregate` over `F`.
  const shiftToFact = (expr: ScalarExpr): ScalarExpr => mapColumns(expr, (idx) => idx - fStart);

  const pushedPreExprs: ScalarExpr[] = [];
  const pushedPreOutput: OutputColumn[] = [];
  const factBareColSlot = new Map<number, number>();
  const origGroupFactSlot = new Map<number, number>();

  for (let gPos = 0; gPos < groupEntries.length; gPos += 1) {
    const entry = groupEntries[gPos];
    if (entry?.side !== "fact") continue;
    const shifted = shiftToFact(entry.expr);
    if (shifted.op === "column") {
      const existing = factBareColSlot.get(shifted.index);
      if (existing !== undefined) {
        origGroupFactSlot.set(gPos, existing);
        continue;
      }
      const slot = pushedPreExprs.length;
      pushedPreExprs.push(shifted);
      pushedPreOutput.push(entry.origOut);
      factBareColSlot.set(shifted.index, slot);
      origGroupFactSlot.set(gPos, slot);
    } else {
      const slot = pushedPreExprs.length;
      pushedPreExprs.push(shifted);
      pushedPreOutput.push(entry.origOut);
      origGroupFactSlot.set(gPos, slot);
    }
  }

  // Ensure every join key `K_F[i]` is present in the pushed `groupBy` (adds FD-determined keys
  // like `c.region_id` in `q9` without changing grouping cardinality).
  const pushedJoinKeySlots: number[] = [];
  for (const fk of factKeyCols) {
    const existing = factBareColSlot.get(fk);
    if (existing !== undefined) {
      pushedJoinKeySlots.push(existing);
      continue;
    }
    const colInfo = factRel.output[fk];
    if (colInfo === undefined) return null;
    const slot = pushedPreExprs.length;
    pushedPreExprs.push(column(fk, colInfo.type));
    pushedPreOutput.push(colInfo);
    factBareColSlot.set(fk, slot);
    pushedJoinKeySlots.push(slot);
  }

  const numPushedGroups = pushedPreExprs.length;

  const pushArg = (expr: ScalarExpr): ScalarExpr => {
    const shifted = shiftToFact(expr);
    const slot = pushedPreExprs.length;
    pushedPreExprs.push(shifted);
    pushedPreOutput.push({
      name: mint("argument", slot),
      type: shifted.type,
      nullable: true,
    });
    return column(slot, shifted.type);
  };

  const pushedAggCalls: AggregateCall[] = resolvedAggCalls.map((item) => ({
    ...item.orig,
    args: item.args.map(pushArg),
    filter: item.filter === null ? null : pushArg(item.filter),
    orderBy: item.orderBy.map((k) => ({ ...k, expr: pushArg(k.expr) })),
  }));

  const pushedPreProj: ProjectRel = {
    op: "project",
    id: nextId(),
    input: factRel,
    exprs: pushedPreExprs,
    output: pushedPreOutput,
  };

  const pushedAggOutput: OutputColumn[] = [
    ...pushedPreOutput.slice(0, numPushedGroups),
    ...agg.output.slice(agg.groupBy.length),
  ];

  const pushedAgg: AggregateRel = {
    op: "aggregate",
    id: nextId(),
    input: pushedPreProj,
    groupBy: Array.from({ length: numPushedGroups }, (_, i) => i),
    groupingSets: null,
    aggregates: pushedAggCalls,
    output: pushedAggOutput,
  };

  // Iteratively push `pushedAgg` further down (handles multi-level chains like `q9`: regions -> customers).
  const recursiveFact = tryPushAggregate(pushedAgg, catalog, nextId, initSlots, factsCache);

  // If the recursive push produced a pure column-passthrough `project` directly over an inner
  // `join`, unwrap it so `newJoin` sits directly over the inner `join`, preserving `exec/plan.ts`
  // `joinOutputDemand` propagation across stacked joins!
  let joinFactChild: Rel = recursiveFact;
  let factSlotMap: (slot: number) => number = (slot) => slot;
  if (isPureColumnProject(recursiveFact) && recursiveFact.input.op === "join") {
    const directMap: number[] = [];
    let ok = true;
    for (const e of recursiveFact.exprs) {
      if (e.op !== "column") {
        ok = false;
        break;
      }
      directMap.push(e.index);
    }
    if (ok) {
      joinFactChild = recursiveFact.input;
      factSlotMap = (slot) => directMap[slot] ?? slot;
    }
  }

  const newFactJoinKeys: ScalarExpr[] = [];
  for (const slot of pushedJoinKeySlots) {
    const mapped = factSlotMap(slot);
    const colInfo = joinFactChild.output[mapped];
    if (colInfo === undefined) return null;
    newFactJoinKeys.push(column(mapped, colInfo.type));
  }

  const newJoin: JoinRel =
    aggSide === "left"
      ? {
          op: "join",
          id: join.id,
          kind: "inner",
          algorithm: join.algorithm,
          left: joinFactChild,
          right: dimRel,
          leftKeys: newFactJoinKeys,
          rightKeys: join.rightKeys,
          nullSafe: join.nullSafe,
          ...(join.skipEmptyProbe === true ? { skipEmptyProbe: true as const } : {}),
          residual: null,
          publishes: [],
          output: [...joinFactChild.output, ...dimRel.output],
        }
      : {
          op: "join",
          id: join.id,
          kind: "inner",
          algorithm: join.algorithm,
          left: dimRel,
          right: joinFactChild,
          leftKeys: join.leftKeys,
          rightKeys: newFactJoinKeys,
          nullSafe: join.nullSafe,
          ...(join.skipEmptyProbe === true ? { skipEmptyProbe: true as const } : {}),
          residual: null,
          publishes: [],
          output: [...dimRel.output, ...joinFactChild.output],
        };

  const factOutOff = aggSide === "left" ? 0 : dimRel.output.length;
  const dimOutOff = aggSide === "left" ? joinFactChild.output.length : 0;

  // Reconstruct `agg`'s exact original output schema above `newJoin`.
  const postExprs: ScalarExpr[] = [];
  for (let gPos = 0; gPos < groupEntries.length; gPos += 1) {
    const entry = groupEntries[gPos];
    if (entry === undefined) return null;
    if (entry.side === "fact") {
      const slot = origGroupFactSlot.get(gPos);
      if (slot === undefined) return null;
      const mapped = factOutOff + factSlotMap(slot);
      postExprs.push(column(mapped, entry.origOut.type));
    } else {
      postExprs.push(mapColumns(entry.expr, (idx) => dimOutOff + (idx - dStart)));
    }
  }
  for (let aPos = 0; aPos < agg.aggregates.length; aPos += 1) {
    const origOut = agg.output[agg.groupBy.length + aPos];
    if (origOut === undefined) return null;
    const mapped = factOutOff + factSlotMap(numPushedGroups + aPos);
    postExprs.push(column(mapped, origOut.type));
  }

  return {
    op: "project",
    id: nextId(),
    input: newJoin,
    exprs: postExprs,
    output: agg.output,
  };
}

function tryPushAggregate(
  agg: AggregateRel,
  catalog: CatalogView,
  nextId: () => number,
  initSlots: ReadonlySet<number>,
  factsCache: WeakMap<Rel, RelFacts>,
): Rel {
  if (agg.groupingSets !== null || agg.groupBy.length === 0 || agg.aggregates.length === 0) {
    return agg;
  }

  const peeled = peelToInnerJoin(agg);
  if (peeled === null) return agg;
  const { join, resolvedInputExprs } = peeled;

  if (
    join.kind !== "inner" ||
    join.residual !== null ||
    (join.filter ?? null) !== null ||
    join.publishes.length !== 0 ||
    join.leftKeys.length === 0 ||
    join.leftKeys.length !== join.rightKeys.length
  ) {
    return agg;
  }

  // Try pushing into `left` (unique `right` — the common build-on-right star/snowflake case),
  // then symmetrically into `right` (unique `left`).
  const pushedLeft = tryPushSide(
    agg,
    join,
    resolvedInputExprs,
    "left",
    catalog,
    nextId,
    initSlots,
    factsCache,
  );
  if (pushedLeft !== null) return pushedLeft;

  const pushedRight = tryPushSide(
    agg,
    join,
    resolvedInputExprs,
    "right",
    catalog,
    nextId,
    initSlots,
    factsCache,
  );
  if (pushedRight !== null) return pushedRight;

  return agg;
}

/**
 * Collapses a `project` over a freshly-rewritten pure column-passthrough `project` directly above
 * a `join`, ensuring `exec/plan.ts` `joinOutputDemand` sees only the columns actually consumed.
 */
function collapseOverJoinProject(project: ProjectRel, childRewritten: boolean): ProjectRel {
  if (!childRewritten) return project;
  let cur: Rel = project.input;
  const layers: ProjectRel[] = [];
  while (isPureColumnProject(cur)) {
    layers.push(cur);
    cur = cur.input;
  }
  if (layers.length === 0 || cur.op !== "join") return project;

  let colMap = Array.from({ length: project.input.output.length }, (_, i) => i);
  for (const layer of layers) {
    const next: number[] = [];
    for (const idx of colMap) {
      const e = layer.exprs[idx];
      if (e?.op !== "column") return project;
      next.push(e.index);
    }
    colMap = next;
  }

  const used = new Set<number>();
  for (const e of project.exprs) columnsIn(e, used);
  for (const idx of used) {
    if (colMap[idx] === undefined) return project;
  }
  const exprs = project.exprs.map((e) => mapColumns(e, (idx) => colMap[idx] ?? idx));
  return { ...project, input: cur, exprs };
}

// ---------------------------------------------------------------------------
// Entry Point
// ---------------------------------------------------------------------------

/**
 * Runs dead aggregate pruning, semi/anti/mark `DISTINCT` elimination, and uniqueness/FD aggregate
 * pushdown across a lowered `Rel` tree.
 *
 * Returns the original `Rel` reference unchanged whenever no rewrite applies.
 */
export function optimizePlannerRewrites(
  rel: Rel,
  catalog: CatalogView,
  nextId: () => number,
  initSlots: ReadonlySet<number>,
  preserveExistsRoot = false,
): Rel {
  const factsCache = new WeakMap<Rel, RelFacts>();

  const walk = (node: Rel, preserveExists: boolean): Rel => {
    switch (node.op) {
      case "project": {
        const nextPreserve =
          preserveExists &&
          (node.hiddenTrim === true ||
            node.input.op === "aggregate" ||
            node.input.op === "window" ||
            node.input.op === "distinct" ||
            (node.input.op === "filter" && node.input.input.op === "aggregate"));
        // 1. Prune dead aggregates BEFORE pushing down so an unused aggregate (like COUNT(*) in
        //    q8 or an unused aggregate reading RHS) never blocks pushdown or wastes work.
        const pruned = pruneDeadAggregates(node, initSlots, preserveExists);
        const input = walk(pruned.input, nextPreserve);
        const updated: ProjectRel = input === pruned.input ? pruned : { ...pruned, input };
        // 2. If a child rewrite placed a pure column-passthrough project over a join, collapse
        //    directly onto the join so `joinOutputDemand` prunes unused join columns.
        const childRewritten = input !== pruned.input || pruned !== node;
        if (!preserveExists && childRewritten) {
          return collapseOverJoinProject(updated, true);
        }
        return updated;
      }
      case "aggregate": {
        const input = walk(node.input, false);
        const updated: AggregateRel = input === node.input ? node : { ...node, input };
        if (preserveExists) return updated;
        if (!isStarDictionaryCandidate(updated)) {
          const kept = keepOverflow(updated);
          const agg = kept?.agg ?? updated;
          const pushed = tryPushAggregate(agg, catalog, nextId, initSlots, factsCache);
          if (pushed.op === "project")
            return kept === null
              ? pushed
              : {
                  ...pushed,
                  exprs: kept.exprs.map((expr) => substitute(expr, pushed.exprs)),
                  output: updated.output,
                };
        }
        return groupDistinctArguments(updated, nextId);
      }
      case "join": {
        const left = walk(node.left, false);
        let right: Rel;
        if (isExistsMarkRight(node) && node.right.op === "project") {
          const inner = walk(node.right.input, true);
          right = inner === node.right.input ? node.right : { ...node.right, input: inner };
        } else {
          right = walk(node.right, false);
        }
        const updated: JoinRel =
          left === node.left && right === node.right ? node : { ...node, left, right };
        if (preserveExists) return updated;
        return eliminateSemiAntiMarkDistinct(updated, nextId, initSlots);
      }
      case "filter": {
        const input = walk(node.input, false);
        return input === node.input ? node : { ...node, input };
      }
      case "limit":
      case "sort":
      case "distinct": {
        const input = walk(node.input, preserveExists);
        return input === node.input ? node : { ...node, input };
      }
      case "fetch":
      case "window":
      case "series":
      case "jsonRows":
      case "fts":
      case "modify": {
        const input = walk(node.input, false);
        return input === node.input ? node : { ...node, input };
      }
      case "setOp": {
        const inputs = node.inputs.map((inp) => walk(inp, false));
        return inputs.some((next, i) => next !== node.inputs[i]) ? { ...node, inputs } : node;
      }
      case "recursive": {
        const base = walk(node.base, false);
        const step = walk(node.step, false);
        return base === node.base && step === node.step ? node : { ...node, base, step };
      }
      case "apply": {
        const outer = walk(node.outer, false);
        const inner = walk(node.inner, node.mode === "exists");
        return outer === node.outer && inner === node.inner ? node : { ...node, outer, inner };
      }
      case "scan":
      case "keyLookup":
      case "indexRange":
      case "input":
      case "values":
      case "workTableScan":
      case "cteScan":
        return node;
    }
  };

  return walk(rel, preserveExistsRoot);
}
