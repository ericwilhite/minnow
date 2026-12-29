/**
 * Live-query skip gate derived from a finished `PhysicalPlan`.
 *
 * Each table reference (`scan`, `keyLookup`, `indexRange`) across `root`, `initPlans`,
 * `ctePlans`, and `sharedPlans` yields the row filter the final plan applies directly to that
 * reference and the catalog column IDs it reads. Unknown shapes, volatile/sequence/clock/FTS
 * queries, and unmatched read tables conservatively fall back to `alwaysRun`.
 */
import type { CatalogView, ColumnDef, TableDef } from "../access/catalog.js";
import { columnsRead } from "../ir/columns-read.js";
import {
  FUNCTIONS,
  LEFT_FOLD,
  VOLATILE_FUNCTIONS,
  VOLATILE_OR_SEQUENCE_FUNCTIONS,
} from "../ir/functions.js";
import type { PhysicalPlan, Rel, ScalarExpr } from "../ir/ir.js";
import { identity } from "../ir/join-range.js";
import { operandsOf } from "../ir/operands.js";
import type { PhysicalType } from "../types.js";

const BOOL: PhysicalType = { kind: "bool" };

const EQUALS_LITERAL: ScalarExpr = {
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

const CLOCK_FUNCTIONS: ReadonlySet<string> = new Set(["clock_timestamp", "timeofday"]);

export type AlwaysRunReason =
  | "volatile"
  | "clock"
  | "fts"
  | "sequence"
  | "unknownFunction"
  | "unknownExpression"
  | "unsupportedOperator"
  | "unknownCte"
  | "locator"
  | "missingSchema"
  | "unmatchedRead";

/**
 * Gate for one base-table reference in the final physical plan.
 *
 * - `readColumns`: sorted unique catalog column IDs read by this reference (output, filter, join,
 *   sort, index key, `scanOnly`, and nullable index columns). Empty when the reference reads no
 *   columns (e.g. `SELECT count(*) FROM t` without a filter).
 * - `filter`: row predicate with every `column.index` remapped to the column's position in
 *   `filterColumns`, preserving evaluation order. `null` means every row passes the filter.
 * - `filterColumns`: catalog column IDs corresponding to `filter`'s input positions; every ID is
 *   also present in `readColumns`.
 * - `filterTypes`: catalog `PhysicalType` for each entry of `filterColumns`.
 */
export interface TableReferenceGate {
  readonly tableId: number;
  readonly readColumns: readonly number[];
  readonly filter: ScalarExpr | null;
  readonly filterColumns: readonly number[];
  readonly filterTypes: readonly PhysicalType[];
}

export type PlanGate =
  | {
      readonly kind: "alwaysRun";
      readonly reason: AlwaysRunReason;
    }
  | {
      readonly kind: "gated";
      /** References per table ID. Every table in `reads` has at least one entry. */
      readonly byTable: ReadonlyMap<number, readonly TableReferenceGate[]>;
      /** Union of `readColumns` per table ID, sorted ascending. */
      readonly columnsByTable: ReadonlyMap<number, readonly number[]>;
      /** Number of subscription-bound placeholder slots (`plan.placeholderCount`). */
      readonly placeholderCount: number;
      /** Types of slots `0 .. placeholderCount - 1`. */
      readonly parameterTypes: readonly PhysicalType[];
    };

function alwaysRun(reason: AlwaysRunReason): PlanGate {
  return { kind: "alwaysRun", reason };
}

function byteCollation(collation: string | null | undefined): boolean {
  return (
    collation === null || collation === undefined || collation === "C" || collation === "default"
  );
}

function isEqLiteral(expr: ScalarExpr): boolean {
  if (
    expr.op !== "literal" ||
    expr.value.validity !== null ||
    expr.type.kind !== "text" ||
    expr.value.data.layout !== "varlen"
  )
    return false;
  const start = expr.value.data.offsets[0] ?? 0;
  const end = expr.value.data.offsets[1] ?? 0;
  return end - start === 1 && expr.value.data.bytes[start] === 0x3d;
}

/** Rejects volatile, sequence, clock, FTS, settings-dependent, and unknown functions/expressions. */
function auditExpr(expr: ScalarExpr): AlwaysRunReason | null {
  switch (expr.op) {
    case "column":
    case "literal":
    case "param":
      return null;
    case "call": {
      if (expr.fn === "fts_match") return "fts";
      if (VOLATILE_FUNCTIONS.has(expr.fn)) return "volatile";
      if (CLOCK_FUNCTIONS.has(expr.fn)) return "clock";
      if (VOLATILE_OR_SEQUENCE_FUNCTIONS.has(expr.fn)) return "sequence";
      if (!(expr.fn in FUNCTIONS) && expr.fn !== LEFT_FOLD) return "unknownFunction";
      for (const arg of expr.args) {
        const reason = auditExpr(arg);
        if (reason !== null) return reason;
      }
      return null;
    }
    case "cast":
      return auditExpr(expr.input);
    case "compare":
    case "distinctFrom":
      return auditExpr(expr.left) ?? auditExpr(expr.right);
    case "and":
    case "or": {
      for (const arg of expr.args) {
        const reason = auditExpr(arg);
        if (reason !== null) return reason;
      }
      return null;
    }
    case "not":
    case "isNull":
      return auditExpr(expr.arg);
    case "case": {
      for (const branch of expr.branches) {
        const reason = auditExpr(branch.when) ?? auditExpr(branch.then);
        if (reason !== null) return reason;
      }
      return expr.otherwise === null ? null : auditExpr(expr.otherwise);
    }
    case "inList": {
      const argReason = auditExpr(expr.arg);
      if (argReason !== null) return argReason;
      for (const item of expr.list) {
        const reason = auditExpr(item);
        if (reason !== null) return reason;
      }
      return null;
    }
    case "like":
      return auditExpr(expr.arg) ?? auditExpr(expr.pattern);
    default: {
      const exhaustive: never = expr;
      void exhaustive;
      return "unknownExpression";
    }
  }
}

function auditExprs(exprs: Iterable<ScalarExpr | null | undefined>): AlwaysRunReason | null {
  for (const expr of exprs) {
    if (expr === null || expr === undefined) continue;
    const reason = auditExpr(expr);
    if (reason !== null) return reason;
  }
  return null;
}

/** Remaps every `column.index` in `expr`; returns null if `map` rejects any index. */
function remapColumns(expr: ScalarExpr, map: (index: number) => number | null): ScalarExpr | null {
  switch (expr.op) {
    case "column": {
      const next = map(expr.index);
      return next === null ? null : { ...expr, index: next };
    }
    case "literal":
    case "param":
      return expr;
    case "cast": {
      const input = remapColumns(expr.input, map);
      return input === null ? null : { ...expr, input };
    }
    case "call":
    case "and":
    case "or": {
      const args: ScalarExpr[] = [];
      for (const arg of expr.args) {
        const next = remapColumns(arg, map);
        if (next === null) return null;
        args.push(next);
      }
      return { ...expr, args };
    }
    case "compare":
    case "distinctFrom": {
      const left = remapColumns(expr.left, map);
      const right = remapColumns(expr.right, map);
      return left === null || right === null ? null : { ...expr, left, right };
    }
    case "not":
    case "isNull": {
      const arg = remapColumns(expr.arg, map);
      return arg === null ? null : { ...expr, arg };
    }
    case "case": {
      const branches: Array<{ readonly when: ScalarExpr; readonly then: ScalarExpr }> = [];
      for (const branch of expr.branches) {
        const when = remapColumns(branch.when, map);
        const then = remapColumns(branch.then, map);
        if (when === null || then === null) return null;
        branches.push({ when, then });
      }
      const otherwise = expr.otherwise === null ? null : remapColumns(expr.otherwise, map);
      if (expr.otherwise !== null && otherwise === null) return null;
      return { ...expr, branches, otherwise };
    }
    case "inList": {
      const arg = remapColumns(expr.arg, map);
      if (arg === null) return null;
      const list: ScalarExpr[] = [];
      for (const item of expr.list) {
        const next = remapColumns(item, map);
        if (next === null) return null;
        list.push(next);
      }
      return { ...expr, arg, list };
    }
    case "like": {
      const arg = remapColumns(expr.arg, map);
      const pattern = remapColumns(expr.pattern, map);
      return arg === null || pattern === null ? null : { ...expr, arg, pattern };
    }
  }
}

function flattenAnd(expr: ScalarExpr, out: ScalarExpr[]): void {
  if (expr.op === "and") {
    for (const arg of expr.args) flattenAnd(arg, out);
  } else {
    out.push(expr);
  }
}

function runtimeParamInfo(
  expr: ScalarExpr,
  placeholderCount: number,
  initSlots: ReadonlySet<number>,
): { hasRuntimeParam: boolean; hasInitSlot: boolean } {
  let hasRuntimeParam = false;
  let hasInitSlot = false;
  const visit = (node: ScalarExpr): void => {
    if (node.op === "param") {
      if (node.slot >= placeholderCount) hasRuntimeParam = true;
      if (initSlots.has(node.slot)) hasInitSlot = true;
      return;
    }
    for (const operand of operandsOf(node)) visit(operand);
  };
  visit(expr);
  return { hasRuntimeParam, hasInitSlot };
}

function safeWideningCast(from: PhysicalType, to: PhysicalType): boolean {
  if (to.kind === "text" && to.maxLength === undefined) return true;
  if (from.kind === "bool" && to.kind === "bool") return true;
  const integer = from.kind === "int32" || from.kind === "int64";
  if (to.kind === "float64") return integer || from.kind === "float32" || from.kind === "float64";
  if (to.kind === "decimal") return integer && to.precision === null;
  if (to.kind === "int64") return integer;
  return to.kind === "int32" && from.kind === "int32" && from.bits <= to.bits;
}

/**
 * Conservative check for whether a dropped runtime-parameter conjunct could throw at execution
 * time. If it could, conjuncts that follow it are dropped too so the gate cannot hide its error.
 */
function canDroppedConjunctThrow(expr: ScalarExpr): boolean {
  switch (expr.op) {
    case "column":
    case "literal":
    case "param":
      return false;
    case "and":
    case "or":
      return expr.args.some(canDroppedConjunctThrow);
    case "not":
    case "isNull":
      return canDroppedConjunctThrow(expr.arg);
    case "distinctFrom":
      return canDroppedConjunctThrow(expr.left) || canDroppedConjunctThrow(expr.right);
    case "compare":
      return (
        !byteCollation(expr.collation) ||
        canDroppedConjunctThrow(expr.left) ||
        canDroppedConjunctThrow(expr.right)
      );
    case "inList":
      return (
        !byteCollation(expr.collation) ||
        canDroppedConjunctThrow(expr.arg) ||
        expr.list.some(canDroppedConjunctThrow)
      );
    case "cast":
      return (
        expr.assignment === true ||
        !safeWideningCast(expr.input.type, expr.type) ||
        canDroppedConjunctThrow(expr.input)
      );
    case "case":
      return (
        expr.branches.some(
          (branch) => canDroppedConjunctThrow(branch.when) || canDroppedConjunctThrow(branch.then),
        ) ||
        (expr.otherwise !== null && canDroppedConjunctThrow(expr.otherwise))
      );
    case "call": {
      if (expr.fn === "coalesce" || expr.fn === "nullif")
        return expr.args.some(canDroppedConjunctThrow);
      if (
        expr.fn === "array_any" &&
        expr.args.length === 3 &&
        expr.args[2] !== undefined &&
        isEqLiteral(expr.args[2])
      )
        return expr.args.some(canDroppedConjunctThrow);
      return true;
    }
    case "like":
      return true;
  }
}

function columnDefById(table: TableDef, columnId: number): ColumnDef | undefined {
  return table.columns.find((candidate) => candidate.id === columnId);
}

function catalogColumnExpr(table: TableDef, columnId: number): ScalarExpr | null {
  const def = columnDefById(table, columnId);
  return def === undefined ? null : { op: "column", index: def.id, type: def.type };
}

function compatibleKeyType(colType: PhysicalType, keyType: PhysicalType): boolean {
  return colType.kind === keyType.kind;
}

function compatibleArrayKeyType(colType: PhysicalType, arrayType: PhysicalType): boolean {
  return arrayType.kind === "array" && arrayType.element.kind === colType.kind;
}

/**
 * Reconstructs the conditions an index access (`keyLookup` or `indexRange`) enforces, with
 * `column.index` set to catalog column IDs, and records every touched index column ID in
 * `readColumns`. Returns `"missingSchema"` if the catalog lacks the table/index/column.
 */
function extractIndexGateConditions(
  rel: Extract<Rel, { op: "keyLookup" | "indexRange" }>,
  table: TableDef,
  readColumns: Set<number>,
): { readonly ok: true; readonly conjuncts: readonly ScalarExpr[] } | { readonly ok: false } {
  const index = table.indexes.find((candidate) => candidate.id === rel.indexId);
  if (index === undefined) return { ok: false };

  // Nullable columns in the index decide index membership (native indexes omit tuples with NULL).
  for (const id of index.columnIds) {
    const def = columnDefById(table, id);
    if (def === undefined) return { ok: false };
    if (def.nullable) readColumns.add(id);
  }

  const colExprAt = (pos: number): ScalarExpr | null => {
    const id = index.columnIds[pos];
    if (id === undefined) return null;
    const expr = catalogColumnExpr(table, id);
    if (expr !== null) readColumns.add(id);
    return expr;
  };

  if (rel.op === "keyLookup") {
    // Mark every probed index column as read before deciding whether a condition is gateable.
    for (const tuple of rel.keys) {
      for (let i = 0; i < tuple.length; i++) {
        if (colExprAt(i) === null) return { ok: false };
      }
    }
    if (rel.arrayKeys !== undefined) {
      const prefixLen = rel.keys[0]?.length ?? 0;
      if (colExprAt(prefixLen) === null) return { ok: false };
    }

    const conjuncts: ScalarExpr[] = [];
    if (rel.arrayKeys !== undefined) {
      // Lowering emits at most one prefix tuple alongside `arrayKeys`.
      if (rel.keys.length > 1) return { ok: true, conjuncts: [] };
      const prefix = rel.keys[0] ?? [];
      for (let i = 0; i < prefix.length; i++) {
        const col = colExprAt(i);
        const key = prefix[i];
        if (col === null || key === undefined) return { ok: false };
        if (!compatibleKeyType(col.type, key.type)) return { ok: true, conjuncts: [] };
        conjuncts.push({
          op: "compare",
          cmp: "=",
          left: col,
          right: key,
          collation: null,
          type: BOOL,
        });
      }
      // `nullArrayReadsAll` is a runtime-filled key slot that reads all rows when NULL.
      if (rel.nullArrayReadsAll !== true) {
        const col = colExprAt(prefix.length);
        if (col === null) return { ok: false };
        if (compatibleArrayKeyType(col.type, rel.arrayKeys.type)) {
          conjuncts.push({
            op: "call",
            fn: "array_any",
            args: [col, rel.arrayKeys, EQUALS_LITERAL],
            type: BOOL,
          });
        }
      }
      return { ok: true, conjuncts };
    }

    if (rel.keys.length === 0) return { ok: true, conjuncts: [] };
    if (rel.keys.length === 1) {
      const tuple = rel.keys[0] ?? [];
      for (let i = 0; i < tuple.length; i++) {
        const col = colExprAt(i);
        const key = tuple[i];
        if (col === null || key === undefined) return { ok: false };
        if (!compatibleKeyType(col.type, key.type)) return { ok: true, conjuncts: [] };
        conjuncts.push({
          op: "compare",
          cmp: "=",
          left: col,
          right: key,
          collation: null,
          type: BOOL,
        });
      }
      return { ok: true, conjuncts };
    }

    // Multiple tuples: common prefix + IN list, or general disjunction of tuple equalities.
    const first = rel.keys[0];
    if (first === undefined || first.length === 0) return { ok: true, conjuncts: [] };
    const sameWidth = rel.keys.every((tuple) => tuple.length === first.length);
    const prefixLen = first.length - 1;
    const sharedPrefix =
      sameWidth &&
      rel.keys.every((tuple) => {
        for (let i = 0; i < prefixLen; i++) {
          const a = first[i];
          const b = tuple[i];
          if (a === undefined || b === undefined || identity(a) !== identity(b)) return false;
        }
        return true;
      });
    if (sharedPrefix) {
      for (let i = 0; i < prefixLen; i++) {
        const col = colExprAt(i);
        const key = first[i];
        if (col === null || key === undefined) return { ok: false };
        if (!compatibleKeyType(col.type, key.type)) return { ok: true, conjuncts: [] };
        conjuncts.push({
          op: "compare",
          cmp: "=",
          left: col,
          right: key,
          collation: null,
          type: BOOL,
        });
      }
      const lastCol = colExprAt(prefixLen);
      if (lastCol === null) return { ok: false };
      const list: ScalarExpr[] = [];
      for (const tuple of rel.keys) {
        const item = tuple[prefixLen];
        if (item === undefined || !compatibleKeyType(lastCol.type, item.type))
          return { ok: true, conjuncts: [] };
        list.push(item);
      }
      conjuncts.push({
        op: "inList",
        negated: false,
        arg: lastCol,
        list,
        collation: null,
        type: BOOL,
      });
      return { ok: true, conjuncts };
    }

    const branches: ScalarExpr[] = [];
    for (const tuple of rel.keys) {
      if (tuple.length === 0) return { ok: true, conjuncts: [] };
      const eqs: ScalarExpr[] = [];
      for (let i = 0; i < tuple.length; i++) {
        const col = colExprAt(i);
        const key = tuple[i];
        if (col === null || key === undefined) return { ok: false };
        if (!compatibleKeyType(col.type, key.type)) return { ok: true, conjuncts: [] };
        eqs.push({ op: "compare", cmp: "=", left: col, right: key, collation: null, type: BOOL });
      }
      const firstEq = eqs[0];
      if (firstEq === undefined) return { ok: true, conjuncts: [] };
      branches.push(eqs.length === 1 ? firstEq : { op: "and", args: eqs, type: BOOL });
    }
    return { ok: true, conjuncts: [{ op: "or", args: branches, type: BOOL }] };
  }

  // `indexRange`
  const lowerKeys = rel.lower?.keys ?? [];
  const upperKeys = rel.upper?.keys ?? [];
  const touchedWidth = Math.max(lowerKeys.length, upperKeys.length, rel.equal ?? 0);
  for (let i = 0; i < touchedWidth; i++) {
    if (colExprAt(i) === null) return { ok: false };
  }

  let equal = rel.equal ?? 0;
  if (rel.equal === undefined) {
    while (equal < lowerKeys.length && equal < upperKeys.length) {
      const lo = lowerKeys[equal];
      const hi = upperKeys[equal];
      if (lo === undefined || hi === undefined || identity(lo) !== identity(hi)) break;
      const isLast = equal === lowerKeys.length - 1 || equal === upperKeys.length - 1;
      if (isLast && (rel.lower?.inclusive !== true || rel.upper?.inclusive !== true)) break;
      equal++;
    }
  } else {
    if (
      equal < 0 ||
      (rel.lower !== null && lowerKeys.length < equal) ||
      (rel.upper !== null && upperKeys.length < equal)
    )
      return { ok: true, conjuncts: [] };
    if (rel.lower !== null && rel.upper !== null) {
      for (let i = 0; i < equal; i++) {
        const lo = lowerKeys[i];
        const hi = upperKeys[i];
        if (lo === undefined || hi === undefined || identity(lo) !== identity(hi))
          return { ok: true, conjuncts: [] };
      }
    }
  }

  // An exclusive bound with no range column after the equality prefix is empty/non-standard.
  if (rel.lower !== null && lowerKeys.length === equal && !rel.lower.inclusive)
    return { ok: true, conjuncts: [] };
  if (rel.upper !== null && upperKeys.length === equal && !rel.upper.inclusive)
    return { ok: true, conjuncts: [] };

  const conjuncts: ScalarExpr[] = [];
  const prefixSource = rel.lower ?? rel.upper;
  for (let i = 0; i < equal; i++) {
    const col = colExprAt(i);
    const key = prefixSource?.keys[i];
    if (col === null || key === undefined) return { ok: false };
    if (!compatibleKeyType(col.type, key.type)) return { ok: true, conjuncts: [] };
    conjuncts.push({ op: "compare", cmp: "=", left: col, right: key, collation: null, type: BOOL });
  }
  if (rel.lower !== null && lowerKeys.length === equal + 1) {
    const col = colExprAt(equal);
    const key = lowerKeys[equal];
    if (col === null || key === undefined) return { ok: false };
    if (compatibleKeyType(col.type, key.type)) {
      conjuncts.push({
        op: "compare",
        cmp: rel.lower.inclusive ? ">=" : ">",
        left: col,
        right: key,
        collation: null,
        type: BOOL,
      });
    }
  }
  if (rel.upper !== null && upperKeys.length === equal + 1) {
    const col = colExprAt(equal);
    const key = upperKeys[equal];
    if (col === null || key === undefined) return { ok: false };
    if (compatibleKeyType(col.type, key.type)) {
      conjuncts.push({
        op: "compare",
        cmp: rel.upper.inclusive ? "<=" : "<",
        left: col,
        right: key,
        collation: null,
        type: BOOL,
      });
    }
  }
  return { ok: true, conjuncts };
}

function isSourceRel(rel: Rel): rel is Extract<Rel, { op: "scan" | "keyLookup" | "indexRange" }> {
  return rel.op === "scan" || rel.op === "keyLookup" || rel.op === "indexRange";
}

function buildReferenceGate(
  source: Extract<Rel, { op: "scan" | "keyLookup" | "indexRange" }>,
  pendingFilters: readonly ScalarExpr[],
  catalog: CatalogView,
  placeholderCount: number,
  initSlots: ReadonlySet<number>,
):
  | { readonly ok: true; readonly gate: TableReferenceGate }
  | { readonly ok: false; readonly reason: AlwaysRunReason } {
  if (source.emitLocator === true) return { ok: false, reason: "locator" };
  const table = catalog.table(source.tableId);
  if (table === undefined) return { ok: false, reason: "missingSchema" };

  const readColumns = new Set<number>();
  for (const colId of source.columns) {
    if (columnDefById(table, colId) === undefined) return { ok: false, reason: "missingSchema" };
    readColumns.add(colId);
  }
  if (source.op !== "scan" && source.scanOnly !== undefined) {
    for (const col of source.scanOnly) {
      if (columnDefById(table, col.id) === undefined) return { ok: false, reason: "missingSchema" };
      readColumns.add(col.id);
    }
  }

  // Build ordered conjuncts over catalog column IDs: index/scan conditions first, then direct filters.
  const orderedConjuncts: ScalarExpr[] = [];
  if (source.op === "scan") {
    if (source.filter !== null) {
      const remapped = remapColumns(source.filter, (index) => source.columns[index] ?? null);
      if (remapped === null) return { ok: false, reason: "missingSchema" };
      flattenAnd(remapped, orderedConjuncts);
    }
  } else {
    const extracted = extractIndexGateConditions(source, table, readColumns);
    if (!extracted.ok) return { ok: false, reason: "missingSchema" };
    for (const c of extracted.conjuncts) flattenAnd(c, orderedConjuncts);
  }

  for (const pred of pendingFilters) {
    const remapped = remapColumns(pred, (index) => source.columns[index] ?? null);
    if (remapped === null) return { ok: false, reason: "missingSchema" };
    flattenAnd(remapped, orderedConjuncts);
  }

  // Strip runtime-parameter conjuncts (slot >= placeholderCount); stop if a dropped conjunct can throw.
  const kept: ScalarExpr[] = [];
  for (const conjunct of orderedConjuncts) {
    const info = runtimeParamInfo(conjunct, placeholderCount, initSlots);
    if (!info.hasRuntimeParam) {
      kept.push(conjunct);
      continue;
    }
    if (info.hasInitSlot || canDroppedConjunctThrow(conjunct)) break;
  }

  const sortedRead = [...readColumns].sort((a, b) => a - b);
  const firstKept = kept[0];
  if (firstKept === undefined) {
    return {
      ok: true,
      gate: {
        tableId: source.tableId,
        readColumns: sortedRead,
        filter: null,
        filterColumns: [],
        filterTypes: [],
      },
    };
  }
  const combined: ScalarExpr =
    kept.length === 1 ? firstKept : { op: "and", args: kept, type: BOOL };
  const referenced = columnsRead([combined]);
  if (referenced === null) return { ok: false, reason: "unknownExpression" };

  const filterColumns = [...referenced].sort((a, b) => a - b);
  const filterTypes: PhysicalType[] = [];
  const positionById = new Map<number, number>();
  for (let i = 0; i < filterColumns.length; i++) {
    const id = filterColumns[i];
    const def = id === undefined ? undefined : columnDefById(table, id);
    if (id === undefined || def === undefined) return { ok: false, reason: "missingSchema" };
    positionById.set(id, i);
    filterTypes.push(def.type);
    readColumns.add(id);
  }

  const filter = remapColumns(combined, (id) => positionById.get(id) ?? null);
  if (filter === null) return { ok: false, reason: "unknownExpression" };

  return {
    ok: true,
    gate: {
      tableId: source.tableId,
      readColumns: [...readColumns].sort((a, b) => a - b),
      filter,
      filterColumns,
      filterTypes,
    },
  };
}

/** Merges references on the same table that have the exact same filter by unioning `readColumns`. */
function mergeSameFilterReferences(
  refs: readonly TableReferenceGate[],
): readonly TableReferenceGate[] {
  if (refs.length <= 1) return refs;
  const byKey = new Map<string, TableReferenceGate>();
  for (const ref of refs) {
    const key =
      ref.filter === null ? "null" : `${ref.filterColumns.join(",")}|${identity(ref.filter)}`;
    const existing = byKey.get(key);
    if (existing === undefined) {
      byKey.set(key, ref);
      continue;
    }
    const merged = new Set<number>(existing.readColumns);
    for (const id of ref.readColumns) merged.add(id);
    if (merged.size !== existing.readColumns.length) {
      byKey.set(key, { ...existing, readColumns: [...merged].sort((a, b) => a - b) });
    }
  }
  return [...byKey.values()];
}

/**
 * Derives a sound skip gate from the final `PhysicalPlan` and its read-table set.
 * Returns `{ kind: "alwaysRun", reason }` whenever any part of the plan cannot be gated soundly.
 */
export function derivePlanGate(
  plan: PhysicalPlan,
  reads: readonly number[],
  catalog: CatalogView,
): PlanGate {
  if (plan.volatile) return alwaysRun("volatile");
  if (plan.clockSlot !== null) return alwaysRun("clock");
  if (
    (plan.ftsQueries !== undefined && plan.ftsQueries.length > 0) ||
    (plan.ftsParameters !== undefined && plan.ftsParameters.length > 0)
  )
    return alwaysRun("fts");

  const initSlots = new Set(plan.initPlans.map((entry) => entry.slot));
  const cteSlots = new Set((plan.ctePlans ?? []).map((entry) => entry.slot));
  const rawByTable = new Map<number, TableReferenceGate[]>();

  const recordSource = (
    rel: Extract<Rel, { op: "scan" | "keyLookup" | "indexRange" }>,
    pendingFilters: readonly ScalarExpr[],
  ): AlwaysRunReason | null => {
    const built = buildReferenceGate(
      rel,
      pendingFilters,
      catalog,
      plan.placeholderCount,
      initSlots,
    );
    if (!built.ok) return built.reason;
    let list = rawByTable.get(rel.tableId);
    if (list === undefined) rawByTable.set(rel.tableId, (list = []));
    list.push(built.gate);
    return null;
  };

  const walk = (rel: Rel, pendingFilters: readonly ScalarExpr[]): AlwaysRunReason | null => {
    switch (rel.op) {
      case "scan":
        return auditExprs([rel.filter]) ?? recordSource(rel, pendingFilters);
      case "keyLookup":
        return (
          auditExprs(rel.keys.flat()) ??
          auditExprs([rel.arrayKeys]) ??
          recordSource(rel, pendingFilters)
        );
      case "indexRange":
        return (
          auditExprs(rel.lower?.keys ?? []) ??
          auditExprs(rel.upper?.keys ?? []) ??
          recordSource(rel, pendingFilters)
        );
      case "filter": {
        const audit = auditExpr(rel.predicate);
        if (audit !== null) return audit;
        // Only `filter` chains directly over a table source (nothing between) belong to its gate.
        if (rel.input.op === "filter" || isSourceRel(rel.input)) {
          return walk(rel.input, [rel.predicate, ...pendingFilters]);
        }
        return walk(rel.input, []);
      }
      case "project": {
        const audit = auditExprs(rel.exprs);
        if (audit !== null) return audit;
        return walk(rel.input, []);
      }
      case "join": {
        const audit =
          auditExprs(rel.leftKeys) ??
          auditExprs(rel.rightKeys) ??
          auditExprs([rel.filter, rel.residual]);
        if (audit !== null) return audit;
        return walk(rel.left, []) ?? walk(rel.right, []);
      }
      case "aggregate": {
        for (const call of rel.aggregates) {
          const audit =
            auditExprs(call.args) ??
            auditExprs([call.filter]) ??
            auditExprs(call.orderBy.map((k) => k.expr));
          if (audit !== null) return audit;
        }
        return walk(rel.input, []);
      }
      case "window": {
        const orderAudit = auditExprs(rel.orderBy.map((k) => k.expr));
        if (orderAudit !== null) return orderAudit;
        for (const fn of rel.functions) {
          const audit =
            auditExprs(fn.args) ?? auditExprs([fn.frame?.start.offset, fn.frame?.end.offset]);
          if (audit !== null) return audit;
        }
        return walk(rel.input, []);
      }
      case "sort": {
        const audit = auditExprs(rel.keys.map((k) => k.expr));
        if (audit !== null) return audit;
        return walk(rel.input, []);
      }
      case "limit":
      case "distinct":
      case "series":
      case "jsonRows":
        return walk(rel.input, []);
      case "setOp": {
        for (const input of rel.inputs) {
          const reason = walk(input, []);
          if (reason !== null) return reason;
        }
        return null;
      }
      case "recursive":
        return walk(rel.base, []) ?? walk(rel.step, []);
      case "apply": {
        const audit =
          auditExprs(rel.bindings.map((b) => b.expr)) ?? auditExprs([rel.quantified?.test]);
        if (audit !== null) return audit;
        return walk(rel.outer, []) ?? walk(rel.inner, []);
      }
      case "values": {
        for (const row of rel.rows) {
          const audit = auditExprs(row);
          if (audit !== null) return audit;
        }
        return null;
      }
      case "workTableScan":
        return null;
      case "cteScan":
        return cteSlots.has(rel.slot) ? null : "unknownCte";
      case "fts":
        return "fts";
      case "fetch":
      case "input":
      case "modify":
        return "unsupportedOperator";
      default: {
        const exhaustive: never = rel;
        void exhaustive;
        return "unsupportedOperator";
      }
    }
  };

  const roots: Rel[] = [
    plan.root,
    ...plan.initPlans.map((entry) => entry.plan),
    ...(plan.ctePlans ?? []).map((entry) => entry.plan),
    ...(plan.pageAttempts ?? []).map((entry) => entry.plan),
  ];
  for (const root of roots) {
    const reason = walk(root, []);
    if (reason !== null) return alwaysRun(reason);
  }

  // Every table in `reads` must have at least one gated reference in the final plan.
  for (const tableId of reads) {
    if (!rawByTable.has(tableId)) return alwaysRun("unmatchedRead");
  }

  const byTable = new Map<number, readonly TableReferenceGate[]>();
  const columnsByTable = new Map<number, readonly number[]>();
  for (const [tableId, refs] of rawByTable) {
    const merged = mergeSameFilterReferences(refs);
    byTable.set(tableId, merged);
    const cols = new Set<number>();
    for (const ref of merged) {
      for (const id of ref.readColumns) cols.add(id);
    }
    columnsByTable.set(
      tableId,
      [...cols].sort((a, b) => a - b),
    );
  }

  return {
    kind: "gated",
    byTable,
    columnsByTable,
    placeholderCount: plan.placeholderCount,
    parameterTypes: plan.parameters.slice(0, plan.placeholderCount),
  };
}
