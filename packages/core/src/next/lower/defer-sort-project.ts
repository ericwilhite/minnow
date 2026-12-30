/**
 * Defers provably non-throwing wide JSON-constructing projections above `Sort`.
 *
 * When a `Sort` sits directly over a `Project` whose output list includes non-key JSON
 * constructors (such as `JSON_OBJECT(...)` or `CASE WHEN col IS NOT NULL THEN JSON_OBJECT(...) END`),
 * evaluating them below the sort forces the sorter to materialize, store, and gather the expanded
 * JSON text for every input row before ordering or applying `LIMIT`/`OFFSET`.
 *
 * Moving only provably pure, non-throwing, non-volatile JSON expressions into a `Project` above
 * the `Sort` keeps PostgreSQL's exact semantics:
 * - Sort keys stay below `Sort`, preserving order, ties, `NULLS FIRST/LAST`, and `WITH TIES`.
 * - Expressions that may raise a SQL runtime error (arithmetic, casts, `jsonb` special-float/NUL
 *   checks, dynamic/nullable JSON keys, `interval` JSON values, or raw `json` inputs) remain below
 *   `Sort` so errors on rows dropped by `LIMIT`/`OFFSET` or unread cursor tails still fire.
 * - Non-throwing JSON expressions compute once in sorted order directly into output batches.
 */
import type { OutputColumn, Rel, ScalarExpr } from "../ir/ir.js";
import { samePhysicalType, type PhysicalType } from "../types.js";
import { isPureNonVolatileExpr } from "./aggregate-pushdown.js";
import { column, columnsIn, mapColumns } from "./plan.js";
import { mapInputs } from "./tree.js";

const SAFE_JSON_VALUE_KINDS: ReadonlySet<PhysicalType["kind"]> = new Set([
  "bool",
  "int32",
  "int64",
  "float32",
  "float64",
  "decimal",
  "text",
  "enum",
  "date",
  "timestamp",
]);

const SAFE_WRAPPER_FNS: ReadonlySet<string> = new Set(["coalesce", "nullif"]);

const DEFERRED_JSON_FNS: ReadonlySet<string> = new Set([
  "json_object",
  "json_build_object",
  "json_build_array",
  "json_array",
  "to_json",
]);

const WIDE_KINDS: ReadonlySet<PhysicalType["kind"]> = new Set(["text", "bytes", "json", "array"]);

/**
 * Collects input column indices that `expr` writes unconditionally as direct value arguments
 * into the JSON result on every row (never behind CASE, COALESCE, NULLIF, comparisons, or IS NULL).
 */
function collectDirectJsonValueColumns(expr: ScalarExpr, out: Set<number>): void {
  if (expr.op !== "call" || expr.type.kind !== "json" || expr.type.binary) return;
  if (expr.fn === "json_object" || expr.fn === "json_build_object") {
    for (let i = 1; i < expr.args.length; i += 2) {
      const val = expr.args[i];
      if (val === undefined) continue;
      if (val.op === "column") out.add(val.index);
      else collectDirectJsonValueColumns(val, out);
    }
    return;
  }
  if (expr.fn === "json_build_array" || expr.fn === "json_array" || expr.fn === "to_json") {
    for (const arg of expr.args) {
      if (arg.op === "column") out.add(arg.index);
      else collectDirectJsonValueColumns(arg, out);
    }
  }
}

/**
 * Every wide column that deferring `expr` would newly force `Sort` to carry must itself be
 * written directly into the JSON on every row; wide columns `Sort` carries anyway are fine.
 */
function wideInputsDirectOrCarried(
  expr: ScalarExpr,
  baseOutput: readonly OutputColumn[],
  carriedBySort: ReadonlySet<number>,
): boolean {
  const allInputs = new Set<number>();
  columnsIn(expr, allInputs);
  let direct: Set<number> | null = null;
  for (const inIdx of allInputs) {
    if (carriedBySort.has(inIdx)) continue;
    const src = baseOutput[inIdx];
    if (src === undefined) return false;
    if (!WIDE_KINDS.has(src.type.kind)) continue;
    if (direct === null) {
      direct = new Set<number>();
      collectDirectJsonValueColumns(expr, direct);
    }
    if (!direct.has(inIdx)) return false;
  }
  return true;
}

function isNonNullTextLiteral(expr: ScalarExpr): boolean {
  if (expr.op !== "literal" || expr.type.kind !== "text") return false;
  const validity = expr.value.validity;
  return validity === null || ((validity[0] ?? 0) & 1) !== 0;
}

function isNonThrowingJsonExpr(expr: ScalarExpr, initSlots: ReadonlySet<number>): boolean {
  switch (expr.op) {
    case "column":
    case "literal":
      return true;
    case "param":
      return !initSlots.has(expr.slot);
    case "not":
    case "isNull":
      return isNonThrowingJsonExpr(expr.arg, initSlots);
    case "compare":
    case "distinctFrom":
      return (
        isNonThrowingJsonExpr(expr.left, initSlots) && isNonThrowingJsonExpr(expr.right, initSlots)
      );
    case "and":
    case "or":
      return expr.args.every((arg) => isNonThrowingJsonExpr(arg, initSlots));
    case "inList":
      return (
        isNonThrowingJsonExpr(expr.arg, initSlots) &&
        expr.list.every((item) => isNonThrowingJsonExpr(item, initSlots))
      );
    case "case":
      return (
        expr.branches.every(
          (branch) =>
            isNonThrowingJsonExpr(branch.when, initSlots) &&
            isNonThrowingJsonExpr(branch.then, initSlots),
        ) &&
        (expr.otherwise === null || isNonThrowingJsonExpr(expr.otherwise, initSlots))
      );
    case "call": {
      if (SAFE_WRAPPER_FNS.has(expr.fn)) {
        return expr.args.every((arg) => isNonThrowingJsonExpr(arg, initSlots));
      }
      if (expr.type.kind !== "json" || expr.type.binary) return false;
      if (expr.fn === "json_object" || expr.fn === "json_build_object") {
        if (expr.args.length % 2 !== 0) return false;
        for (let i = 0; i < expr.args.length; i += 2) {
          const key = expr.args[i];
          const val = expr.args[i + 1];
          if (key === undefined || val === undefined) return false;
          if (!isNonNullTextLiteral(key)) return false;
          if (!SAFE_JSON_VALUE_KINDS.has(val.type.kind)) return false;
          if (!isNonThrowingJsonExpr(val, initSlots)) return false;
        }
        return true;
      }
      if (expr.fn === "json_build_array" || expr.fn === "json_array" || expr.fn === "to_json") {
        return expr.args.every(
          (arg) =>
            SAFE_JSON_VALUE_KINDS.has(arg.type.kind) && isNonThrowingJsonExpr(arg, initSlots),
        );
      }
      return false;
    }
    case "cast":
    case "like":
      return false;
  }
}

function containsDeferredJson(expr: ScalarExpr): boolean {
  switch (expr.op) {
    case "call":
      return (
        (DEFERRED_JSON_FNS.has(expr.fn) && expr.type.kind === "json" && !expr.type.binary) ||
        expr.args.some(containsDeferredJson)
      );
    case "case":
      return (
        expr.branches.some(
          (branch) => containsDeferredJson(branch.when) || containsDeferredJson(branch.then),
        ) ||
        (expr.otherwise !== null && containsDeferredJson(expr.otherwise))
      );
    default:
      return false;
  }
}

function isDeferrableWideExpr(expr: ScalarExpr, initSlots: ReadonlySet<number>): boolean {
  return (
    containsDeferredJson(expr) &&
    isPureNonVolatileExpr(expr, initSlots) &&
    isNonThrowingJsonExpr(expr, initSlots)
  );
}

function rewriteSort(
  sort: Extract<Rel, { op: "sort" }>,
  nextId: () => number,
  initSlots: ReadonlySet<number>,
): Rel {
  const project = sort.input;
  if (project.op !== "project" || project.exprs.length !== project.output.length) return sort;
  const keyCols = new Set<number>();
  for (const key of sort.keys) columnsIn(key.expr, keyCols);

  const baseOutput = project.input.output;
  // Pass-through columns are already carried by `Sort` regardless of which JSON expressions move.
  const carriedBySort = new Set<number>();
  for (const expr of project.exprs) {
    if (expr.op !== "column") continue;
    const src = baseOutput[expr.index];
    if (src !== undefined && samePhysicalType(expr.type, src.type)) carriedBySort.add(expr.index);
  }

  const deferred = new Set<number>();
  for (let i = 0; i < project.exprs.length; i++) {
    if (keyCols.has(i)) continue;
    const expr = project.exprs[i];
    if (
      expr !== undefined &&
      isDeferrableWideExpr(expr, initSlots) &&
      wideInputsDirectOrCarried(expr, baseOutput, carriedBySort)
    ) {
      deferred.add(i);
    }
  }
  if (deferred.size === 0) return sort;

  const innerExprs: ScalarExpr[] = [];
  const innerOutput: OutputColumn[] = [];
  /** Maps old project output index -> new inner project / sort output index (for kept columns). */
  const keptSlot = new Map<number, number>();
  /** Maps project.input column index -> new inner project / sort output index. */
  const inputColSlot = new Map<number, number>();

  for (let i = 0; i < project.exprs.length; i++) {
    if (deferred.has(i)) continue;
    const expr = project.exprs[i];
    const col = project.output[i];
    if (expr === undefined || col === undefined) return sort;
    const slot = innerExprs.length;
    innerExprs.push(expr);
    innerOutput.push(col);
    keptSlot.set(i, slot);
    if (expr.op === "column") {
      const src = baseOutput[expr.index];
      if (
        src !== undefined &&
        samePhysicalType(expr.type, src.type) &&
        !inputColSlot.has(expr.index)
      ) {
        inputColSlot.set(expr.index, slot);
      }
    }
  }

  const neededInputCols = new Set<number>();
  for (const i of deferred) {
    const expr = project.exprs[i];
    if (expr !== undefined) columnsIn(expr, neededInputCols);
  }
  for (const inIdx of neededInputCols) {
    if (inputColSlot.has(inIdx)) continue;
    const src = baseOutput[inIdx];
    if (src === undefined) return sort;
    const slot = innerExprs.length;
    innerExprs.push(column(inIdx, src.type));
    innerOutput.push(src);
    inputColSlot.set(inIdx, slot);
  }

  const innerProject: Extract<Rel, { op: "project" }> = {
    op: "project",
    id: nextId(),
    input: project.input,
    exprs: innerExprs,
    output: innerOutput,
  };
  const remappedKeys = sort.keys.map((key) => ({
    ...key,
    expr: mapColumns(key.expr, (idx) => {
      const mapped = keptSlot.get(idx);
      if (mapped === undefined) throw new TypeError("Missing remapped sort key column");
      return mapped;
    }),
  }));
  const narrowedSort: Extract<Rel, { op: "sort" }> = {
    ...sort,
    input: innerProject,
    keys: remappedKeys,
    output: innerOutput,
  };
  const outerExprs: ScalarExpr[] = project.exprs.map((expr, i) => {
    if (!deferred.has(i)) {
      const slot = keptSlot.get(i);
      const col = sort.output[i];
      if (slot === undefined || col === undefined) {
        throw new TypeError("Missing kept column after sort projection deferral");
      }
      return column(slot, col.type);
    }
    return mapColumns(expr, (inIdx) => {
      const slot = inputColSlot.get(inIdx);
      if (slot === undefined) throw new TypeError("Missing deferred input column");
      return slot;
    });
  });

  return {
    op: "project",
    id: nextId(),
    input: narrowedSort,
    exprs: outerExprs,
    output: sort.output,
  };
}

/**
 * Walks `rel` bottom-up and defers provably non-throwing wide JSON projections above `Sort`.
 * Returns `rel` unchanged when no `Sort -> Project` node qualifies.
 */
export function deferWideProjectAboveSort(
  rel: Rel,
  nextId: () => number,
  initSlots: ReadonlySet<number>,
): Rel {
  const walked = mapInputs(rel, (input) => deferWideProjectAboveSort(input, nextId, initSlots));
  return walked.op === "sort" ? rewriteSort(walked, nextId, initSlots) : walked;
}
