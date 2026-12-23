/**
 * Lowering Common Subexpression Elimination (CSE) over the typed relational IR.
 *
 * Eliminates repeated pure scalar subexpressions within `project`, `filter`, `aggregate`, and
 * residual-only `scan.filter` operators by hoisting them into a `project` directly below the
 * consumer.
 *
 * ## Soundness laws
 * 1. **Error and short-circuit preservation.** A repeated subexpression `E` is hoisted ONLY if at
 *    least one occurrence of `E` is in an **unconditional** evaluation position (guaranteed to run
 *    on every input row of that operator). Once proven unconditional, occurrences in conditional
 *    positions (AND/OR tail, CASE branches/THEN/ELSE, COALESCE/NULLIF tail, IN list items,
 *    filtered aggregates) may also reuse the hoisted column. Hoisting can therefore never introduce
 *    a runtime error (division by zero, cast failure, numeric overflow) that the original query
 *    would not already raise.
 * 2. **Purity and volatility.** Volatile functions (`random`, `gen_random_uuid`, `nextval`,
 *    `currval`, `lastval`, `setval`, `clock_timestamp`, `timeofday`) and expressions containing
 *    them are NEVER hoisted.
 * 3. **Lazy init plans and constant folding.** Subtrees referencing `initPlan` parameter slots or
 *    referencing zero input columns are NEVER hoisted, preserving lazy subquery execution order,
 *    prepare-time constant folding (`foldExpr`), and auto-parameterization equivalence checks.
 * 4. **Plan-shape preservation.** When an operator has no hoistable repeated subexpression, the IR
 *    node is returned untouched (preserving `starDictionaryShape`, `starLookupShape`, `fast-point`,
 *    and `joinOutputDemand`). Inside `EXISTS` subqueries, top-level target/HAVING adjacency needed
 *    by `directExistsPreventsSimplify` is preserved.
 */
import { NUL } from "../../engine/minted-names.js";
import { VOLATILE_FUNCTIONS } from "../ir/functions.js";
import type { AggregateCall, OutputColumn, Rel, ScalarExpr } from "../ir/ir.js";
import { joinRangeShape } from "../ir/join-range.js";
import type { PhysicalType } from "../types.js";
import { column, columnsIn, mapColumns } from "./plan.js";

/** Volatile or sequence-sensitive functions that must never be deduplicated or hoisted. */
const VOLATILE_CSE_FNS: ReadonlySet<string> = new Set([
  ...VOLATILE_FUNCTIONS,
  "currval",
  "lastval",
  "setval",
  "clock_timestamp",
  "timeofday",
]);

/** Maximum nested CSE hoisting passes per operator (defensive bound; AST size strictly drops). */
const MAX_CSE_PASSES = 16;

interface RootExpr {
  readonly expr: ScalarExpr;
  readonly unconditional: boolean;
}

interface ExprStats {
  readonly id: number;
  readonly expr: ScalarExpr;
  readonly size: number;
  count: number;
  unconditional: boolean;
}

interface Analysis {
  readonly nodeIds: Map<ScalarExpr, number>;
  readonly stats: Map<number, ExprStats>;
}

function bytesToHex(bytes: Uint8Array): string {
  let out = "";
  for (const byte of bytes) {
    out += byte.toString(16).padStart(2, "0");
  }
  return out;
}

function canonicalType(type: PhysicalType): string {
  switch (type.kind) {
    case "bool":
      return "b";
    case "int32":
      return `i${String(type.bits)}`;
    case "int64":
      return "i64";
    case "float32":
      return "f32";
    case "float64":
      return "f64";
    case "decimal":
      return `dec(${String(type.precision)},${String(type.scale)})`;
    case "date":
      return "d";
    case "time":
      return "tm";
    case "timestamp":
      return type.zoned ? "tsz" : "ts";
    case "interval":
      return "iv";
    case "text":
      return `t(${type.maxLength === undefined ? "" : String(type.maxLength)},${type.fixed ? "1" : "0"})`;
    case "bytes":
      return "by";
    case "json":
      return type.binary ? "jb" : "j";
    case "uuid":
      return "u";
    case "enum":
      return `enum(${JSON.stringify(type.name)},${JSON.stringify(type.labels)})`;
    case "array":
      return `arr(${canonicalType(type.element)})`;
    case "locator":
      return `loc(${String(type.tableId)})`;
  }
}

function canonicalFloat(value: number): string {
  if (Object.is(value, -0)) return "-0";
  if (Number.isNaN(value)) return "NaN";
  return String(value);
}

function canonicalLiteral(expr: Extract<ScalarExpr, { op: "literal" }>): string {
  const typeKey = canonicalType(expr.type);
  const vec = expr.value;
  if (vec.validity !== null && ((vec.validity[0] ?? 0) & 1) === 0) {
    return `lit:${typeKey}:NULL`;
  }
  const data = vec.data;
  switch (data.layout) {
    case "bool":
      return `lit:${typeKey}:${data.values[0] !== 0 ? "1" : "0"}`;
    case "i32":
      return `lit:${typeKey}:${String(data.values[0] ?? 0)}`;
    case "f64":
      return `lit:${typeKey}:${canonicalFloat(data.values[0] ?? 0)}`;
    case "f32":
      return `lit:${typeKey}:${canonicalFloat(data.values[0] ?? 0)}`;
    case "int64": {
      const val =
        data.values.repr === "safe"
          ? String(data.values.values[0] ?? 0)
          : (data.values.values[0] ?? 0n).toString();
      return `lit:${typeKey}:${val}`;
    }
    case "decimal": {
      const special = data.specials?.[0] ?? 0;
      const scale = data.scale ?? data.scales?.[0] ?? 0;
      let coeff: string;
      const c = data.coefficients;
      if (c.repr === "safe") coeff = String(c.values[0] ?? 0);
      else if (c.repr === "int64") coeff = (c.values[0] ?? 0n).toString();
      else if (c.repr === "int128")
        coeff = `${String(c.limbs[0] ?? 0)},${String(c.limbs[1] ?? 0)},${String(c.limbs[2] ?? 0)},${String(c.limbs[3] ?? 0)}`;
      else coeff = (c.values[0] ?? 0n).toString();
      return `lit:${typeKey}:${String(special)}:${String(scale)}:${coeff}`;
    }
    case "varlen": {
      const start = data.offsets[0] ?? 0;
      const end = data.offsets[1] ?? start;
      return `lit:${typeKey}:${bytesToHex(data.bytes.subarray(start, end))}`;
    }
    case "fixed16":
      return `lit:${typeKey}:${bytesToHex(data.bytes.subarray(0, 16))}`;
    case "interval": {
      const micros =
        data.micros.repr === "safe"
          ? String(data.micros.values[0] ?? 0)
          : (data.micros.values[0] ?? 0n).toString();
      return `lit:${typeKey}:${String(data.months[0] ?? 0)},${String(data.days[0] ?? 0)},${micros}`;
    }
  }
}

/**
 * Value-numbers every subexpression across `roots` in linear O(N) time and tracks occurrence
 * counts and unconditional reachability for every pure, column-dependent, non-leaf subtree.
 */
function analyzeRoots(roots: readonly RootExpr[], initSlots: ReadonlySet<number>): Analysis {
  const internTable = new Map<string, number>();
  const nodeIds = new Map<ScalarExpr, number>();
  const stats = new Map<number, ExprStats>();
  let nextValueId = 1;

  const intern = (shape: string): number => {
    let id = internTable.get(shape);
    if (id === undefined) {
      id = nextValueId++;
      internTable.set(shape, id);
    }
    return id;
  };

  const visit = (
    expr: ScalarExpr,
    unconditional: boolean,
  ): {
    readonly id: number;
    readonly pure: boolean;
    readonly hasCol: boolean;
    readonly size: number;
  } => {
    switch (expr.op) {
      case "column": {
        const id = intern(`col:${String(expr.index)}:${canonicalType(expr.type)}`);
        nodeIds.set(expr, id);
        return { id, pure: true, hasCol: true, size: 1 };
      }
      case "literal": {
        const id = intern(canonicalLiteral(expr));
        nodeIds.set(expr, id);
        return { id, pure: true, hasCol: false, size: 1 };
      }
      case "param": {
        const id = intern(`prm:${String(expr.slot)}:${canonicalType(expr.type)}`);
        nodeIds.set(expr, id);
        return { id, pure: !initSlots.has(expr.slot), hasCol: false, size: 1 };
      }
      case "cast": {
        const inner = visit(expr.input, unconditional);
        const id = intern(
          `cast:${canonicalType(expr.type)}:${expr.assignment ? "1" : "0"}:${expr.implicit ? "1" : "0"}:${expr.jsonCanonical ? "1" : "0"}(${String(inner.id)})`,
        );
        const size = 1 + inner.size;
        return record(expr, id, inner.pure, inner.hasCol, size, unconditional);
      }
      case "not": {
        const inner = visit(expr.arg, unconditional);
        const id = intern(`not:${canonicalType(expr.type)}(${String(inner.id)})`);
        return record(expr, id, inner.pure, inner.hasCol, 1 + inner.size, unconditional);
      }
      case "isNull": {
        const inner = visit(expr.arg, unconditional);
        const id = intern(
          `isNull:${expr.negated ? "1" : "0"}:${canonicalType(expr.type)}(${String(inner.id)})`,
        );
        return record(expr, id, inner.pure, inner.hasCol, 1 + inner.size, unconditional);
      }
      case "compare": {
        const l = visit(expr.left, unconditional);
        const r = visit(expr.right, unconditional);
        const id = intern(
          `cmp:${expr.cmp}:${JSON.stringify(expr.collation)}:${canonicalType(expr.type)}(${String(l.id)},${String(r.id)})`,
        );
        return record(
          expr,
          id,
          l.pure && r.pure,
          l.hasCol || r.hasCol,
          1 + l.size + r.size,
          unconditional,
        );
      }
      case "distinctFrom": {
        const l = visit(expr.left, unconditional);
        const r = visit(expr.right, unconditional);
        const id = intern(
          `df:${expr.negated ? "1" : "0"}:${canonicalType(expr.type)}(${String(l.id)},${String(r.id)})`,
        );
        return record(
          expr,
          id,
          l.pure && r.pure,
          l.hasCol || r.hasCol,
          1 + l.size + r.size,
          unconditional,
        );
      }
      case "like": {
        const a = visit(expr.arg, unconditional);
        const p = visit(expr.pattern, unconditional);
        const id = intern(
          `like:${expr.mode}:${expr.negated ? "1" : "0"}:${JSON.stringify(expr.collation ?? null)}:${JSON.stringify(expr.escape)}:${canonicalType(expr.type)}(${String(a.id)},${String(p.id)})`,
        );
        return record(
          expr,
          id,
          a.pure && p.pure,
          a.hasCol || p.hasCol,
          1 + a.size + p.size,
          unconditional,
        );
      }
      case "and":
      case "or": {
        let pure = true;
        let hasCol = false;
        let size = 1;
        const argIds: number[] = [];
        for (let i = 0; i < expr.args.length; i += 1) {
          const arg = expr.args[i];
          if (arg === undefined) continue;
          // Only arg 0 is guaranteed to execute on every active row; args >= 1 short-circuit.
          const r = visit(arg, i === 0 ? unconditional : false);
          pure &&= r.pure;
          hasCol ||= r.hasCol;
          size += r.size;
          argIds.push(r.id);
        }
        const id = intern(`${expr.op}:${canonicalType(expr.type)}[${argIds.join(",")}]`);
        return record(expr, id, pure, hasCol, size, unconditional);
      }
      case "case": {
        let pure = true;
        let hasCol = false;
        let size = 1;
        const branchKeys: string[] = [];
        for (let i = 0; i < expr.branches.length; i += 1) {
          const branch = expr.branches[i];
          if (branch === undefined) continue;
          // Only the first WHEN condition executes unconditionally; all THEN/later WHEN/ELSE are conditional.
          const w = visit(branch.when, i === 0 ? unconditional : false);
          const t = visit(branch.then, false);
          pure &&= w.pure && t.pure;
          hasCol ||= w.hasCol || t.hasCol;
          size += w.size + t.size;
          branchKeys.push(`${String(w.id)}=>${String(t.id)}`);
        }
        let elseKey = "";
        if (expr.otherwise !== null) {
          const o = visit(expr.otherwise, false);
          pure &&= o.pure;
          hasCol ||= o.hasCol;
          size += o.size;
          elseKey = String(o.id);
        }
        const id = intern(`case:${canonicalType(expr.type)}[${branchKeys.join(",")}|${elseKey}]`);
        return record(expr, id, pure, hasCol, size, unconditional);
      }
      case "inList": {
        const a = visit(expr.arg, unconditional);
        let pure = a.pure;
        let hasCol = a.hasCol;
        let size = 1 + a.size;
        const itemIds: number[] = [];
        for (const item of expr.list) {
          // IN list items may short-circuit when arg is NULL or an earlier item matched.
          const r = visit(item, false);
          pure &&= r.pure;
          hasCol ||= r.hasCol;
          size += r.size;
          itemIds.push(r.id);
        }
        const id = intern(
          `in:${expr.negated ? "1" : "0"}:${JSON.stringify(expr.collation)}:${canonicalType(expr.type)}(${String(a.id)};[${itemIds.join(",")}])`,
        );
        return record(expr, id, pure, hasCol, size, unconditional);
      }
      case "call": {
        const shortCircuitTail = expr.fn === "coalesce" || expr.fn === "nullif";
        let pure = !VOLATILE_CSE_FNS.has(expr.fn);
        let hasCol = false;
        let size = 1;
        const argIds: number[] = [];
        for (let i = 0; i < expr.args.length; i += 1) {
          const arg = expr.args[i];
          if (arg === undefined) continue;
          const argUncond = shortCircuitTail ? (i === 0 ? unconditional : false) : unconditional;
          const r = visit(arg, argUncond);
          pure &&= r.pure;
          hasCol ||= r.hasCol;
          size += r.size;
          argIds.push(r.id);
        }
        const id = intern(
          `call:${JSON.stringify(expr.fn)}:${canonicalType(expr.type)}[${argIds.join(",")}]`,
        );
        return record(expr, id, pure, hasCol, size, unconditional);
      }
    }
  };

  const record = (
    expr: ScalarExpr,
    id: number,
    pure: boolean,
    hasCol: boolean,
    size: number,
    unconditional: boolean,
  ): {
    readonly id: number;
    readonly pure: boolean;
    readonly hasCol: boolean;
    readonly size: number;
  } => {
    nodeIds.set(expr, id);
    if (pure && hasCol) {
      let entry = stats.get(id);
      if (entry === undefined) {
        entry = { id, expr, size, count: 0, unconditional: false };
        stats.set(id, entry);
      }
      entry.count += 1;
      if (unconditional) entry.unconditional = true;
    }
    return { id, pure, hasCol, size };
  };

  for (const root of roots) {
    visit(root.expr, root.unconditional);
  }
  return { nodeIds, stats };
}

function forEachChild(expr: ScalarExpr, fn: (child: ScalarExpr) => void): void {
  switch (expr.op) {
    case "column":
    case "literal":
    case "param":
      return;
    case "cast":
      fn(expr.input);
      return;
    case "not":
    case "isNull":
      fn(expr.arg);
      return;
    case "compare":
    case "distinctFrom":
      fn(expr.left);
      fn(expr.right);
      return;
    case "like":
      fn(expr.arg);
      fn(expr.pattern);
      return;
    case "and":
    case "or":
    case "call":
      for (const arg of expr.args) fn(arg);
      return;
    case "inList":
      fn(expr.arg);
      for (const item of expr.list) fn(item);
      return;
    case "case":
      for (const b of expr.branches) {
        fn(b.when);
        fn(b.then);
      }
      if (expr.otherwise !== null) fn(expr.otherwise);
      return;
  }
}

/**
 * Selects pairwise-disjoint pure unconditional repeated subexpressions to hoist in one layer.
 *
 * If an outer candidate `M` contains a smaller candidate `D` that ALSO appears outside `M`,
 * hoists the minimal shared `D`s first so the next pass hoists `M` on top of `D` without
 * evaluating `D` twice. Otherwise hoists all maximal repeated candidates in one layer.
 */
function selectHoistCandidates(roots: readonly RootExpr[], analysis: Analysis): ExprStats[] {
  const candidates = new Map<number, ExprStats>();
  for (const [id, entry] of analysis.stats) {
    if (entry.count >= 2 && entry.unconditional) {
      candidates.set(id, entry);
    }
  }
  if (candidates.size === 0) return [];

  // Count outermost (top-level) hits of each candidate when walking roots top-down.
  const topHits = new Map<number, number>();
  const walkTop = (expr: ScalarExpr): void => {
    const id = analysis.nodeIds.get(expr);
    if (id !== undefined && candidates.has(id)) {
      topHits.set(id, (topHits.get(id) ?? 0) + 1);
      return;
    }
    forEachChild(expr, walkTop);
  };
  for (const root of roots) walkTop(root.expr);

  // Find candidates strictly inside another candidate that also have an outside hit (topHits >= 1).
  const collectStrictCandidateDescendants = (expr: ScalarExpr, out: Set<number>): void => {
    forEachChild(expr, (child) => {
      const id = analysis.nodeIds.get(child);
      if (id !== undefined && candidates.has(id)) out.add(id);
      collectStrictCandidateDescendants(child, out);
    });
  };

  const sharedInner = new Set<number>();
  for (const [id, entry] of candidates) {
    if ((topHits.get(id) ?? 0) < 2) continue;
    const desc = new Set<number>();
    collectStrictCandidateDescendants(entry.expr, desc);
    for (const d of desc) {
      if ((topHits.get(d) ?? 0) >= 1) {
        sharedInner.add(d);
      }
    }
  }

  if (sharedInner.size > 0) {
    // Hoist minimal (innermost) shared candidates first so no two selected items nest.
    const minimal: ExprStats[] = [];
    for (const id of sharedInner) {
      const entry = candidates.get(id);
      if (entry === undefined) continue;
      const desc = new Set<number>();
      collectStrictCandidateDescendants(entry.expr, desc);
      let hasSharedDesc = false;
      for (const d of desc) {
        if (sharedInner.has(d)) {
          hasSharedDesc = true;
          break;
        }
      }
      if (!hasSharedDesc) minimal.push(entry);
    }
    if (minimal.length > 0) return minimal;
  }

  // Otherwise hoist all maximal candidates (those reached >= 2 times at the top boundary).
  const maximal: ExprStats[] = [];
  for (const [id, hits] of topHits) {
    if (hits >= 2) {
      const entry = candidates.get(id);
      if (entry !== undefined) maximal.push(entry);
    }
  }
  if (maximal.length > 0) return maximal;

  // Fallback (defensive): pick the largest candidate, which cannot be nested inside any other.
  let best: ExprStats | undefined;
  for (const entry of candidates.values()) {
    if (best === undefined || entry.size > best.size) best = entry;
  }
  return best === undefined ? [] : [best];
}

function replaceExpr(
  expr: ScalarExpr,
  nodeIds: ReadonlyMap<ScalarExpr, number>,
  replacements: ReadonlyMap<number, ScalarExpr>,
): ScalarExpr {
  const id = nodeIds.get(expr);
  if (id !== undefined) {
    const replacement = replacements.get(id);
    if (replacement !== undefined) return replacement;
  }
  const sub = (child: ScalarExpr): ScalarExpr => replaceExpr(child, nodeIds, replacements);
  switch (expr.op) {
    case "column":
    case "literal":
    case "param":
      return expr;
    case "cast": {
      const input = sub(expr.input);
      return input === expr.input ? expr : { ...expr, input };
    }
    case "not":
    case "isNull": {
      const arg = sub(expr.arg);
      return arg === expr.arg ? expr : { ...expr, arg };
    }
    case "compare":
    case "distinctFrom": {
      const left = sub(expr.left);
      const right = sub(expr.right);
      return left === expr.left && right === expr.right ? expr : { ...expr, left, right };
    }
    case "like": {
      const arg = sub(expr.arg);
      const pattern = sub(expr.pattern);
      return arg === expr.arg && pattern === expr.pattern ? expr : { ...expr, arg, pattern };
    }
    case "and":
    case "or":
    case "call": {
      const args = expr.args.map(sub);
      return args.some((next, i) => next !== expr.args[i]) ? { ...expr, args } : expr;
    }
    case "inList": {
      const arg = sub(expr.arg);
      const list = expr.list.map(sub);
      return arg !== expr.arg || list.some((next, i) => next !== expr.list[i])
        ? { ...expr, arg, list }
        : expr;
    }
    case "case": {
      const branches = expr.branches.map((b) => {
        const when = sub(b.when);
        const then = sub(b.then);
        return when !== b.when || then !== b.then ? { when, then } : b;
      });
      const otherwise = expr.otherwise === null ? null : sub(expr.otherwise);
      return otherwise !== expr.otherwise || branches.some((b, i) => b !== expr.branches[i])
        ? { ...expr, branches, otherwise }
        : expr;
    }
  }
}

function buildHoistProject(
  input: Rel,
  keepIndices: readonly number[],
  hoisted: readonly ExprStats[],
  nextId: () => number,
): Extract<Rel, { op: "project" }> {
  const exprs: ScalarExpr[] = [];
  const output: OutputColumn[] = [];
  for (const idx of keepIndices) {
    const col = input.output[idx];
    if (col === undefined) continue;
    exprs.push(column(idx, col.type));
    output.push(col);
  }
  for (let k = 0; k < hoisted.length; k += 1) {
    const entry = hoisted[k];
    if (entry === undefined) continue;
    exprs.push(entry.expr);
    output.push({
      name: `${NUL}cse ${String(k + 1)}${NUL}`,
      type: entry.expr.type,
      nullable: true,
    });
  }
  return {
    op: "project",
    id: nextId(),
    input,
    exprs,
    output,
  };
}

function isConstantBound(expr: ScalarExpr): boolean {
  if (expr.op === "literal" || expr.op === "param") return true;
  if (expr.op === "cast") return isConstantBound(expr.input);
  return false;
}

/**
 * True if a top-level conjunct of `scan.filter` may be pushed down by `TableScan`
 * (`exec/pushdown.ts` `pushable`): bare boolean column, `col <cmp> literal|param`,
 * `col IS [NOT] NULL`, or positive `col IN (literal|param...)` (including cast-wrapped constants).
 */
function hasZoneMapConjunct(expr: ScalarExpr): boolean {
  if (expr.op === "and") return expr.args.some(hasZoneMapConjunct);
  if (expr.op === "column") return expr.type.kind === "bool";
  if (expr.op === "compare") {
    return (
      (expr.left.op === "column" && isConstantBound(expr.right)) ||
      (expr.right.op === "column" && isConstantBound(expr.left))
    );
  }
  if (expr.op === "isNull") return expr.arg.op === "column";
  if (expr.op === "inList") {
    return !expr.negated && expr.arg.op === "column" && expr.list.every(isConstantBound);
  }
  return false;
}

/** True if `rel` is a keyed point lookup (or a filter directly over one) that must keep its fast shape. */
function isKeyLookupInput(rel: Rel): boolean {
  return rel.op === "keyLookup" || (rel.op === "filter" && rel.input.op === "keyLookup");
}

function optimizeProject(
  node: Extract<Rel, { op: "project" }>,
  nextId: () => number,
  initSlots: ReadonlySet<number>,
  depth = 0,
): Extract<Rel, { op: "project" }> {
  if (depth >= MAX_CSE_PASSES) return node;
  // Fast exit for pure column-passthrough projections (star joins, trims, aliases).
  if (node.exprs.every((e) => e.op === "column" || e.op === "literal" || e.op === "param")) {
    return node;
  }

  let input = node.input;
  let exprs = node.exprs;
  let changed = false;

  for (let pass = 0; pass < MAX_CSE_PASSES; pass += 1) {
    const roots: RootExpr[] = exprs.map((expr) => ({ expr, unconditional: true }));
    const analysis = analyzeRoots(roots, initSlots);
    const hoisted = selectHoistCandidates(roots, analysis);
    if (hoisted.length === 0) break;

    const inputLen = input.output.length;
    const tempReplacements = new Map<number, ScalarExpr>();
    for (let k = 0; k < hoisted.length; k += 1) {
      const entry = hoisted[k];
      if (entry === undefined) continue;
      tempReplacements.set(entry.id, column(inputLen + k, entry.expr.type));
    }
    const rewritten = exprs.map((e) => replaceExpr(e, analysis.nodeIds, tempReplacements));

    // Compact passthrough columns to only those still read by the consumer, preserving
    // `joinOutputDemand` when `input` is a join and avoiding carrying dead columns.
    const usedCols = new Set<number>();
    for (const e of rewritten) columnsIn(e, usedCols);
    const keptOrig: number[] = [];
    for (let i = 0; i < inputLen; i += 1) {
      if (usedCols.has(i)) keptOrig.push(i);
    }

    const indexRemap = new Map<number, number>();
    for (let pos = 0; pos < keptOrig.length; pos += 1) {
      const orig = keptOrig[pos];
      if (orig !== undefined) indexRemap.set(orig, pos);
    }
    for (let k = 0; k < hoisted.length; k += 1) {
      indexRemap.set(inputLen + k, keptOrig.length + k);
    }

    const remappedExprs = rewritten.map((e) => mapColumns(e, (idx) => indexRemap.get(idx) ?? idx));
    const hoistProj = buildHoistProject(input, keptOrig, hoisted, nextId);
    // Recursively optimize `hoistProj` in case hoisted expressions share or repeat subtrees internally.
    input = optimizeProject(hoistProj, nextId, initSlots, depth + 1);
    exprs = remappedExprs;
    changed = true;
  }

  return changed ? { ...node, input, exprs } : node;
}

function optimizeFilterExpr(
  input: Rel,
  predicate: ScalarExpr,
  origOutput: readonly OutputColumn[],
  origFilterId: number | null,
  nextId: () => number,
  initSlots: ReadonlySet<number>,
): Rel | null {
  let currentInput = input;
  let currentPredicate = predicate;
  let hoistedAny = false;

  for (let pass = 0; pass < MAX_CSE_PASSES; pass += 1) {
    const roots: RootExpr[] = [{ expr: currentPredicate, unconditional: true }];
    const analysis = analyzeRoots(roots, initSlots);
    const hoisted = selectHoistCandidates(roots, analysis);
    if (hoisted.length === 0) break;

    const inputLen = currentInput.output.length;
    const replacements = new Map<number, ScalarExpr>();
    for (let k = 0; k < hoisted.length; k += 1) {
      const entry = hoisted[k];
      if (entry === undefined) continue;
      replacements.set(entry.id, column(inputLen + k, entry.expr.type));
    }
    const rewritten = replaceExpr(currentPredicate, analysis.nodeIds, replacements);
    const allIndices = Array.from({ length: inputLen }, (_, i) => i);
    const hoistProj = buildHoistProject(currentInput, allIndices, hoisted, nextId);
    currentInput = optimizeProject(hoistProj, nextId, initSlots, 1);
    currentPredicate = rewritten;
    hoistedAny = true;
  }

  if (!hoistedAny) return null;

  const filterNode: Extract<Rel, { op: "filter" }> = {
    op: "filter",
    id: origFilterId ?? nextId(),
    input: currentInput,
    predicate: currentPredicate,
    output: currentInput.output,
  };

  // Trim appended hoisted columns back to the filter's exact original output schema.
  const trimExprs = origOutput.map((col, idx) => column(idx, col.type));
  return {
    op: "project",
    id: nextId(),
    input: filterNode,
    exprs: trimExprs,
    output: origOutput,
  };
}

function optimizeAggregate(
  node: Extract<Rel, { op: "aggregate" }>,
  nextId: () => number,
  initSlots: ReadonlySet<number>,
): Extract<Rel, { op: "aggregate" }> {
  let input = node.input;
  let groupBy = node.groupBy;
  let aggregates = node.aggregates;
  let changed = false;

  for (let pass = 0; pass < MAX_CSE_PASSES; pass += 1) {
    const roots: RootExpr[] = [];
    for (const agg of aggregates) {
      const unfiltered = agg.filter === null;
      if (agg.filter !== null) {
        roots.push({ expr: agg.filter, unconditional: true });
      }
      for (const arg of agg.args) {
        roots.push({ expr: arg, unconditional: unfiltered });
      }
      for (const key of agg.orderBy) {
        roots.push({ expr: key.expr, unconditional: unfiltered });
      }
    }
    if (roots.length === 0) break;

    const analysis = analyzeRoots(roots, initSlots);
    const hoisted = selectHoistCandidates(roots, analysis);
    if (hoisted.length === 0) break;

    const inputLen = input.output.length;
    const tempReplacements = new Map<number, ScalarExpr>();
    for (let k = 0; k < hoisted.length; k += 1) {
      const entry = hoisted[k];
      if (entry === undefined) continue;
      tempReplacements.set(entry.id, column(inputLen + k, entry.expr.type));
    }

    const rewrittenAggs: AggregateCall[] = aggregates.map((agg) => ({
      ...agg,
      args: agg.args.map((a) => replaceExpr(a, analysis.nodeIds, tempReplacements)),
      filter:
        agg.filter === null ? null : replaceExpr(agg.filter, analysis.nodeIds, tempReplacements),
      orderBy: agg.orderBy.map((key) => ({
        ...key,
        expr: replaceExpr(key.expr, analysis.nodeIds, tempReplacements),
      })),
    }));

    const usedCols = new Set<number>(groupBy);
    for (const agg of rewrittenAggs) {
      for (const a of agg.args) columnsIn(a, usedCols);
      if (agg.filter !== null) columnsIn(agg.filter, usedCols);
      for (const key of agg.orderBy) columnsIn(key.expr, usedCols);
    }

    const keptOrig: number[] = [];
    for (let i = 0; i < inputLen; i += 1) {
      if (usedCols.has(i)) keptOrig.push(i);
    }

    const indexRemap = new Map<number, number>();
    for (let pos = 0; pos < keptOrig.length; pos += 1) {
      const orig = keptOrig[pos];
      if (orig !== undefined) indexRemap.set(orig, pos);
    }
    for (let k = 0; k < hoisted.length; k += 1) {
      indexRemap.set(inputLen + k, keptOrig.length + k);
    }
    const remap = (idx: number): number => indexRemap.get(idx) ?? idx;

    const remappedGroupBy = groupBy.map(remap);
    const remappedAggs: AggregateCall[] = rewrittenAggs.map((agg) => ({
      ...agg,
      args: agg.args.map((a) => mapColumns(a, remap)),
      filter: agg.filter === null ? null : mapColumns(agg.filter, remap),
      orderBy: agg.orderBy.map((key) => ({ ...key, expr: mapColumns(key.expr, remap) })),
    }));

    const hoistProj = buildHoistProject(input, keptOrig, hoisted, nextId);
    input = optimizeProject(hoistProj, nextId, initSlots, 1);
    groupBy = remappedGroupBy;
    aggregates = remappedAggs;
    changed = true;
  }

  return changed ? { ...node, input, groupBy, aggregates } : node;
}

function isExistsMarkRight(node: Extract<Rel, { op: "join" }>): boolean {
  return (
    node.kind === "mark" &&
    node.residual === null &&
    node.right.op === "project" &&
    node.right.exprs.length === 1 &&
    node.right.exprs[0]?.op === "literal"
  );
}

/**
 * Runs Common Subexpression Elimination across a lowered `Rel` tree.
 *
 * Returns the original `Rel` reference unchanged whenever no operator in the subtree has a
 * hoistable repeated subexpression.
 */
export function eliminateCommonSubexpressions(
  rel: Rel,
  nextId: () => number,
  initSlots: ReadonlySet<number>,
  preserveExistsRoot = false,
): Rel {
  switch (rel.op) {
    case "scan": {
      if (rel.filter === null || hasZoneMapConjunct(rel.filter)) return rel;
      const baseScan: Extract<Rel, { op: "scan" }> = { ...rel, filter: null };
      const optimized = optimizeFilterExpr(
        baseScan,
        rel.filter,
        rel.output,
        null,
        nextId,
        initSlots,
      );
      return optimized ?? rel;
    }
    case "project": {
      const nextPreserve =
        preserveExistsRoot &&
        (rel.hiddenTrim === true ||
          rel.input.op === "aggregate" ||
          rel.input.op === "window" ||
          rel.input.op === "distinct" ||
          (rel.input.op === "filter" && rel.input.input.op === "aggregate"));
      const input = eliminateCommonSubexpressions(rel.input, nextId, initSlots, nextPreserve);
      const updated = input === rel.input ? rel : { ...rel, input };
      // Preserve EXISTS target-list adjacency checked by `directExistsPreventsSimplify`.
      if (
        preserveExistsRoot &&
        (input.op === "aggregate" ||
          input.op === "window" ||
          (input.op === "filter" && input.input.op === "aggregate"))
      ) {
        return updated;
      }
      // Preserve fast-point / sync point-read shapes over `keyLookup`.
      if (isKeyLookupInput(input)) return updated;
      return optimizeProject(updated, nextId, initSlots);
    }
    case "filter": {
      const input = eliminateCommonSubexpressions(rel.input, nextId, initSlots, false);
      const updated = input === rel.input ? rel : { ...rel, input };
      // Preserve EXISTS HAVING (`filter` directly over `aggregate`) adjacency.
      if (preserveExistsRoot && input.op === "aggregate") return updated;
      // Preserve fast-point / sync point-read shapes over `keyLookup`.
      if (isKeyLookupInput(input)) return updated;
      const optimized = optimizeFilterExpr(
        input,
        updated.predicate,
        updated.output,
        updated.id,
        nextId,
        initSlots,
      );
      return optimized ?? updated;
    }
    case "aggregate": {
      const input = eliminateCommonSubexpressions(rel.input, nextId, initSlots, false);
      const updated = input === rel.input ? rel : { ...rel, input };
      return optimizeAggregate(updated, nextId, initSlots);
    }
    case "limit":
    case "sort":
    case "distinct": {
      const input = eliminateCommonSubexpressions(rel.input, nextId, initSlots, preserveExistsRoot);
      return input === rel.input ? rel : { ...rel, input };
    }
    case "fetch":
    case "window":
    case "series":
    case "jsonRows":
    case "fts":
    case "modify": {
      const input = eliminateCommonSubexpressions(rel.input, nextId, initSlots, false);
      return input === rel.input ? rel : { ...rel, input };
    }
    case "join": {
      const left = eliminateCommonSubexpressions(rel.left, nextId, initSlots, false);
      let right: Rel;
      if (isExistsMarkRight(rel) && rel.right.op === "project") {
        const inner = eliminateCommonSubexpressions(rel.right.input, nextId, initSlots, true);
        right = inner === rel.right.input ? rel.right : { ...rel.right, input: inner };
      } else {
        right = eliminateCommonSubexpressions(rel.right, nextId, initSlots, false);
      }
      const updated = left === rel.left && right === rel.right ? rel : { ...rel, left, right };
      if (
        (updated.kind === "inner" || updated.kind === "cross") &&
        updated.residual !== null &&
        // The join searches a sorted build with these bounds; above it they would see every pair.
        joinRangeShape(updated.residual, updated.left.output.length) === null
      ) {
        const baseJoin: Extract<Rel, { op: "join" }> = { ...updated, residual: null };
        const optimized = optimizeFilterExpr(
          baseJoin,
          updated.residual,
          updated.output,
          null,
          nextId,
          initSlots,
        );
        if (optimized !== null) return optimized;
      }
      return updated;
    }
    case "setOp": {
      const inputs = rel.inputs.map((inp) =>
        eliminateCommonSubexpressions(inp, nextId, initSlots, false),
      );
      return inputs.some((next, i) => next !== rel.inputs[i]) ? { ...rel, inputs } : rel;
    }
    case "recursive": {
      const base = eliminateCommonSubexpressions(rel.base, nextId, initSlots, false);
      const step = eliminateCommonSubexpressions(rel.step, nextId, initSlots, false);
      return base === rel.base && step === rel.step ? rel : { ...rel, base, step };
    }
    case "apply": {
      const outer = eliminateCommonSubexpressions(rel.outer, nextId, initSlots, false);
      const inner = eliminateCommonSubexpressions(
        rel.inner,
        nextId,
        initSlots,
        rel.mode === "exists",
      );
      return outer === rel.outer && inner === rel.inner ? rel : { ...rel, outer, inner };
    }
    case "keyLookup":
    case "indexRange":
    case "input":
    case "values":
    case "workTableScan":
    case "cteScan":
      return rel;
  }
}
