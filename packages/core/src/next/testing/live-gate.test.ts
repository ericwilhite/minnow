import { describe, expect, it } from "vitest";
import { EXECUTOR_COSTS, type ParameterValue } from "../exec/executor.js";
import { compileExpr, selectTrue } from "../exec/kernels/compile.js";
import { OutputArena } from "../exec/kernels/vectors.js";
import { derivePlanGate, type PlanGate, type TableReferenceGate } from "../exec/live-gate.js";
import { bindParameter } from "../exec/parameters.js";
import type { PhysicalPlan, Rel, ScalarExpr } from "../ir/ir.js";
import { createLowerer } from "../lower/create.js";
import type { LoweredQuery, LoweringContext } from "../lower/lowerer.js";
import { MemoryCatalog } from "../lower/memory-catalog.js";
import { Governor } from "../memory/governor.js";
import { evalConstScalar } from "../owner/const-eval.js";
import type { PhysicalType } from "../types.js";
import type { FlatVector } from "../vector/vector.js";

const lowerer = createLowerer({ evalConst: evalConstScalar });

function createDb(...ddl: string[]) {
  const catalog = new MemoryCatalog();
  const context = (rowCount = 10_000): LoweringContext => ({
    catalog: catalog.view,
    statistics: { table: () => ({ rowCount, column: () => null }) },
    costs: EXECUTOR_COSTS,
  });
  for (const sql of ddl) {
    const stmt = lowerer.lower(sql, context());
    if (stmt.kind !== "ddl" || stmt.change === null) throw new Error(`Expected DDL: ${sql}`);
    catalog.apply(stmt.change);
  }
  const lowerQuery = (sql: string, rowCount = 10_000): LoweredQuery => {
    const stmt = lowerer.lower(sql, context(rowCount));
    if (stmt.kind !== "query") throw new Error(`Expected query: ${sql}`);
    return stmt;
  };
  const gate = (sql: string, rowCount = 10_000): { lowered: LoweredQuery; gate: PlanGate } => {
    const lowered = lowerQuery(sql, rowCount);
    return { lowered, gate: derivePlanGate(lowered.plan, lowered.reads, catalog.view) };
  };
  const colId = (tableName: string, colName: string): number => {
    const table = catalog.view.tableByName(tableName);
    const col = table?.columns.find((c) => c.name === colName);
    if (col === undefined) throw new Error(`Missing column ${tableName}.${colName}`);
    return col.id;
  };
  const tableId = (tableName: string): number => {
    const table = catalog.view.tableByName(tableName);
    if (table === undefined) throw new Error(`Missing table ${tableName}`);
    return table.id;
  };
  const colNames = (tableName: string, ids: readonly number[]): string[] => {
    const table = catalog.view.tableByName(tableName);
    if (table === undefined) throw new Error(`Missing table ${tableName}`);
    return ids.map((id) => table.columns.find((c) => c.id === id)?.name ?? `#${String(id)}`);
  };
  return { catalog, lowerQuery, gate, colId, tableId, colNames };
}

function mustGated(gate: PlanGate): Extract<PlanGate, { kind: "gated" }> {
  expect(gate.kind).toBe("gated");
  if (gate.kind !== "gated") throw new Error(`Expected gated, got ${gate.reason}`);
  return gate;
}

function refsFor(
  gate: PlanGate,
  db: ReturnType<typeof createDb>,
  tableName: string,
): readonly TableReferenceGate[] {
  const gated = mustGated(gate);
  const refs = gated.byTable.get(db.tableId(tableName));
  if (refs === undefined) throw new Error(`No gate references for ${tableName}`);
  return refs;
}

function onlyRef(
  gate: PlanGate,
  db: ReturnType<typeof createDb>,
  tableName: string,
): TableReferenceGate {
  const refs = refsFor(gate, db, tableName);
  expect(refs).toHaveLength(1);
  const first = refs[0];
  if (first === undefined) throw new Error(`Expected 1 ref for ${tableName}`);
  return first;
}

/** Evaluates a gate filter on one row of values using the real executor expression compiler. */
function evalGateFilter(
  ref: TableReferenceGate,
  tableName: string,
  db: ReturnType<typeof createDb>,
  row: Record<string, ParameterValue>,
  params: readonly ParameterValue[] = [],
  paramTypes: readonly PhysicalType[] = [],
): "pass" | "fail" | "error" {
  if (ref.filter === null) return "pass";
  const governor = new Governor(16 << 20);
  const grant = governor.tryAdmit({
    label: "gate-test",
    minimumBytes: 4 << 20,
    spillable: false,
  });
  if (grant === null) throw new Error("Failed to reserve test grant");
  const arena = new OutputArena(grant, 4);
  try {
    const table = db.catalog.view.tableByName(tableName);
    if (table === undefined) throw new Error(`Missing table ${tableName}`);
    const columns: FlatVector[] = ref.filterColumns.map((id, idx) => {
      const colName = table.columns.find((c) => c.id === id)?.name;
      const type = ref.filterTypes[idx];
      if (type === undefined) throw new Error(`Missing filter type at ${String(idx)}`);
      const value: ParameterValue =
        colName !== undefined && colName in row ? (row[colName] ?? null) : null;
      return bindParameter(type, value, idx, grant);
    });
    const boundParams: FlatVector[] = paramTypes.map((type, slot) =>
      bindParameter(type, params[slot] ?? null, slot, grant),
    );
    const compiled = compileExpr(ref.filter, {
      arena,
      input: ref.filterTypes,
      params: { slots: boundParams },
    });
    const out = { rows: new Uint16Array(4), count: 0 };
    selectTrue(compiled, { length: 1, columns, selection: null }, null, out);
    return out.count === 1 ? "pass" : "fail";
  } catch {
    return "error";
  } finally {
    arena.close();
    grant.close();
  }
}

function collectOps(plan: PhysicalPlan): Set<string> {
  const ops = new Set<string>();
  const visit = (rel: Rel): void => {
    ops.add(rel.op);
    switch (rel.op) {
      case "scan":
      case "keyLookup":
      case "indexRange":
      case "input":
      case "values":
      case "workTableScan":
      case "cteScan":
        return;
      case "join":
        visit(rel.left);
        visit(rel.right);
        return;
      case "setOp":
        for (const input of rel.inputs) visit(input);
        return;
      case "recursive":
        visit(rel.base);
        visit(rel.step);
        return;
      case "apply":
        visit(rel.outer);
        visit(rel.inner);
        return;
      default:
        visit(rel.input);
    }
  };
  visit(plan.root);
  for (const init of plan.initPlans) visit(init.plan);
  for (const cte of plan.ctePlans ?? []) visit(cte.plan);
  for (const shared of plan.sharedPlans ?? []) visit(shared.plan);
  return ops;
}

const SCHEMA = [
  "CREATE TYPE status_enum AS ENUM ('open', 'closed', 'pending')",
  "CREATE TABLE items (id INTEGER PRIMARY KEY, g INTEGER NOT NULL, x INTEGER, tag TEXT NOT NULL, score DOUBLE PRECISION, note TEXT, st status_enum NOT NULL, payload JSONB)",
  "CREATE INDEX items_g_idx ON items (g)",
  "CREATE INDEX items_g_x_idx ON items (g, x)",
  "CREATE INDEX items_tag_idx ON items (tag)",
  "CREATE INDEX items_st_idx ON items (st)",
  "CREATE TABLE parents (id INTEGER PRIMARY KEY, g INTEGER NOT NULL, label TEXT, parent_id INTEGER)",
  "CREATE INDEX parents_g_idx ON parents (g)",
  "CREATE TABLE children (id INTEGER PRIMARY KEY, parent_id INTEGER NOT NULL, k INTEGER NOT NULL, v INTEGER, active BOOLEAN NOT NULL)",
  "CREATE INDEX children_parent_idx ON children (parent_id)",
  "CREATE INDEX children_k_idx ON children (k)",
  "CREATE SEQUENCE seq1",
  "CREATE VIEW open_items AS SELECT id, g, x FROM items WHERE st = 'open'",
];

describe("derivePlanGate: gated plan shapes", () => {
  it("gates a table scan with WHERE filter and tracks read columns", () => {
    const db = createDb(...SCHEMA);
    // Unindexed column `score` forces a table scan.
    const { lowered, gate } = db.gate("SELECT id, note FROM items WHERE score > 10.5");
    expect(collectOps(lowered.plan).has("scan")).toBe(true);
    const ref = onlyRef(gate, db, "items");
    expect(ref.filter).not.toBeNull();
    expect(db.colNames("items", ref.filterColumns)).toEqual(["score"]);
    expect(db.colNames("items", ref.readColumns).sort()).toEqual(["id", "note", "score"]);
    expect(evalGateFilter(ref, "items", db, { score: 11 })).toBe("pass");
    expect(evalGateFilter(ref, "items", db, { score: 10.5 })).toBe("fail");
    expect(evalGateFilter(ref, "items", db, { score: null })).toBe("fail");
  });

  it("gates an unfiltered scan and count(*) with empty readColumns", () => {
    const db = createDb(...SCHEMA);
    const r1 = onlyRef(db.gate("SELECT id FROM items").gate, db, "items");
    expect(r1.filter).toBeNull();
    expect(db.colNames("items", r1.readColumns)).toEqual(["id"]);

    const r2 = onlyRef(db.gate("SELECT count(*) FROM items").gate, db, "items");
    expect(r2.filter).toBeNull();
    expect(r2.readColumns).toEqual([]);
  });

  it("reconstructs conditions from unique keyLookup (single, IN list, = ANY) and keeps residual filter", () => {
    const db = createDb(...SCHEMA);

    // Single PK lookup + residual filter directly above keyLookup.
    const single = db.gate("SELECT note FROM items WHERE id = 42 AND score > 5");
    expect(collectOps(single.lowered.plan).has("keyLookup")).toBe(true);
    expect(collectOps(single.lowered.plan).has("filter")).toBe(true);
    const rSingle = onlyRef(single.gate, db, "items");
    expect(db.colNames("items", rSingle.filterColumns).sort()).toEqual(["id", "score"]);
    expect(db.colNames("items", rSingle.readColumns).sort()).toEqual(["id", "note", "score"]);
    expect(evalGateFilter(rSingle, "items", db, { id: 42, score: 6 })).toBe("pass");
    expect(evalGateFilter(rSingle, "items", db, { id: 42, score: 3 })).toBe("fail");
    expect(evalGateFilter(rSingle, "items", db, { id: 43, score: 6 })).toBe("fail");

    // IN-list keyLookup.
    const inList = db.gate("SELECT id FROM items WHERE id IN (1, 3, 5)");
    expect(collectOps(inList.lowered.plan).has("keyLookup")).toBe(true);
    const rIn = onlyRef(inList.gate, db, "items");
    expect(evalGateFilter(rIn, "items", db, { id: 3 })).toBe("pass");
    expect(evalGateFilter(rIn, "items", db, { id: 2 })).toBe("fail");

    // = ANY($1) keyLookup with placeholder parameter.
    const anyParam = db.gate("SELECT id FROM items WHERE id = ANY($1)");
    expect(collectOps(anyParam.lowered.plan).has("keyLookup")).toBe(true);
    const anyGated = mustGated(anyParam.gate);
    const rAny = onlyRef(anyGated, db, "items");
    expect(evalGateFilter(rAny, "items", db, { id: 7 }, [[7, 9]], anyGated.parameterTypes)).toBe(
      "pass",
    );
    expect(evalGateFilter(rAny, "items", db, { id: 8 }, [[7, 9]], anyGated.parameterTypes)).toBe(
      "fail",
    );
  });

  it("reconstructs conditions from indexRange (equality, range, composite, and narrowed count(*))", () => {
    const db = createDb(...SCHEMA);

    // Narrowed count(*) over an ordered index: narrowReads drops `g` from rel.columns,
    // yet the gate must reconstruct `g = 7` and keep `g` in readColumns.
    const narrowed = db.gate("SELECT count(*) FROM items WHERE g = 7");
    expect(collectOps(narrowed.lowered.plan).has("indexRange")).toBe(true);
    const rNarrow = onlyRef(narrowed.gate, db, "items");
    expect(db.colNames("items", rNarrow.filterColumns)).toEqual(["g"]);
    expect(db.colNames("items", rNarrow.readColumns)).toEqual(["g"]);
    expect(evalGateFilter(rNarrow, "items", db, { g: 7 })).toBe("pass");
    expect(evalGateFilter(rNarrow, "items", db, { g: 8 })).toBe("fail");

    // Composite index range with equality prefix + exclusive/inclusive range bounds.
    const composite = db.gate("SELECT id FROM items WHERE g = 3 AND x > 10 AND x <= 20");
    expect(collectOps(composite.lowered.plan).has("indexRange")).toBe(true);
    const rComp = onlyRef(composite.gate, db, "items");
    expect(evalGateFilter(rComp, "items", db, { g: 3, x: 15 })).toBe("pass");
    expect(evalGateFilter(rComp, "items", db, { g: 3, x: 20 })).toBe("pass");
    expect(evalGateFilter(rComp, "items", db, { g: 3, x: 10 })).toBe("fail");
    expect(evalGateFilter(rComp, "items", db, { g: 3, x: 21 })).toBe("fail");
    expect(evalGateFilter(rComp, "items", db, { g: 4, x: 15 })).toBe("fail");
    expect(evalGateFilter(rComp, "items", db, { g: 3, x: null })).toBe("fail");

    // Equality-only index (ENUM) keyLookup.
    const enumEq = db.gate("SELECT id FROM items WHERE st = 'open'");
    const rEnum = onlyRef(enumEq.gate, db, "items");
    expect(evalGateFilter(rEnum, "items", db, { st: "open" })).toBe("pass");
    expect(evalGateFilter(rEnum, "items", db, { st: "closed" })).toBe("fail");
  });

  it("keeps user placeholder parameters ($1) in the gate", () => {
    const db = createDb(...SCHEMA);
    const gated = mustGated(
      db.gate("SELECT id, note FROM items WHERE g = $1 AND score >= $2").gate,
    );
    expect(gated.placeholderCount).toBe(2);
    const ref = onlyRef(gated, db, "items");
    expect(
      evalGateFilter(ref, "items", db, { g: 5, score: 2.0 }, [5, 1.5], gated.parameterTypes),
    ).toBe("pass");
    expect(
      evalGateFilter(ref, "items", db, { g: 5, score: 1.0 }, [5, 1.5], gated.parameterTypes),
    ).toBe("fail");
    expect(
      evalGateFilter(ref, "items", db, { g: 6, score: 2.0 }, [5, 1.5], gated.parameterTypes),
    ).toBe("fail");
  });

  it("keeps separate gates for every reference of a self-join", () => {
    const db = createDb(...SCHEMA);
    const refs = refsFor(
      db.gate(
        "SELECT a.id, b.id FROM parents a JOIN parents b ON a.id = b.parent_id WHERE a.g = 1 AND b.g = 2",
      ).gate,
      db,
      "parents",
    );
    expect(refs).toHaveLength(2);
    const passesAny = (row: Record<string, ParameterValue>) =>
      refs.some((r) => evalGateFilter(r, "parents", db, row) === "pass");
    expect(passesAny({ g: 1 })).toBe(true);
    expect(passesAny({ g: 2 })).toBe(true);
    expect(passesAny({ g: 3 })).toBe(false);
  });

  it("leaves WHERE on the nullable side of an outer join out of the nullable table's gate", () => {
    const db = createDb(...SCHEMA);
    // Anti-join pattern via LEFT JOIN ... WHERE c.id IS NULL: inserting a child with matching
    // parent_id removes the NULL-extended row, so `c.id IS NULL` must NOT gate `children`.
    const leftAnti = db.gate(
      "SELECT p.id FROM parents p LEFT JOIN children c ON p.id = c.parent_id WHERE p.g = 1 AND c.id IS NULL",
    );
    const pRef = onlyRef(leftAnti.gate, db, "parents");
    const cRef = onlyRef(leftAnti.gate, db, "children");
    expect(evalGateFilter(pRef, "parents", db, { g: 1 })).toBe("pass");
    expect(evalGateFilter(pRef, "parents", db, { g: 2 })).toBe("fail");
    expect(cRef.filter).toBeNull();

    // ON condition pushed onto the nullable side IS a sound gate (row failing ON never matches).
    const onPred = db.gate(
      "SELECT p.id, c.v FROM parents p LEFT JOIN children c ON p.id = c.parent_id AND c.k = 9 WHERE p.g = 1",
    );
    const cOnRef = onlyRef(onPred.gate, db, "children");
    expect(evalGateFilter(cOnRef, "children", db, { k: 9 })).toBe("pass");
    expect(evalGateFilter(cOnRef, "children", db, { k: 10 })).toBe("fail");

    // FULL OUTER JOIN: WHERE on either side sits above the join, so neither scan takes it.
    const full = db.gate(
      "SELECT p.id, c.id FROM parents p FULL JOIN children c ON p.id = c.parent_id WHERE c.v IS NULL",
    );
    expect(onlyRef(full.gate, db, "parents").filter).toBeNull();
    expect(onlyRef(full.gate, db, "children").filter).toBeNull();
  });

  it("leaves HAVING on aggregates and aggregate FILTER out of the gate, while keeping pushed group keys", () => {
    const db = createDb(...SCHEMA);
    // HAVING on sum(x) stays above aggregate; WHERE g > 5 is on scan.
    const havingAgg = db.gate(
      "SELECT g, sum(x) FROM items WHERE g > 5 GROUP BY g HAVING sum(x) > 100",
    );
    const rAgg = onlyRef(havingAgg.gate, db, "items");
    expect(db.colNames("items", rAgg.filterColumns)).toEqual(["g"]);
    expect(db.colNames("items", rAgg.readColumns).sort()).toEqual(["g", "x"]);
    expect(evalGateFilter(rAgg, "items", db, { g: 6 })).toBe("pass");
    expect(evalGateFilter(rAgg, "items", db, { g: 5 })).toBe("fail");

    // HAVING on group key g = 7 is pushed down by filter-pushdown into the scan.
    const havingKey = db.gate("SELECT g, count(*) FROM items GROUP BY g HAVING g = 7");
    const rKey = onlyRef(havingKey.gate, db, "items");
    expect(evalGateFilter(rKey, "items", db, { g: 7 })).toBe("pass");
    expect(evalGateFilter(rKey, "items", db, { g: 8 })).toBe("fail");

    // Aggregate FILTER (WHERE ...) must NOT become a scan gate.
    const aggFilter = db.gate("SELECT count(*) FILTER (WHERE g = 1), count(*) FROM items");
    const rFilt = onlyRef(aggFilter.gate, db, "items");
    expect(rFilt.filter).toBeNull();
    expect(db.colNames("items", rFilt.readColumns)).toEqual(["g"]);
  });

  it("walks initPlans, semi/anti/mark joins, correlated apply, views, sharedPlans, setOps, windows, distinct, series, jsonRows, and recursive CTEs", () => {
    const db = createDb(...SCHEMA);

    // Uncorrelated initPlan: outer `g = 1` stays in gate, `x = (SELECT ...)` is dropped
    // (slot >= placeholderCount), and the initPlan's table `children` gets its own gate.
    const init = db.gate(
      "SELECT id FROM items WHERE g = 1 AND x = (SELECT max(v) FROM children WHERE k = 4)",
    );
    expect(init.lowered.plan.initPlans.length).toBeGreaterThan(0);
    const iRef = onlyRef(init.gate, db, "items");
    const cRef = onlyRef(init.gate, db, "children");
    expect(db.colNames("items", iRef.filterColumns)).toEqual(["g"]);
    expect(db.colNames("items", iRef.readColumns).sort()).toEqual(["g", "id", "x"]);
    expect(evalGateFilter(iRef, "items", db, { g: 1 })).toBe("pass");
    expect(evalGateFilter(iRef, "items", db, { g: 2 })).toBe("fail");
    expect(evalGateFilter(cRef, "children", db, { k: 4 })).toBe("pass");
    expect(evalGateFilter(cRef, "children", db, { k: 5 })).toBe("fail");

    // Correlated `apply` node: non-throwing correlated binding (`slot >= placeholderCount`) is
    // left out while inner static `c.k = 9` stays, and `parent_id` stays in readColumns.
    const parentBase = db.lowerQuery("SELECT id FROM parents WHERE g = 2");
    const childScanId = db.tableId("children");
    const cParentId = db.colId("children", "parent_id");
    const cK = db.colId("children", "k");
    const int4: PhysicalType = { kind: "int32", bits: 32 };
    const bool: PhysicalType = { kind: "bool" };
    const lit9: ScalarExpr = {
      op: "literal",
      type: int4,
      value: {
        form: "flat",
        type: int4,
        length: 1,
        validity: null,
        data: { layout: "i32", values: Int32Array.of(9) },
      },
    };
    const lit1: ScalarExpr = {
      op: "literal",
      type: int4,
      value: {
        form: "flat",
        type: int4,
        length: 1,
        validity: null,
        data: { layout: "i32", values: Int32Array.of(1) },
      },
    };
    const applyPlan: PhysicalPlan = {
      ...parentBase.plan,
      parameters: [int4],
      placeholderCount: 0,
      root: {
        op: "apply",
        id: 90,
        mode: "exists",
        outer: parentBase.plan.root,
        inner: {
          op: "scan",
          id: 91,
          tableId: childScanId,
          columns: [cParentId, cK],
          filter: {
            op: "and",
            args: [
              {
                op: "compare",
                cmp: "=",
                left: { op: "column", index: 0, type: int4 },
                right: { op: "param", slot: 0, type: int4 },
                collation: null,
                type: bool,
              },
              {
                op: "compare",
                cmp: "=",
                left: { op: "column", index: 1, type: int4 },
                right: lit9,
                collation: null,
                type: bool,
              },
            ],
            type: bool,
          },
          runtimeFilters: [],
          emitLocator: false,
          output: [
            { name: "parent_id", type: int4, nullable: false },
            { name: "k", type: int4, nullable: false },
          ],
        },
        bindings: [{ slot: 0, expr: { op: "column", index: 0, type: int4 } }],
        quantified: null,
        memoize: true,
        output: [...parentBase.plan.root.output, { name: "exists", type: bool, nullable: false }],
      },
    };
    const appliedGate = derivePlanGate(
      applyPlan,
      [db.tableId("parents"), childScanId],
      db.catalog.view,
    );
    const pApp = onlyRef(appliedGate, db, "parents");
    const cApp = onlyRef(appliedGate, db, "children");
    expect(evalGateFilter(pApp, "parents", db, { g: 2 })).toBe("pass");
    expect(evalGateFilter(pApp, "parents", db, { g: 3 })).toBe("fail");
    expect(evalGateFilter(cApp, "children", db, { k: 9 })).toBe("pass");
    expect(evalGateFilter(cApp, "children", db, { k: 10 })).toBe("fail");
    expect(db.colNames("children", cApp.readColumns).sort()).toEqual(["k", "parent_id"]);

    // Throwing correlated predicate before a static conjunct stops keeping later conjuncts.
    const throwingApplyPlan: PhysicalPlan = {
      ...applyPlan,
      root: {
        ...(applyPlan.root as Extract<Rel, { op: "apply" }>),
        inner: {
          op: "scan",
          id: 92,
          tableId: childScanId,
          columns: [cParentId, cK],
          filter: {
            op: "and",
            args: [
              {
                op: "compare",
                cmp: "=",
                left: {
                  op: "call",
                  fn: "div",
                  args: [lit1, { op: "param", slot: 0, type: int4 }],
                  type: int4,
                },
                right: lit1,
                collation: null,
                type: bool,
              },
              {
                op: "compare",
                cmp: "=",
                left: { op: "column", index: 1, type: int4 },
                right: lit9,
                collation: null,
                type: bool,
              },
            ],
            type: bool,
          },
          runtimeFilters: [],
          emitLocator: false,
          output: [
            { name: "parent_id", type: int4, nullable: false },
            { name: "k", type: int4, nullable: false },
          ],
        },
      },
    };
    const throwingApplyGate = derivePlanGate(
      throwingApplyPlan,
      [db.tableId("parents"), childScanId],
      db.catalog.view,
    );
    expect(onlyRef(throwingApplyGate, db, "children").filter).toBeNull();

    // Decorrelated semi/anti/mark joins.
    const semi = db.gate(
      "SELECT p.id FROM parents p WHERE p.g = 2 AND EXISTS (SELECT 1 FROM children c WHERE c.parent_id = p.id AND c.k = 9)",
    );
    expect(evalGateFilter(onlyRef(semi.gate, db, "children"), "children", db, { k: 9 })).toBe(
      "pass",
    );
    expect(evalGateFilter(onlyRef(semi.gate, db, "children"), "children", db, { k: 10 })).toBe(
      "fail",
    );

    const mark = db.gate(
      "SELECT p.id, p.id IN (SELECT c.parent_id FROM children c WHERE c.k = 9) FROM parents p WHERE p.g = 2",
    );
    expect(evalGateFilter(onlyRef(mark.gate, db, "children"), "children", db, { k: 9 })).toBe(
      "pass",
    );
    expect(evalGateFilter(onlyRef(mark.gate, db, "children"), "children", db, { k: 10 })).toBe(
      "fail",
    );

    // Repeated non-volatile CTE producing `sharedPlans`.
    const shared = db.gate(
      "WITH agg AS (SELECT g, count(*) AS cnt FROM items WHERE score > 5 GROUP BY g) SELECT a.g, b.cnt FROM agg a JOIN agg b ON a.g = b.g",
    );
    expect((shared.lowered.plan.sharedPlans?.length ?? 0) > 0).toBe(true);
    const sharedRef = onlyRef(shared.gate, db, "items");
    expect(evalGateFilter(sharedRef, "items", db, { score: 6 })).toBe("pass");
    expect(evalGateFilter(sharedRef, "items", db, { score: 4 })).toBe("fail");

    // View expansion.
    const view = db.gate("SELECT id FROM open_items WHERE g = 5");
    const vRef = onlyRef(view.gate, db, "items");
    expect(evalGateFilter(vRef, "items", db, { g: 5, st: "open" })).toBe("pass");
    expect(evalGateFilter(vRef, "items", db, { g: 5, st: "closed" })).toBe("fail");
    expect(evalGateFilter(vRef, "items", db, { g: 6, st: "open" })).toBe("fail");

    // UNION ALL over two tables.
    const union = db.gate(
      "SELECT id FROM parents WHERE g = 1 UNION ALL SELECT id FROM children WHERE k = 2",
    );
    expect(collectOps(union.lowered.plan).has("setOp")).toBe(true);
    expect(evalGateFilter(onlyRef(union.gate, db, "parents"), "parents", db, { g: 1 })).toBe(
      "pass",
    );
    expect(evalGateFilter(onlyRef(union.gate, db, "parents"), "parents", db, { g: 2 })).toBe(
      "fail",
    );
    expect(evalGateFilter(onlyRef(union.gate, db, "children"), "children", db, { k: 2 })).toBe(
      "pass",
    );
    expect(evalGateFilter(onlyRef(union.gate, db, "children"), "children", db, { k: 3 })).toBe(
      "fail",
    );

    // DISTINCT + Window + Sort + Limit.
    const dist = db.gate("SELECT DISTINCT tag FROM items WHERE g = 4");
    const dRef = onlyRef(dist.gate, db, "items");
    expect(db.colNames("items", dRef.readColumns).sort()).toEqual(["g", "tag"]);
    expect(evalGateFilter(dRef, "items", db, { g: 4 })).toBe("pass");
    expect(evalGateFilter(dRef, "items", db, { g: 5 })).toBe("fail");
    // Explicit `distinct` IR operator.
    const distPlan: PhysicalPlan = {
      ...dist.lowered.plan,
      root: {
        op: "distinct",
        id: 98,
        input: dist.lowered.plan.root,
        output: dist.lowered.plan.root.output,
      },
    };
    expect(
      evalGateFilter(
        onlyRef(derivePlanGate(distPlan, dist.lowered.reads, db.catalog.view), db, "items"),
        "items",
        db,
        { g: 4 },
      ),
    ).toBe("pass");

    const win = db.gate(
      "SELECT id, row_number() OVER (PARTITION BY g ORDER BY score DESC) FROM items WHERE g = 4 LIMIT 10",
    );
    expect(collectOps(win.lowered.plan).has("window")).toBe(true);
    const wRef = onlyRef(win.gate, db, "items");
    expect(db.colNames("items", wRef.readColumns).sort()).toEqual(["g", "id", "score"]);
    expect(evalGateFilter(wRef, "items", db, { g: 4 })).toBe("pass");
    expect(evalGateFilter(wRef, "items", db, { g: 5 })).toBe("fail");

    // generate_series + jsonb_array_elements (`series` and `jsonRows` operators).
    const series = db.gate(
      "SELECT i.id, s.n FROM items i JOIN generate_series(1, 3) AS s(n) ON i.g = s.n WHERE i.score > 1",
    );
    expect(collectOps(series.lowered.plan).has("series")).toBe(true);
    expect(series.gate.kind).toBe("gated");

    const jsonRows = db.gate(
      "SELECT i.id, elem FROM items i, jsonb_array_elements(i.payload) AS elem WHERE i.g = 2",
    );
    expect(collectOps(jsonRows.lowered.plan).has("jsonRows")).toBe(true);
    expect(db.colNames("items", onlyRef(jsonRows.gate, db, "items").readColumns)).toContain(
      "payload",
    );

    // Recursive CTE.
    const rec = db.gate(
      "WITH RECURSIVE tree AS (SELECT id, parent_id FROM parents WHERE g = 1 UNION ALL SELECT p.id, p.parent_id FROM parents p JOIN tree t ON p.parent_id = t.id WHERE p.g = 2) SELECT id FROM tree",
    );
    expect(collectOps(rec.lowered.plan).has("recursive")).toBe(true);
    expect(collectOps(rec.lowered.plan).has("workTableScan")).toBe(true);
    const recRefs = refsFor(rec.gate, db, "parents");
    expect(recRefs).toHaveLength(2);
    expect(recRefs.some((r) => evalGateFilter(r, "parents", db, { g: 1 }) === "pass")).toBe(true);
    expect(recRefs.some((r) => evalGateFilter(r, "parents", db, { g: 2 }) === "pass")).toBe(true);
    expect(recRefs.some((r) => evalGateFilter(r, "parents", db, { g: 3 }) === "pass")).toBe(false);
  });

  it("ignores pageFirst keySlots/nullArrayReadsAll/pageAttempts and OrderedPage/KeyEnds/fallbackRange hints", () => {
    const db = createDb(...SCHEMA);
    // Page-first over LEFT JOIN with large tables triggers keySlots + right-join.
    const paged = db.gate(
      "SELECT p.id, c.v FROM parents p LEFT JOIN children c ON p.id = c.parent_id AND c.k = 5 ORDER BY p.g LIMIT 20",
      50_000,
    );
    expect(onlyRef(paged.gate, db, "parents").filter).toBeNull();
    const cRef = onlyRef(paged.gate, db, "children");
    expect(db.colNames("children", cRef.filterColumns)).toEqual(["k"]);
    expect(evalGateFilter(cRef, "children", db, { k: 5 })).toBe("pass");
    expect(evalGateFilter(cRef, "children", db, { k: 6 })).toBe("fail");

    // Inner join with ORDER BY + LIMIT over large tables produces a `pageAttempt` in `sharedPlans`.
    const attempt = db.gate(
      "SELECT p.id, c.v FROM parents p JOIN children c ON p.id = c.parent_id WHERE c.k = 5 ORDER BY p.g LIMIT 20",
      50_000,
    );
    expect(attempt.lowered.plan.sharedPlans?.some((s) => s.attempt !== undefined)).toBe(true);
    expect(onlyRef(attempt.gate, db, "parents").filter).toBeNull();
    const cAtt = onlyRef(attempt.gate, db, "children");
    expect(evalGateFilter(cAtt, "children", db, { k: 5 })).toBe("pass");
    expect(evalGateFilter(cAtt, "children", db, { k: 6 })).toBe("fail");
  });

  it("preserves final-plan condition order for filter errors and stops after throwing runtime-param conjuncts", () => {
    const db = createDb(...SCHEMA);
    // Guarded error: `score > 0 AND 10 / x > 1`.
    const rGuarded = onlyRef(
      db.gate("SELECT id FROM items WHERE score > 0 AND 10 / x > 1").gate,
      db,
      "items",
    );
    expect(evalGateFilter(rGuarded, "items", db, { score: -1, x: 0 })).toBe("fail");
    expect(evalGateFilter(rGuarded, "items", db, { score: 1, x: 0 })).toBe("error");

    // Equal-cost expressions keep their written order: `10 / x > 1` runs BEFORE `10 / g > 1`.
    const rFirst = onlyRef(
      db.gate("SELECT id FROM items WHERE 10 / x > 1 AND 10 / g > 1").gate,
      db,
      "items",
    );
    expect(evalGateFilter(rFirst, "items", db, { x: 0, g: 20 })).toBe("error");
    expect(evalGateFilter(rFirst, "items", db, { x: 20, g: 0 })).toBe("fail");

    // Init-plan slot BEFORE a static conjunct: dropping the init-plan conjunct must also drop
    // conjuncts after it so the gate cannot hide a 21000 error from the initPlan.
    const rInitFirst = onlyRef(
      db.gate("SELECT id FROM items WHERE x = (SELECT v FROM children) AND score > 0").gate,
      db,
      "items",
    );
    expect(rInitFirst.filter).toBeNull();
  });

  it("walks synthetic ctePlans entries and handles constant VALUES queries", () => {
    const db = createDb(...SCHEMA);
    const valGate = mustGated(db.gate("SELECT 1 + 2").gate);
    expect(valGate.byTable.size).toBe(0);

    // Synthetic non-volatile ctePlans entry referenced by cteScan.
    const base = db.lowerQuery("SELECT id FROM items WHERE score > 10");
    const itemsId = db.tableId("items");
    const ctePlan: PhysicalPlan = {
      ...base.plan,
      root: { op: "cteScan", id: 99, slot: 0, output: base.plan.root.output },
      ctePlans: [{ slot: 0, plan: base.plan.root }],
    };
    const cteRef = onlyRef(derivePlanGate(ctePlan, [itemsId], db.catalog.view), db, "items");
    expect(evalGateFilter(cteRef, "items", db, { score: 11 })).toBe("pass");
    expect(evalGateFilter(cteRef, "items", db, { score: 5 })).toBe("fail");
  });
});

describe("derivePlanGate: alwaysRun cases and structural safety", () => {
  it("always runs for volatile functions, clock functions, and sequences", () => {
    const db = createDb(...SCHEMA);
    expect(db.gate("SELECT id, random() FROM items WHERE g = 1").gate).toEqual({
      kind: "alwaysRun",
      reason: "volatile",
    });
    expect(db.gate("SELECT id, gen_random_uuid() FROM items WHERE g = 1").gate).toEqual({
      kind: "alwaysRun",
      reason: "volatile",
    });
    expect(db.gate("SELECT id FROM items WHERE g = 1 AND score > random()").gate).toEqual({
      kind: "alwaysRun",
      reason: "volatile",
    });
    expect(db.gate("SELECT id, now() FROM items WHERE g = 1").gate).toEqual({
      kind: "alwaysRun",
      reason: "clock",
    });
    expect(db.gate("SELECT id, CURRENT_DATE FROM items WHERE g = 1").gate).toEqual({
      kind: "alwaysRun",
      reason: "clock",
    });
    expect(db.gate("SELECT id, nextval('seq1') FROM items WHERE g = 1").gate).toEqual({
      kind: "alwaysRun",
      reason: "volatile",
    });
    // currval does NOT set plan.volatile; expression audit must catch it as sequence.
    const currval = db.gate("SELECT id, currval('seq1') FROM items WHERE g = 1");
    expect(currval.lowered.plan.volatile).toBe(false);
    expect(currval.gate).toEqual({ kind: "alwaysRun", reason: "sequence" });
  });

  it("always runs for full-text search plans", () => {
    const db = createDb("CREATE TABLE docs (id INTEGER PRIMARY KEY, body TEXT NOT NULL)");
    expect(db.gate("SELECT id FROM docs WHERE MATCH(body) AGAINST 'hello'").gate).toEqual({
      kind: "alwaysRun",
      reason: "fts",
    });
    expect(db.gate("SELECT id, BM25(body) AGAINST 'hello' AS score FROM docs").gate).toEqual({
      kind: "alwaysRun",
      reason: "fts",
    });
  });

  it("always runs for unmatched read tables, unknown operators, unknown functions, locators, and missing schema", () => {
    const db = createDb(...SCHEMA);
    const base = db.lowerQuery("SELECT id FROM items WHERE score > 1");
    const itemsId = db.tableId("items");
    const parentsId = db.tableId("parents");

    // Table in `reads` with no gate in the final plan.
    expect(derivePlanGate(base.plan, [itemsId, parentsId], db.catalog.view)).toEqual({
      kind: "alwaysRun",
      reason: "unmatchedRead",
    });

    // Unknown Rel operator.
    const unknownOpPlan: PhysicalPlan = {
      ...base.plan,
      root: { op: "futureOp", id: 99, output: [] } as unknown as Rel,
    };
    expect(derivePlanGate(unknownOpPlan, [itemsId], db.catalog.view)).toEqual({
      kind: "alwaysRun",
      reason: "unsupportedOperator",
    });

    // Unsupported operators (`fetch`, `input`, `modify`).
    const fetchPlan: PhysicalPlan = {
      ...base.plan,
      root: {
        op: "fetch",
        id: 99,
        input: base.plan.root,
        tableId: itemsId,
        locator: 0,
        columns: [db.colId("items", "id")],
        output: base.plan.root.output,
      },
    };
    expect(derivePlanGate(fetchPlan, [itemsId], db.catalog.view)).toEqual({
      kind: "alwaysRun",
      reason: "unsupportedOperator",
    });

    // Unknown / settings-dependent function call.
    const unknownFnPlan: PhysicalPlan = {
      ...base.plan,
      root: {
        op: "project",
        id: 99,
        input: base.plan.root,
        exprs: [
          {
            op: "call",
            fn: "current_setting",
            args: [],
            type: { kind: "text" },
          },
        ],
        output: [{ name: "s", type: { kind: "text" }, nullable: true }],
      },
    };
    expect(derivePlanGate(unknownFnPlan, [itemsId], db.catalog.view)).toEqual({
      kind: "alwaysRun",
      reason: "unknownFunction",
    });

    // Unknown ScalarExpr op.
    const unknownExprPlan: PhysicalPlan = {
      ...base.plan,
      root: {
        op: "filter",
        id: 99,
        input: base.plan.root,
        predicate: { op: "futureExpr", type: { kind: "bool" } } as unknown as ScalarExpr,
        output: base.plan.root.output,
      },
    };
    expect(derivePlanGate(unknownExprPlan, [itemsId], db.catalog.view)).toEqual({
      kind: "alwaysRun",
      reason: "unknownExpression",
    });

    // emitLocator on a scan.
    const scanNode = base.plan.root.op === "project" ? base.plan.root.input : base.plan.root;
    if (scanNode.op === "scan") {
      const locatorPlan: PhysicalPlan = {
        ...base.plan,
        root: { ...scanNode, emitLocator: true },
      };
      expect(derivePlanGate(locatorPlan, [itemsId], db.catalog.view)).toEqual({
        kind: "alwaysRun",
        reason: "locator",
      });
    }

    // Dangling cteScan slot not present in ctePlans.
    const badCtePlan: PhysicalPlan = {
      ...base.plan,
      root: { op: "cteScan", id: 99, slot: 77, output: [] },
    };
    expect(derivePlanGate(badCtePlan, [], db.catalog.view)).toEqual({
      kind: "alwaysRun",
      reason: "unknownCte",
    });

    // Missing table in catalog.
    const emptyCatalog = new MemoryCatalog();
    expect(derivePlanGate(base.plan, [itemsId], emptyCatalog.view)).toEqual({
      kind: "alwaysRun",
      reason: "missingSchema",
    });
  });

  it("never uses hint fields (page, ends, fallbackRange) as gate conditions", () => {
    const db = createDb(...SCHEMA);
    const itemsId = db.tableId("items");
    const itemsTable = db.catalog.view.table(itemsId);
    const gIdx = itemsTable?.indexes.find((i) => i.name === "items_g_idx");
    if (itemsTable === undefined || gIdx === undefined) throw new Error("Missing items_g_idx");
    const idCol = db.colId("items", "id");
    const gCol = db.colId("items", "g");
    const lit1: ScalarExpr = {
      op: "literal",
      type: { kind: "int32", bits: 32 },
      value: {
        form: "flat",
        type: { kind: "int32", bits: 32 },
        length: 1,
        validity: null,
        data: { layout: "i32", values: Int32Array.of(1) },
      },
    };

    // Synthetic keyLookup with nullArrayReadsAll + fallbackRange + page + ends:
    // none of those hints/runtime-slots may produce a filter!
    const plan: PhysicalPlan = {
      root: {
        op: "keyLookup",
        id: 1,
        tableId: itemsId,
        indexId: gIdx.id,
        keys: [],
        arrayKeys: {
          op: "param",
          slot: 0,
          type: { kind: "array", element: { kind: "int32", bits: 32 } },
        },
        nullArrayReadsAll: true,
        fallbackRange: {
          indexId: gIdx.id,
          lower: { keys: [lit1], inclusive: true },
          upper: { keys: [lit1], inclusive: true },
          equal: 1,
        },
        ends: { rows: 5, descending: false, tied: 1 },
        page: {
          id: 2,
          limit: { kind: "const", value: 5 },
          offset: null,
          indexId: gIdx.id,
          lower: { keys: [lit1], inclusive: true },
          upper: { keys: [lit1], inclusive: true },
          descending: false,
          width: 1,
          whole: true,
          residual: null,
          columns: [gCol],
        },
        columns: [idCol, gCol],
        output: [
          { name: "id", type: { kind: "int32", bits: 32 }, nullable: false },
          { name: "g", type: { kind: "int32", bits: 32 }, nullable: false },
        ],
      },
      columns: [
        { name: "id", type: { kind: "int32", bits: 32 }, nullable: false },
        { name: "g", type: { kind: "int32", bits: 32 }, nullable: false },
      ],
      parameters: [{ kind: "array", element: { kind: "int32", bits: 32 } }],
      placeholderCount: 0,
      clockSlot: null,
      initPlans: [],
      catalogVersion: db.catalog.view.version,
      volatile: false,
    };
    const ref = onlyRef(derivePlanGate(plan, [itemsId], db.catalog.view), db, "items");
    expect(ref.filter).toBeNull();
    expect(db.colNames("items", ref.readColumns).sort()).toEqual(["g", "id"]);
  });
});
