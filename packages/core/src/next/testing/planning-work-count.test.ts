import { describe, expect, it } from "vitest";
import { bindCteScopes, separateAliases } from "../../engine/alias-scopes.js";
import { optimizePlan, qualifyCorrelatedReferences } from "../../engine/optimizer.js";
import {
  bindNativePendingSelectShapes,
  compileQuery,
  expandRowReferences,
  foldIdentifierCase,
  planCloneStats,
  planningWorkStats,
} from "../../engine/query.js";
import { MinnowDatabase, column as C, schema, table } from "../owner/entries/index.js";
import { MemoryBackend } from "../owner/entries/storage/memory.js";

function deepFreeze<T>(value: T, seen = new WeakSet()): T {
  if (value === null || typeof value !== "object" || seen.has(value)) return value;
  seen.add(value);
  for (const child of Object.values(value as Record<string, unknown>)) {
    deepFreeze(child, seen);
  }
  return Object.freeze(value);
}

interface WorkSnapshot {
  readonly clones: number;
  readonly nodes: number;
  readonly optimizePlanCalls: number;
  readonly prepareNestedBlockCalls: number;
  readonly lowerBlockCalls: number;
  readonly validateDiscardedExistsBlocks: number;
  readonly resolveDecorrelatedCalls: number;
  readonly compileRecipeCalls: number;
}

async function measureWork(fn: () => Promise<unknown>): Promise<WorkSnapshot> {
  const c0 = planCloneStats.clones;
  const n0 = planCloneStats.nodes;
  const w0 = { ...planningWorkStats };
  await fn();
  return {
    clones: planCloneStats.clones - c0,
    nodes: planCloneStats.nodes - n0,
    optimizePlanCalls: planningWorkStats.optimizePlanCalls - w0.optimizePlanCalls,
    prepareNestedBlockCalls: planningWorkStats.prepareNestedBlockCalls - w0.prepareNestedBlockCalls,
    lowerBlockCalls: planningWorkStats.lowerBlockCalls - w0.lowerBlockCalls,
    validateDiscardedExistsBlocks:
      planningWorkStats.validateDiscardedExistsBlocks - w0.validateDiscardedExistsBlocks,
    resolveDecorrelatedCalls:
      planningWorkStats.resolveDecorrelatedCalls - w0.resolveDecorrelatedCalls,
    compileRecipeCalls: planningWorkStats.compileRecipeCalls - w0.compileRecipeCalls,
  };
}

describe("planning work counts and AST immutability", () => {
  it("scales linearly in clones, lowered blocks, and discarded EXISTS across 5, 10, 20, 40 nested OR-EXISTS", async () => {
    const db = await MinnowDatabase.open({
      backend: new MemoryBackend(),
      memoryLimitBytes: 256 * 1048576,
    });
    try {
      await db.migrate(
        schema([
          table("root", { id: C.integer().unique(), k: C.integer().nullable(), v: C.string() }),
          table("child", {
            id: C.integer().unique(),
            rootId: C.integer(),
            flag: C.boolean(),
          }),
          table("leaf", { id: C.integer().unique(), childId: C.integer(), tag: C.integer() }),
        ]),
      );

      const buildQuery = (pairs: number, tag: string) => {
        const params: Array<boolean | number> = [];
        let p = 0;
        const bind = (v: boolean | number) => {
          params.push(v);
          return `$${String(++p)}`;
        };
        const clauses = Array.from(
          { length: pairs },
          (_, i) =>
            `("root"."k" is null or exists (select "child"."id" from "child" where "child"."rootId" = "root"."id" and ("child"."flag" = ${bind(true)} or exists (select "leaf"."id" from "leaf" where "leaf"."childId" = "child"."id" and "leaf"."tag" = ${bind(i)}))))`,
        );
        const sql = `select "root"."id", "root"."v" as "v_${tag}" from "root" where 1 = 1 and (${clauses.join(" and ")})`;
        return { sql, params };
      };

      const counts = new Map<number, WorkSnapshot>();
      for (const n of [5, 10, 20, 40]) {
        const { sql, params } = buildQuery(n, `s${String(n)}`);
        const snap = await measureWork(() => db.query(sql, params));
        counts.set(n, snap);
      }

      const w10 = counts.get(10);
      const w20 = counts.get(20);
      const w40 = counts.get(40);
      expect(w10).toBeDefined();
      expect(w20).toBeDefined();
      expect(w40).toBeDefined();
      if (!w10 || !w20 || !w40) throw new Error("Missing snapshots");

      // WHERE 1 = 1 must not trigger double lowering (only one prepare + optimize pass).
      expect(w10.optimizePlanCalls).toBe(1);
      expect(w40.optimizePlanCalls).toBe(1);

      // No ORDER BY / GROUP BY equivalence checks: decorrelated origins are never prepared/resolved.
      expect(w10.resolveDecorrelatedCalls).toBe(0);
      expect(w40.resolveDecorrelatedCalls).toBe(0);

      // Each EXISTS subquery is validated once (2 * pairs total), never quadratically.
      expect(w10.validateDiscardedExistsBlocks).toBe(20);
      expect(w20.validateDiscardedExistsBlocks).toBe(40);
      expect(w40.validateDiscardedExistsBlocks).toBe(80);
      expect(w40.prepareNestedBlockCalls).toBe(80);

      // Cloned AST nodes and lowered blocks scale strictly linearly when doubling.
      expect(w20.nodes / w10.nodes).toBeLessThan(2.15);
      expect(w40.nodes / w20.nodes).toBeLessThan(2.15);
      expect(w20.lowerBlockCalls / w10.lowerBlockCalls).toBeLessThan(2.15);
      expect(w40.lowerBlockCalls / w20.lowerBlockCalls).toBeLessThan(2.15);
    } finally {
      await db.close();
    }
  });

  it("compiles only the direct recipe once for bounded JSON_OBJECT joins across 5, 10, 20, 40 joins", async () => {
    const db = await MinnowDatabase.open({
      backend: new MemoryBackend(),
      memoryLimitBytes: 256 * 1048576,
    });
    try {
      const maxJoins = 40;
      const dimTables = Array.from({ length: maxJoins }, (_, i) =>
        table(`dim${String(i)}`, {
          id: C.integer().unique(),
          code: C.string().nullable(),
          title: C.string().nullable(),
        }),
      );
      const fkCols: Record<string, ReturnType<ReturnType<typeof C.integer>["nullable"]>> = {};
      for (let i = 0; i < maxJoins; i++) fkCols[`k${String(i)}`] = C.integer().nullable();
      await db.migrate(
        schema([
          ...dimTables,
          table("fact", { id: C.integer().unique(), ...fkCols, note: C.string().nullable() }),
        ]),
      );

      for (const n of [5, 10, 20, 40]) {
        const selects = Array.from(
          { length: n },
          (_, i) =>
            `case when "dim${String(i)}"."id" is not null then JSON_OBJECT('code' VALUE "dim${String(i)}"."code", 'title' VALUE "dim${String(i)}"."title") end as "d${String(i)}"`,
        ).join(", ");
        const joins = Array.from(
          { length: n },
          (_, i) =>
            `left join "dim${String(i)}" on "dim${String(i)}"."id" = "fact"."k${String(i)}"`,
        ).join(" ");
        const sql = `select "fact".*, ${selects} from "fact" ${joins} where "fact"."id" = $1`;
        const snap = await measureWork(() => db.query(sql, [1]));

        // Lazy spooled expansion avoids compiling a second full recipe when values are bounded.
        expect(snap.compileRecipeCalls).toBe(1);
        expect(snap.clones).toBe(0);
        expect(snap.optimizePlanCalls).toBe(1);
      }
    } finally {
      await db.close();
    }
  });

  it("resolves decorrelated origins lazily only when ORDER BY compares duplicate aliases", async () => {
    const db = await MinnowDatabase.open({
      backend: new MemoryBackend(),
      memoryLimitBytes: 128 * 1048576,
    });
    try {
      await db.migrate(
        schema([
          table("a", { id: C.integer().unique(), k: C.integer().nullable() }),
          table("b", { id: C.integer().unique(), k: C.integer() }),
          table("c", { id: C.integer().unique(), k: C.integer() }),
        ]),
      );

      const sameSql =
        'select ("a"."k" is null or exists (select 1 from "b" where "b"."k" = "a"."id")) as x, ' +
        '("a"."k" is null or exists (select 1 from "b" where "b"."k" = "a"."id")) as x from "a" order by x';
      const snap = await measureWork(() => db.query(sameSql));
      expect(snap.resolveDecorrelatedCalls).toBeGreaterThan(0);

      const diffSql =
        'select ("a"."k" is null or exists (select 1 from "b" where "b"."k" = "a"."id")) as x, ' +
        '("a"."k" is null or exists (select 1 from "c" where "c"."k" = "a"."id")) as x from "a" order by x';
      await expect(db.query(diffSql)).rejects.toThrow(/ambiguous/i);
    } finally {
      await db.close();
    }
  });

  it("never mutates a frozen CompiledQuery tree when front-end passes are called without owned: true", () => {
    const cols = new Map<string, readonly string[]>([
      ["a", ["id", "k", "v"]],
      ["b", ["id", "a_id", "flag"]],
    ]);
    const columnsOf = (name: string) => cols.get(name);

    const queries = [
      "SELECT a.*, a FROM a WHERE a.k IS NULL OR EXISTS (SELECT b.id FROM b WHERE b.a_id = a.id AND b.flag = true)",
      "WITH c AS (SELECT id, k FROM a) SELECT c.id FROM c WHERE EXISTS (SELECT 1 FROM b WHERE b.a_id = c.id)",
      "SELECT ID, K FROM A WHERE EXISTS (SELECT 1 FROM B WHERE A_ID = A.ID)",
    ];

    for (const sql of queries) {
      const frozen = deepFreeze(compileQuery(sql, { optimize: false }));
      expect(() => optimizePlan(frozen)).not.toThrow();
      expect(() => qualifyCorrelatedReferences(frozen, cols)).not.toThrow();
      expect(() => bindNativePendingSelectShapes(frozen, columnsOf)).not.toThrow();
      expect(() => foldIdentifierCase(frozen, cols)).not.toThrow();
      expect(() => expandRowReferences(frozen, columnsOf)).not.toThrow();
      expect(() => separateAliases(frozen, columnsOf)).not.toThrow();
      expect(() => bindCteScopes(frozen, columnsOf)).not.toThrow();
    }
  });
});
