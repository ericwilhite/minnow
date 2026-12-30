/**
 * Where JSON expressions and the aggregates that build JSON, arrays and text do their work: over
 * batches, with a few scratch writes a batch. The defects were a row at a time through scratch
 * files, and one or more scratch writes for every value and group. Results are compared with
 * PostgreSQL by json-batch-pglite.test.ts; this suite counts work.
 */
import { afterAll, afterEach, beforeAll, expect, it, vi } from "vitest";
import { JsonExpressions } from "../exec/json-expressions.js";
import { JsonPhaseOperator } from "../exec/json-phase.js";
import { JsonWorkspace, JsonWorkspaceGrowth } from "../exec/json-workspace.js";
import { MemorySpillFile } from "../spill/memory-spill.js";
import { StorageCore } from "./storage-core.js";

const ROWS = 3000;
let core: StorageCore;
beforeAll(async () => {
  core = await new StorageCore().open();
  await core.execute(
    "CREATE TABLE docs(id INTEGER PRIMARY KEY,k INTEGER,a TEXT,d JSON,j JSONB,t TEXT)",
  );
  await core.execute(
    `INSERT INTO docs SELECT i,i%3,md5(i::text),json_build_object('a',i),jsonb_build_object('a',i),i::text FROM generate_series(1,${String(ROWS)}) s(i)`,
  );
}, 60000);
afterEach(() => {
  vi.restoreAllMocks();
});
afterAll(() => core.close());

/** Rows that reach an operator which evaluates them one at a time. */
function rowAtATime(): () => number {
  let rows = 0;
  for (const { prototype } of [JsonExpressions, JsonPhaseOperator]) {
    // eslint-disable-next-line @typescript-eslint/unbound-method -- receiver supplied with apply
    const push = prototype.push;
    vi.spyOn(prototype, "push").mockImplementation(function (
      this: JsonExpressions & JsonPhaseOperator,
      ...args
    ) {
      rows += args[0].selection?.count ?? args[0].length;
      return push.apply(this, args);
    });
  }
  return () => rows;
}

it.each([
  "SELECT id,d->>'a' v FROM docs",
  "SELECT id,d->'a' v FROM docs WHERE d->>'a'<>'7'",
  "SELECT id,t::json v FROM docs",
  "SELECT j->>'a' v,count(*)::int c FROM docs GROUP BY j->>'a'",
])("reads JSON of small values in batches: %s", async (sql) => {
  const rows = rowAtATime();
  await core.execute(sql);
  expect(rows()).toBe(0);
});

it.each([
  "SELECT k,json_build_object('k',k,'v',json_agg(json_build_object('id',id,'a',a))) v FROM docs GROUP BY k",
  "SELECT k,jsonb_build_object('k',k,'v',jsonb_agg(to_jsonb(a||k::text))) v FROM docs GROUP BY k",
  "SELECT k,string_agg(a||id::text,',')||'.' v FROM docs GROUP BY k",
])("spools only what reads the aggregate: %s", async (sql) => {
  const rows = rowAtATime();
  await core.execute(sql);
  // The three result rows, in the few operators above the aggregate; not its 3,000 input rows.
  expect(rows()).toBeGreaterThan(0);
  expect(rows()).toBeLessThan(20);
});

it.each([
  "json_agg(a)",
  "jsonb_agg(j)",
  "json_object_agg(a,id)",
  "jsonb_object_agg(a,id)",
  "string_agg(a,',')",
  "array_agg(a)",
])("writes scratch by the batch, not by the group: %s", async (call) => {
  const append = vi.spyOn(MemorySpillFile.prototype, "append");
  const result = await core.execute(`SELECT id/2 g,${call} v FROM docs GROUP BY id/2`);
  if (!("batches" in result)) throw new Error("Expected rows");
  expect(append.mock.calls.length).toBeLessThan(ROWS / 2 / 10);
});

it("asks for a new admission only for a size that is quick to get", () => {
  const workspace = new JsonWorkspace(100, 400);
  expect(workspace.tryTake(80)).toBe(true);
  // Within the quick size the row starts again with more; past it the exact size is measured.
  expect(() => workspace.tryTake(300)).toThrow(JsonWorkspaceGrowth);
  expect(workspace.tryTake(321)).toBe(false);
  workspace.free(80);
  expect(new JsonWorkspace(100).tryTake(101)).toBe(false);
});
