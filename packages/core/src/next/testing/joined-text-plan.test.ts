/**
 * Where values joined into text do their work: a batch at a time, from column bytes to result
 * bytes. The defects were a resumable copy for every operand of every `||`, and a JavaScript string
 * for every argument of `concat` and `format`. joined-text-pglite.test.ts compares the results with
 * PostgreSQL; this suite counts work.
 */
import { afterAll, afterEach, beforeAll, expect, it, vi } from "vitest";
import { JsonOutput } from "../exec/kernels/json-output.js";
import { StorageCore } from "./storage-core.js";

const ROWS = 3000;
let core: StorageCore;
beforeAll(async () => {
  core = await new StorageCore().open();
  await core.execute(
    "CREATE TABLE o(id INTEGER PRIMARY KEY,s TEXT,n TEXT,m NUMERIC(12,2),d DATE,q INTEGER)",
  );
  await core.execute(
    `INSERT INTO o SELECT i,'s'||(i%5)::text,CASE WHEN i%9>0 THEN 'note '||i::text END,i*1.25,DATE '2020-01-01'+i,i FROM generate_series(1,${String(ROWS)}) x(i)`,
  );
}, 60000);
afterEach(() => {
  vi.restoreAllMocks();
});
afterAll(() => core.close());

it.each([
  "s||'-'||q::text||'-'||n",
  "m::text||' USD'",
  "'on '||d::text",
  "concat(s,n,m,d)",
  "concat_ws(', ',s,n,q)",
  "format('%s: %s%%',s,m)",
])("joins %s without a step or a string for each value", async (expression) => {
  const copies = vi.spyOn(JsonOutput.prototype, "copy"),
    puts = vi.spyOn(JsonOutput.prototype, "put"),
    decodes = vi.spyOn(TextDecoder.prototype, "decode");
  await core.execute(`SELECT count(*) c FROM o WHERE ${expression}<>'x'`);
  // The statement's own literals and names decode; its rows do not.
  expect(
    copies.mock.calls.length + puts.mock.calls.length + decodes.mock.calls.length,
  ).toBeLessThan(ROWS / 10);
});
