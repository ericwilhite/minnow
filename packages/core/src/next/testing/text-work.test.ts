/**
 * Where text is built: a batch at a time, from column bytes to result bytes. The defects were a
 * resumable copy for every operand of every `||`, a JavaScript string for every argument of
 * `concat` and `format`, and a TO_CHAR template parsed again for every row. The results are
 * compared with PostgreSQL by joined-text-pglite.test.ts and to-char-pglite.test.ts; this suite
 * counts work.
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

it.each([
  "to_char(d,'YYYY-MM')",
  "to_char(d,'FMDay, DDth Mon HH24:MI:SS')",
  "to_char(m,'FM999,990.00')",
  "to_char(q,'S09999')",
])("writes %s without a string for each row", async (expression) => {
  const pads = vi.spyOn(String.prototype, "padStart"),
    unshifts = vi.spyOn(Array.prototype, "unshift"),
    decodes = vi.spyOn(TextDecoder.prototype, "decode");
  await core.execute(`SELECT count(*) c FROM o WHERE ${expression}<>'x'`);
  expect(
    pads.mock.calls.length + unshifts.mock.calls.length + decodes.mock.calls.length,
  ).toBeLessThan(ROWS / 10);
});

it.each([
  "split_part(n,' ',2)",
  "replace(n,'o','00')",
  "btrim(n)",
  "lpad(n,12,'*')",
  "initcap(n)",
  "upper(n)",
  "reverse(n)",
  "translate(n,'net','abc')",
  "md5(n)",
  "repeat(n,3)",
  "repeat(n,q%5)",
  "substring(n from '[0-9]+')",
  "regexp_replace(n,'^note ([0-9]+)$','\\1')",
  "regexp_replace(n,'[aeiou]','','g')",
  "CASE WHEN n ~ '7$' THEN s END",
])("computes %s from bytes", async (expression) => {
  const decodes = vi.spyOn(TextDecoder.prototype, "decode"),
    encodes = vi.spyOn(TextEncoder.prototype, "encodeInto");
  await core.execute(`SELECT count(*) c FROM o WHERE ${expression}<>'x'`);
  expect(decodes.mock.calls.length + encodes.mock.calls.length).toBeLessThan(ROWS / 10);
});
