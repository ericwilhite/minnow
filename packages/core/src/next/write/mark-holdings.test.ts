/**
 * A delete's marks of durable rows are funded inside the row credit the writer already keeps, and
 * counted once when the governor decides what fits beside the writer (#70 round 12 review, P2,
 * the reviewer's `holder-floor` probe: the marks were lifetime holdings and counted again as
 * retained row credit, so what a statement could be served beside the writer fell by 65,664 B for
 * 2,048 deletes). Law: memory/governor.ts `LentHoldings.retained` (beyond the owner's registered
 * lifetime holding, never more than stays).
 */
import { expect, it } from "vitest";
import { WriteCredits } from "./credits.js";
import { GroupDeletes } from "./state.js";
import {
  autocommit,
  batch,
  column,
  Harness,
  INT,
  ints,
  locators,
  tableInput,
} from "./test-support.js";

it("marks funded inside the retained row minimum leave what fits beside the writer as it was", async () => {
  const n = 2048;
  const h = new Harness("strict", "sim", undefined, undefined, { logRecycleBytes: 1 << 30 });
  // eslint-disable-next-line @typescript-eslint/unbound-method -- restored below, called with `this`
  const open = WriteCredits.open;
  let credits: WriteCredits | undefined;
  WriteCredits.open = async function (...args: Parameters<typeof open>) {
    return (credits = await open.apply(this, args));
  };
  const path = await h.open().finally(() => {
    WriteCredits.open = open;
  });
  const rows = (): WriteCredits => {
    if (credits === undefined) throw new Error("the write path's credits");
    return credits;
  };
  let id = 0;
  await autocommit(path, async (s) => {
    id =
      (
        await s.changeCatalog({
          kind: "createTable",
          table: tableInput("t", [column("id", INT, false)]),
        })
      ).id ?? 0;
  });
  for (let i = 0; i < n; i += 512)
    await autocommit(path, (s) =>
      s.table(id).insert(batch(ints(Array.from({ length: 512 }, (_, j) => i + j))), null),
    );
  await path.quiesce();
  await path.recycleLog();
  const view = path.pin();
  const table = view.table(id, { budget: { allocate: () => true, free: () => undefined } });
  if (table instanceof Promise) throw new Error("a resident view");
  const positions = table.segments.flatMap((segment) =>
    Array.from({ length: segment.rowCount }, (_, i) => segment.index * 65536 + i),
  );
  view.release();
  expect(positions).toHaveLength(n);
  const own = { grants: [], lent: path.writerHoldings() };
  const read = () => ({
    bound: h.governor.servableNow(own),
    held: rows().rows.held,
    allocated: rows().rows.allocated,
    floor: rows().rowMinimum,
  });
  // eslint-disable-next-line @typescript-eslint/unbound-method -- restored below, called with `this`
  const add = GroupDeletes.prototype.add;
  let first: ReturnType<typeof read> | undefined;
  let last: ReturnType<typeof read> | undefined;
  let total = 0;
  GroupDeletes.prototype.add = function (this: GroupDeletes, ...args: Parameters<typeof add>) {
    // Headroom first, so the marks are funded inside what the writer already holds.
    if (first === undefined && !rows().rows.tryGrow(256 * 1024)) throw new Error("test headroom");
    first ??= read();
    add.apply(this, args);
    if (++total === n) last = read();
  };
  try {
    await autocommit(path, (s) => s.table(id).delete(batch(locators(positions, id)), null));
  } finally {
    GroupDeletes.prototype.add = add;
    await h.close();
  }
  if (first === undefined || last === undefined) throw new Error("no marks");
  expect(total, "marks added").toBe(n);
  expect(last.allocated, "within the row minimum").toBeLessThan(Math.min(first.held, first.floor));
  expect(last.held, "no growth").toBe(first.held);
  expect(last.bound, "what fits beside the writer").toBe(first.bound);
});
