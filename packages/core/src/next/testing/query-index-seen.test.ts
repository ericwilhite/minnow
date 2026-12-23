/**
 * A lookup of many keys returns the row of a repeated key once. All the rows at once are sorted
 * for that; a reader that may stop early (LIMIT) takes them in batches, and the bitmap of the rows
 * it had grows in free memory, or else keeps a fixed charged cache and spills.
 */
import { PGlite } from "@electric-sql/pglite";
import fc from "fast-check";
import { expect, it, vi } from "vitest";
import { seedsFor } from "../../testing/seeds.js";
import { createReach, QUERY_INDEX_SEEN_REACH } from "../../testing/reach.js";
import { Governor } from "../memory/governor.js";
import { QueryCancelledError } from "../exec/errors.js";
import { StorageCore } from "./storage-core.js";
import { oracleRows } from "./differential-adapter.js";
import { operators } from "./query-index.test-support.js";

for (const seed of seedsFor("next-query-index-seen", [47813, 47814]))
  it(`spills sparse IN locators and fences cancellation seed${String(seed)}`, async () => {
    const pg = new PGlite(),
      reach = createReach("query index online seen", QUERY_INDEX_SEEN_REACH);
    await pg.waitReady;
    try {
      await fc.assert(
        fc.asyncProperty(fc.integer({ min: 32, max: 40 }), fc.boolean(), async (n, reverse) => {
          reach.beginHistory();
          const core = new StorageCore(1),
            governor = new Governor(32 << 20);
          Object.assign(core.harness, { governor });
          await core.open();
          let created = 0,
            files = 0,
            appended = 0,
            armed = false;
          const controller = new AbortController();
          const create = core.spill.create.bind(core.spill);
          const spies: Array<{ mockRestore(): void }> = [];
          const spy = vi.spyOn(core.spill, "create").mockImplementation(async (id) => {
            const file = await create(id);
            created++;
            files++;
            const append = file.append.bind(file),
              close = file.close.bind(file);
            let closed = false;
            file.append = async (bytes) => {
              const ref = await append(bytes);
              appended++;
              if (armed) {
                armed = false;
                controller.abort(new Error("cancel after bitmap append"));
              }
              return ref;
            };
            file.close = async () => {
              await close();
              if (!closed) {
                closed = true;
                files--;
              }
            };
            return file;
          });
          try {
            await pg.exec("DROP TABLE IF EXISTS qseen");
            const ddl = "CREATE TABLE qseen(id INT PRIMARY KEY,v INT)";
            await pg.exec(ddl);
            await core.execute(ddl);
            for (let id = 1; id <= n; id++) {
              const sql = `INSERT INTO qseen VALUES(${String(id)},${String(id * 7)})`;
              await pg.exec(sql);
              await core.execute(sql);
              if (id % 8 === 0) await core.harness.path.runMaintenance();
            }
            await core.harness.path.quiesce();
            await core.harness.path.recycleLog();
            await core.reopen();
            const snapshot = core.harness.path.pin();
            const budget = await governor.admit({
              label: "seen shape",
              minimumBytes: 1 << 20,
              spillable: true,
            });
            try {
              const table = snapshot.catalog.tableByName("qseen");
              if (!table) throw Error("table");
              const view = snapshot.table(table.id, { budget });
              expect(view.segments.filter((s) => s.liveRowCount > 0).length).toBeGreaterThan(8);
            } finally {
              snapshot.release();
              budget.close();
            }
            reach.reach("sparse locator blocks");
            created = 0;
            appended = 0;
            // Past 500 keys a page of a few rows is looked up rather than scanned for.
            const ids = Array.from({ length: 600 }, (_, i) => (i % 7 === 0 ? null : 1 + (i % n)));
            if (reverse) ids.reverse();
            const sql = `SELECT id,v FROM qseen WHERE id IN(${ids.map((_, i) => `$${String(i + 1)}`).join(",")})`;
            const lowered = core.lowerer.lower(sql, core.context());
            if (lowered.kind !== "query") throw Error("query");
            expect(operators(lowered.plan.root)).toContain("keyLookup");
            expect(operators(lowered.plan.root)).not.toContain("sort");
            const bag = (rows: readonly unknown[]) =>
              [...rows].sort(
                (a, b) =>
                  Number((a as Record<string, unknown>).id) -
                  Number((b as Record<string, unknown>).id),
              );
            const run = async (text: string) => {
              const result = await core.execute(text, ids, AbortSignal.timeout(30000));
              if (!("batches" in result)) throw Error("rows");
              return bag(oracleRows(result));
            };
            const all = bag((await pg.query(sql, ids)).rows);
            expect(await run(sql)).toEqual(all);
            // PostgreSQL may return any 16 of the rows, none of them twice.
            const page = `${sql} LIMIT 16`;
            const expectPage = (rows: readonly unknown[]) => {
              expect(rows).toHaveLength(16);
              expect(new Set(rows.map((row) => (row as { id: number }).id)).size).toBe(16);
              expect(all).toEqual(expect.arrayContaining([...rows]));
            };
            expectPage(await run(page));
            expect(created, "free memory holds the bitmap").toBe(0);
            reach.reach("bitmap in free memory");
            // Others hold the memory: the bitmap has only what the plan reserved.
            const admit = governor.tryAdmit.bind(governor);
            const refuse = vi
              .spyOn(governor, "tryAdmit")
              .mockImplementation((options) =>
                options.label.endsWith("/repeat-tracker") ? null : admit(options),
              );
            spies.push(refuse);
            expectPage(await run(page));
            expect(created, "bitmap overflow must spill").toBe(1);
            expect(appended).toBeGreaterThan(0);
            expect(files).toBe(0);
            expect(core.spill.bytesInUse).toBe(0);
            reach.reach("bitmap spill");
            reach.reach("one file");
            reach.reach("NULL and repeated keys");
            reach.reach("PGlite");
            reach.reach(reverse ? "reverse keys" : "forward keys");
            armed = true;
            created = 0;
            await expect(core.execute(page, ids, controller.signal)).rejects.toBeInstanceOf(
              QueryCancelledError,
            );
            expect(controller.signal.aborted).toBe(true);
            expect(created).toBe(1);
            expect(files).toBe(0);
            expect(core.spill.bytesInUse).toBe(0);
            expect(governor.loanedBytes).toBe(0);
            reach.reach("cancel after spill");
            reach.reach("fenced cleanup");
            const fresh = await core.execute("SELECT id FROM qseen WHERE id=$1", [1]);
            if (!("batches" in fresh)) throw Error("rows");
            expect(oracleRows(fresh)).toEqual([{ id: 1 }]);
            reach.reach("read after cancel");
          } finally {
            spy.mockRestore();
            for (const other of spies) other.mockRestore();
            await core.close();
            expect(files).toBe(0);
            expect(governor.usedBytes).toBe(0);
            expect(core.spill.bytesInUse).toBe(0);
            reach.reach("zero ownership");
          }
        }),
        {
          seed,
          numRuns: 4,
          endOnFailure: true,
          examples: [
            [32, false],
            [40, true],
          ],
        },
      );
      reach.assertReached();
    } finally {
      await pg.close();
    }
  }, 180000);

it("returns the row of a repeated key once, many rows to a page", async () => {
  const core = await new StorageCore().open();
  try {
    await core.execute("CREATE TABLE q(id INT PRIMARY KEY,v INT)");
    await core.execute("INSERT INTO q SELECT g,g*7 FROM generate_series(1,500) AS s(g)");
    const once = Array.from({ length: 120 }, (_, i) => 4 * i + 1);
    const ids = [...once, ...once];
    const sql = `SELECT id FROM q WHERE id IN(${ids.map((_, i) => `$${String(i + 1)}`).join(",")})`;
    const result = await core.execute(sql, ids);
    if (!("batches" in result)) throw Error("rows");
    const found = oracleRows(result).map((row) => (row as { id: number }).id);
    expect(found.sort((a, b) => a - b)).toEqual(once);
  } finally {
    await core.close();
  }
}, 60_000);
