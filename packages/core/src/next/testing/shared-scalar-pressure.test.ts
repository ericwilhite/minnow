/**
 * A statement that uses one scalar subquery several times, while another statement takes all the
 * memory that is free.
 *
 * Law (next/memory/README.md, "The minimum of a plan"): what a plan needs to finish is reserved
 * before it starts, and a plan waits for its minimum. So the statement waits for the other one to
 * end where it must, and gives its rows.
 */
import fc from "fast-check";
import { afterAll, beforeAll, expect, it, vi } from "vitest";
import { createReach, SHARED_SCALAR_PRESSURE_REACH } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import { Governor, type Grant } from "../memory/governor.js";
import { oracleRows } from "./differential-adapter.js";
import { segmentKinds } from "./segment-kinds.js";
import { StorageCore } from "./storage-core.js";

const VALUES = [
  ["an integer", "min(k)"],
  ["a count", "count(*)"],
  ["a decimal", "avg(k)"],
  ["a short text", "max(s)"],
  ["a wide text", "max(w)"],
] as const;
/** Statements that show or compare the subquery `$` more than once. */
const SHAPES = [
  "SELECT id, $ a, $ b FROM t",
  "SELECT id FROM t WHERE s <> $::text OR (id < 3 AND s <> $::text)",
  "SELECT k, count(*) c, min($::text) m, max($::text) n FROM t GROUP BY k",
  "SELECT id, $ a FROM t WHERE $ IS NOT NULL ORDER BY k, id LIMIT 7",
] as const;

let stored: StorageCore, recent: StorageCore;
beforeAll(async () => {
  const cores = [];
  for (const settled of [true, false]) {
    const core = await new StorageCore().open();
    cores.push(core);
    for (const name of ["t", "u"])
      await core.execute(`CREATE TABLE ${name}(id INTEGER PRIMARY KEY, k INTEGER, s TEXT, w TEXT)`);
    await core.execute(
      "INSERT INTO t SELECT g, g % 60, 's' || (g % 9), 'w' FROM generate_series(1, 3000) z(g)",
    );
    await core.execute(
      "INSERT INTO u SELECT g, g % 50, 's' || (g % 7), repeat(chr(97 + g % 26), 40000) FROM generate_series(1, 90) z(g)",
    );
    if (settled) {
      await core.harness.path.recycleLog();
      await core.harness.path.quiesce();
    }
    for (const name of ["t", "u"])
      expect(segmentKinds(core, name)).toEqual(new Set([settled ? "group" : "memory"]));
  }
  [stored, recent] = cores as [StorageCore, StorageCore];
});
const reach = createReach("a shared scalar under pressure", SHARED_SCALAR_PRESSURE_REACH);
afterAll(async () => {
  await stored.close();
  await recent.close();
  reach.assertReached();
});

/**
 * `sql` alone, or beside another statement, which takes every free byte once this one was given
 * memory for the `at`th time. It ends when this one has waited for it for a while.
 */
async function run(core: StorageCore, sql: string, at: number | null) {
  const governor = new Governor(64 << 20),
    tryAdmit = governor.tryAdmit.bind(governor),
    admitGroup = governor.admitGroup.bind(governor),
    grow = governor.grow.bind(governor),
    others: Grant[] = [];
  let given = 0,
    timer: ReturnType<typeof setTimeout> | undefined;
  const end = () => {
    for (const grant of others) grant.close();
  };
  const took = <T>(result: T): T => {
    const free = governor.capBytes - governor.reserveBytes - governor.usedBytes;
    if (at === null || given++ !== at || free <= 0) return result;
    const other = tryAdmit({
      label: "another",
      minimumBytes: free,
      spillable: false,
    });
    if (other !== null) others.push(other);
    timer = setTimeout(end, 50);
    return result;
  };
  vi.spyOn(governor, "tryAdmit").mockImplementation((options) => took(tryAdmit(options)));
  vi.spyOn(governor, "admitGroup").mockImplementation(async (options) =>
    took(await admitGroup(options)),
  );
  vi.spyOn(governor, "grow").mockImplementation((...request) => took(grow(...request)));
  try {
    const result = await core.execute(sql, [], undefined, governor);
    return {
      rows: oracleRows(result as Parameters<typeof oracleRows>[0])
        .map((row) => JSON.stringify(row))
        .sort(),
      pressed: others.length > 0,
    };
  } finally {
    clearTimeout(timer);
    end();
    expect(governor.usedBytes, sql).toBe(0);
  }
}

it.each(seedsFor("shared-scalar-pressure", [0x5ca1, 0x5ca2]))(
  "a repeated subquery has the room of its value (seed %i)",
  async (seed) => {
    await fc.assert(
      fc.asyncProperty(
        fc.constantFrom(...VALUES),
        fc.constantFrom(...SHAPES),
        fc.boolean(),
        fc.integer({ min: 0, max: 5 }),
        async ([kind, value], shape, settled, at) => {
          const core = settled ? stored : recent;
          const sql = shape.replaceAll("$", `(SELECT ${value} FROM u)`);
          const { rows } = await run(core, sql, null);
          reach.beginHistory();
          const under = await run(core, sql, at);
          expect(under.rows, sql).toEqual(rows);
          if (!under.pressed) return;
          reach.reach(kind);
          reach.reach(settled ? "stored rows" : "rows in memory");
        },
      ),
      { seed, numRuns: 40, endOnFailure: true },
    );
  },
);
