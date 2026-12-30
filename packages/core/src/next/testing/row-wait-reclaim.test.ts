/**
 * A write step waiting for rows keeps the rows it already holds: its own admission never takes
 * them back.
 *
 * `#waitForRows` (write/engine.ts) admitted the step's deficit from the governor. When that
 * admission needed memory, the governor asked the write path to reclaim, and `reclaimRows` gave
 * back the idle row credit the step was about to use (it kept only the row minimum and a prepared
 * step's floor). The credit then arrived, the step was short by what reclaim returned, and it
 * asked again: at a 40 MiB cap, after `UPDATE t SET v = $1` with 2.5 MB rows,
 * `UPDATE t SET v = $1 WHERE id = 1` with a 4 MiB value alternated the row grant between 14.71
 * and 10.80 MB forever, in microtasks: the statement never finished and no timer ran again.
 * The waiting step now floors the row account (`WriteCredits.holdRowsWhileWaiting`), as a
 * prepared step does, so reclaim, idle funding and merge exchange leave those rows.
 *
 * Law (GOVERNOR-WAIT-POLICY, next/memory/README.md): every request is served, or refused with
 * 53200 before its effect; none waits forever. PostgreSQL statement atomicity for a refusal,
 * read back through SQL (a read by key is sized to the row it fetches) and through
 * the write path's own view.
 *
 * The spin keeps timers from running, so a timeout cannot see it: the test counts the step's
 * admissions instead (a wait that makes progress needs a few, never hundreds).
 *
 * The property generates the table's rows and the second UPDATE's target too. Over three rows,
 * the second UPDATE of every row waits for its metadata minimum beside what the statement holds
 * (ADMIT_METADATA_MINIMUM_STALL): at 40 MiB, 1.5 MB rows, then 4 MiB, it waited forever. The
 * writer counted that wait as work of its own, so it reported keeping nothing for the statement,
 * the knot check assumed the writer's 14 MB would come back, and nothing ever refused it. The
 * minimum runs that carry a statement's holdings are now the statement's (`#ownWorkIdle`).
 * One connection and no other holder: a request not served at once is never served, so the
 * policy's answer is 53200, and a history that fits is written.
 */
import fc from "fast-check";
import { afterEach, expect, it, vi } from "vitest";
import { Governor } from "../memory/governor.js";
import type { NativeGrantGroupOptions } from "../memory/governor.js";
import {
  createReach,
  READ_AFTER_REFUSAL_REACH,
  ROW_WAIT_RECLAIM_REACH,
} from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import { rowsOf } from "../write/test-support.js";
import { oracleRows } from "./differential-adapter.js";
import { StorageCore } from "./storage-core.js";

const MiB = 1 << 20;
/** Far more admissions than any wait that makes progress needs. */
const SPIN = 200;
const TYPED = { name: "MemoryAdmissionError", code: "MINNOW_MEMORY_ADMISSION", sqlState: "53200" };

afterEach(() => {
  Governor.stallAfterMs = null;
  vi.restoreAllMocks();
});

async function history(
  capMiB: number,
  first: number,
  second: number,
  reach?: ReturnType<typeof createReach>,
  rowCount = 2,
  everyRow = false,
): Promise<void> {
  Governor.stallAfterMs = 5_000;
  const core = new StorageCore();
  const governor = new Governor(capMiB * MiB);
  Object.defineProperty(core.harness, "governor", { value: governor });
  await core.open();
  let admissions = 0;
  const admitGroup = governor.admitGroup.bind(governor);
  vi.spyOn(governor, "admitGroup").mockImplementation((options: NativeGrantGroupOptions) => {
    if (options.label === "write path memtable" && ++admissions > SPIN)
      return Promise.reject(new Error(`spin: ${String(admissions)} memtable admissions`));
    const admitted = admitGroup(options);
    // The statement's metadata minimum, carrying its holdings, not served at once: refused, or
    // still queued a timer turn later.
    if (options.label === "complete grow write path metadata" && options.holdings !== undefined) {
      let later = false;
      const timer = setTimeout(() => {
        later = true;
      }, 0);
      void admitted.then(
        () => {
          clearTimeout(timer);
          if (later) reach?.reach("its metadata minimum waited beside its holdings");
        },
        () => {
          clearTimeout(timer);
          reach?.reach("its metadata minimum waited beside its holdings");
        },
      );
    }
    return admitted;
  });
  const context = `${String(capMiB)} MiB cap, ${String(rowCount)} ${String(first)}-byte rows, then ${String(second)} to ${everyRow ? "every row" : "row 1"}`;
  try {
    await core.execute("CREATE TABLE t(id INT PRIMARY KEY, v TEXT)");
    await core.execute(
      `INSERT INTO t VALUES ${Array.from({ length: rowCount }, (_, i) => `(${String(i + 1)}, 'x')`).join(", ")}`,
    );
    let v1 = "x";
    const outcome = async (sql: string, value: string) => {
      const waits = core.harness.path.maintenance.rowWaits;
      const result: unknown = await core.execute(sql, [value]).then(
        () => "written",
        (error: unknown) => error,
      );
      if (core.harness.path.maintenance.rowWaits > waits) reach?.reach("waited for rows");
      if (result === "written") {
        reach?.reach("written");
        return true;
      }
      expect(result, `${context}: ${sql}: written or refused typed`).toMatchObject(TYPED);
      reach?.reach("refused typed");
      return false;
    };
    if (await outcome("UPDATE t SET v = $1", "a".repeat(first))) v1 = "a".repeat(first);
    const lastWritten = await outcome(
      everyRow ? "UPDATE t SET v = $1" : "UPDATE t SET v = $1 WHERE id = 1",
      "b".repeat(second),
    );
    if (lastWritten) v1 = "b".repeat(second);
    expect(admissions, `${context}: the waits make progress`).toBeLessThanOrEqual(SPIN);
    // Statement atomicity: what was written is there, and nothing of a refused statement.
    // Through SQL (a read by key is sized to the row it fetches, so it is served at these
    // caps), and through the write path's own view, which needs no admission at all.
    const read = await core.execute("SELECT v FROM t WHERE id = 1").then(
      (result) => result,
      (error: unknown) => error,
    );
    if (!(typeof read === "object" && read !== null && "batches" in read))
      throw new Error(`${context}: the read by key is served: ${String(read)}`);
    const rows = oracleRows(read as Parameters<typeof oracleRows>[0]);
    expect(rows, `${context}: SELECT finds exactly one row 1`).toHaveLength(1);
    expect(rows[0]?.v === v1, `${context}: SELECT shows the last written value`).toBe(true);
    reach?.reach(
      lastWritten
        ? "read a written wide row back through SQL"
        : "read back through SQL after a refusal",
    );
    const path = core.harness.path;
    const table = path.catalog.tableByName("t")?.id;
    if (table === undefined) throw new Error("table t");
    const view = path.pin();
    try {
      const ones = (await rowsOf(view, table)).filter((row) => Number(row[0]) === 1);
      expect(ones, `${context}: the write path holds exactly one row 1`).toHaveLength(1);
      expect(ones[0]?.[1] === v1, `${context}: row 1 holds the last written value`).toBe(true);
    } finally {
      view.release();
    }
    expect(core.harness.path.failure).toBeNull();
  } finally {
    await core.close();
  }
}

it("writes or refuses a 4 MiB update at 40 MiB after 2.5 MB rows, never spinning", async () => {
  await history(40, 2_500_000, 4 * MiB);
}, 60_000);

for (const seed of seedsFor("next-row-wait-reclaim", [0x6201, 0x6202]))
  it(`a waiting write step keeps its rows from reclaim (seed ${String(seed)})`, async () => {
    const reach = createReach("row wait reclaim", ROW_WAIT_RECLAIM_REACH);
    await fc.assert(
      fc.asyncProperty(
        fc.oneof(
          fc.tuple(
            fc.constantFrom(32, 36, 40, 44, 48, 56),
            fc.constantFrom(1_500_000, 2_000_000, 2_500_000),
            fc.constantFrom(3 * MiB, 4 * MiB, 5 * MiB),
            fc.constantFrom(2, 3, 4),
            fc.boolean(),
          ),
          // Where a statement's metadata minimum waits beside its holdings: three rows, every
          // one updated to about a tenth of the cap (a grid of the fix's histories met it only
          // there, at 9–11 %; in 10 of 12 of these).
          fc
            .tuple(
              fc.constantFrom(36, 40, 44),
              fc.constantFrom(1_500_000, 2_000_000),
              fc.constantFrom(0.09, 0.1, 0.11),
            )
            .map(
              ([cap, first, share]) =>
                [cap, first, Math.round(cap * MiB * share), 3, true] as [
                  number,
                  number,
                  number,
                  number,
                  boolean,
                ],
            ),
          // Funding the old-version tombstones changes where an UPDATE first needs to wait.
          // Four 2.5 MB rows at these caps get to the row wait after metadata admission.
          fc
            .tuple(
              fc.constantFrom<readonly [number, number]>(
                [32, 5],
                [36, 5],
                [36, 6],
                [40, 6],
                [40, 7],
                [44, 7],
              ),
              fc.boolean(),
            )
            .map(([[cap, width], all]) => [cap, 2_500_000, width * MiB, 4, all] as const),
        ),
        async ([cap, first, second, rowCount, everyRow]) => {
          reach.beginHistory();
          await history(cap, first, second, reach, rowCount, everyRow);
        },
      ),
      {
        seed,
        // Nine generated histories after the examples, which count toward the runs, as before.
        numRuns: 11,
        // The history that spun, and one whose metadata minimum waited forever.
        examples: [[[40, 2_500_000, 4 * MiB, 2, false]], [[40, 1_500_000, 4 * MiB, 3, true]]],
      },
    );
    reach.assertReached();
  }, 600_000);

// Formerly KNOT_OWN_GRANT_STALL: after `#serve` completes a reclaim pass (`reclaimTried`),
// `#members` sets `unasked: false` so the knot check counts the statement's own spillable grant
// and refuses deterministically with 53200 (`MemoryAdmissionError`) instead of stalling.
// Values of 3,000,000 bytes met it too until the writer staged its rows while there was still room
// (`WritePathImpl.#stageBeforeRoomEnds`); those fit now (next test).
it("refuses the spillable-grant metadata knot at 28 MiB with MemoryAdmissionError instead of stalling", async () => {
  Governor.stallAfterMs = 5_000;
  const core = new StorageCore();
  Object.defineProperty(core.harness, "governor", { value: new Governor(28 * MiB) });
  await core.open();
  try {
    await core.execute("CREATE TABLE t(id INT PRIMARY KEY, v TEXT)");
    await core.execute("INSERT INTO t VALUES (1, 'a'), (2, 'b'), (3, 'c'), (4, 'd')");
    await expect(
      core.execute("UPDATE t SET v = $1", ["x".repeat(3_500_000)]),
    ).rejects.toMatchObject({
      name: "MemoryAdmissionError",
      code: "MINNOW_MEMORY_ADMISSION",
      sqlState: "53200",
    });
    const rows = await core.execute("SELECT id, v FROM t ORDER BY id");
    if (!("batches" in rows)) throw new Error("Expected SELECT rows");
    expect(oracleRows(rows)).toEqual([
      { id: 1, v: "a" },
      { id: 2, v: "b" },
      { id: 3, v: "c" },
      { id: 4, v: "d" },
    ]);
  } finally {
    await core.close();
  }
}, 60_000);

// Statement atomicity: the wide rows that a refused UPDATE staged are not there for a later read,
// and so they take none of its memory. A read of the four short rows runs at the same cap.
it.each(seedsFor("next-read-after-refusal", [0x6203, 0x6204]))(
  "reads the old rows at the cap that refused an UPDATE of them (seed %i)",
  async (seed) => {
    const reach = createReach("read after a refusal", READ_AFTER_REFUSAL_REACH);
    await fc.assert(
      fc.asyncProperty(
        fc.constantFrom<readonly [cap: number, least: number, most: number]>(
          [24, 2.5, 5],
          [28, 3.4, 4],
          [32, 4.6, 5.2],
          [40, 4.9, 5.5],
        ),
        fc.double({ min: 0, max: 1, noNaN: true }),
        async ([cap, least, most], at) => {
          reach.beginHistory();
          const core = new StorageCore();
          Object.defineProperty(core.harness, "governor", { value: new Governor(cap * MiB) });
          await core.open();
          try {
            await core.execute("CREATE TABLE t(id INT PRIMARY KEY, v TEXT)");
            await core.execute("INSERT INTO t VALUES (1, 'a'), (2, 'b'), (3, 'c'), (4, 'd')");
            const bytes = Math.round((least + (most - least) * at) * 1_000_000);
            const refusal = await core.execute("UPDATE t SET v = $1", ["x".repeat(bytes)]).then(
              () => null,
              (error: unknown) => (error instanceof Error ? error : new Error(String(error))),
            );
            if (refusal === null) return;
            expect(refusal).toMatchObject(TYPED);
            reach.reach(
              /write path (memtable|metadata)/u.test(refusal.message)
                ? "refused after it staged rows"
                : "refused before its first row",
            );
            for (const order of ["", " ORDER BY id", " ORDER BY v"]) {
              const rows = await core.execute(`SELECT id, v FROM t${order}`);
              if (!("batches" in rows)) throw new Error("Expected SELECT rows");
              expect(
                oracleRows(rows),
                `${String(bytes)} bytes at ${String(cap)} MiB${order}`,
              ).toEqual(["a", "b", "c", "d"].map((v, i) => ({ id: i + 1, v })));
            }
          } finally {
            await core.close();
          }
        },
      ),
      { seed, numRuns: 16 },
    );
    reach.assertReached();
  },
  120_000,
);

it("writes four values of 3,000,000 bytes at 28 MiB", async () => {
  Governor.stallAfterMs = 5_000;
  const core = new StorageCore();
  Object.defineProperty(core.harness, "governor", { value: new Governor(28 * MiB) });
  await core.open();
  try {
    await core.execute("CREATE TABLE t(id INT PRIMARY KEY, v TEXT)");
    await core.execute("INSERT INTO t VALUES (1, 'a'), (2, 'b'), (3, 'c'), (4, 'd')");
    const value = "x".repeat(3_000_000);
    await core.execute("UPDATE t SET v = $1", [value]);
    for (const id of [1, 2, 3, 4]) {
      const row = await core.execute(`SELECT v FROM t WHERE id = ${String(id)}`);
      if (!("batches" in row)) throw new Error("Expected SELECT rows");
      expect(oracleRows(row)[0]?.v === value, `row ${String(id)}`).toBe(true);
    }
  } finally {
    await core.close();
  }
}, 60_000);
