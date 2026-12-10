/**
 * A window function's wide text result under memory pressure is stored exactly or refused.
 *
 * Under a tight cap a window partition streams (exec/window-stream.ts). Its value functions
 * copied each result into a pooled gather store and ignored how many rows the copy took: when
 * the pool had no room for a 1.2 MB value the copy took none, the row was still emitted, and
 * `INSERT … SELECT id, lag('<1.2 MB>') OVER (ORDER BY id)` stored an empty string, reporting
 * success. The stream's kept rows (the partition's head and last values, the previous row's
 * order key) could likewise go missing or shift onto the wrong row.
 *
 * Law: PostgreSQL's window functions (https://www.postgresql.org/docs/current/functions-window.html)
 * return the exact argument value of the row they name; GOVERNOR-WAIT-POLICY
 * (next/memory/README.md): what does not fit is the typed refusal 53200, never a changed value.
 */
import { expect, it } from "vitest";
import { Governor } from "../memory/governor.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import { createReach, WINDOW_WIDE_VALUE_REACH } from "../../testing/reach.js";
import { StorageCore } from "./storage-core.js";
import { oracleRows } from "./differential-adapter.js";

const MiB = 1 << 20;

/** The statement's outcome: null when it ran, else the error (which must be the typed refusal). */
async function outcome(work: Promise<unknown>): Promise<unknown> {
  return work.then(
    () => null,
    (error: unknown) => error,
  );
}

function typedRefusal(error: unknown, context: string): void {
  expect(error, context).toMatchObject({ sqlState: "53200", code: "MINNOW_MEMORY_ADMISSION" });
}

/**
 * KNOWN DEFECTS in the window's input sort, allowed here only by name. The sort and the window's
 * spill pool share one progress lane and each may hold a step loan, so the second borrow is
 * refused untyped; and the sort's one-row views can outgrow its admitted minimum. Either way the
 * statement fails before it writes anything (no value changes); the typed form is open work.
 */
const SORT_UNTYPED =
  /must repay its step loan before borrowing|needed a second progress loan before repaying|Sort row views exceeded their admitted minimum/;

/** A statement's refusal: typed, or one of the named sort defects. Never anything else. */
function refusal(error: unknown, context: string): void {
  if (error instanceof RangeError && SORT_UNTYPED.test(error.message)) return;
  typedRefusal(error, context);
}

/** Row `id` of `table`'s `w`, read alone; undefined when that read is refused (typed). */
async function stored(core: StorageCore, table: string, id: number): Promise<unknown> {
  const result: unknown = await core
    .execute(`SELECT w FROM ${table} WHERE id = ${String(id)}`)
    .then(
      (rows) => rows,
      (error: unknown) => error,
    );
  if (typeof result === "object" && result !== null && "batches" in result) {
    const rows = oracleRows(result as Parameters<typeof oracleRows>[0]);
    expect(rows, `${table} row ${String(id)}`).toHaveLength(1);
    return rows[0]?.w ?? null;
  }
  typedRefusal(result, `reading ${table} row ${String(id)}`);
  return undefined;
}

const same = (actual: unknown, expected: string | null) =>
  typeof actual === "string" && typeof expected === "string"
    ? actual.length === expected.length && actual === expected
    : actual === expected;

for (const capMiB of [30, 64])
  it(`stores lag of a 1.2 MB value exactly or refuses it at ${String(capMiB)} MiB`, async () => {
    const core = new StorageCore();
    Object.defineProperty(core.harness, "governor", { value: new Governor(capMiB * MiB) });
    await core.open();
    try {
      // A second table makes the window partition stream at 30 MiB (the reported case).
      await core.execute("CREATE TABLE t(id INT PRIMARY KEY, v TEXT)");
      await core.execute("CREATE TABLE u(id INT, w TEXT, q TEXT)");
      const wide = "€".repeat(400_000);
      const sql = `SELECT id, lag('${wide}'::text) OVER (ORDER BY id) AS w FROM generate_series(1, 2) g(id)`;
      const read: unknown = await core.execute(sql).then(
        (rows) => rows,
        (error: unknown) => error,
      );
      if (typeof read === "object" && read !== null && "batches" in read) {
        const rows = oracleRows(read as Parameters<typeof oracleRows>[0]);
        expect(rows.map((r) => same(r.w, Number(r.id) === 1 ? null : wide))).toEqual([true, true]);
      } else typedRefusal(read, "window SELECT");
      const written = await outcome(
        core.execute(
          `INSERT INTO u SELECT id, lag('${wide}'::text) OVER (ORDER BY id), 'q' FROM generate_series(1, 2) g(id)`,
        ),
      );
      if (written === null) {
        expect(same(await stored(core, "u", 1), null)).toBe(true);
        const second = await stored(core, "u", 2);
        if (second !== undefined) expect(same(second, wide), "row 2 is the whole value").toBe(true);
      } else typedRefusal(written, "INSERT … SELECT lag");
      if (capMiB === 64) expect(written).toBeNull();
    } finally {
      await core.close();
    }
  }, 60_000);

type Fn = "lag" | "lead" | "first_value" | "nth_value" | "rank";

/** PostgreSQL's answer for row i (0-based) over rows ordered by id, default frame. */
function expected(fn: Fn, values: readonly string[], i: number): string | null {
  switch (fn) {
    case "lag":
      return i > 0 ? (values[i - 1] ?? null) : null;
    case "lead":
      return i + 1 < values.length ? (values[i + 1] ?? null) : null;
    case "first_value":
      return values[0] ?? null;
    case "nth_value":
      return i >= 1 ? (values[1] ?? null) : null;
    case "rank": {
      // ORDER BY v over 'x'.repeat(n): a shorter run of one letter sorts first in any collation.
      const length = values[i]?.length ?? 0;
      return String(values.filter((v) => v.length < length).length + 1);
    }
  }
}

function call(fn: Fn): string {
  switch (fn) {
    case "lag":
    case "lead":
    case "first_value":
      return `${fn}(v) OVER (ORDER BY id)`;
    case "nth_value":
      return "nth_value(v, 2) OVER (ORDER BY id)";
    case "rank":
      return "rank() OVER (ORDER BY v)::text";
  }
}

for (const seed of seedsFor("next-window-wide-values", [0x77a1, 0x77a2, 4, 5, 10, 23]))
  it(`never stores or returns a changed window value under any cap (seed ${String(seed)})`, async () => {
    const reach = createReach("window wide values", WINDOW_WIDE_VALUE_REACH);
    const random = mulberry32(seed);
    const fns: readonly Fn[] = ["lag", "lead", "first_value", "nth_value", "rank"];
    for (let history = 0; history < 20; history++) {
      reach.beginHistory();
      // Each function in turn, so every seed reaches all of them.
      const fn = fns[history % fns.length] ?? "lag";
      const capMiB = 24 + Math.floor(random() * 41);
      const rows = 2 + Math.floor(random() * 5);
      // Every other row is wide (up to 1.5 MB) so a wide value is followed by narrow ones.
      const values = Array.from({ length: rows }, (_, i) =>
        "x".repeat(i % 2 === 0 ? 1 + Math.floor(random() * 1_500_000) : 1 + (i % 7)),
      );
      const insert = random() < 0.5;
      const context = `${fn} cap=${String(capMiB)} MiB rows=${String(rows)} ${insert ? "insert" : "select"}`;
      const core = new StorageCore();
      Object.defineProperty(core.harness, "governor", { value: new Governor(capMiB * MiB) });
      await core.open();
      try {
        await core.execute("CREATE TABLE s(id INT PRIMARY KEY, v TEXT)");
        await core.execute("CREATE TABLE u(id INT, w TEXT)");
        let loaded = true;
        for (let i = 0; i < rows && loaded; i++) {
          const error = await outcome(
            core.execute(`INSERT INTO s VALUES (${String(i + 1)}, $1)`, [values[i] ?? ""]),
          );
          if (error !== null) {
            refusal(error, `${context}: loading`);
            loaded = false;
          }
        }
        if (!loaded) continue;
        reach.reach(fn === "rank" ? "rank by a wide key" : fn);
        reach.reach(insert ? "insert" : "select");
        const query = `SELECT id, ${call(fn)} AS w FROM s`;
        if (insert) {
          const error = await outcome(core.execute(`INSERT INTO u ${query}`));
          if (error !== null) {
            refusal(error, context);
            reach.reach("refused typed");
            continue;
          }
          for (let i = 0; i < rows; i++) {
            const value = await stored(core, "u", i + 1);
            if (value === undefined) continue;
            expect(same(value, expected(fn, values, i)), `${context}: row ${String(i + 1)}`).toBe(
              true,
            );
          }
          reach.reach("stored exactly");
        } else {
          const read: unknown = await core.execute(`${query} ORDER BY id`).then(
            (result) => result,
            (error: unknown) => error,
          );
          if (!(typeof read === "object" && read !== null && "batches" in read)) {
            refusal(read, context);
            reach.reach("refused typed");
            continue;
          }
          const got = oracleRows(read as Parameters<typeof oracleRows>[0]);
          expect(got).toHaveLength(rows);
          got.forEach((row, i) => {
            expect(same(row.w, expected(fn, values, i)), `${context}: row ${String(i + 1)}`).toBe(
              true,
            );
          });
          reach.reach("returned exactly");
        }
      } finally {
        await core.close();
      }
    }
    reach.assertReached();
  }, 600_000);
