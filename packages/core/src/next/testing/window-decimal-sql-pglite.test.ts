/** REL_18_STABLE numeric.c: numeric_sum, numeric_avg, numeric_larger and numeric_smaller. */
import { PGlite } from "@electric-sql/pglite";
import { afterAll, beforeAll, expect, it, vi } from "vitest";
import { createReach, WINDOW_DECIMAL_SQL_REACH } from "../../testing/reach.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import { oracleRows } from "./differential-adapter.js";
import { StorageCore } from "./storage-core.js";

type WindowModule = typeof import("../exec/window.js");
const route = vi.hoisted(() => ({
  threshold: 1,
  operators: [] as Array<InstanceType<WindowModule["WindowOperator"]>>,
}));
vi.mock("../exec/window.js", async (loadOriginal) => {
  const original = await loadOriginal<WindowModule>();
  return {
    ...original,
    WindowOperator: class extends original.WindowOperator {
      constructor(
        ...[spec, context, downstream]: ConstructorParameters<WindowModule["WindowOperator"]>
      ) {
        super({ ...spec, streamRows: route.threshold }, context, downstream);
        route.operators.push(this);
      }
    },
  };
});

let pg: PGlite;
beforeAll(async () => {
  pg = new PGlite();
  await pg.waitReady;
}, 60000);
afterAll(async () => {
  await pg.close();
  route.operators.length = 0;
});

for (const seed of seedsFor("next-window-decimal-sql", [0xb7d0, 0xb7d1]))
  it(`matches exact PostgreSQL numeric frames on both native routes (${String(seed)})`, async () => {
    const reach = createReach(`numeric frames (${String(seed)})`, WINDOW_DECIMAL_SQL_REACH);
    const random = mulberry32(seed);
    const n = 1 + Math.floor(random() * 3);
    const tail = String(1 + Math.floor(random() * 8));
    const datasets = {
      "scale zero": ["9007199254740993", "-9007199254740992", null, "-19", "11", "-98"],
      "mixed scales": [
        "9007199254740993.000000000000000001",
        "-9007199254740993",
        null,
        "1.0000",
        "1.0",
        `-0.000000000000000000000000000000000000000000${tail}`,
        "123456789012345678901234567890123456.7",
        "-123456789012345678901234567890123456.71",
        null,
      ],
      specials: ["-Infinity", null, "1.00", "Infinity", "NaN", "2.0", null, "-2.005", "4"],
      "all NULL": [null, null, null],
    } as const;
    const kinds = ["scale zero", "mixed scales", "specials", "all NULL"] as const;
    const core = await new StorageCore().open();
    try {
      const ddl =
        "CREATE TABLE decimal_windows(id integer primary key, peer integer, x numeric, fixed numeric(9,4))";
      await core.execute(ddl);
      await pg.exec(ddl);
      for (const kind of kinds) {
        const data =
          kind === "mixed scales"
            ? Array.from({ length: 61 }, () => datasets[kind]).flat()
            : datasets[kind];
        const values = data.flatMap((value, peer) =>
          [0, 1].map((row) => {
            const x = value === null ? "NULL" : `'${value}'::numeric`;
            return `(${String(2 * peer + row)},${String(peer)},${x},1.2345)`;
          }),
        );
        await core.execute("DELETE FROM decimal_windows");
        await pg.exec("DELETE FROM decimal_windows");
        for (let at = 0; at < values.length; at += 200) {
          const insert = `INSERT INTO decimal_windows VALUES ${values.slice(at, at + 200).join(",")}`;
          await core.execute(insert);
          await pg.exec(insert);
        }
        const cases = [
          ["default", "ORDER BY peer"],
          ["default", ""],
          ["rows", "ORDER BY id ROWS BETWEEN 1050 FOLLOWING AND UNBOUNDED FOLLOWING"],
          ...(["rows", "range", "groups"] as const).flatMap((unit) => {
            const prefix = `ORDER BY ${unit === "rows" ? "id" : "peer"} ${unit.toUpperCase()}`;
            return [
              [unit, `${prefix} BETWEEN ${String(n)} PRECEDING AND 1 FOLLOWING`],
              [unit, `${prefix} BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW EXCLUDE TIES`],
              [unit, `${prefix} BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING EXCLUDE GROUP`],
              [
                unit,
                `${prefix} BETWEEN 1 FOLLOWING AND ${String(n)} FOLLOWING EXCLUDE CURRENT ROW`,
              ],
              [
                unit,
                `${prefix} BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING EXCLUDE CURRENT ROW`,
              ],
            ] as const;
          }),
        ] as const;
        for (const [unit, frame] of cases) {
          const calls = ["sum", "avg", "min", "max"].map((fn) => `${fn}(x) OVER(${frame}) ${fn}_x`);
          calls.push(`min(fixed) OVER(${frame}) min_fixed`);
          const sql = `SELECT id,${calls.join(",")} FROM decimal_windows ORDER BY id`;
          const expected = await pg.query(sql);
          expect(
            expected.fields.slice(1).map((field) => field.dataTypeID),
            sql,
          ).toEqual([1700, 1700, 1700, 1700, 1700]);
          for (const path of ["resident", "streamed"] as const) {
            route.operators.length = 0;
            route.threshold = path === "streamed" ? 1 : 10000;
            const result = await core.execute(sql);
            if (!("batches" in result)) throw new Error("Expected SELECT rows");
            const used = route.operators.filter((operator) => operator.profile.rowsOut > 0);
            expect(used.length, sql).toBeGreaterThan(0);
            for (const operator of used)
              expect(operator.profile.streamedPartitions > 0, `${path}: ${sql}`).toBe(
                path === "streamed",
              );
            for (const column of result.columns.slice(1))
              expect(column.type, `${path}: ${sql}`).toEqual({
                kind: "decimal",
                precision: null,
                scale: null,
              });
            // PostgreSQL's numeric text carries both the exact value and its display scale.
            expect(oracleRows(result), `${path}: ${sql}`).toEqual(expected.rows);
            reach.beginHistory();
            reach.reach(`${path}, ${unit}, ${kind}`);
          }
        }
      }
      reach.assertReached();
    } finally {
      await core.close();
      await pg.exec("DROP TABLE decimal_windows");
    }
  }, 60000);
