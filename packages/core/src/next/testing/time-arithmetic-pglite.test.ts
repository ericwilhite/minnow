/**
 * TIME ± INTERVAL and TIME - TIME against PostgreSQL (PGlite), the authority: a time of day wraps at
 * midnight and takes nothing from an interval's months and days; a difference of times is hours.
 */
import { PGlite } from "@electric-sql/pglite";
import fc from "fast-check";
import { afterAll, beforeAll, expect, it } from "vitest";
import { createReach, TIME_ARITHMETIC_FORMS, TIME_ARITHMETIC_REACH } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import { publicOwner } from "./public-owner.test.fixture.js";

type Form = (typeof TIME_ARITHMETIC_FORMS)[number];
const DAY = 86_400_000_000;

let pg: PGlite;
let owner: Awaited<ReturnType<typeof publicOwner>>;
let db: MinnowDatabaseClient;
beforeAll(async () => {
  pg = await PGlite.create();
  owner = await publicOwner({ planCacheBytes: 0 });
  db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
}, 60_000);
afterAll(async () => {
  await Promise.all([pg.close(), owner.close()]);
});

const code = (error: unknown): unknown => {
  const { sqlState, code } = error as { sqlState?: unknown; code?: unknown };
  return sqlState ?? code;
};
/** The same rows, or the same SQLSTATE. */
async function compare(sql: string, params: Array<string | null> = []): Promise<unknown> {
  const [actual, expected] = await Promise.all([
    db.query(sql, params).then((result) => result.tuples() as unknown, code),
    pg
      .query<unknown[]>(sql, params, { rowMode: "array" })
      .then((result) => result.rows as unknown, code),
  ]);
  expect(actual, `${sql} ${JSON.stringify(params)}`).toEqual(expected);
  return expected;
}

const two = (n: number): string => String(n).padStart(2, "0");
function clock(micros: number): string {
  const seconds = Math.floor(micros / 1e6);
  return `${two(Math.floor(seconds / 3600))}:${two(Math.floor(seconds / 60) % 60)}:${two(seconds % 60)}.${String(micros % 1e6).padStart(6, "0")}`;
}
const micros = fc.oneof(
  fc.integer({ min: 0, max: DAY - 1 }),
  fc.integer({ min: 0, max: 23 }).map((hour) => hour * 3_600_000_000),
  fc.constantFrom(0, 1, DAY - 1, DAY),
);
const span = fc.record({
  months: fc.oneof(fc.constant(0), fc.integer({ min: -30, max: 30 })),
  days: fc.oneof(fc.constant(0), fc.integer({ min: -400, max: 400 })),
  micros: fc.oneof(
    fc.integer({ min: -3 * DAY, max: 3 * DAY }),
    fc.integer({ min: -60, max: 60 }).map((hours) => hours * 3_600_000_000),
    fc.constantFrom(0, 1, -1, DAY, -DAY, 9_000_000_000_000_000),
  ),
});
interface Span {
  months: number;
  days: number;
  micros: number;
}
const interval = ({ months, days, micros }: Span): string =>
  `${String(months)} mons ${String(days)} days ${String(micros)} microseconds`;

for (const seed of seedsFor("time-arithmetic", [18_401, 18_402]))
  it(`TIME arithmetic answers as PostgreSQL does seed ${String(seed)}`, async () => {
    const reach = createReach("time arithmetic", TIME_ARITHMETIC_REACH);
    const row = fc.tuple(
      fc.option(micros, { freq: 9 }),
      fc.option(micros, { freq: 9 }),
      fc.option(span, { freq: 9 }),
    );
    await fc.assert(
      fc.asyncProperty(fc.array(row, { minLength: 1, maxLength: 12 }), async (rows) => {
        reach.beginHistory();
        const literal = (text: string | null, type: string): string =>
          text === null ? `NULL::${type}` : `${type} '${text}'`;
        const written = rows.map(([a, b, i]) => [
          a === null ? null : clock(a),
          b === null ? null : clock(b),
          i === null ? null : interval(i),
        ]);
        const values = written.map(
          ([a, b, i], id) =>
            `(${String(id)}, ${literal(a ?? null, "TIME")}, ${literal(b ?? null, "TIME")}, ${literal(i ?? null, "INTERVAL")})`,
        );
        await compare(
          `SELECT id, a + i AS plus, i + a AS moved, a - i AS minus, a - b AS apart,
                  (a + i) - a AS back, a + (b - a) AS other, a + i > b AS later
             FROM (VALUES ${values.join(", ")}) AS t(id, a, b, i) WHERE id % 3 <> 1 OR a > b ORDER BY id`,
        );
        const [first] = written;
        const [a = null, b = null, i = null] = first ?? [];
        const OPERANDS: Record<Form, [string | null, string, string | null, string]> = {
          "time + interval": [a, "TIME", i, "INTERVAL"],
          "interval + time": [i, "INTERVAL", a, "TIME"],
          "time - interval": [a, "TIME", i, "INTERVAL"],
          "time - time": [a, "TIME", b, "TIME"],
        };
        for (const form of TIME_ARITHMETIC_FORMS) {
          const [left, leftType, right, rightType] = OPERANDS[form];
          const operator = form.includes("+") ? "+" : "-";
          await compare(
            `SELECT ${literal(left, leftType)} ${operator} ${literal(right, rightType)}`,
          );
          await compare(`SELECT $1::${leftType} ${operator} $2::${rightType}`, [left, right]);
          for (const from of ["columns", "constants", "parameters"] as const)
            reach.reach(`${form}, ${from}`);
        }
        for (const [time, other, by] of rows) {
          if (time === null || other === null || by === null) reach.reach("NULL");
          if (time === DAY || other === DAY) reach.reach("24:00:00");
          if (time !== null && other !== null && other > time) reach.reach("negative difference");
          if (time === null || by === null) continue;
          if (by.months !== 0 && by.days !== 0) reach.reach("ignores months and days");
          const moved = time + (by.micros % DAY);
          if (moved >= DAY) reach.reach("wraps past midnight");
          if (moved < 0) reach.reach("wraps before midnight");
        }
        for (const sql of [
          `SELECT ${literal(a, "TIME")} + INTERVAL 'infinity'`,
          `SELECT ${literal(a, "TIME")} - INTERVAL '-infinity'`,
        ])
          if ((await compare(sql)) === "22008") reach.reach("22008");
      }),
      { seed, numRuns: 40, endOnFailure: true },
    );
    reach.assertReached();
  }, 60_000);

it("stored times, untyped text, and names follow PostgreSQL", async () => {
  for (const sql of [
    "CREATE TABLE shifts(id INT PRIMARY KEY, starts TIME, ends TIME, pause INTERVAL)",
    `INSERT INTO shifts VALUES (1, '09:00', '17:30', '30 minutes'), (2, '22:00', '06:00', '1 hour'),
       (3, NULL, '12:00', '1 day')`,
    "UPDATE shifts SET ends = ends - pause WHERE id = 2",
  ]) {
    await pg.exec(sql);
    await db.execute(sql);
  }
  for (const sql of [
    "SELECT id, ends - starts AS worked, starts + pause AS resumes FROM shifts ORDER BY id",
    "SELECT id FROM shifts WHERE starts + '8 hours' < TIME '18:00' ORDER BY id",
    "SELECT ends - starts AS worked, COUNT(*) FROM shifts GROUP BY ends - starts ORDER BY 1",
    "SELECT TIME '10:00' - '1 hour'",
    "SELECT TIME '10:00' - '09:15'",
    "SELECT TIME '10:00' + TIME '09:15'",
  ])
    await compare(sql);
});
