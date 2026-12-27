/**
 * Grouped min() and max() over computed text, at small caps, on a database nothing else uses.
 *
 * Law (next/memory/README.md, the refusal's label; docs, Memory): `overCap: false` says the same
 * statement can run later. With nothing else running, a repeat must then answer. And values of
 * at most 1.4% of the cap leave room for every copy such a statement makes: it answers at once.
 *
 * Results come from a model of the rows. Values that nearly fill the cap are left to
 * expansion-choice.test.ts, and refusals beside a cursor to refusal-label-beside-cursor.test.ts.
 */
import fc from "fast-check";
import { expect, it, vi } from "vitest";
import { column, schema, table } from "../../engine/schema.js";
import { createReach, GROUPED_WIDE_TEXT_REACH } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import { MiB, productionOwner } from "./cursor-caller-wait.test-support.js";
import { heavyTestTimeout } from "./heavy-test-timeout.js";

vi.setConfig({ testTimeout: heavyTestTimeout(240_000) });

const shape = schema([
  table(
    "docs",
    { id: column.integer(), k: column.integer(), a: column.text(), b: column.text().nullable() },
    { primaryKey: ["id"] },
  ),
  table("recent", { id: column.integer(), t: column.text() }, { primaryKey: ["id"] }),
]);

const most = (values: readonly string[]) => values.reduce((a, b) => (b > a ? b : a));
const least = (values: readonly string[]) => values.reduce((a, b) => (b < a ? b : a));
const STATEMENTS: Record<string, { sql: string; of: (group: readonly string[]) => string }> = {
  "min beside having": {
    sql: `SELECT k, min(upper(a)) m FROM docs GROUP BY k HAVING max(a||'x') > '' ORDER BY k`,
    of: (group) => least(group.map((a) => a.toUpperCase())),
  },
  "max of a concatenation": {
    sql: `SELECT k, max(a||a) m FROM docs GROUP BY k ORDER BY k`,
    of: (group) => most(group.map((a) => a + a)),
  },
  "concatenated maximum": {
    sql: `SELECT k, m||m m FROM (SELECT k, max(a||'y') m FROM docs GROUP BY k) q ORDER BY k`,
    of: (group) => most(group.map((a) => a + "y")).repeat(2),
  },
};

interface Refusal {
  readonly sqlState?: string;
  readonly overCap?: boolean;
  readonly message: string;
}

for (const seed of seedsFor("next-grouped-wide-text", [22_001, 22_002]))
  it(`grouped wide text answers, or its refusal says why (seed ${String(seed)})`, async () => {
    const reach = createReach("grouped wide text", GROUPED_WIDE_TEXT_REACH);
    await fc.assert(
      fc.asyncProperty(
        fc.constantFrom(22, 24, 32, 48),
        fc.integer({ min: 1, max: 60 }),
        fc.integer({ min: 1, max: 3 }),
        fc.boolean(),
        fc.boolean(),
        async (cap, thousandths, rows, recent, stored) => {
          reach.beginHistory();
          const width = Math.floor((cap * MiB * thousandths) / 1000);
          const texts = Array.from(
            { length: rows },
            (_, id) => `${String(id)}${"w".repeat(width)}`,
          );
          const opened = await productionOwner(cap * MiB);
          try {
            const { db } = opened;
            await db.migrate(shape);
            // Rows of another table that are still in memory leave a statement less room.
            if (recent)
              for (let id = 0; id < 6; id++)
                await db.insert("recent", [{ id, t: "c".repeat((cap * MiB) / 100) }]);
            for (const [id, a] of texts.entries()) await db.insert("docs", [{ id, k: id % 2, a }]);
            if (stored) await db.compact();
            for (const [name, { sql, of }] of Object.entries(STATEMENTS)) {
              const expected = [0, 1]
                .map((k) => ({ k, group: texts.filter((_, id) => id % 2 === k) }))
                .filter(({ group }) => group.length > 0)
                .map(({ k, group }) => ({ k, m: of(group) }));
              let refusal: Refusal | null = null;
              for (let attempt = 0; attempt < 3; attempt++) {
                try {
                  const actual = (await db.query<{ k: number; m: string }>(sql)).rows();
                  // One boolean: a failure would otherwise print megabytes.
                  const same =
                    actual.length === expected.length &&
                    actual.every((row, i) => row.k === expected[i]?.k && row.m === expected[i].m);
                  expect(same, name).toBe(true);
                  refusal = null;
                  break;
                } catch (error) {
                  refusal = error as Refusal;
                  if (refusal.sqlState !== "53200") throw error;
                  if (refusal.overCap === true) break;
                  await new Promise((resolve) => setTimeout(resolve, 50));
                }
              }
              const said = `${name}: ${refusal?.message ?? "answered"}`;
              if (thousandths <= 14) expect(refusal, said).toBeNull();
              else if (refusal !== null) expect(refusal.overCap, said).toBe(true);
              reach.reach(refusal === null ? "answered" : "never fits");
            }
            reach.reach(cap < 32 ? "small cap" : "larger cap");
            if (recent && !stored) reach.reach("beside other recent rows");
            if (stored) reach.reach("stored rows");
          } finally {
            await opened.close();
          }
        },
      ),
      {
        seed,
        numRuns: 14,
        endOnFailure: true,
        examples: [
          [22, 13, 1, true, false],
          [22, 14, 3, false, true],
          [48, 15, 1, true, false],
          [22, 60, 3, true, false],
        ],
      },
    );
    reach.assertReached();
  });
