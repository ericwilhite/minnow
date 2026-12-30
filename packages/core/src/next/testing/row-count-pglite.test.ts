/** The constants of LIMIT, OFFSET and FETCH FIRST (NULL, ALL, fractions, signs), against PGlite. */
import fc from "fast-check";
import { it } from "vitest";
import { createReach, ROW_COUNT_REACH } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import { PostgresPair } from "./postgres-pair.test-support.js";

const count = fc.constantFrom(
  ...["NULL", "NULL", "0", "1", "2", "5", "+3", "0.4", "0.5", "1.5", "2.5", "1e1", "100001"],
  ...["250000000", "9223372036854775807", "9223372036854775808", "-0", "-0.4", "-0.5", "-1"],
  "-9223372036854775808",
);
const written = fc.record({
  limit: fc.option(fc.oneof(count, fc.constantFrom("ALL", "$1")), { nil: null, freq: 5 }),
  offset: fc.option(fc.oneof(count, fc.constant("$2")), { nil: null }),
  form: fc.constantFrom("LIMIT", "LIMIT", "FETCH", "TIES"),
  offsetFirst: fc.boolean(),
});
/** A NULL count that WITH TIES refuses, beside an OFFSET that is refused too, or is not. */
const nullTies = fc.record({
  limit: fc.constant("NULL"),
  offset: fc.constantFrom("9223372036854775808", "1e30", "-9223372036854775809", "-1", "1", null),
  form: fc.constant("TIES"),
  offsetFirst: fc.boolean(),
});
const tail = fc.oneof({ weight: 60, arbitrary: written }, { weight: 1, arbitrary: nullTies });
const parameter = fc.constantFrom(null, 0, 1, 3, 200_000, -1);

const seeds = seedsFor("next-row-count", [0x8d01, 0x8d02]);
it.each(seeds)(
  "agrees with PostgreSQL over generated row counts (seed %i)",
  async (seed) => {
    const pair = await PostgresPair.open(seed % 2 === 0 ? 4 : undefined);
    const reach = createReach<string>("row counts", ROW_COUNT_REACH);
    try {
      await pair.run("CREATE TABLE a(id INT PRIMARY KEY, g INT)");
      await pair.run("INSERT INTO a SELECT i, i % 3 FROM generate_series(1, 12) AS s(i)");
      await fc.assert(
        fc.asyncProperty(
          tail,
          parameter,
          parameter,
          fc.constantFrom("top", "derived", "union", "in"),
          async ({ limit, offset, form, offsetFirst }, first, second, place) => {
            reach.beginHistory();
            const fetch = form === "FETCH" || form === "TIES";
            if (fetch && limit === "ALL") return;
            const skip = offset === null ? "" : ` OFFSET ${offset}`;
            const rows =
              limit === null
                ? ""
                : fetch
                  ? ` FETCH FIRST ${limit} ROWS ${form === "TIES" ? "WITH TIES" : "ONLY"}`
                  : ` LIMIT ${limit}`;
            const end = offsetFirst ? skip + rows : rows + skip;
            const values = [
              ...(end.includes("$") ? [first] : []),
              ...(end.includes("$2") ? [second] : []),
            ];
            // With TIES the order must leave some (so only g is compared); without, it must not.
            const block =
              form === "TIES" && limit !== null
                ? `SELECT g AS id, g FROM a ORDER BY g${end}`
                : `SELECT id, g FROM a ORDER BY g, id${end}`;
            // PostgreSQL cannot type a placeholder the statement skips.
            if (end.includes("$2") && !end.includes("$1")) return;
            const code = await pair.compare(
              {
                top: `SELECT count(*), sum(id) FROM (${block}) AS q`,
                derived: `SELECT * FROM (${block}) AS q ORDER BY g, id`,
                union: `SELECT count(*) FROM (SELECT id, g FROM a UNION ALL (${block})) AS q`,
                in: `SELECT id FROM a WHERE id IN (SELECT id FROM (${block}) AS q) ORDER BY id`,
              }[place],
              values,
            );
            if (code !== null) {
              reach.reach(code);
              if (code === "2201W" && limit === "NULL" && Math.abs(Number(offset)) >= 2 ** 63)
                reach.reach("a NULL count before an OFFSET out of range");
              return;
            }
            if (limit !== null) reach.reach(`${fetch ? form : "LIMIT"} ${limit}`);
            if (offset !== null) reach.reach(`OFFSET ${offset}`);
            if (rows !== "" && skip !== "" && offsetFirst) reach.reach("OFFSET first");
          },
        ),
        { seed, numRuns: 3000 },
      );
      reach.assertReached();
    } finally {
      await pair.close();
    }
  },
  240_000,
);
