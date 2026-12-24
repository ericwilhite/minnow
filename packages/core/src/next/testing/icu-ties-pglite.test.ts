/**
 * Ties and partitions of text ordered by an ICU collation, against PostgreSQL.
 *
 * Law: PostgreSQL, "SELECT, LIMIT clause": WITH TIES returns the rows that tie for the last place by
 * ORDER BY; "Window Functions": rank and dense_rank give peers one value. "Collation Support": a
 * deterministic collation breaks a tie between texts of different bytes by those bytes, so they are
 * no peers. PGlite owns the rows.
 *
 * A sort by an ICU key keeps each value's rank and no decoded text. Reading a tie or a partition
 * after that sort needs the ranks: such statements failed with a raw RangeError.
 */
import { PGlite } from "@electric-sql/pglite";
import fc from "fast-check";
import { afterAll, afterEach, beforeAll, expect, it, vi } from "vitest";
import { createReach, ICU_TIES_REACH } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import { SpillFiles } from "../exec/spill-pages.js";
import { Governor } from "../memory/governor.js";
import { MinnowDatabase } from "../owner/database.js";
import { MemoryBackend } from "../storage/memory-store.js";

vi.setConfig({ testTimeout: 120_000, hookTimeout: 60_000 });

const reach = createReach("ties of ICU-ordered text", ICU_TIES_REACH);
let pg: PGlite;
beforeAll(async () => {
  pg = new PGlite();
  await pg.waitReady;
});
afterAll(async () => {
  await pg.close();
  reach.assertReached();
});
afterEach(() => {
  vi.restoreAllMocks();
});

/** Case, accents, punctuation and prefixes; "\u00e1" and "a\u0301" are equal to ICU, not in bytes. */
const TEXTS = [
  "a",
  "A",
  "b",
  "B",
  "\u00e1",
  "a\u0301",
  "ab",
  "a b",
  "a-b",
  "",
  "z",
  "\u00df",
  "ss",
];

const COLLATED = (column: string) => `${column} COLLATE "und-x-icu"`;

const history = fc.record({
  /** Few rows, or more than one storage chunk of them. */
  rows: fc.oneof(fc.integer({ min: 1, max: 40 }), fc.integer({ min: 2100, max: 5000 })),
  texts: fc.uniqueArray(fc.constantFrom(null, ...TEXTS), { minLength: 1, maxLength: 9 }),
  factor: fc.constantFrom(1, 3, 7, 11),
  form: fc.constantFrom("ties", "rank", "dense_rank", "row_number"),
  /** The keys before and after the collated text `x`. */
  before: fc.constantFrom("", "n", "y"),
  after: fc.constantFrom("", "n", "y"),
  desc: fc.boolean(),
  nulls: fc.constantFrom("", " NULLS FIRST", " NULLS LAST"),
  partition: fc.constantFrom("", "x", "y", "n"),
  offset: fc.integer({ min: 0, max: 6 }),
  limit: fc.integer({ min: 1, max: 12 }),
  /** Repeats of 32 bytes in each row, so that a sort outgrows its first memory. */
  wide: fc.constantFrom(0, 8, 24),
  /** Growths granted before the rest are refused: a run is then sorted by ranks, or by text. */
  granted: fc.constantFrom(null, 0, 1, 2, 3, 5),
});
type History = typeof history extends fc.Arbitrary<infer T> ? T : never;

const keyOf = (column: string) => (column === "n" ? "n" : COLLATED(column));

function statementOf(h: History): string {
  const keys = [
    ...(h.before === "" ? [] : [keyOf(h.before)]),
    `${COLLATED("x")}${h.desc ? " DESC" : ""}${h.nulls}`,
    ...(h.after === "" ? [] : [keyOf(h.after)]),
  ];
  if (h.form === "ties") {
    // Which rows of a tie OFFSET skips is open: only their key values are compared then.
    const columns = h.offset === 0 ? ["id", "x", "y", "n", "pad"] : ["x", h.before, h.after];
    return `SELECT ${[...new Set(columns)].filter((c) => c !== "").join(", ")} FROM s ORDER BY ${keys.join(", ")}${h.offset > 0 ? ` OFFSET ${String(h.offset)}` : ""} FETCH FIRST ${String(h.limit)} ROWS WITH TIES`;
  }
  // Which of its peers row_number counts first is open: the id settles it.
  if (h.form === "row_number") keys.push("id");
  const partition = h.partition === "" ? "" : `PARTITION BY ${keyOf(h.partition)} `;
  return `SELECT id, x, y, n, pad, r::int r FROM (SELECT id, x, y, n, pad, ${h.form}() OVER (${partition}ORDER BY ${keys.join(", ")}) r FROM s) q WHERE r <= ${String(h.limit)}`;
}

/** Neither form orders the rows of a tie. */
const sorted = (rows: readonly unknown[]) => rows.map((row) => JSON.stringify(row)).sort();

it.each(seedsFor("next-icu-ties", [0x1c01, 0x1c02, 0x1c03, 0x1c04]))(
  "keeps the ties and groups PostgreSQL keeps (seed %i)",
  async (seed) => {
    await fc.assert(
      fc.asyncProperty(history, async (h) => {
        reach.beginHistory();
        const values = h.texts
          .map((text, i) => `(${String(i)}, ${text === null ? "NULL::text" : `'${text}'`})`)
          .join(", ");
        const count = String(h.texts.length);
        const statements = [
          "DROP TABLE IF EXISTS s",
          "CREATE TABLE s (id INTEGER PRIMARY KEY, x TEXT, y TEXT, n INTEGER, pad TEXT)",
          ...[0, 1, 2, 3, 4]
            .filter((part) => part * 1000 < h.rows)
            .map(
              (part) =>
                `INSERT INTO s SELECT g, a.t, b.t, g % 3, repeat(md5(g::text), ${String(h.wide)}) FROM generate_series(${String(part * 1000 + 1)}, ${String(Math.min(h.rows, part * 1000 + 1000))}) s(g) JOIN (VALUES ${values}) a(i, t) ON a.i = (g * ${String(h.factor)}) % ${count} JOIN (VALUES ${values}) b(i, t) ON b.i = (g / 5) % ${count}`,
            ),
        ];
        const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
        let written = 0;
        // eslint-disable-next-line @typescript-eslint/unbound-method -- the wrapper preserves the receiver
        const append = SpillFiles.prototype.append;
        const appended = vi.spyOn(SpillFiles.prototype, "append").mockImplementation(function (
          this: SpillFiles,
          run,
          page,
          rows,
        ) {
          written += page.length;
          return append.call(this, run, page, rows);
        });
        try {
          for (const sql of statements) {
            await pg.exec(sql);
            if (!sql.startsWith("DROP")) await db.execute(sql);
          }
          const sql = statementOf(h);
          const want = (await pg.query<{ x: string | null; y: string | null }>(sql)).rows;
          // Growth is refused, as beside statements that hold everything else: the sort spills.
          // eslint-disable-next-line @typescript-eslint/unbound-method -- the wrapper preserves the receiver
          const grow = Governor.prototype.grow;
          let left = h.granted ?? Infinity;
          const refused = vi.spyOn(Governor.prototype, "grow").mockImplementation(function (
            this: Governor,
            grant,
            bytes,
          ) {
            return grant.spillable && left-- <= 0 ? false : grow.call(this, grant, bytes);
          });
          try {
            written = 0;
            expect(sorted((await db.query(sql)).rows()), sql).toEqual(sorted(want));
          } finally {
            refused.mockRestore();
          }
          reach.reach(written > 0 ? "spilled" : "in memory");
          if (h.form === "ties") {
            reach.reach("WITH TIES");
            if (want.length > h.limit) reach.reach("WITH TIES kept rows past the limit");
            if (want.length > 0 && h.offset > 0) reach.reach("WITH TIES after OFFSET");
          } else {
            reach.reach(`${h.form} per group`);
            if (h.partition === "x" || h.partition === "y")
              reach.reach("partitioned by collated text");
          }
          if (h.before === "y" || h.after === "y") reach.reach("a second collated key");
          if (h.before === "n") reach.reach("a key of another type first");
          const texts = new Set(want.map((row) => row.x));
          if (texts.has(null)) reach.reach("NULL among the ties");
          if (texts.has("\u00e1") && texts.has("a\u0301"))
            reach.reach("ICU-equal texts of different bytes");
        } finally {
          appended.mockRestore();
          await db.close();
        }
      }),
      { seed, numRuns: 60, endOnFailure: true },
    );
  },
);
