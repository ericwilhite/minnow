/**
 * Aggregates over sliding frames, against PostgreSQL. A NUMERIC argument of one scale is computed
 * as integers are, and any other value by value, so the columns here are both: prices, prices with
 * NaN, mixed scales, and coefficients whose sum a number cannot hold. Frames slide in ROWS, GROUPS
 * and RANGE, may be empty or reach far past the partition, and may exclude rows.
 */
import fc from "fast-check";
import { afterAll, afterEach, beforeAll, expect, it, vi } from "vitest";
import { Slice } from "../exec/slices.js";
import { DecimalFrame } from "../exec/window-decimal.js";
import { createReach, WINDOW_NUMERIC_REACH } from "../../testing/reach.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import { ExpressionOracle, PLAIN, pick, run, type Run } from "./expression-oracle.test.fixture.js";
import { StorageCore } from "./storage-core.js";

const oracle = new ExpressionOracle();
beforeAll(async () => {
  await oracle.open();
}, 60000);
afterEach(() => {
  vi.restoreAllMocks();
});
afterAll(() => oracle.close());

function row(id: number, random: () => number): string {
  const n = Math.floor(random() * 200) - 60;
  const or = (value: string): string => (random() < 0.12 ? "NULL" : value);
  // Two long partitions, and many of a few rows.
  const k = id % 2 === 0 ? id % 4 : 10 + Math.floor(random() * 60);
  return `(${[
    String(id),
    String(k),
    String(Math.floor(random() * 90)),
    or(`${String(n)}.${pick(random, ["05", "25", "50", "99"])}`),
    or(String(n)),
    or(k > 40 && random() < 0.5 ? "'NaN'" : `${String(n)}.75`),
    or(`${String(n)}${pick(random, ["", ".5", ".125", ".0000000000000000001"])}`),
    or(`${String(n)}${String(1000000 + n)}.${String(100000 + ((n + 60) % 9))}`),
    or(String(n)),
    or(String(BigInt(n) * 100000000000000n)),
    or(pick(random, ["'-0'", "0", "'NaN'", "'-Infinity'", String(n / 8)])),
  ].join(",")})`;
}
/** Which of these the integer path can take: `m` and `z` always, `q` in partitions without NaN. */
const NUMERIC = ["m", "m", "z", "q", "x", "w"] as const;
const OTHER = ["i", "b", "f", "f"] as const;
const FUNCTIONS = ["sum", "avg", "min", "max", "count"] as const;

const distance = fc.constantFrom(0, 1, 2, 5, 17, 300, 5000);
const bound = fc.oneof(
  fc.tuple(distance, fc.constantFrom("PRECEDING", "PRECEDING", "FOLLOWING", "FOLLOWING")),
  fc.constant([0, "CURRENT ROW"] as const),
);
const KINDS = [
  "UNBOUNDED PRECEDING",
  "PRECEDING",
  "CURRENT ROW",
  "FOLLOWING",
  "UNBOUNDED FOLLOWING",
];
type Bound = readonly [distance: number, kind: string];
const frameOf = (unit: string, from: Bound, to: Bound, exclude: string) => {
  const words = ([n, kind]: Bound): string =>
    kind === "PRECEDING" || kind === "FOLLOWING" ? `${String(n)} ${kind}` : kind;
  const place = ([n, kind]: Bound): number =>
    kind === "PRECEDING" ? -n : kind === "FOLLOWING" ? n : 0;
  return {
    unit,
    exclude,
    sql: ` ${unit} BETWEEN ${words(from)} AND ${words(to)}${exclude}`,
    long: Math.abs(place(from)) >= 300 || Math.abs(place(to)) >= 300,
    empty:
      !to[1].startsWith("UNBOUNDED") && !from[1].startsWith("UNBOUNDED") && place(to) < place(from),
  };
};
const frame = fc
  .tuple(
    fc.constantFrom("ROWS", "ROWS", "ROWS", "GROUPS", "RANGE"),
    fc.oneof(bound, fc.constant([0, "UNBOUNDED PRECEDING"] as const)),
    fc.oneof(bound, fc.constant([0, "UNBOUNDED FOLLOWING"] as const)),
    fc.constantFrom("", "", "", "", " EXCLUDE CURRENT ROW", " EXCLUDE GROUP", " EXCLUDE TIES"),
  )
  // PostgreSQL refuses a frame whose bounds are in the wrong order by their kinds alone.
  .filter(([, from, to]) => KINDS.indexOf(from[1]) <= KINDS.indexOf(to[1]))
  .map(([unit, from, to, exclude]) => frameOf(unit, from, to, exclude));

/** Frames that hold no row, which 150 random statements may not meet. */
const EMPTY = [
  frameOf("ROWS", [1, "PRECEDING"], [5, "PRECEDING"], ""),
  frameOf("ROWS", [17, "FOLLOWING"], [2, "FOLLOWING"], " EXCLUDE CURRENT ROW"),
  frameOf("GROUPS", [2, "FOLLOWING"], [1, "FOLLOWING"], ""),
  frameOf("RANGE", [0, "PRECEDING"], [5, "PRECEDING"], ""),
];
type Call = [fn: (typeof FUNCTIONS)[number], column: (typeof NUMERIC | typeof OTHER)[number]];
/** One statement of the property. */
type Case = [Call[], ReturnType<typeof frameOf>, "PARTITION BY k ", "", Run];

it.each(seedsFor("next-window-numeric", [0x71f1, 0x71f2]))(
  "computes sliding frames as PostgreSQL does (seed %i)",
  async (seed) => {
    const reach = createReach<string>("numeric window frames", WINDOW_NUMERIC_REACH);
    const random = mulberry32(seed),
      name = `w${String(seed)}`;
    await oracle.both(
      `CREATE TABLE ${name}(id INTEGER PRIMARY KEY,k INTEGER,o INTEGER,m NUMERIC(12,2),z NUMERIC(9,0),q NUMERIC(12,2),x NUMERIC,w NUMERIC(22,6),i INTEGER,b BIGINT,f DOUBLE PRECISION)`,
    );
    for (let from = 0; from < 1600; from += 400) {
      const rows = Array.from({ length: 400 }, (_, k) => row(from + k, random));
      await oracle.both(`INSERT INTO ${name} VALUES ${rows.join(",")}`);
      if (from === 400) await oracle.flush();
    }
    const valueByValue = vi.spyOn(DecimalFrame.prototype, "evaluate");
    await fc.assert(
      fc.asyncProperty(
        fc.array(
          fc.tuple(
            fc.constantFrom(...FUNCTIONS),
            fc.constantFrom(...NUMERIC, ...NUMERIC, ...OTHER),
          ),
          { minLength: 1, maxLength: 3 },
        ),
        fc.option(frame, { nil: null, freq: 5 }),
        fc.constantFrom("", "PARTITION BY k ", "PARTITION BY k "),
        fc.constantFrom("", "", " WHERE id<40", " WHERE m IS NULL OR id%9=0"),
        run,
        async (calls, slide, partition, where, how) => {
          reach.beginHistory();
          valueByValue.mockClear();
          // GROUPS and RANGE need the peers of one key, ROWS a total order.
          const order = slide === null || slide.unit === "ROWS" ? "o,id" : "o";
          const over = `OVER (${partition}ORDER BY ${order}${slide?.sql ?? ""})`;
          // Of a 0 and a -0 that `o` alone does not order, either is the extreme (PostgreSQL
          // documentation, 4.2.8: peers come in no particular order). Adding 0 makes them one.
          const zero = (fn: string, x: string): string =>
            order === "o" && x === "f" && (fn === "min" || fn === "max") ? "+0" : "";
          const result = await oracle.compare(
            `SELECT id,${calls
              .map(([fn, x], k) => `(${fn}(${x}) ${over}${zero(fn, x)})::text a${String(k)}`)
              .join(",")} FROM ${name}${where} ORDER BY id`,
            how,
          );
          if ("state" in result) return;
          const read = calls.filter(([fn, x]) => fn !== "count" && /[mzqxw]/u.test(x));
          if (read.length > 0)
            reach.reach(valueByValue.mock.calls.length > 0 ? "value by value" : "as integers");
          for (const [fn, x] of read) {
            reach.reach(fn);
            if (x === "w" && fn === "sum") reach.reach("sum past a safe integer");
          }
          if (calls.some(([fn, x]) => x === "f" && (fn === "min" || fn === "max")))
            if (order !== "o")
              reach.reach(slide === null ? "zeros as extremes, running" : "zeros as extremes");
          if (slide === null) reach.reach("running frame");
          else {
            reach.reach(slide.unit);
            if (slide.exclude !== "") reach.reach("rows excluded");
            if (slide.long) reach.reach("long frame");
            if (slide.empty) reach.reach("empty frame");
          }
          if (partition !== "") reach.reach("partitions");
          if (how.hurried) reach.reach("stops and resumes");
        },
      ),
      {
        seed,
        // (They come first, and leave what the seed makes as it is.)
        numRuns: 150 + EMPTY.length,
        examples: EMPTY.map((slide): Case => {
          const calls: Call[] = [
            ["sum", "m"],
            ["max", "x"],
            ["count", "i"],
          ];
          return [calls, slide, "PARTITION BY k ", "", PLAIN];
        }),
      },
    );
    reach.assertReached();
  },
  240000,
);

it("reads prices as integers, and a long frame once", async () => {
  const core = await new StorageCore().open();
  try {
    await core.execute("CREATE TABLE p(id INTEGER PRIMARY KEY,q INTEGER,m NUMERIC(12,2))");
    await core.execute(
      "INSERT INTO p SELECT i,(i*7919)%4001,(i*7919)%4001+0.25 FROM generate_series(1,4000) x(i)",
    );
    const valueByValue = vi.spyOn(DecimalFrame.prototype, "evaluate"),
      looks = vi.spyOn(Slice.prototype, "due");
    for (const call of ["sum(m)", "avg(m)", "min(m)", "max(m)", "min(q)", "max(q)"]) {
      looks.mockClear();
      await core.execute(
        `SELECT ${call} OVER (ORDER BY id ROWS BETWEEN 2000 PRECEDING AND CURRENT ROW) FROM p`,
      );
      expect(valueByValue.mock.calls.length, call).toBe(0);
      // A look at the clock for every so many steps: 8 million rows in frames would take 4,000.
      expect(looks.mock.calls.length, call).toBeLessThan(1000);
    }
  } finally {
    await core.close();
  }
});
