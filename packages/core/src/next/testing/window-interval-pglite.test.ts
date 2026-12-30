/**
 * RANGE frames whose offset is an INTERVAL (over DATE, TIMESTAMP, TIMESTAMPTZ and TIME keys), the
 * other spellings of a frame offset, and windows that extend a named window, against PGlite.
 * `exec/window-pglite.test.ts` compares the same frames over partitions that stream.
 */
import fc from "fast-check";
import { expect, it } from "vitest";
import { createReach, WINDOW_INTERVAL_REACH } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import { PostgresPair } from "./postgres-pair.test-support.js";

/** Days around month ends, where adding a month moves later keys to earlier results. */
const day = fc.oneof(
  {
    weight: 10,
    arbitrary: fc.constantFrom(
      ...["2023-12-31", "2024-01-28", "2024-01-29", "2024-01-30", "2024-01-31", "2024-02-01"],
      ...["2024-02-28", "2024-02-29", "2024-03-01", "2024-03-29", "2024-03-31", "2024-04-30"],
    ),
  },
  // Past 2^53 microseconds from 2000-01-01, where a double cannot hold a timestamp.
  { weight: 1, arbitrary: fc.constantFrom("2399-12-31", "2400-01-31", "1500-03-01") },
  { weight: 1, arbitrary: fc.constantFrom("infinity", "-infinity") },
);
const clock = fc.constantFrom("00:00:00", "00:00:00.000001", "08:30:00", "12:00:00", "23:59:59.9");
const key = fc.option(fc.tuple(day, clock), { nil: null, freq: 8 });

const size = fc.oneof(
  {
    weight: 8,
    arbitrary: fc.constantFrom(
      ...["0", "1 microsecond", "8 hours 30 minutes", "12 hours", "1 day", "1 day -1 hour"],
      ...["2 days", "30 days", "1 month", "1 month 1 day", "1 month -2 days", "2 months"],
      ...["13 months 3 hours", "400 years"],
    ),
  },
  { weight: 1, arbitrary: fc.constantFrom("infinity", "-1 day", "-infinity", "9999999 years") },
);
/** The spellings of an INTERVAL offset. */
const offset = fc
  .tuple(size, fc.constantFrom("INTERVAL '$'", "'$'", "'$'::interval", "CAST('$' AS INTERVAL)"))
  .map(([text, form]) => ({ text, form, sql: form.replace("$", text) }));

const bound = fc.oneof(
  { weight: 1, arbitrary: fc.constant({ kind: "UNBOUNDED" as const, offset: null }) },
  { weight: 1, arbitrary: fc.constant({ kind: "CURRENT ROW" as const, offset: null }) },
  { weight: 4, arbitrary: offset.map((o) => ({ kind: "PRECEDING" as const, offset: o })) },
  { weight: 4, arbitrary: offset.map((o) => ({ kind: "FOLLOWING" as const, offset: o })) },
);
type Bound = typeof bound extends fc.Arbitrary<infer T> ? T : never;
const boundSql = (value: Bound, edge: "PRECEDING" | "FOLLOWING"): string =>
  value.kind === "UNBOUNDED"
    ? `UNBOUNDED ${edge}`
    : value.offset === null
      ? value.kind
      : `${value.offset.sql} ${value.kind}`;

const frame = fc.record({
  column: fc.constantFrom("d", "ts", "tz", "t"),
  descending: fc.boolean(),
  nullsFirst: fc.boolean(),
  partitioned: fc.boolean(),
  start: bound,
  end: bound,
  exclude: fc.constantFrom("", "", "", " EXCLUDE CURRENT ROW", " EXCLUDE GROUP", " EXCLUDE TIES"),
});

const seeds = seedsFor("next-window-interval", [0x8a01, 0x8a02, 0x8a03]);
it.each(seeds)(
  "agrees with PostgreSQL over generated interval frames (seed %i)",
  async (seed) => {
    // PGlite refuses everything after some hundreds of errors: one instance for each seed.
    const pair = await PostgresPair.open(seed % 2 === 0 ? 16 : undefined);
    const reach = createReach<string>("window intervals", WINDOW_INTERVAL_REACH);
    try {
      await pair.run(
        "CREATE TABLE w(id INT PRIMARY KEY, p INT, d DATE, ts TIMESTAMP, tz TIMESTAMPTZ, t TIME)",
      );
      const rows = fc.sample(fc.tuple(fc.nat(2), key, key, key, key), { seed, numRuns: 90 });
      const stamp = (value: [string, string] | null, zone = ""): string =>
        value === null
          ? "NULL"
          : value[0].endsWith("infinity")
            ? `'${value[0]}'`
            : `'${value[0]} ${value[1]}${zone}'`;
      await pair.run(
        `INSERT INTO w VALUES ${rows
          .map(([p, d, ts, tz, t], id) =>
            [
              ...[id, p, d === null ? "NULL" : `'${d[0]}'`, stamp(ts), stamp(tz, "+00")],
              t === null ? "NULL" : `'${t[1]}'`,
            ].join(", "),
          )
          .map((values) => `(${values})`)
          .join(", ")}`,
      );
      await fc.assert(
        fc.asyncProperty(frame, async (f) => {
          reach.beginHistory();
          const over =
            (f.partitioned ? "PARTITION BY p " : "") +
            `ORDER BY ${f.column}${f.descending ? " DESC" : ""} NULLS ${f.nullsFirst ? "FIRST" : "LAST"} ` +
            `RANGE BETWEEN ${boundSql(f.start, "PRECEDING")} AND ${boundSql(f.end, "FOLLOWING")}${f.exclude}`;
          const sql = `SELECT id, count(*) OVER (${over}) AS n, min(id) OVER (${over}) AS low,
            max(id) OVER (${over}) AS high, sum(id) OVER (${over}) AS total FROM w ORDER BY id`;
          const code = await pair.compare(sql);
          if (code !== null) {
            reach.reach(code);
            return;
          }
          for (const { kind, offset: written } of [f.start, f.end]) {
            if (written === null) continue;
            reach.reach(`${f.column} ${kind}${f.descending ? " DESC" : ""}`);
            reach.reach(written.form);
            if (written.text.includes("month")) reach.reach("months");
            if (written.text === "infinity") reach.reach("infinite offset");
          }
          if (f.exclude !== "") reach.reach("exclude");
          if (f.partitioned) reach.reach("partitioned");
        }),
        { seed, numRuns: 400 },
      );
      reach.assertReached();
    } finally {
      await pair.close();
    }
  },
  180_000,
);

/** PostgreSQL's order of functions decides which bound's error it reports. */
it("reads a frame's end first only where last_value is its first reader", async () => {
  const pair = await PostgresPair.open();
  try {
    await pair.run("CREATE TABLE w(id INT PRIMARY KEY, d DATE)");
    await pair.run("INSERT INTO w VALUES (1, '2024-01-31'), (2, '2024-02-29'), (3, NULL)");
    const codes: Array<string | null> = [];
    for (const calls of [
      ["count(*)"],
      ["last_value(id)"],
      ["count(*)", "rank()", "last_value(id)", "first_value(id)"],
      ["first_value(id)", "last_value(id)"],
      ["nth_value(id, 2)", "last_value(id)"],
    ])
      for (const [start, end] of [
        ["9999999 years", "-1 day"],
        ["-1 day", "9999999 years"],
      ])
        codes.push(
          await pair.compare(
            `SELECT ${calls.map((call) => `${call} OVER w`).join(", ")} FROM w WINDOW w AS (ORDER BY d
              RANGE BETWEEN INTERVAL '${start ?? ""}' PRECEDING AND INTERVAL '${end ?? ""}' FOLLOWING)`,
          ),
        );
    const [startFirst, endFirst] = [
      ["22008", "22013"],
      ["22013", "22008"],
    ];
    expect(codes).toEqual([startFirst, endFirst, endFirst, startFirst, startFirst].flat());
  } finally {
    await pair.close();
  }
}, 60_000);

/** A window definition's parts; PostgreSQL decides which a second window may add. */
const FRAMES = [
  "ROWS 1 PRECEDING",
  "ROWS BETWEEN 1 + 1 PRECEDING AND '1' FOLLOWING",
  "RANGE UNBOUNDED PRECEDING",
  "GROUPS BETWEEN CURRENT ROW AND 1 FOLLOWING",
];
/** Parts with these weights; most of a definition's combinations cannot be extended. */
const parts = (partition: number, order: number, rows: number) => {
  const sometimes = (weight: number, texts: readonly string[]) =>
    fc.oneof(
      { weight: 10 - weight, arbitrary: fc.constant("") },
      { weight, arbitrary: fc.constantFrom(...texts) },
    );
  return fc.record({
    partition: sometimes(partition, ["PARTITION BY p"]),
    order: sometimes(order, ["ORDER BY id", "ORDER BY n DESC, id"]),
    rows: sometimes(rows, FRAMES),
  });
};
const written = (p: { partition: string; order: string; rows: string }, base = ""): string =>
  [base, p.partition, p.order, p.rows].filter((part) => part !== "").join(" ");

it.each(seeds)(
  "extends a named window as PostgreSQL does (seed %i)",
  async (seed) => {
    const pair = await PostgresPair.open();
    const reach = createReach<string>("named windows", [
      ...["extended", "extended twice", "partition", "order", "frame"],
      ...["42P20", "42704"],
    ]);
    try {
      await pair.run("CREATE TABLE w(id INT PRIMARY KEY, p INT, n INT)");
      await pair.run(
        "INSERT INTO w SELECT g, g % 3, g * 7 % 5 FROM generate_series(1, 20) AS s(g)",
      );
      await fc.assert(
        fc.asyncProperty(
          parts(5, 4, 1),
          parts(1, 4, 1),
          parts(1, 4, 5),
          fc.constantFrom("a", "b", "c"),
          fc.constantFrom("a", "a", "a", "b"),
          async (first, next, call, base, second) => {
            reach.beginHistory();
            // With two faults, the one reported first is not part of the law.
            const empty = { partition: "", order: "", rows: "" };
            const [a, b] = base === "c" ? [empty, empty] : [first, next];
            const inherited = base === "a" ? a.order : b.order + a.order;
            // PostgreSQL promises nothing about the rows of a ROWS frame that has no order.
            const rows = call.order + inherited === "" ? "" : call.rows;
            const over = written({ ...call, rows }, base);
            const code = await pair.compare(`SELECT id, count(*) OVER (${over}) AS n,
              sum(id) OVER (${over}) AS total FROM w
              WINDOW a AS (${written(a)}), b AS (${written(b, second)}) ORDER BY id`);
            if (code !== null) {
              reach.reach(code);
              return;
            }
            reach.reach(base === "b" ? "extended twice" : "extended");
            if (call.partition === "" && a.partition !== "") reach.reach("partition");
            if (call.order !== "") reach.reach("order");
            if (rows !== "") reach.reach("frame");
          },
        ),
        { seed, numRuns: 400 },
      );
      reach.assertReached();
    } finally {
      await pair.close();
    }
  },
  180_000,
);
