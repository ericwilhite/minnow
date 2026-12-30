/**
 * Window functions against PostgreSQL itself (PGlite): generated specs over every function and
 * frame (ROWS / RANGE / GROUPS with offsets, every EXCLUDE), NULL keys, resident and streamed
 * partitions. The law is PostgreSQL's result per row. ROWS and GROUPS queries order by (k, id),
 * a total order, so every value must match exactly (float sums add in the same order). RANGE
 * offsets need one ORDER BY key, so those queries order by k alone (or by a DATE or TIMESTAMP,
 * with INTERVAL offsets) and compare only functions whose value does not depend on the order
 * among peers.
 */
import { PGlite } from "@electric-sql/pglite";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import type { PhysicalType } from "../types.js";
import { ANYNUM, BIG, DBL, INT, TEXT, type Row, type Value } from "./join-fixtures.js";
import type { SortColumn } from "./sort-keys.js";
import { readsEndFirst, WindowError, type Frame, type FrameBound } from "./window-frames.js";
import { intervalSign, type IntervalOffset } from "./window-interval.js";
import { createReach, WINDOW_FAULT_REACH } from "../../testing/reach.js";
import {
  DATE_NEG_INFINITY,
  DATE_POS_INFINITY,
  MICROS_PER_DAY_BIG,
  TIMESTAMP_NEG_INFINITY,
  TIMESTAMP_POS_INFINITY,
} from "../temporal.js";
import { isInfiniteInterval } from "../temporal-text.js";
import { INT32_MAX, INT32_MIN, INT64_MAX, INT64_MIN } from "../types.js";
import { ExecutionError } from "./errors.js";
import { Governor } from "../memory/governor.js";
import { MemorySpillService } from "../spill/memory-spill.js";
import { ArraySource, CollectSink, batchesOf } from "./join-fixtures.js";
import { drive } from "./pipeline.js";
import { streamable } from "./window-stream.js";
import {
  WindowOperator,
  windowMinimumBytes,
  type WindowFunctionSpec,
  type WindowSpec,
} from "./window.js";

async function runWindow(spec: WindowSpec, data: readonly Row[]) {
  const minimum = windowMinimumBytes(spec.types, spec.functions.length);
  const governor = new Governor(256 << 20);
  const grant = await governor.admit({ label: "window", minimumBytes: minimum, spillable: true });
  const spill = new MemorySpillService();
  const sink = new CollectSink();
  const op = new WindowOperator(spec, { grant, spill, queryId: 3 }, sink);
  // Safe doubles hold every int64 of these rows, or bigints do.
  const wide = data.some((row) => !Number.isSafeInteger(Number(row[S])));
  const batches = batchesOf(spec.types, data, { batchRows: 97, int64: wide ? "int64" : "safe" });
  await drive(new ArraySource(batches), op);
  await op.closed;
  expect(governor.usedBytes).toBe(0);
  expect(spill.bytesInUse).toBe(0);
  return { rows: sink.rows, profile: op.profile };
}

const SEEDS = seedsFor("next-window-pglite", [0x3d2, 0x77]);
const DATE: PhysicalType = { kind: "date" };
const STAMP: PhysicalType = { kind: "timestamp", zoned: false };
// p, k, x (float8), y (int), t (text "C"), id, d (date), s (timestamp).
const TYPES: PhysicalType[] = [INT, INT, DBL, INT, TEXT, INT, DATE, STAMP];
const NAMES = ["p", "k", "x", "y", "t", "id", "d", "s"];
const [P, K, X, Y, T, ID, D, S] = [0, 1, 2, 3, 4, 5, 6, 7];
let pg: PGlite;

beforeAll(async () => {
  pg = new PGlite();
  await pg.waitReady;
}, 60_000);
afterAll(async () => {
  await pg.close();
});

function rows(random: () => number, n: number): Row[] {
  return Array.from({ length: n }, (_, i): Row => [
    Math.floor(random() * 4),
    random() < 0.08 ? null : Math.floor(random() * 12),
    random() < 0.1 ? null : Math.round(random() * 1e4) / 64,
    random() < 0.1 ? null : Math.floor(random() * 2000) - 1000,
    random() < 0.1 ? null : `t${String(Math.floor(random() * 30))}`,
    i,
  ]);
}

/** The temporal keys' data: all near, some past 2^53 microseconds, or one long partition past it. */
type Times = "near" | "far" | "long";
/** Days since 2000-01-01 of 28 January 2024 and of 30 December 2399. */
const [WINTER, FAR] = [8793, 146_095];
/** Month ends, where a month added to later keys gives earlier results. */
const ENDS = [1, 2, 3, 4, 31, 32, 33];

/** The rows with their temporal keys, from their own seed so the other columns stay as they were. */
function withTimes(data: readonly Row[], seed: number, times: Times): Row[] {
  const random = mulberry32(seed);
  const infinite = (low: Value, high: Value): Value => (random() < 0.5 ? low : high);
  const day = (): number => {
    if (times === "long") return FAR + Math.floor(random() * 2000);
    if (times === "far" && random() < 0.2) return FAR + Math.floor(random() * 3);
    if (random() < 0.6) return WINTER + (ENDS[Math.floor(random() * ENDS.length)] ?? 0);
    return WINTER + Math.floor(random() * 35);
  };
  return data.map((row): Row => {
    const d =
      times === "far" && random() < 0.03 ? infinite(DATE_NEG_INFINITY, DATE_POS_INFINITY) : day();
    const s =
      times === "far" && random() < 0.03
        ? infinite(TIMESTAMP_NEG_INFINITY, TIMESTAMP_POS_INFINITY)
        : BigInt(day()) * MICROS_PER_DAY_BIG +
          BigInt(Math.floor(random() * 4)) * 21_600_000_000n +
          BigInt(times === "near" ? 0 : Math.floor(random() * 4));
    return [
      times === "long" ? 0 : (row[P] ?? null),
      ...row.slice(1),
      random() < 0.08 ? null : d,
      random() < 0.08 ? null : s,
    ];
  });
}

function timeSql(value: Value, column: number): string {
  if (value === null) return "NULL";
  if (value === DATE_NEG_INFINITY || value === TIMESTAMP_NEG_INFINITY) return "'-infinity'";
  if (value === DATE_POS_INFINITY || value === TIMESTAMP_POS_INFINITY) return "'infinity'";
  return column === D
    ? `'2000-01-01'::date + (${String(value)})`
    : `'2000-01-01'::timestamp + '${String(value)} microseconds'::interval`;
}

async function load(data: readonly Row[], db = pg): Promise<void> {
  await db.exec(
    'DROP TABLE IF EXISTS w; CREATE TABLE w (p int, k int, x float8, y int, t text COLLATE "C", id int, d date, s timestamp);',
  );
  for (let at = 0; at < data.length; at += 200) {
    const part = data.slice(at, at + 200);
    const values = part
      .map(
        (r) =>
          `(${r.map((v, c) => (c === D || c === S ? timeSql(v, c) : v === null ? "NULL" : typeof v === "string" ? `'${v}'` : String(v))).join(",")})`,
      )
      .join(",");
    await db.exec(`INSERT INTO w VALUES ${values}`);
  }
}

const bound = (b: FrameBound): string => {
  switch (b.kind) {
    case "unbounded-preceding":
      return "UNBOUNDED PRECEDING";
    case "unbounded-following":
      return "UNBOUNDED FOLLOWING";
    case "current-row":
      return "CURRENT ROW";
    default:
      if (b.interval !== undefined) {
        const { months, days, micros } = b.interval;
        if (isInfiniteInterval(months, days, micros))
          return `INTERVAL '${months > 0 ? "" : "-"}infinity' ${b.kind.toUpperCase()}`;
        return `INTERVAL '${String(months)} months ${String(days)} days ${String(micros)} microseconds' ${b.kind.toUpperCase()}`;
      }
      return `${String(b.offset)} ${b.kind === "preceding" ? "PRECEDING" : "FOLLOWING"}`;
  }
};
const frameSql = (f: Frame): string =>
  `${f.unit.toUpperCase()} BETWEEN ${bound(f.start)} AND ${bound(f.end)} EXCLUDE ${f.exclude === "no-others" ? "NO OTHERS" : f.exclude === "current-row" ? "CURRENT ROW" : f.exclude.toUpperCase()}`;

/** A constant amount (the generator makes no column amounts). */
function amountSql(call: WindowFunctionSpec): string {
  const amount = call.amount;
  if (typeof amount !== "number") throw new TypeError("Only constant amounts");
  return String(amount);
}

function callSql(call: WindowFunctionSpec, over: string): string {
  const arg = call.arg === null ? "" : (NAMES[call.arg] ?? "");
  const frame = call.frame === null ? "" : ` ${frameSql(call.frame)}`;
  switch (call.fn) {
    case "row_number":
    case "rank":
    case "dense_rank":
    case "percent_rank":
    case "cume_dist":
      return `${call.fn}() OVER (${over})`;
    case "ntile":
      return `ntile(${amountSql(call)}) OVER (${over})`;
    case "lag":
    case "lead":
      return `${call.fn}(${arg}, ${call.amount === undefined || call.amount === null ? "1" : amountSql(call)}) OVER (${over})`;
    case "nth_value":
      return `nth_value(${arg}, ${amountSql(call)}) OVER (${over}${frame})`;
    case "count_star":
      return `count(*) OVER (${over}${frame})`;
    default:
      return `${call.fn}(${arg}) OVER (${over}${frame})`;
  }
}

const KINDS = [
  "unbounded-preceding",
  "preceding",
  "current-row",
  "following",
  "unbounded-following",
] as const;

/** Offsets of months, days and hours, or of nothing, over the keys' five weeks. */
function randomInterval(random: () => number): IntervalOffset {
  const part = (share: number, size: number) =>
    random() < share ? Math.floor(random() * size) : 0;
  return {
    months: part(0.4, 3),
    days: part(0.5, 9),
    micros: BigInt(part(0.4, 40)) * 3_600_000_000n + BigInt(part(0.4, 4)),
  };
}

/** `frame` with an INTERVAL in place of each numeric offset. */
function intervalFrame(frame: Frame, random: () => number): Frame {
  const make = (b: FrameBound): FrameBound => {
    if (b.offset === null) return b;
    const interval = randomInterval(random);
    return { kind: b.kind, offset: intervalSign(interval, "timestamp"), interval };
  };
  return { ...frame, start: make(frame.start), end: make(frame.end) };
}

function randomFrame(random: () => number, unit: Frame["unit"]): Frame {
  let a = Math.floor(random() * 4);
  let b = 1 + Math.floor(random() * 4);
  if (a > b) [a, b] = [b, a];
  const make = (i: number): FrameBound => {
    const kind = KINDS[i] ?? "current-row";
    return {
      kind,
      offset: kind === "preceding" || kind === "following" ? Math.floor(random() * 4) : null,
    };
  };
  const excludes = ["no-others", "current-row", "group", "ties"] as const;
  return {
    unit,
    start: make(a),
    end: make(b),
    exclude: excludes[Math.floor(random() * 4)] ?? "no-others",
  };
}

function randomCall(random: () => number, range: boolean): WindowFunctionSpec {
  const pick = <V>(items: readonly V[]): V => items[Math.floor(random() * items.length)] as V;
  // Under RANGE (one key, ties free) only order-independent functions.
  const fns = range
    ? [
        "rank",
        "dense_rank",
        "percent_rank",
        "cume_dist",
        "count_star",
        "count",
        "sum",
        "min",
        "max",
      ]
    : [
        "row_number",
        "rank",
        "dense_rank",
        "percent_rank",
        "cume_dist",
        "ntile",
        "lag",
        "lead",
        "first_value",
        "last_value",
        "nth_value",
        "count_star",
        "count",
        "sum",
        "avg",
        "min",
        "max",
      ];
  const fn = pick(fns);
  const unit: Frame["unit"] = range ? "range" : random() < 0.5 ? "rows" : "groups";
  const frame = random() < 0.15 ? null : randomFrame(random, unit);
  switch (fn) {
    case "row_number":
    case "rank":
    case "dense_rank":
      return { fn, arg: null, frame: null, type: BIG };
    case "percent_rank":
    case "cume_dist":
      return { fn, arg: null, frame: null, type: DBL };
    case "ntile":
      return { fn, arg: null, amount: 1 + Math.floor(random() * 5), frame: null, type: INT };
    case "lag":
    case "lead":
      return { fn, arg: pick([Y, T]), amount: Math.floor(random() * 3), frame: null, type: INT };
    case "first_value":
    case "last_value":
    case "nth_value": {
      const arg = pick([X, T]);
      return {
        fn,
        arg,
        ...(fn === "nth_value" ? { amount: 1 + Math.floor(random() * 3) } : {}),
        frame,
        type: arg === X ? DBL : TEXT,
      };
    }
    case "count_star":
      return { fn, arg: null, frame, type: BIG };
    case "count":
      return { fn, arg: pick([X, Y, T]), frame, type: BIG };
  }
  // Under RANGE, integer arguments only: float sums would add peers in a free order.
  const arg = range ? Y : pick([X, Y]);
  const type: PhysicalType =
    fn === "avg" && arg === Y ? ANYNUM : fn === "sum" && arg === Y ? BIG : arg === X ? DBL : INT;
  return { fn, arg, frame, type };
}

function fixType(call: WindowFunctionSpec): WindowFunctionSpec {
  if (call.fn === "lag" || call.fn === "lead")
    return { ...call, type: call.arg === T ? TEXT : INT };
  return call;
}

function same(a: Value, b: unknown, float: boolean): boolean {
  if (a === null || b === null || b === undefined)
    return a === null && (b === null || b === undefined);
  if (float) {
    const x = Number(a);
    const y = Number(b);
    return x === y || (Number.isNaN(x) && Number.isNaN(y));
  }
  return (
    String(a) ===
    (typeof b === "string" || typeof b === "number" || typeof b === "bigint"
      ? String(b)
      : JSON.stringify(b))
  );
}

/** One generated operator over loaded rows; false when none of its calls can stream. */
async function round(
  random: () => number,
  data: readonly Row[],
  key: number,
  range: boolean,
  streamed: boolean,
): Promise<boolean> {
  const direction = random() < 0.5 ? "asc" : "desc";
  const nulls = random() < 0.5 ? "first" : "last";
  const orderBy: SortColumn[] = [
    { column: key, direction, nulls, collation: null },
    ...(range
      ? []
      : [
          {
            column: ID,
            direction: "asc" as const,
            nulls: "last" as const,
            collation: null,
          },
        ]),
  ];
  let functions = Array.from({ length: 1 + Math.floor(random() * 3) }, () =>
    fixType(randomCall(random, range)),
  );
  if (key !== K)
    functions = functions.map((call) =>
      call.frame === null ? call : { ...call, frame: intervalFrame(call.frame, random) },
    );
  if (streamed) {
    functions = functions.filter(
      (call) => streamable({ types: TYPES, orderBy, functions }, call) === null,
    );
    if (functions.length === 0) return false;
  }
  const spec: WindowSpec = {
    types: TYPES,
    partitionBy: [P],
    orderBy,
    functions,
    ...(streamed ? { streamRows: 16 } : {}),
  };
  const over = `PARTITION BY p ORDER BY ${orderBy.map((key) => `${NAMES[key.column] ?? ""} ${key.direction.toUpperCase()} NULLS ${key.nulls.toUpperCase()}`).join(", ")}`;
  const sql = `SELECT id, ${functions.map((call, f) => `${callSql(call, over)} AS f${String(f)}`).join(", ")} FROM w`;
  const expected = new Map<number, Record<string, unknown>>();
  for (const row of (await pg.query<Record<string, unknown>>(sql)).rows)
    expected.set(Number(row.id), row);
  const result = await runWindow(spec, data);
  for (const row of result.rows) {
    const want = expected.get(Number(row[ID]));
    if (want === undefined) throw new Error(`no row ${String(row[ID])}`);
    functions.forEach((call, f) => {
      const value = row[TYPES.length + f] ?? null;
      const float = call.type.kind === "float64";
      // The low-level CollectSink reads decimal coefficients; the SQL aggregate result
      // differential additionally verifies that the scale is not lost.
      const pgValue = want[`f${String(f)}`];
      const expected =
        call.type.kind === "decimal" && typeof pgValue === "string"
          ? BigInt(pgValue.replace(".", ""))
          : pgValue;
      if (!same(value, expected, float))
        expect(value, `${sql}\nrow ${String(row[ID])} f${String(f)}`).toEqual(expected);
    });
  }
  if (streamed) expect(result.profile.streamedPartitions).toBeGreaterThan(0);
  return true;
}

describe("window functions vs PostgreSQL", () => {
  for (const seed of SEEDS)
    for (const streamed of [false, true]) {
      const name = `seed ${String(seed)}${streamed ? ", streamed" : ""}`;
      it(
        name,
        async () => {
          const random = mulberry32(seed + (streamed ? 7 : 0));
          const data = withTimes(rows(random, 400), seed, "near");
          await load(data);
          for (let count = 0; count < 16; count++)
            await round(random, data, K, random() < 0.35, streamed);
        },
        180_000,
      );
      it(`interval offsets, ${name}`, async () => {
        const reach = createReach("window RANGE keys", ["date", "timestamp", "far", "long"]);
        for (const times of ["near", "far", "long"] as const) {
          const random = mulberry32(seed + (streamed ? 7 : 0) + times.length * 100);
          const data = withTimes(rows(random, times === "long" ? 4000 : 400), seed, times);
          await load(data);
          for (let count = 0; count < (times === "long" ? 6 : 40); count++) {
            reach.beginHistory();
            const key = random() < 0.3 ? D : S;
            if (!(await round(random, data, key, true, streamed))) continue;
            reach.reach(times !== "near" ? times : key === D ? "date" : "timestamp");
          }
        }
        reach.assertReached();
      }, 180_000);
    }
});

/** Days since 2000-01-01, near the ends of the timestamp range and between. */
const [BC, MIDDLE, LATE, PAST] = [-2_191_000, 35_794_000, 105_190_000, 110_000_000];
const interval = (months: number, days = 0): IntervalOffset => ({ months, days, micros: 0n });
const OFFSETS: readonly IntervalOffset[] = [
  ...[interval(0), interval(0, 1), interval(0, 40), interval(1)],
  ...[interval(0, -1), interval(0, -1), interval(-1)],
  // 200,000 and 292,000 years overflow over later keys only; 9,999,999 over every finite key.
  ...[interval(2_400_000), interval(3_504_000), interval(119_999_988), interval(119_999_988)],
  { months: INT32_MAX, days: INT32_MAX, micros: INT64_MAX },
  { months: INT32_MIN, days: INT32_MIN, micros: INT64_MIN },
];

/** Partitions of keys that differ: some rows days apart, some at the ends of the range. */
function faultRows(random: () => number, dates: boolean): Row[] {
  const data: Row[] = [];
  for (let p = 0; p < 2; p++) {
    const days: Value[] = Array.from(
      { length: Math.floor(random() * 50) },
      (_, i) => WINTER + 2 * i,
    );
    for (const day of [BC, MIDDLE, LATE, null, ...(dates ? [PAST] : [])])
      if (random() < (day === PAST ? 0.15 : 0.3)) days.push(day);
    const ends = dates
      ? [DATE_NEG_INFINITY, DATE_POS_INFINITY]
      : [TIMESTAMP_NEG_INFINITY, TIMESTAMP_POS_INFINITY];
    const keys = days.map((day) =>
      day === null || dates ? day : BigInt(day as number) * MICROS_PER_DAY_BIG,
    );
    for (const end of ends) if (random() < 0.3) keys.push(end);
    for (const key of keys)
      data.push([
        p,
        null,
        null,
        data.length,
        null,
        data.length,
        ...(dates ? [key, null] : [null, key]),
      ]);
  }
  return data;
}

function faultFrame(random: () => number): Frame {
  const frame = randomFrame(random, "range");
  const make = (b: FrameBound): FrameBound => {
    if (b.offset === null) return b;
    return temporalBound(b.kind, OFFSETS[Math.floor(random() * OFFSETS.length)] ?? interval(0));
  };
  return { ...frame, start: make(frame.start), end: make(frame.end) };
}

const temporalBound = (kind: FrameBound["kind"], offset: IntervalOffset): FrameBound => ({
  kind,
  offset: intervalSign(offset, "timestamp"),
  interval: offset,
});

/** Functions of one window. Keys differ, so every one has a single right answer. */
const FAULT_CALLS = (frame: Frame): readonly WindowFunctionSpec[] => [
  { fn: "count_star", arg: null, frame, type: BIG },
  { fn: "sum", arg: Y, frame, type: BIG },
  { fn: "first_value", arg: Y, frame, type: INT },
  { fn: "last_value", arg: Y, frame, type: INT },
  { fn: "last_value", arg: Y, frame, type: INT },
  { fn: "nth_value", arg: Y, amount: 2, frame, type: INT },
];

function sqlState(error: unknown): string {
  if (error instanceof WindowError) return error.code;
  if (error instanceof ExecutionError) return error.sqlState;
  throw error;
}

/**
 * RANGE frames that PostgreSQL refuses for some rows and keys but not for others: negative
 * offsets, targets past the timestamp range, and dates that no timestamp can hold.
 */
const FAULT_SEEDS = seedsFor("next-window-faults", [0x5e1, 0x5e2, 0x5e3]);
describe("faulty window frames vs PostgreSQL", () => {
  for (const seed of FAULT_SEEDS)
    for (const streamed of [false, true])
      it(`seed ${String(seed)}${streamed ? ", streamed" : ""}`, async () => {
        const random = mulberry32(seed + (streamed ? 7 : 0));
        const reach = createReach<string>("faulty window frames", WINDOW_FAULT_REACH);
        let db = new PGlite();
        let refused = 0;
        try {
          for (let count = 0; count < 940; count++) {
            reach.beginHistory();
            // PGlite refuses everything after some hundreds of errors.
            if (refused === 200) {
              await db.close();
              db = new PGlite();
              refused = 0;
            }
            const dates = random() < 0.3;
            const data = faultRows(random, dates);
            // The last rounds read the end first, past the range, with a negative start.
            const endFirst = count >= 900;
            const frame: Frame = endFirst
              ? {
                  ...faultFrame(random),
                  start: temporalBound("preceding", interval(0, -1)),
                  end: temporalBound("preceding", interval(3_504_000)),
                }
              : faultFrame(random);
            const calls = FAULT_CALLS(frame);
            const pick = <V>(items: readonly V[]): V =>
              items[Math.floor(random() * items.length)] as V;
            const functions = Array.from({ length: 1 + Math.floor(random() * 3) }, () =>
              pick(endFirst ? calls.filter((call) => call.fn === "last_value") : calls),
            );
            const descending = random() < 0.5;
            const nulls = random() < 0.5 ? "first" : "last";
            const column = dates ? D : S;
            const spec: WindowSpec = {
              types: TYPES,
              partitionBy: [P],
              orderBy: [{ column, direction: descending ? "desc" : "asc", nulls, collation: null }],
              functions,
              ...(streamed ? { streamRows: 4 } : {}),
            };
            if (streamed && functions.some((call) => streamable(spec, call) !== null)) continue;
            await load(data, db);
            const over = `PARTITION BY p ORDER BY ${NAMES[column] ?? ""}${descending ? " DESC" : ""} NULLS ${nulls}`;
            const sql = `SELECT ${functions.map((call, f) => `${callSql(call, over)} AS f${String(f)}`).join(", ")} FROM w ORDER BY id`;
            const expected = await db.query<Record<string, unknown>>(sql).then(
              ({ rows }) => rows,
              (error: unknown) => (error as { code: string }).code,
            );
            const actual = await runWindow(spec, data).then(({ rows, profile }) => {
              if (streamed && data.length > 40)
                expect(profile.streamedPartitions).toBeGreaterThan(0);
              return rows
                .sort((a, b) => Number(a[ID]) - Number(b[ID]))
                .map((row) =>
                  Object.fromEntries(
                    functions.map((_, f) => [`f${String(f)}`, row[TYPES.length + f] ?? null]),
                  ),
                );
            }, sqlState);
            const plain = (value: unknown): unknown =>
              typeof value === "string"
                ? value
                : (value as Array<Record<string, unknown>>).map((row) =>
                    Object.values(row).map((cell) => (cell === null ? null : Number(cell))),
                  );
            expect(
              plain(actual),
              `${sql}\n${JSON.stringify(data.map((row) => String(row[column])))}`,
            ).toEqual(plain(expected));
            const code = typeof expected === "string" ? expected : "answered";
            if (code !== "answered") refused++;
            const outcome = (state: string): void => {
              // Empty data and frames without this fault have other outcomes too.
              const name = `${state}, ${code}`;
              if ((WINDOW_FAULT_REACH as readonly string[]).includes(name)) reach.reach(name);
            };
            reach.reach(code);
            const bounds = [frame.start, frame.end].map(({ interval: offset }) => offset);
            const far = (offset: IntervalOffset | undefined): boolean =>
              offset !== undefined && offset.months >= 2_400_000 && offset.months !== INT32_MAX;
            const negative = [frame.start, frame.end].map(({ offset }) => (offset ?? 0) < 0);
            if (
              (far(bounds[0]) && negative[1] === true) ||
              (far(bounds[1]) && negative[0] === true)
            )
              outcome(`${readsEndFirst(functions, frame) ? "end" : "start"} first`);
            if (dates && data.some((row) => row[D] === PAST)) outcome("late date");
            const passes = [frame.start, frame.end].some((b) => {
              if (!far(b.interval)) return false;
              const sign = (b.kind === "preceding") === descending ? 1 : -1;
              const shift = (sign * (b.interval?.months ?? 0) * 146_097) / 4800;
              return data.some((row) => {
                const key = row[column];
                if (key === null || key === undefined || key === PAST) return false;
                if (key === TIMESTAMP_NEG_INFINITY || key === TIMESTAMP_POS_INFINITY) return false;
                if (key === DATE_NEG_INFINITY || key === DATE_POS_INFINITY) return false;
                const target = Number(key) / (dates ? 1 : Number(MICROS_PER_DAY_BIG)) + shift;
                return target > 106_751_983 || target < -2_451_545;
              });
            });
            if (passes) outcome("overflow");
          }
          reach.assertReached();
        } finally {
          await db.close();
        }
      }, 180_000);

  // The end is found first and passes every infinite date, but not the late one before them.
  it.each([false, true])("a late date before infinite dates (streamed %s)", async (streamed) => {
    const row = (key: Value, id: number): Row => [0, null, null, id, null, id, key, null];
    const data = [WINTER, PAST, ...Array.from({ length: 6 }, () => DATE_POS_INFINITY)].map(row);
    const frame: Frame = {
      unit: "range",
      start: temporalBound("preceding", interval(0, -1)),
      end: temporalBound("following", {
        months: INT32_MAX,
        days: INT32_MAX,
        micros: INT64_MAX,
      }),
      exclude: "no-others",
    };
    const call: WindowFunctionSpec = { fn: "last_value", arg: Y, frame, type: INT };
    const spec: WindowSpec = {
      types: TYPES,
      partitionBy: [P],
      orderBy: [{ column: D, direction: "asc", nulls: "last", collation: null }],
      functions: [call],
      ...(streamed ? { streamRows: 4 } : {}),
    };
    await load(data);
    const code = await pg.query(`SELECT ${callSql(call, "PARTITION BY p ORDER BY d")} FROM w`).then(
      () => "answered",
      (error: unknown) => (error as { code: string }).code,
    );
    expect(code).toBe("22008");
    expect(await runWindow(spec, data).then(() => "answered", sqlState)).toBe(code);
  });
});
