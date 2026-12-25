/** REL_18_STABLE numeric.c: numeric_sum, numeric_avg, numeric_larger and numeric_smaller. */
import { protocol } from "@electric-sql/pglite";
import { beforeEach, expect, vi } from "vitest";
import {
  createReach,
  WINDOW_DECIMAL_BOUNDARY_REACH,
  WINDOW_DECIMAL_SQL_REACH,
  WINDOW_GROUPED_RADIX_REACH,
  WINDOW_POSITION_OFFSETS,
} from "../../testing/reach.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import { WindowOwner, WindowPage } from "../exec/window-owner.js";
import type { StreamHost, StreamSpec } from "../exec/window-stream.js";
import { oracleRows } from "./differential-adapter.js";
import { ownPglite } from "./own-pglite.test-support.js";
import { StorageCore } from "./storage-core.js";

type WindowModule = typeof import("../exec/window.js");
type StreamModule = typeof import("../exec/window-stream.js");
const route = vi.hoisted(() => ({
  threshold: 1,
  retiredGroups: 0,
  operators: [] as Array<InstanceType<WindowModule["WindowOperator"]>>,
}));
vi.mock("../exec/window-stream.js", async (loadOriginal) => {
  const original = await loadOriginal<StreamModule>();
  return {
    ...original,
    PartitionStream: class extends original.PartitionStream {
      constructor(spec: StreamSpec, host: StreamHost) {
        super(spec, host, route.retiredGroups);
      }
    },
  };
});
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

const { pg, it } = ownPglite();
beforeEach(() => {
  Object.assign(route, { threshold: 1, retiredGroups: 0 });
  route.operators.length = 0;
});

/** Walk the payload independently of the owner's detach list, so omitted registrations fail. */
function buffersIn(payload: object): Set<ArrayBufferLike> {
  const seen = new Set<object>();
  const buffers = new Set<ArrayBufferLike>();
  const stack: unknown[] = [payload];
  while (stack.length > 0) {
    const value = stack.pop();
    if (value === null || typeof value !== "object" || seen.has(value)) continue;
    seen.add(value);
    if (ArrayBuffer.isView(value)) buffers.add(value.buffer);
    else for (const member of Object.values(value)) stack.push(member);
  }
  return buffers;
}

function auditRefunds() {
  // eslint-disable-next-line @typescript-eslint/unbound-method -- Restore the exact method and forward its receiver.
  const { release } = WindowOwner.prototype;
  const undetached = new Set<string>();
  const holders = new Set<string>();
  const checked = new Set<string>();
  let context = "";
  WindowOwner.prototype.release = function (this: WindowOwner<object | bigint>) {
    const payload = this.value;
    const buffers = payload !== null && typeof payload !== "bigint" ? buffersIn(payload) : [];
    release.call(this);
    if (payload === null) return;
    const label =
      this instanceof WindowPage
        ? "spill page"
        : typeof payload === "bigint"
          ? "bigint"
          : payload.constructor.name;
    checked.add(label);
    for (const buffer of buffers)
      if (buffer.byteLength > 0)
        undetached.add(`${label}: ${String(buffer.byteLength)} bytes, ${context}`);
    if (this.value !== null) holders.add(`${label}: ${context}`);
  };
  return {
    finish() {
      WindowOwner.prototype.release = release;
      expect([...checked]).toEqual(expect.arrayContaining(["Scratch", "spill page"]));
      expect([...undetached].slice(0, 20), "refunded buffers must be detached").toEqual([]);
      expect([...holders].slice(0, 20), "released owners must clear their payload").toEqual([]);
    },
    forQuery: (query: string) => {
      context = query;
    },
  };
}

it.each([2 ** 31 - 1, 2 ** 32])(
  "keeps exact streamed peer ids after %i retired groups",
  async (retired) => {
    route.retiredGroups = retired;
    route.threshold = 1;
    const core = await new StorageCore().open();
    const sql = `SELECT i, dense_rank() OVER (ORDER BY i) AS rank,
      sum(x) OVER (ORDER BY i GROUPS BETWEEN CURRENT ROW AND CURRENT ROW) AS total
      FROM (VALUES (1,1.5),(2,2.5),(3,3.5)) t(i,x)`;
    try {
      const expected = await pg.query<{ i: number; rank: number; total: string }>(sql);
      const result = await core.execute(sql);
      if (!("batches" in result)) throw new Error("Expected SELECT");
      expect(oracleRows(result)).toEqual(
        expected.rows.map(({ i, rank, total }) => ({ i, rank: retired + rank, total })),
      );
      expect(route.operators.at(-1)?.profile.streamedPartitions).toBe(1);
    } finally {
      route.retiredGroups = 0;
      route.operators.length = 0;
      await core.close();
    }
  },
);

for (const seed of seedsFor("next-window-decimal-sql", [0xb7d0, 0xb7d1]))
  it(`matches exact PostgreSQL numeric frames on both native routes (${String(seed)})`, async () => {
    const reach = createReach(`numeric frames (${String(seed)})`, WINDOW_DECIMAL_SQL_REACH);
    const random = mulberry32(seed);
    const n = 1 + Math.floor(random() * 3);
    const tail = String(1 + Math.floor(random() * 8));
    const extra = Array.from({ length: 8 }, () => {
      const value = `${random() < 0.5 ? "-" : ""}1.${"0".repeat(Math.floor(random() * 30))}${tail}`;
      return [value, ...Array<null>(Math.floor(random() * 5)).fill(null)];
    }).flat();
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
    const refundAudit = auditRefunds();
    try {
      const ddl =
        "CREATE TABLE decimal_windows(id integer primary key, peer integer, x numeric, fixed numeric(9,4))";
      await core.execute(ddl);
      await pg.exec(ddl);
      for (const kind of kinds) {
        const data =
          kind === "mixed scales"
            ? [...Array.from({ length: 61 }, () => datasets[kind]).flat(), ...extra]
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
          for (const fn of ["sum", "avg", "min", "max"])
            calls.push(`${fn}(fixed) OVER(${frame}) ${fn}_fixed`);
          const sql = `SELECT id,${calls.join(",")} FROM decimal_windows ORDER BY id`;
          const expected = await pg.query(sql);
          expect(
            expected.fields.slice(1).map((field) => field.dataTypeID),
            sql,
          ).toEqual(calls.map(() => 1700));
          for (const path of ["resident", "streamed"] as const) {
            route.operators.length = 0;
            route.threshold = path === "streamed" ? 1 : 10000;
            refundAudit.forQuery(`${path}, ${kind}: ${frame || "OVER ()"}`);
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
      try {
        await core.close();
        await pg.exec("DROP TABLE IF EXISTS decimal_windows");
      } finally {
        refundAudit.finish();
      }
    }
  }, 60000);

for (const seed of seedsFor("next-window-decimal-sql", [0xb7d0, 0xb7d1]))
  it(`keeps grouped order and peers across partition counts (${String(seed)})`, async () => {
    const reach = createReach("grouped window radix", WINDOW_GROUPED_RADIX_REACH);
    const random = mulberry32(seed);
    const core = await new StorageCore().open();
    const ddl =
      "CREATE TABLE radix_window(id integer PRIMARY KEY, k integer, peer integer, x numeric)";
    route.threshold = 10000;
    try {
      await core.execute(ddl);
      await pg.exec(ddl);
      for (let draw = 0; draw < 6; draw++) {
        reach.beginHistory();
        const populated = 2 + Math.floor(random() * 3);
        const key = 1 + Math.floor(random() * 80);
        const data = Array.from({ length: 5 + Math.floor(random() * 6) }, (_, peer) =>
          // Reverse partition rank on arrival. Other partitions separate every two peer rows.
          Array.from({ length: 2 * (populated + 1) }, (_, index) => [
            key + populated - (index % (populated + 1)),
            peer,
            Math.floor(random() * 800) - 300,
          ]),
        ).flat();
        const insert = `INSERT INTO radix_window VALUES ${data.map((row, id) => `(${[id, ...row].join(",")})`).join(",")}`;
        await core.execute("DELETE FROM radix_window");
        await pg.exec("DELETE FROM radix_window");
        await core.execute(insert);
        await pg.exec(insert);
        const selections = [
          [`k < ${String(key)}`, 0],
          [`k = ${String(key)}`, 1],
          [`k <> ${String(key + 1)}`, populated],
        ] as const;
        for (const [index, [where, partitions]] of selections.entries()) {
          route.operators.length = 0;
          const sql = `SELECT id, dense_rank() OVER (PARTITION BY k ORDER BY peer DESC) AS r,
            sum(x) OVER (PARTITION BY k ORDER BY peer DESC GROUPS BETWEEN 1 PRECEDING AND CURRENT ROW) AS s
            FROM radix_window WHERE ${where} ORDER BY id`;
          const expected = (await pg.query(sql)).rows;
          const result = await core.execute(sql);
          if (!("batches" in result)) throw new Error("Expected SELECT rows");
          expect(oracleRows(result), sql).toEqual(expected);
          const profile = route.operators.at(-1)?.profile;
          expect(profile?.partitions ?? 0, sql).toBe(partitions);
          expect(profile?.groupedRows ?? 0, sql).toBe(expected.length);
          const state = WINDOW_GROUPED_RADIX_REACH[index];
          if (state !== undefined) reach.reach(state);
        }
      }
      reach.assertReached();
    } finally {
      route.operators.length = 0;
      await core.close();
      await pg.exec("DROP TABLE IF EXISTS radix_window");
    }
  }, 60000);

for (const seed of seedsFor("next-window-decimal-sql", [0xb7d0, 0xb7d1]))
  for (const boundary of ["frame numerator", "ROWS and GROUPS index"] as const)
    it(`checks ${boundary} against PostgreSQL (${String(seed)})`, async () => {
      const random = mulberry32(seed);
      const reach = createReach(boundary, WINDOW_DECIMAL_BOUNDARY_REACH[boundary]);
      const core = await new StorageCore().open();
      try {
        const check = async (sql: string, pgSql = sql) => {
          const expected = await pg.query(pgSql).catch((cause: unknown) => {
            if (cause instanceof protocol.messages.DatabaseError) return cause;
            throw new Error(`PGlite failed to run ${pgSql}`, { cause });
          });
          for (const threshold of [1, 10000]) {
            route.threshold = threshold;
            route.operators.length = 0;
            if (expected instanceof protocol.messages.DatabaseError) {
              expect(expected.code, `${sql}: ${expected.message}`).toBe("22003");
              await expect(core.execute(sql)).rejects.toMatchObject({
                sqlState: expected.code,
                message: expected.message,
              });
            } else {
              const query = core.execute(sql);
              await expect(
                query,
                `${threshold === 1 ? "streamed" : "resident"}: ${sql}`,
              ).resolves.toHaveProperty("batches");
              const r = await query;
              if (!("batches" in r)) throw new Error("Expected SELECT");
              const used = route.operators.filter((op) => op.profile.rowsOut > 0);
              expect(used.length, sql).toBeGreaterThan(0);
              for (const operator of used)
                expect(operator.profile.streamedPartitions > 0, sql).toBe(threshold === 1);
              expect(oracleRows(r), sql).toEqual(expected.rows);
            }
          }
        };
        if (boundary === "frame numerator") {
          const digit = 5 + Math.floor(random() * 5);
          const sign = seed % 2 === 0 ? 1 : -1;
          const values = (coeffs: readonly number[]) =>
            `(VALUES ${coeffs.map((c, i) => `(${String(i)},'${String(sign * c)}e131071'::numeric)`).join(",")}) t(i,x)`;
          for (const [kind, coeffs] of [
            ["fits", [1, 1]],
            ["overflow", [digit, digit]],
            ["cancelled", [digit, digit, -digit]],
          ] as const) {
            for (const fn of ["sum", "avg"])
              await check(`SELECT ${fn}(x) OVER () > 0 AS v FROM ${values(coeffs)}`);
            reach.beginHistory();
            reach.reach(kind);
          }
          // The unscaled coefficient has too many digits; the SQL value does not.
          const fraction = `0.${"0".repeat(Math.floor(random() * 8))}1`;
          const scaled = `(VALUES ('${String(sign * digit)}e131071'::numeric),('${fraction}'::numeric)) t(x)`;
          for (const fn of ["sum", "avg"])
            await check(`SELECT ${fn}(x) OVER () AS v FROM ${scaled}`);
          reach.beginHistory();
          reach.reach("fits only at frame scale");
          const moving = values([digit, digit, -digit, 0]);
          for (const fn of ["sum", "avg"]) {
            const prefix = `SELECT i, ${fn}(x) OVER (ORDER BY i ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) > 0 AS v FROM ${moving}`;
            await check(`${prefix} LIMIT 1`);
            reach.reach("moving prefix");
            await check(`${prefix} LIMIT 2`);
            reach.reach("moving overflow");
            await check(
              `SELECT i, ${fn}(x) OVER (ORDER BY i ROWS BETWEEN CURRENT ROW AND 2 FOLLOWING) > 0 AS v FROM ${moving} ORDER BY i`,
            );
            reach.reach("moving cancelled");
          }
        } else {
          const integer = String(2 + Math.floor(random() * 19));
          const inputs = `(VALUES (1,0,1.5,${integer}),(2,0,2.0,-3),(3,1,NULL,NULL),(4,2,-3.25,5)) t(id,peer,x,i)`;
          for (const unit of ["ROWS", "GROUPS"] as const)
            for (const offset of WINDOW_POSITION_OFFSETS)
              for (const direction of ["PRECEDING", "FOLLOWING"] as const) {
                const edge = `${offset} ${direction}`;
                // REL_18_STABLE nodeWindowAgg.c saturates positive ROWS tail overflow at the
                // partition end. PGlite 18.3 precedes that fix; use its equivalent unbounded tail.
                const saturatingTail =
                  unit === "ROWS" && offset === "9223372036854775807" && direction === "FOLLOWING";
                const start = saturatingTail ? "CURRENT ROW" : edge;
                const frame = `ORDER BY ${unit === "ROWS" ? "id" : "peer"} ${unit} BETWEEN ${start} AND ${edge}`;
                const calls = ["x", "i"].flatMap((arg) =>
                  ["sum", "avg", "min", "max", "count"].map(
                    // Integer AVG still returns float in Minnow. Compare frame membership,
                    // not that separate result type; these tiny frames have exact float means.
                    (fn) =>
                      `(${fn}(${arg}) OVER (${frame}))${fn === "avg" && arg === "i" ? "::float8" : ""} AS ${fn}_${arg}`,
                  ),
                );
                const sql = `SELECT id, ${calls.join(", ")} FROM ${inputs} ORDER BY id`;
                await check(
                  sql,
                  saturatingTail ? sql.replaceAll(edge, "UNBOUNDED FOLLOWING") : sql,
                );
                reach.beginHistory();
                reach.reach(`${unit} ${offset} ${direction}`);
              }
        }
        reach.assertReached();
      } finally {
        await core.close();
      }
    }, 60000);

it("sums across the int128 edge like PostgreSQL on both native routes", async () => {
  // The window adds in BigInt and picks each result batch's tier (int128 or wide) from its
  // largest value, so one wide row hides an edge miss in the others: each input is 1-3 rows.
  // They make totals of exactly ±2^127 and 2^127 - 1, a running total that crosses, a
  // one-row-back frame whose removal comes back under, and a frame where only one row's total
  // overflows.
  const e = 2n ** 127n;
  const inputs = [
    [e - 1n],
    [-e],
    [e / 2n, e / 2n - 1n],
    [-e / 2n, -e / 2n],
    [e / 2n, e / 2n],
    [-e / 2n, -e / 2n - 1n],
    [e / 2n, e / 2n, -e],
    [-e, -1n, 1n],
    [e / 2n + 5n, e / 2n + 7n, -e],
  ];
  const frames = [
    "ORDER BY i",
    "ORDER BY i ROWS BETWEEN 1 PRECEDING AND CURRENT ROW",
    "ORDER BY i ROWS BETWEEN CURRENT ROW AND 1 FOLLOWING",
  ];
  const calls = frames.flatMap((frame, f) =>
    ["sum", "avg"].map((fn) => `${fn}(x) OVER (${frame}) AS ${fn}_${String(f)}`),
  );
  const core = await new StorageCore().open();
  try {
    for (const xs of inputs) {
      const rows = xs.map((x, i) => `(${String(i)},'${String(x)}'::numeric)`).join(",");
      const sql = `SELECT i, ${calls.join(", ")} FROM (VALUES ${rows}) t(i,x) ORDER BY i`;
      const expected = await pg.query(sql);
      for (const path of ["resident", "streamed"] as const) {
        route.operators.length = 0;
        route.threshold = path === "streamed" ? 1 : 10000;
        const result = await core.execute(sql);
        if (!("batches" in result)) throw new Error("Expected SELECT rows");
        expect(oracleRows(result), `${path}: ${sql}`).toEqual(expected.rows);
      }
    }
  } finally {
    await core.close();
  }
});
