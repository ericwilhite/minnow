/**
 * Whole answers of queries that do not fit their memory, against PostgreSQL. Law: how much memory
 * a statement has decides how it runs and never what it returns. The generator varies what the
 * spill paths depend on: how wide the rows are (a buffer holds a few rows, or thousands in several
 * chunks), how often a key repeats, NULLs, the key's types, and the cap.
 *
 * The second campaign refuses memory in the middle of a statement, at any request, over rows of
 * which a few are very wide: a statement then still returns those rows, or ends with SQLSTATE 53200
 * (memory/README.md; docs engine/memory.mdx), and gives all of its memory back either way.
 *
 * `spill-cost.test.ts` bounds the I/O of the same paths; this suite owns their answers.
 */
import { PGlite } from "@electric-sql/pglite";
import fc from "fast-check";
import { afterAll, beforeAll, expect, it, vi } from "vitest";
import { heavyTestTimeout } from "../../engine/storage-test-helpers.js";
import { createReach, SPILL_DIFFERENTIAL_REACH, SPILL_REFUSAL_REACH } from "../../testing/reach.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import { Pool } from "../exec/spill-pool.js";
import { Governor, MemoryAdmissionError } from "../memory/governor.js";
import { oracleRows } from "./differential-adapter.js";
import { StorageCore } from "./storage-core.js";

vi.setConfig({ testTimeout: heavyTestTimeout(240_000) });
let pg: PGlite;
beforeAll(async () => {
  pg = new PGlite();
  await pg.waitReady;
}, 60000);
afterAll(async () => {
  await pg.close();
});

type Reach = (typeof SPILL_DIFFERENTIAL_REACH)[number];

const DDL =
  "CREATE TABLE t(id INTEGER PRIMARY KEY, i INTEGER, w TEXT, n NUMERIC(14,3), f FLOAT8, b BOOLEAN, d JSONB, a NUMERIC[], l BIGINT, z TIMESTAMPTZ)";
/**
 * `keys` different keys over `rows` rows, text up to `width` bytes, a few NULLs in each column.
 * Equal documents and arrays have two spellings: the number of one is `3`, of the next `3.0`.
 * The 64-bit keys have both signs, and low words below and past 2^31: `l` is small, negative, a
 * time in milliseconds, or past 2^53.
 */
const load = (rows: number, keys: number, width: number): string => {
  const k = `(g*7919)%${String(keys)}`,
    big = `((${k})/8)%4`;
  return (
    `INSERT INTO t SELECT g,CASE WHEN ${k}%97=5 THEN NULL ELSE ${k} END,` +
    `CASE WHEN ${k}%89=7 THEN NULL ELSE repeat(md5((${k})::text),1+(${k})%${String(Math.ceil(width / 32))}) END,` +
    `CASE WHEN ${k}%83=9 THEN NULL ELSE (${k})::numeric/8 END,` +
    `CASE WHEN g%79=11 THEN NULL ELSE (g%1000)*0.25 END,g%3=0,` +
    `CASE WHEN ${k}%73=3 THEN NULL ELSE ('{"n": '||(${k})::text||CASE WHEN g%2=0 THEN '.0' ELSE '' END||', "w": "'||repeat(md5((${k})::text),1+(${k})%${String(Math.ceil(width / 32))})||'"}')::jsonb END,` +
    `CASE WHEN ${k}%71=2 THEN NULL WHEN g%2=0 THEN ARRAY[${k},NULL,1.50] ELSE ARRAY[(${k})::numeric(14,2),NULL,1.5] END,` +
    `CASE WHEN ${k}%67=4 THEN NULL WHEN ${big}=0 THEN ${k} WHEN ${big}=1 THEN -1234567::bigint*(${k}) WHEN ${big}=2 THEN 1700000000000+1234567::bigint*(${k}) ELSE 1152921504606846976+2147483659::bigint*(${k}) END,` +
    `CASE WHEN ${k}%61=6 THEN NULL ELSE TIMESTAMPTZ '1969-12-01T00:00:00Z'+(${k})*INTERVAL '1234.567 seconds' END FROM generate_series(1,${String(rows)}) x(g)`
  );
};

/** Ordered statements compare in order; the others as a bag. */
interface Statement {
  readonly sql: string;
  readonly ordered: boolean;
  readonly shape: Reach;
  readonly keys: string;
}
const KEYS = [
  "i",
  "w",
  "n",
  "i,w",
  "w,n,b",
  "b,i",
  "d",
  "a",
  "d,b",
  "i,a",
  "l",
  "z",
  "l,z",
  "l,w",
] as const;
const key = fc.constantFrom(...KEYS);
const each = (keys: string, map: (column: string) => string): string =>
  keys.split(",").map(map).join(",");
/**
 * Wide text travels as its hash: the operator below still carries the value. A document and an
 * array travel as what every spelling of them has: which one a group shows is not defined.
 */
const shown = (keys: string, from = ""): string =>
  each(keys, (c) => {
    if (c === "w") return `md5(${from}w) w,length(${from}w) wl`;
    if (c === "d") return `(${from}d->>'n')::float8 dn,md5(${from}d->>'w') dw`;
    return c === "a"
      ? `${from}a[1]::float8 a1`
      : c === "n"
        ? `${from}n::text n`
        : c === "l"
          ? `${from}l::text l`
          : c === "z"
            ? `extract(epoch from ${from}z)::text z`
            : from + c;
  });
const statement: fc.Arbitrary<Statement> = fc.oneof(
  key.map((keys): Statement => ({
    sql: `SELECT ${shown(keys)},count(*)::int c,count(f)::int cf,sum(f) sf,sum(n)::text sn,min(id) lo,max(id) hi FROM t GROUP BY ${keys}`,
    ordered: false,
    shape: "GROUP BY",
    keys,
  })),
  key.map((keys): Statement => ({
    sql: `SELECT ${shown(keys)},md5(string_agg(id::text,',' ORDER BY id)) ids FROM t GROUP BY ${keys}`,
    ordered: false,
    shape: "ordered aggregate",
    keys,
  })),
  key.map((keys): Statement => ({
    sql: `SELECT ${shown(keys)} FROM (SELECT DISTINCT ${keys} FROM t) q`,
    ordered: false,
    shape: "DISTINCT",
    keys,
  })),
  fc
    .tuple(key, fc.boolean(), fc.boolean(), fc.option(fc.nat(3000)))
    .map(([keys, down, first, offset]): Statement => ({
      sql:
        `SELECT id,${shown(keys)} FROM t ORDER BY ${each(keys, (c) => `t.${c}${c === "w" ? ' COLLATE "C"' : ""}${down ? " DESC" : ""} NULLS ${first ? "FIRST" : "LAST"}`)},id` +
        (offset === null ? "" : ` OFFSET ${String(offset)}`),
      ordered: true,
      shape: "ORDER BY",
      keys,
    })),
  fc
    .tuple(key, fc.constantFrom("JOIN", "LEFT JOIN", "RIGHT JOIN", "FULL JOIN"))
    .map(([keys, kind]): Statement => ({
      sql: `SELECT a.id a,c.id c,${shown(keys, "c.")} FROM (SELECT * FROM t WHERE id%3<2) a ${kind} (SELECT * FROM t WHERE id%5<3) c ON ${each(keys, (c) => `a.${c}=c.${c}`).replaceAll(",", " AND ")} AND a.id%7=c.id%7`,
      ordered: false,
      shape: "join",
      keys,
    })),
  fc.tuple(key, fc.boolean()).map(([keys, not]): Statement => ({
    sql: `SELECT id,${shown(keys)} FROM t WHERE ${not ? "NOT " : ""}EXISTS (SELECT 1 FROM t o WHERE ${each(keys, (c) => `o.${c}=t.${c}`).replaceAll(",", " AND ")} AND o.id%4=1)`,
    ordered: false,
    shape: "semi join",
    keys,
  })),
  key.map((keys): Statement => ({
    sql: `SELECT id,row_number() OVER w0 r,sum(f) OVER w0 s,lag(id) OVER w0 p,md5(last_value(w) OVER (PARTITION BY ${keys} ORDER BY id ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING)) e FROM t WINDOW w0 AS (PARTITION BY ${keys} ORDER BY id)`,
    ordered: false,
    shape: "window",
    keys,
  })),
  fc
    .tuple(key, fc.constantFrom("UNION", "EXCEPT", "INTERSECT", "EXCEPT ALL"))
    .map(([keys, op]): Statement => ({
      sql: `SELECT ${shown(keys)} FROM (SELECT ${keys} FROM t WHERE id%3<2 ${op} SELECT ${keys} FROM t WHERE id%5<2) q`,
      ordered: false,
      shape: "set operation",
      keys,
    })),
);

const bag = (rows: readonly unknown[]): string[] => rows.map((row) => JSON.stringify(row)).sort();

const reach = createReach<Reach>("spill differential", SPILL_DIFFERENTIAL_REACH);
afterAll(() => reach.assertReached());

it.each(seedsFor("spill-differential", [0x5d1f, 0x5d20, 0x5d21, 0x5d22]))(
  "returns PostgreSQL's rows at every cap (seed %i)",
  async (seed) => {
    await fc.assert(
      fc.asyncProperty(
        fc.record({
          width: fc.constantFrom(32, 32, 200, 1500, 6000),
          megabytes: fc.integer({ min: 3, max: 6 }),
          repeats: fc.constantFrom(1, 2, 6),
          recent: fc.boolean(),
        }),
        fc.array(fc.tuple(statement, fc.constantFrom(6, 10, 14, 20, 32)), {
          minLength: 6,
          maxLength: 8,
        }),
        async ({ width, megabytes, repeats, recent }, statements) => {
          const rows = Math.min(30_000, Math.ceil((megabytes * 1_000_000) / (width / 2 + 48))),
            keys = Math.ceil(rows / repeats);
          const core = await new StorageCore().open(),
            prepare = core.executor.prepare.bind(core.executor),
            create = vi.spyOn(core.spill, "create");
          let governor: Governor | null = null;
          core.executor.prepare = (plan) => {
            const prepared = prepare(plan);
            return {
              ...prepared,
              execute: (request) =>
                prepared.execute(governor === null ? request : { ...request, governor }),
            };
          };
          try {
            await pg.exec("DROP TABLE IF EXISTS t");
            for (const sql of [DDL, load(rows, keys, width)]) {
              await core.execute(sql);
              await pg.exec(sql);
            }
            if (!recent) {
              await core.harness.path.recycleLog();
              await core.harness.path.quiesce();
            }
            for (const [{ sql, ordered, shape, keys: keyed }, mib] of statements) {
              reach.beginHistory();
              const expected = (await pg.query(sql)).rows;
              // A cap below the statement's minimum refuses it before it runs; more is served.
              for (let cap = mib; ; cap += 8) {
                governor = new Governor(cap << 20);
                create.mockClear();
                let actual: unknown[];
                try {
                  const result = await core.execute(sql);
                  if (!("batches" in result)) throw new Error("Expected rows");
                  actual = oracleRows(result);
                } catch (error) {
                  if (!(error instanceof MemoryAdmissionError) || cap >= 32) throw error;
                  expect(governor.usedBytes, sql).toBe(0);
                  reach.reach("refused below its minimum");
                  continue;
                }
                const where = `${sql} [${String(cap)} MiB, ${String(rows)} rows of ${String(width)}]`;
                expect(actual.length, where).toBe(expected.length);
                if (ordered) expect(bag(actual).length).toBe(expected.length);
                const got = ordered ? actual.map((row) => JSON.stringify(row)) : bag(actual),
                  want = ordered ? expected.map((row) => JSON.stringify(row)) : bag(expected);
                const at = got.findIndex((row, i) => row !== want[i]);
                expect(at < 0 ? null : [at, got[at]], where).toEqual(
                  at < 0 ? null : [at, want[at]],
                );
                expect(governor.usedBytes, where).toBe(0);
                expect(core.spill.bytesInUse, where).toBe(0);
                reach.reach(shape);
                for (const [column, kind] of [
                  ["d", "JSONB"],
                  ["a", "array"],
                  ["l", "BIGINT"],
                  ["z", "TIMESTAMPTZ"],
                ] as const)
                  if (keyed.includes(column) && create.mock.calls.length > 0)
                    reach.reach(`${kind} keys spilled`);
                reach.reach(create.mock.calls.length > 0 ? "spilled" : "in memory");
                if (create.mock.calls.length > 0) {
                  reach.reach(width <= 200 ? "narrow rows spilled" : "wide rows spilled");
                  reach.reach(repeats === 1 ? "different keys spilled" : "repeated keys spilled");
                }
                reach.reach(recent ? "recent rows" : "stored rows");
                break;
              }
            }
          } finally {
            governor = null;
            await core.close();
          }
        },
      ),
      { seed, numRuns: 6, endOnFailure: true },
    );
  },
);

// --- memory refused part way --------------------------------------------------------------------

type Refused = (typeof SPILL_REFUSAL_REACH)[number];
/** A statement over `r`: rows of a few bytes, and every `$e`-th one with a very wide `w`, `j` or `f`. */
interface Pressed {
  readonly shape: Refused;
  readonly sql: string;
}
/**
 * 22,400 rows of about 200 bytes: 256 rows and fewer share output batches, and one partition has
 * every row past the first few thousand.
 */
const MANY = "SELECT r.id*40+k id,i,v,repeat(s,80) t FROM r CROSS JOIN generate_series(0,39) g(k)";
const MIXED = "CASE WHEN id<4000 THEN id/$s ELSE -1 END";
const wideKey = fc.constantFrom("w", "j", "f", "w,j", "j,f,i", "w,i", "s||w");
const PRESSED: ReadonlyArray<fc.Arbitrary<Pressed>> = [
  fc
    .tuple(wideKey, fc.constantFrom("JOIN", "LEFT JOIN", "FULL JOIN"))
    .map(([keys, kind]): Pressed => ({
      shape: "join",
      sql: `SELECT a.id a,b.id b,length(b.w)::int l FROM r a ${kind} r b ON ${equal(keys)} AND a.id=b.id+${kind === "JOIN" ? "0" : "1"}`,
    })),
  fc.tuple(wideKey, fc.boolean()).map(([keys, not]): Pressed => ({
    shape: "semi join",
    sql: `SELECT a.id FROM r a WHERE ${not ? "NOT " : ""}EXISTS (SELECT 1 FROM r b WHERE ${equal(keys)} AND b.id%4=1)`,
  })),
  fc.constantFrom("w", "j", "f").map((c): Pressed => ({
    shape: "mark join",
    sql: `SELECT a.id,(a.${c}=ANY(SELECT b.${c} FROM r b WHERE b.w=a.w AND b.id%3<2)) hit FROM r a`,
  })),
  wideKey.map((keys): Pressed => ({
    shape: "GROUP BY",
    sql: `SELECT ${keys.split(",").map(size).join(",")},count(*)::int n,min(id) lo,sum(v)::text s FROM r GROUP BY ${keys}`,
  })),
  wideKey.map((keys): Pressed => ({
    shape: "ORDER BY",
    sql: `SELECT id,length(w)::int l FROM r ORDER BY ${keys.replaceAll("w", 'w COLLATE "C"')} DESC NULLS LAST,id`,
  })),
  fc.tuple(wideKey, fc.constantFrom("UNION", "EXCEPT", "INTERSECT")).map(([keys, op]): Pressed => ({
    shape: "set operation",
    sql: `SELECT id,${keys.replace("s||w", "w").split(",").map(size).join(",")} FROM (SELECT ${columns(keys)} FROM r ${op} SELECT ${columns(keys)} FROM r WHERE id%3<2) q`,
  })),
  // An amount from a column keeps the partition in memory: it cannot stream.
  fc.constantFrom("i", "v").map((c): Pressed => ({
    shape: "window over small and large partitions",
    sql: `SELECT id,lag(id,i) OVER p a,(sum(${c === "v" ? "v*1e20::numeric" : c}) OVER (PARTITION BY ${MIXED} ORDER BY id ROWS BETWEEN 5 PRECEDING AND 1 FOLLOWING EXCLUDE CURRENT ROW))::text b,length(t)::int l FROM (${MANY}) r WINDOW p AS (PARTITION BY ${MIXED} ORDER BY id)`,
  })),
  fc
    .constantFrom("lag(w,i)", "first_value(w)", "last_value(w)", "lead(w)")
    .map((call): Pressed => ({
      shape: "window of wide values",
      sql: `SELECT id,length(${call} OVER (PARTITION BY i ORDER BY id))::int l,sum(v) OVER (PARTITION BY i ORDER BY id)::text s FROM r`,
    })),
  wideKey.map((keys): Pressed => ({
    shape: "window over wide keys",
    sql: `SELECT id,row_number() OVER (PARTITION BY ${keys} ORDER BY id)::int n,sum(v) OVER (PARTITION BY ${keys} ORDER BY id)::text s FROM r`,
  })),
];
function equal(keys: string): string {
  return keys
    .split(",")
    .map((k) => (k === "s||w" ? "a.s||a.w=b.s||b.w" : `a.${k}=b.${k}`))
    .join(" AND ");
}
/** A wide value travels as its length. */
function size(k: string): string {
  if (k === "i") return "i";
  return k === "f"
    ? "cardinality(f) fl"
    : k === "j"
      ? "length(j::text)::int jl"
      : `length(${k})::int wl`;
}
function columns(keys: string): string {
  return `id,${keys.replace("s||w", "s||w w")}`;
}
const DDL_R =
  "CREATE TABLE r(id INTEGER PRIMARY KEY, i INTEGER, v NUMERIC, s TEXT, w TEXT, j JSONB, f REAL[])";

const refusals = createReach<Refused>("spill refusals", SPILL_REFUSAL_REACH);
afterAll(() => refusals.assertReached());

interface Pressure {
  readonly wide: number;
  readonly every: number;
  readonly small: number;
  readonly random: number;
}
/** Runs each statement `runs` times, the first with all the memory it asks for. */
async function pressed(
  { wide, every, small, random: from }: Pressure,
  statements: readonly Pressed[],
  runs = 6,
): Promise<void> {
  const random = mulberry32(from);
  const core = await new StorageCore().open(),
    prepare = core.executor.prepare.bind(core.executor);
  let governor = new Governor(64 << 20);
  // A step that is refused what it asked for and asks again never ends, nor lets a timer run.
  // eslint-disable-next-line @typescript-eslint/unbound-method -- called with its receiver
  const { need } = Pool.prototype;
  let asked = 0;
  vi.spyOn(Pool.prototype, "need").mockImplementation(function (this: Pool, ...args) {
    if (++asked > 50_000) throw new Error("The statement makes no progress");
    return need.apply(this, args);
  });
  core.executor.prepare = (plan) => {
    const prepared = prepare(plan);
    return {
      ...prepared,
      execute: (request) => prepared.execute({ ...request, governor }),
    };
  };
  try {
    await pg.exec("DROP TABLE IF EXISTS r");
    const pad = (c: number, value: string, other: string): string =>
      `CASE WHEN g%${String(every)}=${String(c)} THEN ${value} ELSE ${other} END`;
    const floats = `{${"1.5,".repeat(wide >> 2)}2}`;
    for (const sql of [
      DDL_R,
      `INSERT INTO r SELECT g,g%5,g*1.25,'k'||(g%9)::text,${pad(2, `repeat(chr(1),${String(wide)})`, "repeat('x',g%70)")},` +
        `${pad(3, `to_jsonb(repeat('j',${String(wide)}))`, "to_jsonb(g%50)")},ARRAY[(g%60)::real] FROM generate_series(1,560) x(g)`,
      ...Array.from(
        { length: 4 },
        (_, k) => `UPDATE r SET f='${floats}' WHERE id=${String(4 + k * every)}`,
      ),
    ]) {
      await core.execute(sql);
      await pg.exec(sql);
    }
    for (const { sql: written, shape } of statements) {
      const sql = written.replaceAll("$s", String(small));
      const expected = bag((await pg.query(sql)).rows);
      // The bytes the statement asks for beyond its minimum, then runs with fewer of them.
      let total = 0;
      for (let run = 0; run < runs; run++) {
        refusals.beginHistory();
        governor = new Governor(64 << 20);
        const grow = governor.grow.bind(governor);
        const share = run === 0 ? 1 : random(),
          often = run % 3 === 2 ? random() / 2 : 0;
        let grown = 0,
          refused = 0;
        asked = 0;
        vi.spyOn(governor, "grow").mockImplementation((grant, bytes) => {
          if (run > 0 && (grown + bytes > share * total || random() < often)) {
            refused++;
            return false;
          }
          if (!grow(grant, bytes)) return false;
          grown += bytes;
          return true;
        });
        const where = `${sql} [run ${String(run)}, ${String(Math.round(share * total))} of ${String(total)} bytes, wide ${String(wide)}/${String(every)}]`;
        let actual: string[] | null = null;
        try {
          const result = await core.execute(sql);
          if (!("batches" in result)) throw new Error("Expected rows");
          actual = bag(oracleRows(result));
        } catch (error) {
          const { name, message, sqlState } = error as Error & { sqlState?: string };
          if (sqlState !== "53200")
            throw new Error(`${name} ${String(sqlState)} ${message}: ${where}`, {
              cause: error,
            });
        }
        if (run === 0) total = grown;
        if (actual !== null) {
          const got = actual,
            at = expected.findIndex((row, k) => row !== got[k]);
          expect([got.length, at, got[at]], where).toEqual([
            expected.length,
            at < 0 ? -1 : at,
            at < 0 ? undefined : expected[at],
          ]);
          if (refused > 0) refusals.reach(shape);
        }
        expect(governor.usedBytes, where).toBe(0);
        expect(core.spill.bytesInUse, where).toBe(0);
        refusals.reach(
          actual === null ? "ended with 53200" : refused > 0 ? "completed" : "not refused",
        );
      }
    }
  } finally {
    vi.restoreAllMocks();
    await core.close();
  }
}

it.each(seedsFor("spill-refusals", [0x7e01, 0x7e02, 0x7e03]))(
  "returns PostgreSQL's rows or SQLSTATE 53200 when memory is refused (seed %i)",
  async (seed) => {
    await fc.assert(
      fc.asyncProperty(
        fc.record({
          wide: fc.constantFrom(20_000, 90_000),
          every: fc.constantFrom(12, 40),
          small: fc.constantFrom(1, 3),
          random: fc.nat(),
        }),
        fc
          .shuffledSubarray([...PRESSED], { minLength: 6, maxLength: 6 })
          .chain((shapes) => fc.tuple(...shapes)),
        (pressure, statements) => pressed(pressure, statements),
      ),
      { seed, numRuns: 3, endOnFailure: true },
    );
  },
);

// Found by the campaign: each needs one refusal at one place, so they run more often.
it.each<Pressed & Omit<Pressure, "small">>([
  // Asked for the room of one pair and took more pairs, without end.
  {
    shape: "mark join",
    sql: "SELECT a.id,(a.w=ANY(SELECT b.w FROM r b WHERE b.w=a.w AND b.id%3<2)) hit FROM r a",
    wide: 90_000,
    every: 40,
    random: 0x7e,
  },
  // Gave back the room it had just asked for, and asked again.
  {
    shape: "join",
    sql: "SELECT count(*)::int n,count(b.id)::int m,count(a.id)::int k FROM r a FULL JOIN r b ON a.w||'y'=b.w||'y' AND a.id=b.id+7",
    wide: 2_000_000,
    every: 280,
    random: 0x11,
  },
  // Keys of megabytes had filled the pool when the groups were frozen.
  {
    shape: "GROUP BY",
    sql: "SELECT length(w)::int wl,length(x)::int xl,count(*)::int n FROM (SELECT w,s||w x FROM r) q GROUP BY w,x",
    wide: 2_000_000,
    every: 280,
    random: 0x7e,
  },
])("ends when memory is refused at any step ($shape)", async ({ sql, shape, ...pressure }) => {
  await pressed({ ...pressure, small: 1 }, [{ sql, shape }], 12);
});
