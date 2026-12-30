/**
 * Every hash-join kind against PostgreSQL itself (PGlite). The law is PostgreSQL's behaviour:
 * JOIN / LEFT / RIGHT / FULL with extra ON conditions, EXISTS and NOT EXISTS, `IS NOT DISTINCT
 * FROM` keys, and `[NOT] IN` with its three-valued result over single and composite keys,
 * correlated and not. Generated tables have duplicate keys and NULLs everywhere.
 */
import { PGlite } from "@electric-sql/pglite";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  createReach,
  JOIN_INTEGRAL_FLOAT_REACH,
  JOIN_SHORT_SQL_REACH,
  JOIN_SPILL_PRESSURE_REACH,
} from "../../testing/reach.js";
import { HASH_SEED, fmix32, levelHash } from "./join-keys.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import {
  ArraySource,
  CollectSink,
  DBL,
  INT,
  TEXT,
  batchesOf,
  canonical,
  residualOf,
  runJoin,
  type Row,
  type Value,
  type RunResult,
} from "./join-fixtures.js";
import { Governor } from "../memory/governor.js";
import { MemorySpillService } from "../spill/memory-spill.js";
import { Pool } from "./spill-pool.js";
import { drive } from "./pipeline.js";
import { HashJoin, hashJoinMinimumBytes, type HashJoinKind, type HashJoinSpec } from "./join.js";

const SEEDS = seedsFor("next-hash-join-pglite", [0x9e, 0x1f2, 0x33]);
let pg: PGlite;

beforeAll(async () => {
  pg = new PGlite();
  await pg.waitReady;
}, 60_000);
afterAll(async () => {
  await pg.close();
});

/**
 * (k1 int, k2 text, v int[, pad text]): small domains so keys repeat, NULLs in keys and payload;
 * `pad` bytes of payload make every row wide.
 */
function table(random: () => number, rows: number, pad = 0): Row[] {
  return Array.from({ length: rows }, (_, i): Row => [
    random() < 0.15 ? null : Math.floor(random() * 6),
    random() < 0.15 ? null : `s${String(Math.floor(random() * 4))}`,
    random() < 0.1 ? null : i * 11 - 40,
    ...(pad > 0 ? ["x".repeat(pad)] : []),
  ]);
}

async function load(name: string, rows: readonly Row[], pad: boolean): Promise<void> {
  await pg.exec(
    `DROP TABLE IF EXISTS ${name}; CREATE TABLE ${name} (k1 int, k2 text COLLATE "C", v int${pad ? ", pad text" : ""});`,
  );
  for (const row of rows)
    await pg.query(`INSERT INTO ${name} VALUES ($1, $2, $3${pad ? ", $4" : ""})`, row as Value[]);
}

/** PostgreSQL rows as fixture values (ints as numbers, booleans and NULL as is). */
async function postgres(sql: string): Promise<Row[]> {
  const result = await pg.query<Record<string, Value>>(sql, [], { rowMode: "array" } as never);
  return (result.rows as unknown as Value[][]).map((row) => row.map((v) => v ?? null));
}

const RESIDUAL_SQL = "(CASE WHEN p.v % 7 = 3 THEN NULL ELSE p.v < b.v + 150 END)";
/** The same condition in JS: `%` truncates like PostgreSQL's; NULL propagates. */
const residual = (p: Row, b: Row): boolean | null => {
  const x = p[2] as number | null;
  const y = b[2] as number | null;
  if (x !== null && x % 7 === 3) return null;
  if (x === null || y === null) return null;
  return x < y + 150;
};

interface Case {
  readonly kind: HashJoinKind;
  readonly keys: readonly number[];
  readonly nullSafe: readonly boolean[];
  readonly correlated?: number;
  readonly withResidual: boolean;
  /** Mark only: the subquery's WHERE. */
  readonly withFilter?: boolean;
  /** Rows carry the wide pad column. */
  readonly wide?: boolean;
}

function sqlFor(c: Case): string {
  const cmp = (i: number) => {
    const column = c.keys[i] === 0 ? "k1" : "k2";
    return c.nullSafe[i] === true
      ? `p.${column} IS NOT DISTINCT FROM b.${column}`
      : `p.${column} = b.${column}`;
  };
  const on =
    [...c.keys.map((_, i) => cmp(i)), ...(c.withResidual ? [RESIDUAL_SQL] : [])].join(" AND ") ||
    "true";
  switch (c.kind) {
    case "inner":
      return `SELECT p.*, b.* FROM p JOIN b ON ${on}`;
    case "left":
      return `SELECT p.*, b.* FROM p LEFT JOIN b ON ${on}`;
    case "right":
      return `SELECT p.*, b.* FROM p RIGHT JOIN b ON ${on}`;
    case "full":
      // PostgreSQL refuses FULL JOIN without one hashable `=`; then use its definition:
      // the LEFT JOIN plus every build row no probe row matches, null-extended.
      if (c.nullSafe.every((safe) => safe))
        return `SELECT p.*, b.* FROM p LEFT JOIN b ON ${on} UNION ALL SELECT NULL::int, NULL::text, NULL::int,${c.wide === true ? " NULL::text," : ""} b.* FROM b WHERE NOT EXISTS (SELECT 1 FROM p WHERE ${on})`;
      return `SELECT p.*, b.* FROM p FULL JOIN b ON ${on}`;
    case "semi":
      return `SELECT p.* FROM p WHERE EXISTS (SELECT 1 FROM b WHERE ${on})`;
    case "anti":
      return `SELECT p.* FROM p WHERE NOT EXISTS (SELECT 1 FROM b WHERE ${on})`;
    case "mark": {
      const correlated = c.correlated ?? 0;
      const columns = c.keys.map((k) => (k === 0 ? "k1" : "k2"));
      const correlation = [
        ...columns.slice(0, correlated).map((col) => `b.${col} = p.${col}`),
        ...(c.withFilter === true ? [FILTER_SQL] : []),
      ];
      const tested = columns.slice(correlated);
      const from = `FROM b${correlation.length > 0 ? ` WHERE ${correlation.join(" AND ")}` : ""}`;
      if (!c.withResidual) {
        // PostgreSQL's own [NOT] IN, row-wise for composite keys.
        const left =
          tested.length === 1
            ? `p.${tested[0] ?? ""}`
            : `(${tested.map((t) => `p.${t}`).join(", ")})`;
        return `SELECT p.*, ${left} IN (SELECT ${tested.map((t) => `b.${t}`).join(", ")} ${from}) FROM p`;
      }
      // Three-valued OR of the whole condition, PostgreSQL's `= ANY`.
      const cond = [...tested.map((t) => `p.${t} = b.${t}`), RESIDUAL_SQL].join(" AND ");
      return `SELECT p.*, true = ANY (SELECT (${cond}) ${from}) FROM p`;
    }
    default:
      throw new Error(c.kind);
  }
}

/** A correlated subquery WHERE for mark joins: NULL when either payload is NULL. */
const FILTER_SQL = "b.v > p.v - 40";
const filter = (p: Row, b: Row): boolean | null => {
  const x = p[2] as number | null;
  const y = b[2] as number | null;
  return x === null || y === null ? null : y > x - 40;
};

// [] is a join on its residual alone (a FULL one is checked against PostgreSQL's
// rewrite, LEFT JOIN UNION ALL the unmatched build rows, since PostgreSQL refuses it: 0A000).
const KEYS: ReadonlyArray<readonly number[]> = [[0], [1], [0, 1], []];

/**
 * Every kind and condition shape over one pair of tables, compared with PostgreSQL. `tight`:
 * always under the minimum grant (and then it must have spilled), else sometimes.
 */
async function compareRound(
  random: () => number,
  build: readonly Row[],
  probe: readonly Row[],
  tight: boolean,
  observed?: (c: Case, result: RunResult, dictionary: boolean) => void,
): Promise<void> {
  const wide = (build[0]?.length ?? probe[0]?.length ?? 3) > 3;
  const types = wide ? [INT, TEXT, INT, TEXT] : [INT, TEXT, INT];
  await load("b", build, wide);
  await load("p", probe, wide);
  for (const kind of ["inner", "left", "right", "full", "semi", "anti", "mark"] as const)
    for (const keys of KEYS) {
      if (kind === "mark" && keys.length === 0) continue;
      const markCorrelations = kind === "mark" ? (keys.length === 2 ? [0, 1] : [0]) : [undefined];
      for (const correlated of markCorrelations)
        for (const [withResidual, withFilter] of kind === "mark"
          ? [
              [false, false],
              [true, false],
              [false, true],
              [true, true],
            ]
          : [
              [false, false],
              [true, false],
            ]) {
          const nullSafe = keys.map(() => kind !== "mark" && random() < 0.35);
          const c: Case = {
            kind,
            keys,
            nullSafe,
            withResidual: withResidual === true,
            withFilter: withFilter === true,
            wide,
            ...(correlated === undefined ? {} : { correlated }),
          };
          const spec: HashJoinSpec = {
            kind,
            probeTypes: types,
            buildTypes: types,
            probeKeys: keys,
            buildKeys: keys,
            nullSafe,
            residual: withResidual === true ? residualOf(types.length, residual) : null,
            filter: withFilter === true ? residualOf(types.length, filter) : null,
            publishes: [],
            ...(correlated === undefined ? {} : { correlated }),
          };
          const squeeze = tight || random() < 0.3;
          const batchRows = 1 + Math.floor(random() * 9);
          const blockEvery = random() < 0.5 ? 2 : 0;
          const dictionary = random() < 0.5;
          const sql = sqlFor(c);
          const expected = canonical(await postgres(sql));
          for (const compact of [false, true]) {
            const ours = await runJoin({ ...spec, compact }, build, probe, {
              batchRows,
              blockEvery,
              dictionary,
              ...(squeeze ? { cap: "tight" as const, slack: 0 } : {}),
            });
            expect(canonical(ours.rows), sql).toEqual(expected);
            expect(ours.governor.usedBytes).toBe(0);
            if (tight) expect(ours.join.profile.spilledBytes, sql).toBeGreaterThan(0);
            observed?.(c, ours, dictionary);
          }
        }
    }
}

describe("hash join vs PostgreSQL", () => {
  for (const seed of SEEDS)
    it(`every kind, generated tables (seed ${String(seed)})`, async () => {
      const random = mulberry32(seed);
      for (let round = 0; round < 4; round++) {
        const build = table(random, 5 + Math.floor(random() * 25));
        const probe = table(random, 5 + Math.floor(random() * 25));
        await compareRound(random, build, probe, false);
      }
    }, 120_000);

  // Wide values at the minimum grant spill page by page and row by row, with
  // loans sized per bounded step (including 60 × 32 KiB and 180 × 8 KiB build rows).
  for (const seed of seedsFor("next-hash-join-pglite-wide", [0xb7f00d]))
    for (const [pad, rows] of [
      [32_768, 60],
      [8192, 180],
    ] as const)
      it(`wide ${String(rows)} × ${String(pad)}-byte rows at the minimum grant (seed ${String(seed)})`, async () => {
        const random = mulberry32(seed);
        await compareRound(random, table(random, rows, pad), table(random, 6, pad), true);
      }, 300_000);
});

describe("short text boundaries against PostgreSQL", () => {
  const reach = createReach("b9-short-join-sql", JOIN_SHORT_SQL_REACH);
  for (const seed of seedsFor("b9-short-join-sql", [0xb9f75, 0xb9f76]))
    it(`all kinds, dictionary identity and minimum-grant spill seed ${String(seed)}`, async () => {
      const random = mulberry32(seed);
      for (const tight of [false, true]) {
        reach.beginHistory();
        const keys = [
          "",
          "x".repeat(63),
          "x".repeat(64),
          "x".repeat(65),
          "x".repeat(80),
          "é".repeat(32),
          null,
        ];
        // Different row order gives independent page-local dictionary codebooks.
        // Both sides duplicate each key, including NULL, with independently generated payloads.
        const build = [...keys, ...keys].map((k, i): Row => [
          i % 3,
          k,
          Math.floor(random() * 100) - 50,
        ]);
        const probe = [...keys, ...keys]
          .reverse()
          .map((k, i): Row => [i % 3, k, Math.floor(random() * 100) - 50]);
        await compareRound(random, build, probe, tight, (c, result, dictionary) => {
          reach.reach(c.kind);
          reach.reach(dictionary ? "dictionary" : "flat");
          if (c.withResidual) reach.reach("residual ON");
          if (c.nullSafe.some(Boolean)) reach.reach("null-safe");
          if (tight && result.join.profile.spilledBytes > 0) reach.reach("minimum-grant spill");
          // Observe that these exact keys were demanded by a completed text-key join.
          if (c.keys.includes(1))
            for (const r of probe) {
              const key = r[1];
              if (typeof key !== "string") continue;
              const bytes = new TextEncoder().encode(key).length;
              if (bytes === 0) reach.reach("empty");
              if (bytes === 63) reach.reach("63 bytes");
              if (bytes === 64) reach.reach("64 bytes");
              if (bytes === 65) reach.reach("65 bytes");
              if (bytes === 80) reach.reach("80 bytes");
              if (key.includes("é")) reach.reach("UTF8");
            }
        });
      }
    }, 120_000);
  it("short-only build (compact 2-word slots) probed by mixed short and long keys matches PostgreSQL", async () => {
    const random = mulberry32(0xb9f77);
    const shortKeys = [
      "",
      "a",
      "a279398b-c2ee-4000-e4a1-00e4c6556295",
      "x".repeat(63),
      "x".repeat(64),
      "é".repeat(32),
      null,
    ];
    const probeKeys = [
      ...shortKeys,
      "x".repeat(65),
      "x".repeat(80),
      "4c84e47d-ef25-4000-fdc0-00fda3b3fa6a",
    ];
    const build = [...shortKeys, ...shortKeys].map((k, i): Row => [
      i % 3,
      k,
      Math.floor(random() * 100) - 50,
    ]);
    const probe = [...probeKeys, ...probeKeys]
      .reverse()
      .map((k, i): Row => [i % 3, k, Math.floor(random() * 100) - 50]);
    for (const tight of [false, true]) {
      await compareRound(random, build, probe, tight);
    }
  }, 120_000);
  it("meets declared short-key SQL reach", () => reach.assertReached());
});

describe("dense integral double precision keys against PostgreSQL", () => {
  const reach = createReach("integral float join keys", JOIN_INTEGRAL_FLOAT_REACH);
  for (const seed of seedsFor("next-join-integral-float", [0xf641, 0xf642]))
    it(`certifies the complete build or uses words (seed ${String(seed)})`, async () => {
      const random = mulberry32(seed);
      for (let round = 0; round < 6; round++) {
        const origin = -2 - Math.floor(12 * random());
        const dense = [origin, -0, 0, 1, origin + 1, 0];
        const sign = round % 2 === 0 ? 1 : -1;
        const bound = sign * Number.MAX_SAFE_INTEGER;
        const inside = bound + sign * origin;
        // Rounds 0 and 1 use ±2^53, the first unsafe integer; the others are farther out.
        const outside = bound + sign * (round < 2 ? 1 : 1 - 2 * origin);
        const probe = [
          -0,
          0,
          -(2 ** -54),
          NaN,
          null,
          origin,
          origin - 1,
          1.5,
          1,
          6000,
          bound,
          inside,
          outside,
        ];
        await pg.exec(
          "DROP TABLE IF EXISTS p,b; CREATE TABLE p(k float8,id int); CREATE TABLE b(k float8,id int)",
        );
        // Cast the input spelling in PG so it sees the real signed zero and NaN, not JSON null.
        const loadFloat = async (name: "b" | "p", keys: ReadonlyArray<number | null>) => {
          for (const [id, key] of keys.entries())
            await pg.query(`INSERT INTO ${name} VALUES ($1::text::float8,$2)`, [
              key === null ? null : Object.is(key, -0) ? "-0" : String(key),
              id,
            ]);
        };
        await loadFloat("p", probe);
        for (const [state, keys, nullSafe] of [
          ["dense direct", dense, false],
          ["sparse words", [...dense, 6000], false],
          ["nonintegral words", [...dense, 1.5], false],
          ["special words", [...dense, NaN], false],
          ["nullable words", [...dense, null], false],
          ["null-safe words", [...dense, null], true],
          ["null-free null-safe words", dense, true],
          ["safe bound direct", [bound, inside, bound], false],
          ["unsafe integral words", [outside, outside], false],
        ] as const) {
          reach.beginHistory();
          await pg.exec("TRUNCATE b");
          await loadFloat("b", keys);
          const types = [DBL, INT];
          const spec: HashJoinSpec = {
            kind: "full",
            probeTypes: types,
            buildTypes: types,
            probeKeys: [0],
            buildKeys: [0],
            nullSafe: [nullSafe],
            residual: null,
            publishes: [],
          };
          const b = keys.map((key, id) => [key, id]);
          const p = probe.map((key, id) => [key, id]);
          const result = await runJoin(spec, b, p, { batchRows: 3, skip: 3 });
          const expected = await postgres(
            nullSafe
              ? "SELECT p.id,b.id FROM p LEFT JOIN b ON p.k IS NOT DISTINCT FROM b.k UNION ALL SELECT NULL,b.id FROM b WHERE NOT EXISTS (SELECT 1 FROM p WHERE p.k IS NOT DISTINCT FROM b.k)"
              : "SELECT p.id,b.id FROM p FULL JOIN b ON p.k=b.k",
          );
          expect(
            canonical(result.rows.map((row) => [row[1] ?? null, row[3] ?? null])),
            state,
          ).toEqual(canonical(expected));
          expect(result.join.profile.table, state).toBe(
            state.endsWith("direct") ? "direct" : "words",
          );
          expect(result.governor.usedBytes).toBe(0);
          reach.reach(state);
          if (state === "special words") {
            expect(expected).toContainEqual([3, dense.length]);
            reach.reach("NaN miss and match");
          }
          if (state !== "dense direct") continue;
          expect(expected.filter(([id]) => id === 0)).toHaveLength(3);
          expect(expected).toContainEqual([2, null]);
          expect(expected).toContainEqual([3, null]);
          reach.reach("duplicate zero");
          reach.reach("rounded fractional miss");

          const mark = await runJoin({ ...spec, kind: "mark" }, b, p, { batchRows: 3, skip: 3 });
          expect(canonical(mark.rows.map((row) => [row[1] ?? null, row[2] ?? null]))).toEqual(
            canonical(await postgres("SELECT id,k IN (SELECT k FROM b) FROM p")),
          );
          expect(mark.join.profile.table).toBe("direct");
          expect(mark.governor.usedBytes).toBe(0);
          reach.reach("mark scratch");
        }
      }
    }, 30_000);
  it("reaches every declared float join case", () => reach.assertReached());
});

describe("mark join null-free fast path and three-valued logic against PostgreSQL", () => {
  it("matches PostgreSQL on empty build, probe nulls, build nulls, and multi-key row-value IN", async () => {
    const scenarios: Array<{
      readonly name: string;
      readonly keys: ReadonlyArray<typeof INT>;
      readonly build: readonly Row[];
      readonly probe: readonly Row[];
    }> = [
      {
        name: "null-free single int key (direct bitset + phase-4 skip)",
        keys: [INT],
        build: [[10], [20], [500], [10]],
        probe: [[10], [15], [20], [500], [999]],
      },
      {
        name: "empty build with NULL probe (NULL IN () is FALSE)",
        keys: [INT],
        build: [],
        probe: [[1], [null], [2]],
      },
      {
        name: "null-free build with NULL probe (NULL IN (10,20) is NULL)",
        keys: [INT],
        build: [[10], [20]],
        probe: [[10], [null], [15], [20]],
      },
      {
        name: "build containing NULL (10 IN (10,NULL) is TRUE, 15 IN (10,NULL) is NULL)",
        keys: [INT],
        build: [[10], [null]],
        probe: [[10], [15], [null]],
      },
      {
        name: "multi-key row-value IN with null-free build and partial NULL probe",
        keys: [INT, INT],
        build: [
          [1, 2],
          [3, 4],
        ],
        probe: [
          [1, 2],
          [1, null],
          [99, null],
          [null, 2],
          [null, 99],
          [null, null],
          [3, 5],
        ],
      },
    ];
    for (const sc of scenarios) {
      const kCount = sc.keys.length;
      const types = [...sc.keys, INT];
      const buildRows: Row[] = sc.build.map((r, i) => [...r, i]);
      const probeRows: Row[] = sc.probe.map((r, i) => [...r, i]);
      const keyCols = Array.from({ length: kCount }, (_, i) => i);
      const spec: HashJoinSpec = {
        kind: "mark",
        probeTypes: types,
        buildTypes: types,
        probeKeys: keyCols,
        buildKeys: keyCols,
        nullSafe: keyCols.map(() => false),
        residual: null,
        publishes: [],
      };
      const colsSql = kCount === 1 ? "k INT, id INT" : "k0 INT, k1 INT, id INT";
      await pg.exec(
        `DROP TABLE IF EXISTS mb, mp; CREATE TABLE mb (${colsSql}); CREATE TABLE mp (${colsSql});`,
      );
      const lit = (v: Value) => (v === null ? "NULL" : String(v));
      if (buildRows.length > 0)
        await pg.exec(
          `INSERT INTO mb VALUES ${buildRows.map((r) => `(${r.map(lit).join(",")})`).join(",")}`,
        );
      await pg.exec(
        `INSERT INTO mp VALUES ${probeRows.map((r) => `(${r.map(lit).join(",")})`).join(",")}`,
      );
      const inSql =
        kCount === 1
          ? "SELECT id, k IN (SELECT k FROM mb) FROM mp"
          : "SELECT id, (k0, k1) IN (SELECT k0, k1 FROM mb) FROM mp";
      const expected = (await pg.query(inSql, [], { rowMode: "array" } as never))
        .rows as unknown as Row[];
      for (const tight of [false, true]) {
        const res = await runJoin(
          spec,
          buildRows,
          probeRows,
          tight ? { cap: "tight", slack: 0, batchRows: 2 } : { batchRows: 3 },
        );
        const got = res.rows.map((r): Row => [r[kCount] ?? null, r[kCount + 1] ?? null]);
        expect(canonical(got), `${sc.name} tight=${String(tight)}`).toEqual(canonical(expected));
        expect(res.governor.usedBytes).toBe(0);
      }
    }
  }, 60_000);

  it("countOnly direct multiplicity inner join and correlated mark join with NULLs match PGlite", async () => {
    // 1. Key-only duplicate-key inner join (countOnly direct multiplicity path) with NULLs & >2048 pairs.
    const bRows: Row[] = [];
    for (let i = 0; i < 600; i++) bRows.push([i % 100, i]);
    bRows.push([null, 999], [null, 1000]);
    const pRows: Row[] = [];
    for (let i = 0; i < 500; i++) pRows.push([i % 120, i * 3]);
    pRows.push([null, 777]);

    await pg.exec(
      "DROP TABLE IF EXISTS mc_b, mc_p; CREATE TABLE mc_b (k INT, payload INT); CREATE TABLE mc_p (k INT, v INT);",
    );
    const lit = (v: Value) => (v === null ? "NULL" : String(v));
    await pg.exec(
      `INSERT INTO mc_b VALUES ${bRows.map((r) => `(${r.map(lit).join(",")})`).join(",")}`,
    );
    await pg.exec(
      `INSERT INTO mc_p VALUES ${pRows.map((r) => `(${r.map(lit).join(",")})`).join(",")}`,
    );
    const expectedMul = (
      await pg.query("SELECT p.v, b.k FROM mc_p p JOIN mc_b b ON p.k = b.k", [], {
        rowMode: "array",
      } as never)
    ).rows as unknown as Row[];

    const mulSpec: HashJoinSpec = {
      kind: "inner",
      probeTypes: [INT, INT],
      buildTypes: [INT, INT],
      probeKeys: [0],
      buildKeys: [0],
      nullSafe: [false],
      residual: null,
      publishes: [],
      unusedBuild: [1],
      unusedProbe: [0],
    };
    for (const tight of [false, true]) {
      const res = await runJoin(
        mulSpec,
        bRows,
        pRows,
        tight ? { cap: "tight", slack: 0, batchRows: 128 } : { batchRows: 256 },
      );
      const got = res.rows.map((r): Row => [r[1] ?? null, r[2] ?? null]);
      expect(canonical(got), `multiplicity tight=${String(tight)}`).toEqual(canonical(expectedMul));
      expect(res.governor.usedBytes).toBe(0);
    }

    // 2. Correlated mark join (correlated=1, 1 tested key) with NULLs in correlated & tested keys.
    const cbRows: Row[] = [
      [1, 10],
      [1, 20],
      [2, 30],
      [null, 40],
    ];
    const cpRows: Row[] = [
      [1, 10, 1],
      [1, 99, 2],
      [1, null, 3],
      [2, null, 4],
      [3, null, 5],
      [null, 40, 6],
      [null, null, 7],
    ];
    await pg.exec(
      "DROP TABLE IF EXISTS cm_b, cm_p; CREATE TABLE cm_b (g INT, t INT); CREATE TABLE cm_p (g INT, t INT, id INT);",
    );
    await pg.exec(
      `INSERT INTO cm_b VALUES ${cbRows.map((r) => `(${r.map(lit).join(",")})`).join(",")}`,
    );
    await pg.exec(
      `INSERT INTO cm_p VALUES ${cpRows.map((r) => `(${r.map(lit).join(",")})`).join(",")}`,
    );
    const expectedCorr = (
      await pg.query("SELECT id, t IN (SELECT b.t FROM cm_b b WHERE b.g = p.g) FROM cm_p p", [], {
        rowMode: "array",
      } as never)
    ).rows as unknown as Row[];
    const corrSpec: HashJoinSpec = {
      kind: "mark",
      probeTypes: [INT, INT, INT],
      buildTypes: [INT, INT],
      probeKeys: [0, 1],
      buildKeys: [0, 1],
      nullSafe: [false, false],
      correlated: 1,
      residual: null,
      publishes: [],
    };
    const corrRes = await runJoin(corrSpec, cbRows, cpRows, { batchRows: 4 });
    const gotCorr = corrRes.rows.map((r): Row => [r[2] ?? null, r[3] ?? null]);
    expect(canonical(gotCorr)).toEqual(canonical(expectedCorr));
    expect(corrRes.governor.usedBytes).toBe(0);
  }, 60_000);
});

describe("spilled hash join pressure paths vs PostgreSQL", () => {
  const spillReach = createReach("join spill pressure", JOIN_SPILL_PRESSURE_REACH);
  const SPILL_SEEDS = seedsFor("next-join-spill-pressure", [0x5110, 0x5111]);

  afterAll(() => {
    spillReach.assertReached();
  });

  /** Loads `(k int, pad text)` tables into PGlite using multi-row VALUES batches. */
  async function loadPair(build: readonly Row[], probe: readonly Row[]): Promise<void> {
    await pg.exec(
      "DROP TABLE IF EXISTS sp_b, sp_p; CREATE TABLE sp_b (k INT, pad TEXT); CREATE TABLE sp_p (k INT, pad TEXT);",
    );
    const fmt = (r: Row) =>
      `(${r[0] === null ? "NULL" : String(r[0])}, ${r[1] === null ? "NULL" : `'${String(r[1]).replace(/'/g, "''")}'`})`;
    for (let i = 0; i < build.length; i += 500) {
      const chunk = build.slice(i, i + 500);
      await pg.exec(`INSERT INTO sp_b VALUES ${chunk.map(fmt).join(",")}`);
    }
    for (let i = 0; i < probe.length; i += 500) {
      const chunk = probe.slice(i, i + 500);
      await pg.exec(`INSERT INTO sp_p VALUES ${chunk.map(fmt).join(",")}`);
    }
  }

  function pairSql(kind: HashJoinKind): string {
    switch (kind) {
      case "inner":
        return "SELECT p.k, p.pad, b.k, b.pad FROM sp_p p JOIN sp_b b ON p.k = b.k";
      case "left":
        return "SELECT p.k, p.pad, b.k, b.pad FROM sp_p p LEFT JOIN sp_b b ON p.k = b.k";
      case "right":
        return "SELECT p.k, p.pad, b.k, b.pad FROM sp_p p RIGHT JOIN sp_b b ON p.k = b.k";
      case "full":
        return "SELECT p.k, p.pad, b.k, b.pad FROM sp_p p FULL JOIN sp_b b ON p.k = b.k";
      case "semi":
        return "SELECT p.k, p.pad FROM sp_p p WHERE EXISTS (SELECT 1 FROM sp_b b WHERE p.k = b.k)";
      case "anti":
        return "SELECT p.k, p.pad FROM sp_p p WHERE NOT EXISTS (SELECT 1 FROM sp_b b WHERE p.k = b.k)";
      default:
        throw new Error(kind);
    }
  }

  for (const seed of SPILL_SEEDS)
    it(`covers multi-level spill, single-key chunking, spilled NULLs, swapped build, zero-growth and cancel (seed ${String(seed)})`, async () => {
      spillReach.beginHistory();
      const rnd = mulberry32(seed);
      const types = [INT, TEXT];
      const makeSpec = (kind: HashJoinKind, compact: boolean): HashJoinSpec => ({
        compact,
        kind,
        probeTypes: types,
        buildTypes: types,
        probeKeys: [0],
        buildKeys: [0],
        nullSafe: [false],
        residual: null,
        publishes: [],
      });

      // 1. Multi-level spill (maxLevel >= 2): many distinct keys in level-0 partition 0 on BOTH
      //    sides (so build cannot swap into memory and must recurse with independent hash bits),
      //    plus cold keys in other partitions.
      const hot: number[] = [];
      const cold: number[] = [];
      for (let k = 1; hot.length < 4000 || cold.length < 400; k++) {
        const part = levelHash(fmix32((k ^ HASH_SEED) >>> 0), 0) >>> 28;
        if (part === 0 && hot.length < 4000) hot.push(k);
        else if (part !== 0 && cold.length < 400) cold.push(k);
      }
      const multiBuild: Row[] = [
        ...hot.map((k, i): Row => [k, `b${String(i)}-${"a".repeat(320)}`]),
        ...cold.map((k, i): Row => [k, `bc${String(i)}`]),
      ];
      const multiProbe: Row[] = [
        ...hot.map((k, i): Row => [k, `p${String(i)}-${"b".repeat(320)}`]),
        ...cold.filter((_, i) => i % 2 === 0).map((k, i): Row => [k, `pc${String(i)}`]),
      ];
      await loadPair(multiBuild, multiProbe);
      for (const kind of ["inner", "left", "right", "full", "semi", "anti"] as const) {
        const expected = await postgres(pairSql(kind));
        for (const compact of [false, true]) {
          const res = await runJoin(makeSpec(kind, compact), multiBuild, multiProbe, {
            cap: "tight",
            slack: 0,
            direct: false,
          });
          expect(canonical(res.rows), `multi-level ${kind}`).toEqual(canonical(expected));
          expect(res.governor.usedBytes).toBe(0);
          expect(res.spill.bytesInUse).toBe(0);
          if ((res.join.profile.maxLevel ?? 0) >= 2) spillReach.reach("more than one spill level");
          const { spilledBytes, peakHeldBytes } = res.join.profile;
          if (spilledBytes > 0 && peakHeldBytes <= hashJoinMinimumBytes(makeSpec(kind, compact)))
            spillReach.reach("zero-growth spill");
        }
      }

      // 2. Swapped build side: large build partition paired with much smaller probe partition.
      const smallProbe: Row[] = [
        ...hot.filter((_, i) => i % 10 === 0).map((k, i): Row => [k, `s${String(i)}`]),
        [null, "np"],
      ];
      await loadPair(multiBuild, smallProbe);
      for (const kind of ["inner", "left", "right", "full"] as const) {
        const expected = await postgres(pairSql(kind));
        for (const compact of [false, true]) {
          const res = await runJoin(makeSpec(kind, compact), multiBuild, smallProbe, {
            cap: "tight",
            slack: 64 * 1024,
            direct: false,
          });
          expect(canonical(res.rows), `swapped ${kind}`).toEqual(canonical(expected));
          expect(res.governor.usedBytes).toBe(0);
          expect(res.spill.bytesInUse).toBe(0);
          if ((res.join.profile.swappedPartitions ?? 0) > 0) spillReach.reach("build side swapped");
        }
      }

      // 3. Single-key skewed partition (sameHash === 1) + spilled NULL keys (nullBuild):
      //    chunked directly without wasting an extra repartition level.
      const skewKey = hot[Math.floor(rnd() * 50)] ?? 1;
      const skewBuild: Row[] = [
        ...Array.from({ length: 3200 }, (_, i): Row => [
          skewKey,
          `h${String(i)}-${"s".repeat(420)}`,
        ]),
        ...Array.from({ length: 300 }, (_, i): Row => [null, `nb${String(i)}-${"n".repeat(40)}`]),
        ...cold.slice(0, 60).map((k, i): Row => [k, `c${String(i)}`]),
      ];
      const skewProbe: Row[] = [
        [skewKey, "hit0"],
        [skewKey, "hit1"],
        [null, "np0"],
        [null, "np1"],
        [cold[0] ?? 2, "c0"],
        [999_999, "miss"],
      ];
      await loadPair(skewBuild, skewProbe);
      for (const kind of ["inner", "left", "right", "full", "semi", "anti"] as const) {
        const expected = await postgres(pairSql(kind));
        for (const compact of [false, true]) {
          const res = await runJoin(makeSpec(kind, compact), skewBuild, skewProbe, {
            cap: "tight",
            slack: 0,
            direct: false,
          });
          expect(canonical(res.rows), `skew+null ${kind}`).toEqual(canonical(expected));
          expect(res.governor.usedBytes).toBe(0);
          expect(res.spill.bytesInUse).toBe(0);
          if (res.join.profile.chunkPasses > 0 && (res.join.profile.maxLevel ?? 0) <= 1) {
            spillReach.reach("chunked single-key partitions");
          }
          if ((kind === "right" || kind === "full") && res.join.profile.spilledBytes > 0) {
            spillReach.reach("NULL keys spilled");
          }
        }
      }

      // 4. Cancelled spill releases every memory and spill byte cleanly.
      for (const compact of [false, true]) {
        const cancelSpec = makeSpec("full", compact);
        const min = hashJoinMinimumBytes(cancelSpec);
        const cap = Math.max(min + (1 << 20), Math.ceil((min * 8) / 7) + 1);
        const governor = new Governor(cap);
        const spill = new MemorySpillService();
        const controller = new AbortController();
        const grant = await governor.admit({ label: "join", minimumBytes: min, spillable: true });
        const join = new HashJoin(cancelSpec, {
          grant,
          spill,
          queryId: 99,
          direct: false,
          signal: controller.signal,
        });
        await drive(new ArraySource(batchesOf(types, multiBuild)), join.build);
        const sink = new CollectSink(1);
        const origPush = sink.push.bind(sink);
        let seenBatches = 0;
        sink.push = (batch) => {
          if (++seenBatches >= 2) controller.abort(new Error("cancel-spill-test"));
          return origPush(batch);
        };
        await expect(
          drive(new ArraySource(batchesOf(types, multiProbe)), join.probe(sink)),
        ).rejects.toThrow("cancel-spill-test");
        await join.closed;
        expect(governor.usedBytes).toBe(0);
        expect(spill.bytesInUse).toBe(0);
        spillReach.reach("cancelled spill");
      }

      // 5. Generated wide RIGHT / FULL / LEFT output under blocked governor growth:
      //    exercises pair output, unmatched build, and swap retry loops with wide multi-column
      //    rows, asserting exact PostgreSQL parity and zero pool.used before pool.close().
      {
        const wideTypes = [TEXT, INT, TEXT];
        const origGrow = (Governor.prototype as unknown as { grow: (...a: unknown[]) => boolean })
          .grow;
        // eslint-disable-next-line @typescript-eslint/unbound-method -- restored in finally
        const origPoolClose = Pool.prototype.close;
        for (const kind of ["right", "full", "left"] as const) {
          const kw = kind === "right" ? 36_000 : 28_000;
          const bw = kind === "full" ? 36_000 : 32_000;
          const pw = kind === "left" ? 32_000 : 24_000;
          const bn = 26;
          const pn = 16;
          const nk = kind === "right" ? 24 : 8;
          const keyOf = (idx: number) => `k${String(idx % nk)}-${"q".repeat(kw)}`;
          const wideBuild: Row[] = Array.from({ length: bn }, (_, i) => [
            keyOf(i),
            i,
            `b${String(i)}${"x".repeat(i % 5 === 0 ? bw * 2 : bw)}`,
          ]);
          const wideProbe: Row[] = Array.from({ length: pn }, (_, i) => [
            keyOf(i + (kind === "right" ? 6 : 0)),
            i,
            `p${String(i)}${"y".repeat(pw)}`,
          ]);
          const wideSpec: HashJoinSpec = {
            kind,
            probeTypes: wideTypes,
            buildTypes: wideTypes,
            probeKeys: [0],
            buildKeys: [0],
            nullSafe: [false],
            residual: null,
            publishes: [],
          };
          await pg.exec(
            "DROP TABLE IF EXISTS wp,wb; CREATE TABLE wp(k text,id int,v text); CREATE TABLE wb(k text,id int,v text)",
          );
          for (const r of wideProbe)
            await pg.query("INSERT INTO wp VALUES ($1,$2,$3)", [r[0], r[1], r[2]]);
          for (const r of wideBuild)
            await pg.query("INSERT INTO wb VALUES ($1,$2,$3)", [r[0], r[1], r[2]]);
          const pgSql =
            kind === "right"
              ? "SELECT wp.id, wb.id, length(wp.v), length(wb.v) FROM wp RIGHT JOIN wb ON wp.k = wb.k"
              : kind === "full"
                ? "SELECT wp.id, wb.id, length(wp.v), length(wb.v) FROM wp FULL JOIN wb ON wp.k = wb.k"
                : "SELECT wp.id, wb.id, length(wp.v), length(wb.v) FROM wp LEFT JOIN wb ON wp.k = wb.k";
          const expected = await postgres(pgSql);
          for (const compact of [false, true]) {
            const min = hashJoinMinimumBytes({ ...wideSpec, compact });
            const cap = Math.max(min + (1 << 20), Math.ceil((min * 8) / 7) + 1);
            const governor = new Governor(cap);
            const spill = new MemorySpillService();
            const grant = await governor.admit({
              label: `wide-${kind}`,
              minimumBytes: min,
              spillable: true,
            });
            let poolUsedBeforeClose = -1;
            Pool.prototype.close = function (this: Pool) {
              poolUsedBeforeClose = this.used;
              return origPoolClose.call(this);
            };
            (Governor.prototype as unknown as { grow: (...a: unknown[]) => boolean }).grow = () =>
              false;
            const sink = new CollectSink();
            const join = new HashJoin(
              { ...wideSpec, compact },
              { grant, spill, queryId: 100, direct: false },
            );
            try {
              await drive(
                new ArraySource(batchesOf(wideTypes, wideBuild, { batchRows: 16 })),
                join.build,
              );
              await drive(
                new ArraySource(batchesOf(wideTypes, wideProbe, { batchRows: 16 })),
                join.probe(sink),
              );
              const got = sink.rows.map((r) => [
                r[1] ?? null,
                r[4] ?? null,
                typeof r[2] === "string" ? r[2].length : null,
                typeof r[5] === "string" ? r[5].length : null,
              ]);
              expect(canonical(got), `wide blocked-growth ${kind}`).toEqual(canonical(expected));
              expect(join.profile.spilledBytes).toBeGreaterThan(0);
            } finally {
              (Governor.prototype as unknown as { grow: (...a: unknown[]) => boolean }).grow =
                origGrow;
              await join.closed;
              Pool.prototype.close = origPoolClose;
              grant.close();
            }
            expect(poolUsedBeforeClose, `pool.used before close (${kind})`).toBe(0);
            expect(governor.usedBytes).toBe(0);
            expect(spill.bytesInUse).toBe(0);
            spillReach.reach("pool empty before close");
            if (kind === "right") spillReach.reach("wide right unmatched blocked growth");
            if (kind === "full") spillReach.reach("wide full output blocked growth");
            if (kind === "left") spillReach.reach("wide left output blocked growth");
          }
        }
      }
    }, 180_000);
});
