/**
 * Wide sorted list parity against PostgreSQL (PGlite): deferred direct-wide JSON projections
 * above Sort, wide >16-column columnar sorts (varying-scale decimal across safe/int64/int128
 * tiers, uuid, wide int64 interval, and TIER_WIDE fallback), exact microsecond timestamps,
 * CASE varlen NULL preservation, exact result frame packing under tight caps, cursors, and
 * live updates across `recent`, `stored`, and `mixed` table states.
 *
 * Law (PostgreSQL 18.3):
 * - ORDER BY direction, NULLS FIRST/LAST, LIMIT/OFFSET, FETCH WITH TIES, DISTINCT, and window
 *   functions match PostgreSQL; tie groups match as multisets when no tiebreaker is specified.
 * - JSON_OBJECT / CASE-wrapped JSON_OBJECT preserve exact key order, numeric/decimal text,
 *   escaped strings, and multi-byte UTF-8 / emoji text.
 * - Any expression that may error (arithmetic, casts, computed/nullable JSON keys) and any
 *   volatile or stable statement-clock expression stays below Sort: every row PostgreSQL
 *   evaluates still errors in MinnowDB even under LIMIT/OFFSET.
 * - Newly-carried wide inputs not written directly into JSON on every row (e.g. inside IS NULL
 *   or CASE) stay below Sort; wide inputs already carried by Sort remain eligible.
 * - Microsecond timestamps, unconstrained NUMERIC display scales, and >2^53 µs intervals
 *   preserve exact PostgreSQL values without truncation or loss of high words.
 *
 * Limits: tests up to 160 rows per table in-process with PGlite (no multi-tab browser OPFS or
 * disk-spill soak); large-table throughput and neighbour benchmarks are measured separately.
 */
import { PGlite, types } from "@electric-sql/pglite";
import { afterAll, beforeAll, expect, it, vi } from "vitest";
import { createReach, WIDE_LIST_DEFERRED_SORT_REACH } from "../../testing/reach.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import { heavyTestTimeout } from "./heavy-test-timeout.js";
import { publicOwner } from "./public-owner.test.fixture.js";
import type { StorageCore } from "./storage-core.js";

vi.setConfig({ testTimeout: heavyTestTimeout(180_000) });

const PG_PARSERS = {
  [types.JSON]: (v: string) => v,
  [types.NUMERIC]: (v: string) => v,
  [types.INT8]: (v: string) => BigInt(v),
  [types.TIMESTAMPTZ]: (v: string) => v,
  [types.INTERVAL]: (v: string) => v,
};

type TableState = "recent" | "stored" | "mixed";

const NOOP_BUDGET = { allocate: () => true, free: () => undefined };

function segmentsOf(core: StorageCore, name: string) {
  const { path } = core.harness;
  const def = path.catalog.tableByName(name);
  if (def === undefined) throw new Error(`no table ${name}`);
  const pin = path.pin();
  try {
    const table = pin.table(def.id, { budget: NOOP_BUDGET });
    let storedRows = 0;
    let recentRows = 0;
    for (const segment of table.segments) {
      if (segment.kind === "group") storedRows += segment.rowCount;
      else recentRows += segment.rowCount;
    }
    return { storedRows, recentRows };
  } finally {
    pin.release();
  }
}

function expectTableState(core: StorageCore, state: TableState, tables: readonly string[]) {
  for (const name of tables) {
    const seg = segmentsOf(core, name);
    const ok =
      state === "stored"
        ? seg.recentRows === 0 && seg.storedRows > 0
        : state === "recent"
          ? seg.storedRows === 0 && seg.recentRows > 0
          : seg.storedRows > 0 && seg.recentRows > 0;
    if (!ok) {
      throw new Error(`table ${name} is not ${state}: ${JSON.stringify(seg)}`);
    }
  }
}

/** Normalize PG `YYYY-MM-DD HH:MM:SS(.u)?+00` to ISO preserving all 6 microsecond digits. */
const PG_TS_RE = /^(\d{4}-\d{2}-\d{2}) (\d{2}:\d{2}:\d{2})(?:\.(\d+))?\+00$/u;

function normVal(v: unknown): unknown {
  if (v === null || v === undefined) return null;
  if (typeof v === "string") {
    const m = PG_TS_RE.exec(v);
    if (m?.[1] !== undefined && m[2] !== undefined)
      return `${m[1]}T${m[2]}.${(m[3] ?? "").padEnd(6, "0")}Z`;
    return v;
  }
  if (typeof v === "bigint") return v.toString();
  if (typeof v === "object") return JSON.stringify(v);
  return v;
}

function normRow(row: Record<string, unknown>): Record<string, unknown> {
  const out: Record<string, unknown> = {};
  for (const key of Object.keys(row).sort()) {
    out[key] = normVal(row[key]);
  }
  return out;
}

/** Compare ordered rows strictly, or by tie-groups on `keyCol` when no deterministic tiebreaker. */
function expectRowsMatch(
  actual: ReadonlyArray<Record<string, unknown>>,
  expected: ReadonlyArray<Record<string, unknown>>,
  label: string,
  tieKey?: string,
) {
  expect(actual.length, `${label}: row count`).toBe(expected.length);
  if (tieKey === undefined) {
    expect(actual.map(normRow), label).toEqual(expected.map(normRow));
    return;
  }
  const aNorm = actual.map(normRow);
  const eNorm = expected.map(normRow);
  let i = 0;
  while (i < eNorm.length) {
    const key = eNorm[i]?.[tieKey];
    let j = i + 1;
    while (j < eNorm.length && Object.is(eNorm[j]?.[tieKey], key)) j++;
    const aSlice = aNorm.slice(i, j);
    const eSlice = eNorm.slice(i, j);
    for (const row of aSlice) {
      expect(row[tieKey], `${label}: key at ${String(i)}`).toEqual(key);
    }
    expect(
      aSlice.map((r) => JSON.stringify(r)).sort(),
      `${label}: tie group [${String(i)}..${String(j)})`,
    ).toEqual(eSlice.map((r) => JSON.stringify(r)).sort());
    i = j;
  }
}

function hasProjectAboveSort(planText: string): boolean {
  const lines = planText.split("\n");
  const projIdx = lines.findIndex((l) => l.includes("project "));
  const sortIdx = lines.findIndex((l) => l.includes("sort "));
  return sortIdx > -1 && projIdx > -1 && projIdx < sortIdx;
}

const reach = createReach("next-wide-list-pglite", WIDE_LIST_DEFERRED_SORT_REACH);
let pg: PGlite;

beforeAll(async () => {
  pg = new PGlite();
  await pg.waitReady;
  await pg.exec("SET TimeZone = 'UTC'");
}, 60_000);

afterAll(async () => {
  await pg.close();
  reach.assertReached();
});

const WORDS = [
  "North",
  "Ünion",
  "O'Hara",
  'quote"here',
  "back\\slash",
  "日本",
  "rocket😀",
  "10% off",
  " lead",
  "a\tb",
];

const MICRO_SAMPLES = [
  "123456",
  "000007",
  "987654",
  "050607",
  "001002",
  "654321",
  "000000",
  "000109",
];

function sqlText(s: string | null): string {
  if (s === null) return "NULL";
  return `'${s.replaceAll("'", "''")}'`;
}

function buildDataset(seed: number) {
  const rand = mulberry32(seed);
  const pick = <T>(arr: readonly T[]): T => arr[Math.floor(rand() * arr.length)] as T;
  const int = (n: number) => Math.floor(rand() * n);

  const dims = ["d1", "d2", "d3", "d4", "d5", "d6"] as const;
  const dimRows = new Map<
    string,
    Array<{ id: number; code: string | null; title: string | null }>
  >();
  for (const d of dims) {
    const count = d === "d1" ? 6 : 18;
    const rows: Array<{ id: number; code: string | null; title: string | null }> = [];
    for (let id = 1; id <= count; id++) {
      rows.push({
        id,
        code: rand() < 0.3 ? null : `${pick(WORDS)}-${String(id)}`,
        title: rand() < 0.3 ? null : `${pick(WORDS)} ${String(int(100))}`,
      });
    }
    dimRows.set(d, rows);
  }

  // Generate 160 main rows with deliberate ties on `at`, non-zero microseconds, pre-1970
  // negative fractional microseconds, varying decimal scales, wide int128 decimals, and
  // throwing/nullable edge columns for LIMIT-below-sort checks.
  const baseTime = Date.UTC(2026, 6, 1, 12, 0, 0);
  const entries: Array<{
    id: number;
    d1: number;
    d2: number | null;
    d3: number | null;
    d4: number | null;
    d5: number | null;
    d6: number | null;
    at: string | null;
    cancelled: boolean;
    day: string;
    weight: string | null;
    varDec: string | null;
    dec18: string | null;
    wideDec: string | null;
    worker: string | null;
    castTxt: string;
    optKey: string | null;
    tagUuid: string | null;
    noteJson: string | null;
    div: number;
    extra1: string | null;
    extra2: number | null;
    extra3: string | null;
    extra4: number | null;
    extra5: string | null;
    extra6: number | null;
    extra7: string | null;
    extra8: number | null;
  }> = [];

  for (let id = 1; id <= 160; id++) {
    let at: string | null;
    if (id % 19 === 0) {
      at = null;
    } else if (id === 3) {
      // Pre-1970 negative microsecond timestamp with non-zero all 6 fractional digits.
      at = "1969-12-31T23:59:59.987654Z";
    } else {
      const iso = new Date(baseTime - (int(20) * 3600 + int(3) * 60) * 1000).toISOString();
      const us = MICRO_SAMPLES[id % MICRO_SAMPLES.length] ?? "123456";
      at = `${iso.slice(0, 19)}.${us}Z`;
    }
    const hex = id.toString(16).padStart(12, "0");
    // Unconstrained NUMERIC with varying display scales (0..6) so taking scale from chunk[0] fails.
    const varScale = id % 7;
    const varDec =
      id % 11 === 0
        ? null
        : varScale === 0
          ? String(int(50000))
          : `${rand() < 0.2 ? "-" : ""}${String(int(50000))}.${String(1 + int(999999))
              .padStart(varScale, "0")
              .slice(0, varScale)}`;
    // Fixed-scale 64-bit NUMERIC(18,3) with >2^53 scaled coefficients (no NaN) to exercise
    // ColumnarSortOperator's int64 decimal gather upper/lower word copy.
    const dec18 =
      id % 17 === 0
        ? null
        : `${id % 2 === 0 ? "-" : ""}${String(123_456_789_012_000n + BigInt(id * 7919))}.${String(
            (id * 137) % 1000,
          ).padStart(3, "0")}`;
    // Unconstrained int128-tier NUMERIC with varying scales (1..5), plus row 18 >25 digits for
    // `wide_dec * wide_dec` TIER_WIDE promotion.
    const wideScale = 1 + (id % 5);
    const wideDec =
      id === 18
        ? "9999999999999999999999999.2500"
        : id % 13 === 0
          ? null
          : `${String(10000000000000000000n + BigInt(id * 7919))}.${String(1 + int(99999))
              .padStart(wideScale, "0")
              .slice(0, wideScale)}`;
    entries.push({
      id,
      d1: 1 + (id % 6),
      d2: rand() < 0.25 ? null : 1 + int(20),
      d3: rand() < 0.25 ? null : 1 + int(20),
      d4: rand() < 0.25 ? null : 1 + int(20),
      d5: rand() < 0.25 ? null : 1 + int(20),
      d6: rand() < 0.25 ? null : 1 + int(20),
      at,
      cancelled: id % 7 === 0,
      day: id % 5 === 0 ? "2026-12-20" : "2026-11-15",
      weight:
        rand() < 0.25
          ? null
          : `${rand() < 0.2 ? "-" : ""}${String(int(50000))}.${String(int(10000)).padStart(4, "0")}`,
      varDec,
      dec18,
      wideDec,
      worker: rand() < 0.3 ? null : pick(WORDS),
      // Row 5 (day = '2026-12-20', dropped by ORDER BY day DESC, id DESC LIMIT 3) has invalid
      // integer text and NULL JSON key; top-3 rows (140, 135, 130) are valid.
      castTxt: id === 5 ? "not_an_int" : String(id),
      optKey: id === 5 ? null : `k_${String(id)}`,
      tagUuid: rand() < 0.2 ? null : `00000000-0000-4000-8000-${hex}`,
      noteJson: rand() < 0.3 ? null : `{"k" : ${String(id)}, "s" : ${JSON.stringify(pick(WORDS))}}`,
      div: id === 5 ? 0 : 1 + (id % 5),
      extra1: rand() < 0.4 ? null : pick(WORDS),
      extra2: rand() < 0.4 ? null : int(1000),
      extra3: rand() < 0.4 ? null : pick(WORDS),
      extra4: rand() < 0.4 ? null : int(1000),
      extra5: rand() < 0.4 ? null : pick(WORDS),
      extra6: rand() < 0.4 ? null : int(1000),
      extra7: rand() < 0.4 ? null : pick(WORDS),
      extra8: rand() < 0.4 ? null : int(1000),
    });
  }

  return { dims, dimRows, entries };
}

async function waitForLiveReady(
  store: {
    getSnapshot(): {
      readonly status: string;
      readonly rows: readonly unknown[];
      readonly error?: unknown;
    };
  },
  minLength?: number,
): Promise<void> {
  for (let i = 0; i < 400; i++) {
    const snap = store.getSnapshot();
    if (snap.status === "error") {
      throw snap.error instanceof Error ? snap.error : new Error("live query error");
    }
    if (snap.status === "ready" && (minLength === undefined || snap.rows.length >= minLength))
      return;
    await new Promise((r) => setTimeout(r, 5));
  }
  throw new Error("live query did not settle");
}

for (const seed of seedsFor("next-wide-list-pglite", [0x5a71, 0x5a72, 0x5a73])) {
  it(`wide sorted list parity vs PGlite across recent/stored/mixed states (seed ${String(seed)})`, async () => {
    reach.beginHistory();
    const { dims, dimRows, entries } = buildDataset(seed);
    const schemaName = `wl_${String(seed >>> 0)}`;

    // Create fresh isolated schema in PGlite for this seed
    await pg.exec(
      `DROP SCHEMA IF EXISTS ${schemaName} CASCADE; CREATE SCHEMA ${schemaName}; SET search_path TO ${schemaName};`,
    );

    // Open MinnowDB owner at 32 MiB cap to verify tight-cap execution simultaneously
    const owner = await publicOwner({ capBytes: 32 << 20 });
    const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });

    try {
      const ddl: string[] = [
        ...dims.map((d) => `CREATE TABLE ${d} (id INTEGER PRIMARY KEY, code TEXT, title TEXT)`),
        `CREATE TABLE entry (
          id INTEGER PRIMARY KEY,
          d1 INTEGER NOT NULL,
          d2 INTEGER,
          d3 INTEGER,
          d4 INTEGER,
          d5 INTEGER,
          d6 INTEGER,
          at TIMESTAMPTZ,
          cancelled BOOLEAN NOT NULL,
          day TEXT NOT NULL,
          weight NUMERIC(12, 4),
          var_dec NUMERIC,
          dec18 NUMERIC(18, 3),
          wide_dec NUMERIC,
          worker TEXT,
          cast_txt TEXT NOT NULL,
          opt_key TEXT,
          tag_uuid UUID,
          note_json JSON,
          div INTEGER NOT NULL,
          extra1 TEXT,
          extra2 INTEGER,
          extra3 TEXT,
          extra4 INTEGER,
          extra5 TEXT,
          extra6 INTEGER,
          extra7 TEXT,
          extra8 INTEGER
        )`,
      ];
      for (const stmt of ddl) {
        await pg.exec(stmt);
        await db.execute(stmt);
      }

      // Insert initial dataset (rows 1..140; leave 141..160 for mixed state)
      const insertDim = async (
        d: string,
        rows: ReadonlyArray<{ id: number; code: string | null; title: string | null }>,
      ) => {
        if (rows.length === 0) return;
        const vals = rows
          .map((r) => `(${String(r.id)}, ${sqlText(r.code)}, ${sqlText(r.title)})`)
          .join(", ");
        const sql = `INSERT INTO ${d} (id, code, title) VALUES ${vals}`;
        await pg.exec(sql);
        await db.execute(sql);
      };
      const insertEntries = async (rows: typeof entries) => {
        if (rows.length === 0) return;
        const vals = rows
          .map(
            (e) =>
              `(${String(e.id)}, ${String(e.d1)}, ${e.d2 === null ? "NULL" : String(e.d2)}, ${e.d3 === null ? "NULL" : String(e.d3)}, ${e.d4 === null ? "NULL" : String(e.d4)}, ${e.d5 === null ? "NULL" : String(e.d5)}, ${e.d6 === null ? "NULL" : String(e.d6)}, ${e.at === null ? "NULL" : `'${e.at}'::timestamptz`}, ${e.cancelled ? "true" : "false"}, ${sqlText(e.day)}, ${e.weight ?? "NULL"}, ${e.varDec ?? "NULL"}, ${e.dec18 ?? "NULL"}, ${e.wideDec ?? "NULL"}, ${sqlText(e.worker)}, ${sqlText(e.castTxt)}, ${sqlText(e.optKey)}, ${e.tagUuid === null ? "NULL" : `'${e.tagUuid}'::uuid`}, ${e.noteJson === null ? "NULL" : `${sqlText(e.noteJson)}::json`}, ${String(e.div)}, ${sqlText(e.extra1)}, ${e.extra2 === null ? "NULL" : String(e.extra2)}, ${sqlText(e.extra3)}, ${e.extra4 === null ? "NULL" : String(e.extra4)}, ${sqlText(e.extra5)}, ${e.extra6 === null ? "NULL" : String(e.extra6)}, ${sqlText(e.extra7)}, ${e.extra8 === null ? "NULL" : String(e.extra8)})`,
          )
          .join(", ");
        const sql = `INSERT INTO entry VALUES ${vals}`;
        await pg.exec(sql);
        await db.execute(sql);
      };

      for (const d of dims) {
        const rows = dimRows.get(d) ?? [];
        await insertDim(d, rows.slice(0, rows.length - 1));
      }
      await insertEntries(entries.slice(0, 140));

      const obj = (t: string) =>
        `JSON_OBJECT('z_title' VALUE ${t}.title, 'a_id' VALUE ${t}.id, 'code' VALUE ${t}.code)`;
      const maybe = (t: string) => `CASE WHEN ${t}.id IS NOT NULL THEN ${obj(t)} END AS ${t}_json`;

      const wideListSql = `
        SELECT
          entry.id, entry.at, entry.weight, entry.worker, entry.tag_uuid,
          CASE WHEN entry.id % 2 = 0 THEN entry.worker END AS even_worker,
          ${obj("d1")} AS d1_json,
          ${maybe("d2")},
          ${maybe("d3")},
          ${maybe("d4")},
          ${maybe("d5")},
          ${maybe("d6")},
          JSON_OBJECT('w' VALUE entry.weight, 'worker' VALUE entry.worker, 'id' VALUE entry.id) AS entry_json
        FROM entry
        INNER JOIN d1 ON d1.id = entry.d1
        LEFT JOIN d2 ON d2.id = entry.d2
        LEFT JOIN d3 ON d3.id = entry.d3
        LEFT JOIN d4 ON d4.id = entry.d4
        LEFT JOIN d5 ON d5.id = entry.d5
        LEFT JOIN d6 ON d6.id = entry.d6
        WHERE 1 = 1 AND entry.cancelled = false AND entry.day < '2026-12-02'
        ORDER BY entry.at DESC NULLS LAST, entry.id ASC
      `;

      // Direct unconditional JSON_OBJECT expressions (d1_json, entry_json) defer above Sort.
      expect(hasProjectAboveSort((await db.explain(wideListSql)).text)).toBe(true);
      reach.reach("deferred JSON projection above sort");

      // Non-direct wide inputs (inside IS NOT NULL or CASE) MUST NOT defer above Sort.
      const nonDirectIsNullSql = `
        SELECT entry.id, entry.at, json_build_object('has', entry.worker IS NOT NULL) AS j
        FROM entry
        ORDER BY entry.at DESC NULLS LAST, entry.id ASC
      `;
      expect(hasProjectAboveSort((await db.explain(nonDirectIsNullSql)).text)).toBe(false);
      const nonDirectCaseSql = `
        SELECT entry.id, entry.at,
          CASE WHEN entry.cancelled THEN json_build_object('a', entry.worker)
               ELSE json_build_object('b', entry.extra1) END AS j
        FROM entry
        ORDER BY entry.at DESC NULLS LAST, entry.id ASC
      `;
      expect(hasProjectAboveSort((await db.explain(nonDirectCaseSql)).text)).toBe(false);
      reach.reach("non-direct wide input stays below sort");

      // A wide input already carried by Sort (pass-through in SELECT) may defer above Sort.
      const carriedWideSql = `
        SELECT entry.id, entry.at, entry.worker, json_build_object('has', entry.worker IS NOT NULL) AS j
        FROM entry
        ORDER BY entry.at DESC NULLS LAST, entry.id ASC
      `;
      expect(hasProjectAboveSort((await db.explain(carriedWideSql)).text)).toBe(true);
      reach.reach("carried wide input defers above sort");

      // Columnar sort (14 <= 16 columns, no json/TIER_WIDE payload so ColumnarSortOperator runs):
      // carries fixed-scale weight, varying-scale var_dec (safe), large 64-bit dec18
      // (NUMERIC(18,3) > 2^53 -> TIER_INT64 in stored state), varying-scale int128 wide_dec,
      // uuid, and wide int64 (>2^53 µs) interval; verified verbatim against PGlite in every state.
      const wideColumnarSql = `
        SELECT
          entry.id, entry.at, entry.weight, entry.var_dec, entry.dec18, entry.wide_dec,
          entry.tag_uuid,
          INTERVAL '3000000 hours' + (entry.id * INTERVAL '1 second') AS big_iv,
          entry.worker, entry.day, entry.cancelled, entry.extra1,
          d1.code AS d1_code, d1.title AS d1_title
        FROM entry
        INNER JOIN d1 ON d1.id = entry.d1
        ORDER BY entry.at DESC NULLS LAST, entry.id ASC
      `;

      const allTables = ["entry", ...dims];
      const pgQuery = async (sql: string) =>
        (await pg.query<Record<string, unknown>>(sql, [], { parsers: PG_PARSERS })).rows;
      const runParity = async (sql: string, label: string, tieKey?: string) => {
        const expected = await pgQuery(sql);
        const actual = (await db.query(sql)).rows();
        expectRowsMatch(actual, expected, label, tieKey);
        return actual;
      };

      const checkStateQueries = async (state: TableState) => {
        expectTableState(owner.core, state, allTables);
        reach.reach(`state: ${state}`);

        // 1. Main wide-list query (exact JSON text, key order, UTF-8, microsecond timestamps,
        //    and CASE NULL + non-NULL branches including direct varlen CASE shortcut).
        const mainRows = await runParity(wideListSql, `${state}: wideList`);
        expect(mainRows.some((r) => r.d2_json === null)).toBe(true);
        expect(mainRows.some((r) => r.d2_json !== null)).toBe(true);
        expect(mainRows.some((r) => r.even_worker === null)).toBe(true);
        expect(mainRows.some((r) => r.even_worker !== null)).toBe(true);
        expect(mainRows.some((r) => typeof r.at === "string" && r.at.endsWith(".987654Z"))).toBe(
          true,
        );
        reach.reach("microsecond timestamp parity");
        reach.reach("JSON key order, numbers and UTF-8");
        reach.reach("CASE NULL and non-NULL varlen branch");
        reach.reach("32 MiB cap wide result");

        // 2. Non-direct and carried wide JSON queries match PGlite
        await runParity(nonDirectIsNullSql, `${state}: nonDirectIsNull`);
        await runParity(nonDirectCaseSql, `${state}: nonDirectCase`);
        await runParity(carriedWideSql, `${state}: carriedWide`);

        // 3. Columnar sort (14 <= 16 cols) across all states: exercises safe, int64 (stored
        //    NUMERIC(18,3) > 2^53), and int128 decimal gather, uuid, and wide int64 interval.
        await runParity(wideColumnarSql, `${state}: columnar sort with decimal/uuid/interval`);
        reach.reach(
          "columnar sort with varying-scale decimal, int64 decimal, uuid, and wide int64 interval",
        );

        // 4. Ties + NULLS FIRST / NULLS LAST without tiebreaker
        const tiesFirst = wideListSql.replace(
          "ORDER BY entry.at DESC NULLS LAST, entry.id ASC",
          "ORDER BY entry.at ASC NULLS FIRST",
        );
        await runParity(tiesFirst, `${state}: ties NULLS FIRST`, "at");
        const tiesLast = wideListSql.replace(
          "ORDER BY entry.at DESC NULLS LAST, entry.id ASC",
          "ORDER BY entry.at DESC NULLS LAST",
        );
        await runParity(tiesLast, `${state}: ties NULLS LAST`, "at");
        reach.reach("order ties and NULLS FIRST/LAST");
      };

      // === STATE 1: RECENT ===
      await checkStateQueries("recent");

      // === EXTRA CORRECTNESS SHAPES ===
      await runParity(`${wideListSql} LIMIT 25 OFFSET 10`, "LIMIT + OFFSET");
      reach.reach("LIMIT and OFFSET");

      const withTiesSql = `
        SELECT entry.id, entry.at, ${obj("d1")} AS d1_json
        FROM entry INNER JOIN d1 ON d1.id = entry.d1
        WHERE entry.cancelled = false
        ORDER BY entry.at DESC NULLS LAST
        FETCH FIRST 12 ROWS WITH TIES
      `;
      await runParity(withTiesSql, "FETCH WITH TIES", "at");
      reach.reach("FETCH WITH TIES");

      const distinctSql = `
        SELECT DISTINCT entry.d1, (CASE WHEN d2.id IS NOT NULL THEN ${obj("d2")} END)::text COLLATE "C" AS d2_txt
        FROM entry LEFT JOIN d2 ON d2.id = entry.d2
        ORDER BY entry.d1 ASC, d2_txt ASC NULLS LAST
      `;
      await runParity(distinctSql, "DISTINCT");
      reach.reach("DISTINCT");

      const windowSql = `
        SELECT
          entry.id,
          entry.d1,
          ROW_NUMBER() OVER (PARTITION BY entry.d1 ORDER BY entry.at DESC NULLS LAST, entry.id ASC)::int AS rn,
          ${maybe("d2")}
        FROM entry LEFT JOIN d2 ON d2.id = entry.d2
        WHERE entry.cancelled = false
        ORDER BY entry.d1 ASC, rn ASC
      `;
      await runParity(windowSql, "window function");
      reach.reach("window function");

      // 1. Throwing arithmetic inside JSON_OBJECT MUST stay below Sort LIMIT and error like PG.
      const throwingArithSql = `
        SELECT entry.id, JSON_OBJECT('q' VALUE 100 / entry.div, 'w' VALUE entry.worker) AS bad_json
        FROM entry
        ORDER BY entry.day DESC, entry.id DESC
        LIMIT 3
      `;
      await expect(pg.query(throwingArithSql)).rejects.toThrow();
      await expect(db.query(throwingArithSql).then((r) => r.rows())).rejects.toThrow();
      reach.reach("throwing arithmetic JSON stays below sort LIMIT");

      // 2. A cast that can raise inside JSON_OBJECT MUST stay below Sort LIMIT and error like PG.
      // Project `entry.cast_txt` so Sort carries it anyway and only the cast guard stops deferral.
      const throwingCastSql = `
        SELECT entry.id, entry.cast_txt, JSON_OBJECT('n' VALUE entry.cast_txt::integer, 'id' VALUE entry.id) AS bad_json
        FROM entry
        ORDER BY entry.day DESC, entry.id DESC
        LIMIT 3
      `;
      await expect(pg.query(throwingCastSql)).rejects.toThrow();
      await expect(db.query(throwingCastSql).then((r) => r.rows())).rejects.toThrow();
      reach.reach("throwing cast JSON stays below sort LIMIT");

      // 3. JSON with a computed/nullable key MUST stay below Sort LIMIT and error on NULL key like PG.
      // Project `entry.opt_key` so Sort carries it anyway and only the literal-key guard stops deferral.
      const computedKeySql = `
        SELECT entry.id, entry.opt_key, JSON_OBJECT(entry.opt_key VALUE entry.id) AS bad_json
        FROM entry
        ORDER BY entry.day DESC, entry.id DESC
        LIMIT 3
      `;
      await expect(pg.query(computedKeySql)).rejects.toThrow();
      await expect(db.query(computedKeySql).then((r) => r.rows())).rejects.toThrow();
      reach.reach("computed JSON key stays below sort LIMIT");

      // 4. Volatile and stable functions inside JSON_OBJECT MUST stay below Sort.
      const volatileSql = `
        SELECT entry.id, entry.at, JSON_OBJECT('r' VALUE random(), 'w' VALUE entry.worker) AS v_json
        FROM entry
        ORDER BY entry.at DESC NULLS LAST, entry.id ASC
      `;
      expect(hasProjectAboveSort((await db.explain(volatileSql)).text)).toBe(false);
      expect((await db.query(volatileSql)).rows().length).toBeGreaterThan(0);
      reach.reach("volatile JSON expression stays below sort");

      const stableSql = `
        SELECT entry.id, entry.at, JSON_OBJECT('t' VALUE current_timestamp, 'w' VALUE entry.worker) AS s_json
        FROM entry
        ORDER BY entry.at DESC NULLS LAST, entry.id ASC
      `;
      expect(hasProjectAboveSort((await db.explain(stableSql)).text)).toBe(false);
      expect((await db.query(stableSql)).rows().length).toBeGreaterThan(0);
      reach.reach("stable JSON expression stays below sort");

      // 5. TIER_WIDE (>38-digit decimal) fallback on wide >16-column sort.
      const wideTierWideSql = `
        SELECT
          entry.id, entry.at, entry.weight, entry.wide_dec,
          (entry.wide_dec * entry.wide_dec) AS wide_prod,
          entry.tag_uuid, entry.note_json,
          entry.worker, entry.day, entry.cancelled,
          entry.extra1, entry.extra2, entry.extra3, entry.extra4,
          entry.extra5, entry.extra6, entry.extra7, entry.extra8,
          ${obj("d1")} AS d1_json, ${maybe("d2")}
        FROM entry
        INNER JOIN d1 ON d1.id = entry.d1
        LEFT JOIN d2 ON d2.id = entry.d2
        ORDER BY entry.at DESC NULLS LAST, entry.id ASC
      `;
      const tierWideActual = await runParity(wideTierWideSql, "wide TIER_WIDE fallback");
      expect(
        tierWideActual.some(
          (r) => typeof r.wide_prod === "string" && r.wide_prod.startsWith("99999999999999999999"),
        ),
      ).toBe(true);
      reach.reach("TIER_WIDE decimal fallback");

      // Partially read cursor: read 1 frame then close early; subsequent query still matches PGlite
      const cursor = db.cursor(wideListSql, [], { frameRows: 16 });
      let sawChunk = false;
      for await (const chunk of cursor) {
        if (chunk.rowCount > 0) {
          sawChunk = true;
          break;
        }
      }
      await cursor.close();
      expect(sawChunk).toBe(true);
      await runParity(wideListSql, "post-cursor wideList");
      reach.reach("partially read cursor");

      // === STATE 2: STORED ===
      await owner.core.harness.path.recycleLog();
      await owner.core.harness.path.quiesce();
      await checkStateQueries("stored");

      // === STATE 3: MIXED ===
      for (const d of dims) {
        const rows = dimRows.get(d) ?? [];
        const last = rows[rows.length - 1];
        if (last !== undefined) await insertDim(d, [last]);
      }
      await insertEntries(entries.slice(140));
      await owner.core.harness.path.quiesce();
      await checkStateQueries("mixed");

      // === LIVE QUERY SINGLE-ROW UPDATES (JOINED TABLE + BASE TABLE) ===
      const liveStore = db.liveQuery(wideListSql);
      const unsubscribe = liveStore.subscribe(() => undefined);
      try {
        await waitForLiveReady(liveStore, 1);
        const beforeSnap = liveStore.getSnapshot();
        const pgBefore = await pgQuery(wideListSql);
        expectRowsMatch(beforeSnap.rows, pgBefore, "live initial");

        // Update 1 row in joined table `d1`
        const updJoined = `UPDATE d1 SET code = 'Üpdated😀' WHERE id = 1`;
        await pg.exec(updJoined);
        await db.execute(updJoined);
        let updatedJoined = false;
        for (let i = 0; i < 200; i++) {
          const snap = liveStore.getSnapshot();
          if (
            snap.status === "ready" &&
            snap.rows.some((r) => {
              const v = (r as Record<string, unknown>).d1_json;
              return typeof v === "string" && v.includes("Üpdated😀");
            })
          ) {
            updatedJoined = true;
            break;
          }
          await new Promise((r) => setTimeout(r, 10));
        }
        expect(updatedJoined).toBe(true);
        const afterJoinedSnap = liveStore.getSnapshot();
        const pgAfterJoined = await pgQuery(wideListSql);
        expectRowsMatch(afterJoinedSnap.rows, pgAfterJoined, "live after joined update");
        const beforeSet = new Set(beforeSnap.rows);
        expect(afterJoinedSnap.rows.filter((r) => beforeSet.has(r)).length).toBeGreaterThan(0);

        // Update 1 row in base table `entry`
        const targetId = (afterJoinedSnap.rows[0] as Record<string, unknown> | undefined)?.id;
        if (typeof targetId !== "number") throw new Error("expected numeric entry id");
        const updBase = `UPDATE entry SET worker = 'BaseChanged日本' WHERE id = ${String(targetId)}`;
        await pg.exec(updBase);
        await db.execute(updBase);
        let updatedBase = false;
        for (let i = 0; i < 200; i++) {
          const snap = liveStore.getSnapshot();
          if (
            snap.status === "ready" &&
            snap.rows.some((r) => (r as Record<string, unknown>).worker === "BaseChanged日本")
          ) {
            updatedBase = true;
            break;
          }
          await new Promise((r) => setTimeout(r, 10));
        }
        expect(updatedBase).toBe(true);
        const afterBaseSnap = liveStore.getSnapshot();
        const pgAfterBase = await pgQuery(wideListSql);
        expectRowsMatch(afterBaseSnap.rows, pgAfterBase, "live after base update");
        reach.reach("live query single-row update (joined + base)");
      } finally {
        unsubscribe();
        await liveStore.close();
      }
    } finally {
      await owner.close();
    }
  });
}
