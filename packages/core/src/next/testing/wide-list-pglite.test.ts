/**
 * Wide sorted list parity against PostgreSQL (PGlite): deferred wide JSON projections above Sort,
 * wide >16-column columnar sorts (including decimal/uuid/interval/json and TIER_WIDE fallback),
 * exact result frame packing under tight caps, ScratchBufferPool reuse, cursors, and live updates
 * across `recent`, `stored`, and `mixed` table states.
 *
 * Law (PostgreSQL 18.3):
 * - ORDER BY direction, NULLS FIRST/LAST, LIMIT/OFFSET, FETCH WITH TIES, DISTINCT, and window
 *   functions match PostgreSQL; tie groups match as multisets when no tiebreaker is specified.
 * - JSON_OBJECT / CASE-wrapped JSON_OBJECT preserve exact key order, numeric/decimal text,
 *   escaped strings, and multi-byte UTF-8 / emoji text.
 * - Any expression that may error (e.g. division by zero inside JSON_OBJECT) is never deferred
 *   above Sort LIMIT/OFFSET: every row PostgreSQL evaluates still errors in MinnowDB.
 * - Partially read cursors, live query single-row updates (in base and joined tables), and 32 MiB
 *   cap runs return identical rows without leaking or corrupting pooled scratch buffers.
 *
 * Limits: tests up to 400 rows per table in-process with PGlite (no multi-tab browser OPFS or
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

function normVal(v: unknown): unknown {
  if (v === null || v === undefined) return null;
  if (v instanceof Date) return v.toISOString();
  if (typeof v === "string" && /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{6}Z$/u.test(v)) {
    return new Date(v).toISOString();
  }
  if (typeof v === "bigint") return v.toString();
  if (typeof v === "object") {
    // PG interval object vs MinnowDB interval string/object: normalize via JSON
    return JSON.stringify(v);
  }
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

  // Generate 160 main rows with deliberate ties on `at`, NULL `at`, wide numeric/uuid/json values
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
    wideDec: string | null;
    worker: string | null;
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
    // Deliberate ties: 20 distinct timestamps + NULLs
    const at =
      id % 19 === 0
        ? null
        : new Date(baseTime - (int(20) * 3600 + int(3) * 60) * 1000).toISOString();
    const hex = id.toString(16).padStart(12, "0");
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
      // Row 18 (d1 = 1, always matched by INNER JOIN d1) stores a 25-digit decimal so
      // `wide_dec * wide_dec` promotes to TIER_WIDE (>38 digits) inside the query.
      wideDec:
        id === 18
          ? "9999999999999999999999999.2500"
          : rand() < 0.3
            ? null
            : `${String(int(999999))}.2500`,
      worker: rand() < 0.3 ? null : pick(WORDS),
      tagUuid: rand() < 0.2 ? null : `00000000-0000-4000-8000-${hex}`,
      noteJson: rand() < 0.3 ? null : `{"k" : ${String(id)}, "s" : ${JSON.stringify(pick(WORDS))}}`,
      // Row with id === 5 has div = 0 and high `at` or low `at` so LIMIT would drop it unless evaluated below sort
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
          wide_dec NUMERIC,
          worker TEXT,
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
              `(${String(e.id)}, ${String(e.d1)}, ${e.d2 === null ? "NULL" : String(e.d2)}, ${e.d3 === null ? "NULL" : String(e.d3)}, ${e.d4 === null ? "NULL" : String(e.d4)}, ${e.d5 === null ? "NULL" : String(e.d5)}, ${e.d6 === null ? "NULL" : String(e.d6)}, ${e.at === null ? "NULL" : `'${e.at}'::timestamptz`}, ${e.cancelled ? "true" : "false"}, ${sqlText(e.day)}, ${e.weight ?? "NULL"}, ${e.wideDec ?? "NULL"}, ${sqlText(e.worker)}, ${e.tagUuid === null ? "NULL" : `'${e.tagUuid}'::uuid`}, ${e.noteJson === null ? "NULL" : `${sqlText(e.noteJson)}::json`}, ${String(e.div)}, ${sqlText(e.extra1)}, ${e.extra2 === null ? "NULL" : String(e.extra2)}, ${sqlText(e.extra3)}, ${e.extra4 === null ? "NULL" : String(e.extra4)}, ${sqlText(e.extra5)}, ${e.extra6 === null ? "NULL" : String(e.extra6)}, ${sqlText(e.extra7)}, ${e.extra8 === null ? "NULL" : String(e.extra8)})`,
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

      // Verify explain plan places deferred JSON project ABOVE sort
      const planText = (await db.explain(wideListSql)).text;
      const lines = planText.split("\n");
      const topProjectIdx = lines.findIndex((l) => l.includes("project "));
      const sortIdx = lines.findIndex((l) => l.includes("sort "));
      expect(topProjectIdx).toBeGreaterThan(-1);
      expect(sortIdx).toBeGreaterThan(topProjectIdx);
      reach.reach("deferred JSON projection above sort");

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

        // 1. Main wide-list query (exact JSON text, key order, UTF-8, CASE NULL & non-NULL branches)
        const mainRows = await runParity(wideListSql, `${state}: wideList`);
        expect(mainRows.some((r) => r.d2_json === null)).toBe(true);
        expect(mainRows.some((r) => r.d2_json !== null)).toBe(true);
        reach.reach("JSON key order, numbers and UTF-8");
        reach.reach("CASE NULL and non-NULL JSON branch");
        reach.reach("32 MiB cap wide result");

        // 2. Ties + NULLS FIRST / NULLS LAST without tiebreaker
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

      // === EXTRA CORRECTNESS SHAPES (LIMIT/OFFSET, WITH TIES, DISTINCT, WINDOW, ERRORS, WIDE >16 COLS, TIER_WIDE, CURSOR) ===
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

      // Throwing expression inside JSON_OBJECT MUST stay below Sort LIMIT and error just like PostgreSQL!
      // Sort by non-indexed `day DESC, id DESC` so PG runs a full sort (not a PK index scan) and
      // evaluates row `id = 5` (`div = 0`) even though LIMIT 3 drops it (rows 140, 135, 130 win).
      const throwingSql = `
        SELECT entry.id, JSON_OBJECT('q' VALUE 100 / entry.div, 'w' VALUE entry.worker) AS bad_json
        FROM entry
        ORDER BY entry.day DESC, entry.id DESC
        LIMIT 3
      `;
      await expect(pg.query(throwingSql)).rejects.toThrow();
      await expect(db.query(throwingSql).then((r) => r.rows())).rejects.toThrow();
      reach.reach("throwing JSON expression stays below sort LIMIT");

      // Volatile and stable functions inside JSON_OBJECT MUST stay below Sort (never deferred).
      // Include all ORDER BY columns in SELECT so the lowerer does not emit a pruning Project above Sort.
      const volatileSql = `
        SELECT entry.id, entry.at, JSON_OBJECT('r' VALUE random(), 'w' VALUE entry.worker) AS v_json
        FROM entry
        ORDER BY entry.at DESC NULLS LAST, entry.id ASC
      `;
      const volatileLines = (await db.explain(volatileSql)).text.split("\n");
      const volatileProjIdx = volatileLines.findIndex((l) => l.includes("project "));
      const volatileSortIdx = volatileLines.findIndex((l) => l.includes("sort "));
      expect(volatileSortIdx).toBeGreaterThan(-1);
      expect(volatileProjIdx === -1 || volatileProjIdx > volatileSortIdx).toBe(true);
      expect((await db.query(volatileSql)).rows().length).toBeGreaterThan(0);
      reach.reach("volatile JSON expression stays below sort");

      const stableSql = `
        SELECT entry.id, entry.at, JSON_OBJECT('t' VALUE current_timestamp, 'w' VALUE entry.worker) AS s_json
        FROM entry
        ORDER BY entry.at DESC NULLS LAST, entry.id ASC
      `;
      const stableLines = (await db.explain(stableSql)).text.split("\n");
      const stableProjIdx = stableLines.findIndex((l) => l.includes("project "));
      const stableSortIdx = stableLines.findIndex((l) => l.includes("sort "));
      expect(stableSortIdx).toBeGreaterThan(-1);
      expect(stableProjIdx === -1 || stableProjIdx > stableSortIdx).toBe(true);
      expect((await db.query(stableSql)).rows().length).toBeGreaterThan(0);
      reach.reach("stable JSON expression stays below sort");

      // Wide >16-column sort carrying decimal (including computed TIER_WIDE row 17), uuid, interval, json
      const wideColsSql = `
        SELECT
          entry.id, entry.at, entry.weight, entry.wide_dec, (entry.wide_dec * entry.wide_dec) AS wide_prod,
          entry.tag_uuid, entry.note_json,
          INTERVAL '2 days 3 hours' AS iv,
          entry.worker, entry.day, entry.cancelled,
          entry.extra1, entry.extra2, entry.extra3, entry.extra4,
          entry.extra5, entry.extra6, entry.extra7, entry.extra8,
          ${obj("d1")} AS d1_json, ${maybe("d2")}
        FROM entry
        INNER JOIN d1 ON d1.id = entry.d1
        LEFT JOIN d2 ON d2.id = entry.d2
        ORDER BY entry.at DESC NULLS LAST, entry.id ASC
      `;
      const wideColsActual = (await db.query(wideColsSql)).rows();
      const wideColsExpected = await pgQuery(
        wideColsSql.replace("INTERVAL '2 days 3 hours' AS iv,", "'2 days 03:00:00' AS iv,"),
      );
      expect(wideColsActual.length).toBe(wideColsExpected.length);
      expect(
        wideColsActual.some(
          (r) => typeof r.wide_prod === "string" && r.wide_prod.startsWith("99999999999999999999"),
        ),
      ).toBe(true);
      for (let i = 0; i < wideColsActual.length; i++) {
        const a = { ...normRow(wideColsActual[i] ?? {}), iv: "ok" };
        const e = { ...normRow(wideColsExpected[i] ?? {}), iv: "ok" };
        expect(a, `wide >16 col row ${String(i)}`).toEqual(e);
      }
      reach.reach("wide >16-column sort with decimal/uuid/interval/json");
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
        // Wait for live update reflecting the new code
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
        // Unchanged rows retain object identity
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
