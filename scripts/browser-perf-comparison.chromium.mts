/** Real worker negative controls: npx vite-node scripts/browser-perf-comparison.chromium.mts */
import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { mkdir, mkdtemp, rm } from "node:fs/promises";
import path from "node:path";
import { PGlite } from "@electric-sql/pglite";
import { analyticsCells, analyticsDataset, type AnalyticsCell } from "./browser-perf/catalogue.ts";
import { wideSpec } from "./browser-perf/page/wide-data.ts";
import type { PageFailure, QueryRequest } from "./browser-perf/protocol.ts";
import { compareAnalytics } from "./lib/browser-perf-comparison.mts";
import { floatCompanion } from "./lib/browser-perf-float.mts";
import { LaneBrowser } from "./lib/browser-perf-session.mts";

const root = path.resolve(".amp/in/orb-backup");
await mkdir(root, { recursive: true });
const scratch = await mkdtemp(path.join(root, "comparison-chromium-"));
const wide = { columns: 200, rows: 101 } as const;
const wideDataset = analyticsDataset("W50K");
assert(wideDataset.kind === "W");
const dataset = { ...wideDataset, ...wide };
const cell = (name: string) => {
  const shape = name.startsWith("S_") ? analyticsDataset("S01") : dataset;
  const match = analyticsCells(shape).find((c) => c.query.id === name);
  assert(match);
  return match;
};
const projection = (name: string, expression: string) =>
  wideSpec(200)
    .map((c) => (c.name === name ? `${expression} AS ${name}` : c.name))
    .join(", ");

function oldDigest(input: ReadonlyArray<ReadonlyArray<number | string>>): string {
  return [0x811c9dc5, 0x12345678]
    .map((seed) =>
      input.reduce((total, row) => {
        let hash = seed;
        for (const ch of JSON.stringify(row)) hash = Math.imul(hash ^ ch.charCodeAt(0), 0x01000193);
        return (total + hash) >>> 0;
      }, 0),
    )
    .join(",");
}

const pg = new PGlite();
try {
  for (const variant of ["next-opfs", "next-idb"] as const) {
    const b = new LaneBrowser({
      minnowVariant: variant,
      port: Number(process.env.MINNOW_BROWSER_PERF_PORT ?? 8971),
      laneDirectory: path.join(scratch, variant),
      log: console.log,
    });
    try {
      await b.start();
      for (const kind of ["W", "S"] as const) {
        const reference = await b.openPage();
        const candidate = await b.openPage();
        try {
          for (const [page, engine] of [
            [reference, "duckdb"],
            [candidate, "minnow"],
          ] as const) {
            const open = await page.call(
              "open",
              { engine, db: `comparison-${kind}`, fresh: true },
              120_000,
            );
            assert(open.ok, JSON.stringify(open));
            const load =
              kind === "W"
                ? await page.call("loadWide", wide, 120_000)
                : await page.call("loadStar", { scale: 10 }, 120_000);
            assert(load.ok, JSON.stringify(load));
          }
          const probe = (
            page: typeof reference,
            c: AnalyticsCell,
            sql: string,
            options: Partial<QueryRequest> = {},
          ) => {
            const request: QueryRequest = {
              ...c.query,
              sql,
              wide,
              ordered: c.query.ordered === true,
              reps: 1,
              digest: true,
              timeoutMs: 60_000,
              ...options,
            };
            return page.call("runQuery", request, 90_000);
          };
          const wrong = async (name: string, sql: string, mutant: string) => {
            const c = cell(name);
            const ref = await probe(reference, c, sql);
            const good = await probe(candidate, c, sql);
            assert(ref.ok && good.ok, JSON.stringify({ ref, good }));
            assert.equal(
              await compareAnalytics(c, ref, good, variant, () => pg),
              "match",
              `${variant}: valid ${name} types ${JSON.stringify([ref.types, good.types])}`,
            );
            const bad = await probe(candidate, c, mutant);
            if (bad.ok) {
              assert.equal(
                await compareAnalytics(c, ref, bad, variant, () => pg),
                "mismatch",
                `${variant}: ${mutant}`,
              );
              if (name === "S_q6") {
                assert(ref.dump && bad.dump);
                assert.equal(
                  oldDigest(ref.dump),
                  oldDigest(bad.dump),
                  "review mutation must really collide under both old additive lanes",
                );
                const canonical = ref.dump
                  .map((row) => `${JSON.stringify(row)}\n`)
                  .sort()
                  .join("");
                assert.equal(ref.hash, createHash("sha256").update(canonical).digest("hex"));
                assert.notEqual(ref.hash, bad.hash);
                assert(ref.hash !== undefined);
                assert.equal(
                  await compareAnalytics(c, ref, { ...bad, hash: ref.hash }, variant, () => pg),
                  "mismatch",
                  "equal hash alone is not a verdict",
                );
              }
            } else {
              assert.equal(
                name,
                "scan_export_all",
                "only stream verification can fail inside the page",
              );
              assert.equal(bad.failure.name, "WrongResult");
              assert.equal(bad.failure.message, "wrong wide schema");
            }
            console.log(
              `${variant}: rejected ${name} ${mutant.includes("NUMERIC(14,3)") ? "typmod" : "mutation"}`,
            );
          };
          if (kind === "W") {
            const subset = cell("scan_first_page");
            const timed = { digest: false, sampleEvidence: "cold" } as const;
            const first = await probe(reference, subset, subset.query.sql, timed);
            const otherSql = "SELECT * FROM events_wide WHERE id > 1 LIMIT 100";
            const other = await probe(candidate, subset, otherSql, timed);
            assert(first.ok && other.ok, JSON.stringify({ first, other }));
            assert.deepEqual(first.sampleRows, [100]);
            assert.deepEqual(other.sampleRows, [100]);
            assert.equal(await compareAnalytics(subset, first, other, variant, () => pg), "match");
            const warm = await probe(candidate, subset, otherSql, {
              ...timed,
              sampleEvidence: "warm",
              reps: 2,
            });
            assert(warm.ok, JSON.stringify(warm));
            assert.deepEqual(warm.sampleRows, [100, 100]);
            const badSubsets: ReadonlyArray<readonly [string, RegExp]> = [
              [
                "SELECT * FROM (SELECT * FROM events_wide WHERE id < 100 UNION ALL SELECT * FROM events_wide WHERE id = 99) t LIMIT 100",
                /id 99 twice/,
              ],
              [
                `SELECT ${projection("id", "CASE WHEN id = 1 THEN CAST(102 AS BIGINT) ELSE id END")} FROM events_wide WHERE id <= 100 LIMIT 100`,
                /id 102/,
              ],
              [
                `SELECT ${projection("id", "id").replace(/\bi00\b/, "CAST(i00 + 1 AS INTEGER) AS i00")} FROM events_wide WHERE id <= 100 LIMIT 100`,
                / i00:/,
              ],
              ["SELECT * FROM events_wide WHERE id < 100 LIMIT 100", /expected 100 rows, got 99/],
            ];
            for (const [sql, message] of badSubsets) {
              for (const page of [reference, candidate]) {
                const bad = await probe(page, subset, sql, timed);
                assert(!bad.ok, `accepted malformed subset: ${sql}`);
                assert.equal(bad.failure.name, "WrongResult");
                assert.match(bad.failure.message, message);
              }
            }
            console.log(`${variant}: both engines rejected all four timed subset mutants`);

            const where = " FROM events_wide WHERE id=50";
            await wrong(
              "lookup_point_pk",
              `SELECT *${where}`,
              `SELECT ${projection("id", "CAST(id AS INTEGER)")}${where}`,
            );
            await wrong(
              "lookup_point_pk",
              `SELECT *${where}`,
              `SELECT ${projection("n01", "CAST(n01 AS NUMERIC(14,3))")}${where}`,
            );
            await wrong(
              "scan_export_all",
              "SELECT * FROM events_wide",
              `SELECT ${projection("id", "CAST(id AS INTEGER)")} FROM events_wide`,
            );
            const pk = cell("lookup_point_pk");
            const uuid = projection("h00", "CAST(h00 AS UUID)");
            const badUuid = await probe(reference, pk, `SELECT ${uuid}${where}`, timed);
            const goodPk = await probe(candidate, pk, `SELECT *${where}`, timed);
            assert(badUuid.ok && goodPk.ok, JSON.stringify({ badUuid, goodPk }));
            assert.equal(badUuid.types?.[badUuid.names?.indexOf("h00") ?? -1], "uuid");
            assert.equal(
              await compareAnalytics(pk, badUuid, goodPk, variant, () => pg),
              "mismatch",
            );
            for (const [wideCell, sql] of [
              [subset, `SELECT ${uuid} FROM events_wide LIMIT 100`],
              [cell("scan_export_all"), `SELECT ${uuid} FROM events_wide`],
            ] as const) {
              const bad = await probe(reference, wideCell, sql, timed);
              assert(!bad.ok, `accepted a UUID as VARCHAR in ${wideCell.id}`);
              assert.equal(bad.failure.name, "WrongResult");
              assert.equal(bad.failure.message, "wrong wide schema");
            }

            const numeric = cell("agg_numeric_sum");
            const sequence = await probe(reference, numeric, "CREATE SEQUENCE perf_avg", {
              digest: false,
            });
            assert(sequence.ok, JSON.stringify(sequence));
            const alternating = numeric.query.sql.replace(
              "AVG(n04)",
              "CASE WHEN nextval('perf_avg') % 2 = 1 THEN AVG(n04) ELSE nextafter(AVG(n04), CAST('Infinity' AS DOUBLE)) END",
            );
            assert.notEqual(alternating, numeric.query.sql);
            const avg = await probe(reference, numeric, alternating, {
              digest: false,
              sampleEvidence: "warm",
              reps: 2,
              numericAverageInputs: true,
            });
            assert(
              avg.ok,
              `two adjacent DuckDB AVG samples must reach the host judge: ${JSON.stringify(avg)}`,
            );
            assert.notDeepEqual(avg.sampleAnswers?.[0]?.dump, avg.sampleAnswers?.[1]?.dump);
            console.log(
              `${variant}: SQL UUID rejected on all three paths; adjacent DuckDB samples reach host`,
            );
          } else {
            const count = cell("S_q10").query.sql;
            await wrong(
              "S_q10",
              count,
              `SELECT category,CAST(items AS INTEGER) AS items,returns,return_rate FROM (${count}) t ORDER BY category`,
            );
            const groups = cell("S_q6").query.sql;
            await wrong(
              "S_q6",
              groups,
              `SELECT customer_id, CASE WHEN customer_id IN (14,16) THEN CAST(3 AS BIGINT) ELSE orders END AS orders FROM (${groups}) t`,
            );

            const sums = cell("S_m2m");
            const minnow = await probe(candidate, sums, sums.query.sql);
            const duck = await probe(reference, sums, sums.query.sql);
            const cast = await probe(
              reference,
              sums,
              sums.query.sql.replace("SUM(i.quantity)", "CAST(SUM(i.quantity) AS DECIMAL(38,0))"),
            );
            assert(minnow.ok && duck.ok && cast.ok, JSON.stringify({ minnow, duck, cast }));
            assert.equal(await compareAnalytics(sums, duck, minnow, variant, () => pg), "match");
            assert.equal(await compareAnalytics(sums, cast, minnow, variant, () => pg), "mismatch");

            const repeated = cell("S_semi");
            const sequence = await probe(reference, repeated, "CREATE SEQUENCE perf_samples", {
              digest: false,
            });
            assert(sequence.ok, JSON.stringify(sequence));
            const changesOnThird =
              "SELECT CAST(CASE WHEN nextval('perf_samples') = 3 THEN 1 ELSE 0 END AS BIGINT) AS n";
            const cold = await probe(reference, repeated, changesOnThird, {
              digest: false,
              sampleEvidence: "cold",
            });
            assert(cold.ok, JSON.stringify(cold));
            assert.deepEqual(cold.sampleRows, [1]);
            const changed = await probe(reference, repeated, changesOnThird, {
              digest: false,
              sampleEvidence: "warm",
              reps: 2,
            });
            assert(changed.ok && changed.sampleAnswers !== undefined, JSON.stringify(changed));
            const native = { ...cold, types: ["bigint"] };
            const expected = { ...native, sampleAnswers: [native, native, native] };
            assert.equal(
              await compareAnalytics(
                repeated,
                {
                  ...cold,
                  sampleAnswers: [cold, ...changed.sampleAnswers],
                },
                expected,
                variant,
                () => pg,
              ),
              "mismatch",
              "the host must reject a wrong warm answer with the correct row count",
            );

            // The page itself receives the request. Drop the real native owner message before
            // dispatch, then prove that the page's deadline reply is not an engine answer.
            await candidate.page.evaluate(() => {
              document.documentElement.dataset.dropped = "0";
              MessagePort.prototype.postMessage = function () {
                const { dataset } = document.documentElement;
                dataset.dropped = String(Number(dataset.dropped) + 1);
              };
            });
            const dropped = await probe(candidate, sums, sums.query.sql, {
              digest: false,
              sampleEvidence: "cold",
              timeoutMs: 1500,
            });
            const reached = await candidate.page.evaluate(() =>
              Number(document.documentElement.dataset.dropped),
            );
            assert(reached > 0, "page never attempted to send the worker query");
            assert(!dropped.ok, "a dropped owner request is not a sample");
            assert.deepEqual(
              [dropped.failure.name, dropped.failure.timeout, dropped.failure.infrastructure],
              ["DeadlineError", true, true] satisfies [
                string,
                boolean,
                PageFailure["infrastructure"],
              ],
            );
            console.log(
              `${variant}: observed ${String(reached)} dropped native request(s); no sample`,
            );
          }
        } finally {
          await Promise.all([reference.close(), candidate.close()]);
        }
      }
    } finally {
      await b.stop();
    }
  }

  // Default S1, full scale and unmodified catalogue SQL. One required engine refusing the
  // complete timed reply was sufficient to fail on r4, even before comparing with Minnow.
  const s1 = analyticsDataset("S1");
  assert(s1.kind === "S");
  const q11 = analyticsCells(s1).find((c) => c.query.id === "S_q11");
  assert(q11);
  const b = new LaneBrowser({
    minnowVariant: "next-idb",
    port: 8971,
    laneDirectory: path.join(scratch, "full-s1"),
    log: console.log,
  });
  try {
    await b.start();
    const page = await b.openPage();
    try {
      const open = await page.call(
        "open",
        { engine: "duckdb", db: "full-s1", fresh: true },
        60_000,
      );
      assert(open.ok, JSON.stringify(open));
      const load = await page.call("loadStar", { scale: s1.scale }, 600_000);
      assert(load.ok, JSON.stringify(load));
      const request = {
        id: q11.query.id,
        sql: q11.query.sql,
        ordered: true,
        reps: 2,
        digest: false,
        sampleEvidence: "warm",
        timeoutMs: 60_000,
      } as const;
      const started = performance.now();
      const result = await page.call("runQuery", request, 120_000);
      assert(result.ok, `full S1 result must be verifiable: ${JSON.stringify(result)}`);
      assert.deepEqual(result.sampleRows, [7_992, 7_992]);
      const chunks = async (count: number) => {
        const canonical: string[] = [];
        for (let i = 0; i < count; i++) {
          const reply = await page.call("takeCanonical", undefined, 60_000);
          assert(reply.ok, JSON.stringify(reply));
          canonical.push(reply.chunk);
        }
        return canonical;
      };
      const answers = [];
      assert(result.sampleAnswers);
      for (const answer of result.sampleAnswers) {
        assert(answer.canonicalChunks);
        answers.push({ ...answer, canonical: await chunks(answer.canonicalChunks) });
      }
      const spec = floatCompanion(q11.query);
      assert(spec);
      const stats = await page.call(
        "runQuery",
        {
          id: request.id,
          sql: spec.sql,
          ordered: false,
          reps: 1,
          digest: true,
          timeoutMs: request.timeoutMs,
        },
        120_000,
      );
      assert(stats.ok && stats.canonicalChunks, JSON.stringify(stats));
      const companion = { ...stats, canonical: await chunks(stats.canonicalChunks) };
      const reference = { ...result, sampleAnswers: answers, companion };
      const good = {
        ...reference,
        sampleAnswers: answers.map((answer) => ({
          ...answer,
          types: ["text", "double precision"],
        })),
      };
      const judgeStarted = performance.now();
      assert.equal(await compareAnalytics(q11, reference, good, "next-idb", () => pg), "match");
      const judgeMs = performance.now() - judgeStarted;
      const bytes = answers.reduce(
        (n, a) => n + a.canonical.reduce((sum, chunk) => sum + Buffer.byteLength(chunk), 0),
        0,
      );
      console.log(
        `S1/S_q11: 2 x 7,992 verified rows, ${bytes} timed evidence bytes, ${judgeMs.toFixed(1)} ms host judgment, ${(performance.now() - started).toFixed(1)} ms including queries/transport/companion`,
      );
    } finally {
      await page.close();
    }
  } finally {
    await b.stop();
  }
} finally {
  await pg.close();
  await rm(scratch, { force: true, recursive: true });
}
