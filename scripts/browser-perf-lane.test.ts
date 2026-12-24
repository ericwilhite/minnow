import { DatabaseSync } from "node:sqlite";
import { describe, expect, it } from "vitest";
import {
  ANALYTICS_DATASETS,
  analyticsCells,
  analyticsDataset,
  sqlFor,
  WIDE_QUERIES,
} from "./browser-perf/catalogue.ts";
import { DATASET_COUNTS } from "./browser-perf/dataset-counts.ts";
import { datasetEntities } from "./browser-perf/entities.ts";
import { canonicalValue } from "./browser-perf/page/canonical.ts";
import { dimensionTables, wideBatch, wideSpec, wideValue } from "./browser-perf/page/wide-data.ts";
import {
  browserPerfProfile,
  calibrate,
  confirmedFlags,
  evaluate,
  parseBrowserPerfBaseline,
  targetProgress,
  thresholdFor,
  updatedBaseline,
  type CellObservation,
} from "./lib/browser-perf-baseline.mts";
import { filesystemTypeFor, isMemoryFilesystem, parseMounts } from "./lib/browser-perf-host.mts";
import {
  compareLegacyResults,
  referenceValueCheck,
  sqliteMeasuredValue,
} from "./lib/browser-perf-comparison.mts";
import { floatBound, floatCompanion } from "./lib/browser-perf-float.mts";
import { laneOptions } from "./lib/browser-perf-options.mts";
import { checkReferenceSample } from "./lib/browser-perf-reference-check.mts";
import {
  generatedReferenceLimit,
  referenceSchema,
  type ReferenceRow,
} from "./lib/browser-perf-reference-store.mts";
import { classifyFailure, summarize } from "./lib/browser-perf-results.mts";

const timing = (
  median: number,
  best = median * 0.9,
  worst = median * 1.1,
): ReturnType<typeof summarize> => ({
  median,
  p95: worst,
  best,
  worst,
  count: 5,
});

describe("PostgreSQL reference value contracts", () => {
  it("checks DuckDB HUGEINT without rounding away a one-unit mutation", () => {
    const check = referenceValueCheck("duckdb", "hugeint", "bigint");
    expect(check?.(9007199254740992n, "9007199254740992")).toBe(true);
    expect(check?.(9007199254740993n, "9007199254740992")).toBe(false);
  });

  it("checks DuckDB DATE against the reference's exact UTC midnight", () => {
    const check = referenceValueCheck("duckdb", "date", "timestamp with time zone");
    const midnight = "2025-02-28 19:00:00-05";
    expect(check?.(new Date("2025-03-01"), midnight)).toBe(true);
    expect(check?.(new Date("2025-03-02"), midnight)).toBe(false);
    expect(check?.(new Date("2025-03-01"), "2025-03-01 00:00:00.000001+00")).toBe(false);
  });

  it("compares unzoned calendar fields and zoned instants without losing microseconds", () => {
    const wall = referenceValueCheck(
      "minnow",
      "timestamp without time zone",
      "timestamp without time zone",
    );
    const instant = referenceValueCheck(
      "minnow",
      "timestamp with time zone",
      "timestamp with time zone",
    );
    expect(wall?.("2024-01-01T00:00:00.000012", "2024-01-01 00:00:00.000012")).toBe(true);
    expect(wall?.("2023-12-31T19:00:00.000012-05:00", "2024-01-01 00:00:00.000012")).toBe(false);
    expect(wall?.("2024-01-01T00:00:00.000013", "2024-01-01 00:00:00.000012")).toBe(false);
    expect(wall?.("2024-02-30T00:00:00", "2024-03-01 00:00:00")).toBe(false);
    expect(instant?.("2023-12-31T19:00:00.000012-05:00", "2024-01-01 00:00:00.000012+00")).toBe(
      true,
    );
  });

  it("checks DuckDB DOUBLE to one representable step from the rounded NUMERIC", () => {
    const check = referenceValueCheck("duckdb", "double", "numeric");
    // Exactly half a step above 1; ties-to-even rounds to 1, not 1 + EPSILON.
    const halfway = "1.00000000000000011102230246251565404236316680908203125";
    expect(check?.(1 + Number.EPSILON, halfway)).toBe(true);
    expect(check?.(1 + 2 * Number.EPSILON, halfway)).toBe(false);
  });

  it("holds PGlite to PostgreSQL's exact result type", () => {
    expect(
      referenceValueCheck("pglite", "numeric(12,2)", "numeric(12,2)")?.("12.50", "12.50"),
    ).toBe(true);
    expect(referenceValueCheck("pglite", "double precision", "numeric(12,2)")).toBeUndefined();
    expect(referenceValueCheck("pglite", "numeric(12,2)", "numeric(12,3)")).toBeUndefined();
  });

  it("refuses SQLite NUMERIC values a relative bound floored at one would accept", () => {
    const numeric = referenceValueCheck("sqlite", "sqlite", "numeric");
    expect(numeric?.(9e-10, "0")).toBe(false);
    expect(numeric?.(0, "0")).toBe(true);
    expect(numeric?.(1.5e-9, "0.000000001")).toBe(false);
    expect(numeric?.(0, "1" + "0".repeat(309))).toBe(false);
    expect(numeric?.("9007199254740993", "9007199254740993")).toBe(true);
    expect(numeric?.("9007199254740992", "9007199254740993")).toBe(false);
    expect(numeric?.(10000000001, "10000000000.00")).toBe(false);
    expect(numeric?.(10000000000, "10000000000.00")).toBe(true);
    expect(numeric?.(0, "0." + "0".repeat(399) + "1")).toBe(false);
    expect(numeric?.(4.940656e-324, "0." + "0".repeat(323) + "3")).toBe(false);
  });

  it("keeps SQLite instants' fractions and refuses invalid or non-midnight dates", () => {
    const wall = referenceValueCheck("sqlite", "sqlite", "timestamp without time zone");
    const ts = (text: string) => sqliteMeasuredValue(text, "timestamp without time zone");
    expect(wall?.(ts("2025-01-01T00:00:00.000001Z"), "2025-01-01 00:00:00")).toBe(false);
    expect(wall?.(ts("2025-01-01T00:00:00.000001Z"), "2025-01-01 00:00:00.000001")).toBe(true);
    const date = referenceValueCheck("sqlite", "sqlite", "date");
    const day = (text: string) => sqliteMeasuredValue(text, "date");
    expect(date?.(day("2025-03-02T00:00:00.000Z"), "2025-03-02")).toBe(true);
    expect(date?.(day("2025-02-30T00:00:00.000Z"), "2025-03-02")).toBe(false);
    expect(date?.(day("2025-03-02T00:00:00.001Z"), "2025-03-02")).toBe(false);
    expect(date?.("2025-02-30", "2025-03-02")).toBe(false);
    expect(date?.(day("0099-03-02T00:00:00.000Z"), "0099-03-02")).toBe(true);
    expect(wall?.(ts("0099-03-02T12:00:00Z"), "0099-03-02 12:00:00")).toBe(true);
    const zoned = referenceValueCheck("sqlite", "sqlite", "timestamp with time zone");
    expect(zoned?.("2025-02-30T00:00:00.000Z", "2025-03-02 00:00:00+00")).toBe(false);
    expect(zoned?.("2025-03-02T00:00:00.000Z", "2025-03-02 00:00:00+00")).toBe(true);
  });

  it("judges untyped SQLite values by the PostgreSQL column's value law", () => {
    const numeric = referenceValueCheck("sqlite", "sqlite", "numeric(14,2)");
    expect(numeric?.(1234.5, "1234.50")).toBe(true);
    expect(numeric?.(1234.51, "1234.50")).toBe(false);
    const wall = referenceValueCheck("sqlite", "sqlite", "timestamp without time zone");
    const loaded = (text: string) => sqliteMeasuredValue(text, "timestamp without time zone");
    expect(wall?.(loaded("2025-01-01T00:00:00.000Z"), "2025-01-01 00:00:00")).toBe(true);
    expect(wall?.(loaded("2025-01-02T00:00:00.000Z"), "2025-01-01 00:00:00")).toBe(false);
    const flag = referenceValueCheck("sqlite", "sqlite", "boolean");
    expect(flag?.(sqliteMeasuredValue(1, "boolean"), "t")).toBe(true);
    expect(flag?.(sqliteMeasuredValue(0, "boolean"), "t")).toBe(false);
    expect(referenceValueCheck("sqlite", "sqlite", "bigint")?.(3.5, "3")).toBe(false);
  });

  it("refuses unlisted pairs even for equal values encoded the same way", () => {
    expect(referenceValueCheck("duckdb", "decimal(38,0)", "bigint")).toBeUndefined();
    expect(referenceValueCheck("duckdb", "uuid", "text")).toBeUndefined();
    expect(referenceValueCheck("duckdb", "decimal(p,s)", "numeric")).toBeUndefined();
    expect(
      referenceValueCheck("duckdb", "decimal(38,2)", "numeric(12,3)")?.("12.50", "12.500"),
    ).toBe(true);
    expect(referenceValueCheck("minnow", "numeric(12,2)", "numeric(12,3)")).toBeUndefined();
    expect(referenceValueCheck("minnow", "double precision", "numeric")).toBeUndefined();
    expect(referenceValueCheck("minnow", "numeric", "numeric")?.("12.500", "12.50")).toBe(false);
  });

  it("uses only the PG float8 limit, including zero for exact singletons", () => {
    const check = referenceValueCheck("duckdb", "double", "double precision");
    expect(check?.(42, "42")).toBe(false);
    expect(check?.(42, "42", 0)).toBe(true);
    expect(check?.(42.125, "42", 0.125)).toBe(true);
    expect(check?.(42.25, "42", 0.125)).toBe(false);
  });
});

describe("per-sample PostgreSQL reference", () => {
  it("requires the exact top cutoff and rejects rows beyond the stored margin", async () => {
    const dataset = analyticsDataset("W50K");
    const c = analyticsCells(dataset).find(({ query }) => query.id === "agg_highcard_text");
    if (c === undefined) throw new Error("missing top-k workload");
    const topCell = c;
    const fields = [
      { name: "h00", type: "text", oid: 25 },
      { name: "s", type: "double precision", oid: 701 },
    ];
    const db = new DatabaseSync(":memory:");
    try {
      db.exec(referenceSchema);
      db.prepare("INSERT INTO queries VALUES (?, ?)").run(
        c.query.id,
        JSON.stringify({
          fields,
          rows: 2,
          storedRows: 3,
          identity: [0],
          order: [
            { column: 1, descending: true, nullsFirst: true },
            { column: 0, descending: false, nullsFirst: false },
          ],
        }),
      );
      const insert = db.prepare("INSERT INTO answers VALUES (?, ?, ?, ?)");
      for (const [index, key, score] of [
        [0, "a", "5"],
        [1, "b", "4"],
        [2, "c", "4"],
      ] as const) {
        const row: ReferenceRow = { values: [key, score], float: { 1: [1, score] } };
        insert.run(c.query.id, index, JSON.stringify([key]), JSON.stringify(row));
      }
      function check(...rows: Array<[string, number | null]>) {
        const chunks = async function* () {
          for (const row of rows) yield [row];
        };
        return checkReferenceSample(
          db,
          topCell,
          "minnow",
          { rows: rows.length, timeMs: 1, fields },
          chunks(),
        );
      }
      await expect(check(["a", 5], ["b", 4])).resolves.toMatch(/^[0-9a-f]{64}$/);
      await expect(check(["b", 4], ["a", 5])).rejects.toThrow(/PG ORDER BY inversion/);
      await expect(check(["a", 5], ["c", 4])).rejects.toThrow(/mandatory PostgreSQL top-k/);
      await expect(check(["b", 4], ["c", 4])).rejects.toThrow(/mandatory PostgreSQL top-k/);
      await expect(check(["a", 5], ["unseen", 4])).rejects.toThrow(
        /absent from PostgreSQL reference/,
      );
      await expect(check(["a", 5], ["b", 4.0000005])).rejects.toThrow(
        /absent from PostgreSQL reference/,
      );

      // Unlike equal singleton scores, this strictly lower candidate and rank 2 have
      // overlapping PG reduction intervals. Both can legally fill the last slot.
      const near = 4 - 2 * Number.EPSILON;
      const update = db.prepare("UPDATE answers SET payload = ? WHERE query = ? AND ordinal = ?");
      update.run(JSON.stringify({ values: ["b", "4"], float: { 1: [3, "8"] } }), c.query.id, 1);
      update.run(
        JSON.stringify({ values: ["c", String(near)], float: { 1: [3, "8"] } }),
        c.query.id,
        2,
      );
      await expect(check(["a", 5], ["c", near])).resolves.toMatch(/^[0-9a-f]{64}$/);
      await expect(check(["c", near], ["b", 4])).rejects.toThrow(/PG ORDER BY inversion/);

      // A partial sort does not use PostgreSQL's ordinal as an implicit tie-breaker.
      // NULL forms its own sort bucket; two null keys can appear in either order.
      db.prepare("UPDATE queries SET metadata = ? WHERE id = ?").run(
        JSON.stringify({
          fields,
          rows: 3,
          storedRows: 3,
          identity: [0],
          order: [{ column: 1, descending: true, nullsFirst: true }],
        }),
        c.query.id,
      );
      update.run(JSON.stringify({ values: ["b", null] }), c.query.id, 1);
      update.run(JSON.stringify({ values: ["c", null] }), c.query.id, 2);
      await expect(check(["c", null], ["b", null], ["a", 5])).resolves.toMatch(/^[0-9a-f]{64}$/);
      await expect(check(["a", 5], ["b", null], ["c", null])).rejects.toThrow(
        /PG ORDER BY inversion/,
      );
    } finally {
      db.close();
    }
  });
});

describe("browser lane host checks", () => {
  const mounts = parseMounts(
    [
      "/dev/mapper/root / btrfs rw,relatime 0 0",
      "/dev/mapper/root /home btrfs rw,relatime 0 0",
      "tmpfs /tmp tmpfs rw,nosuid 0 0",
      "tmpfs /home/me/ram\\040disk tmpfs rw 0 0",
    ].join("\n"),
  );

  it("finds the mount that holds a path, longest prefix first", () => {
    expect(filesystemTypeFor("/home/me/.cache/minnow-browser-perf", mounts)).toBe("btrfs");
    expect(filesystemTypeFor("/tmp/profile", mounts)).toBe("tmpfs");
    expect(filesystemTypeFor("/tmpfoo", mounts)).toBe("btrfs");
    expect(filesystemTypeFor("/home/me/ram disk/profile", mounts)).toBe("tmpfs");
  });

  it("treats tmpfs and ramfs as memory", () => {
    expect(isMemoryFilesystem("tmpfs")).toBe(true);
    expect(isMemoryFilesystem("ramfs")).toBe(true);
    expect(isMemoryFilesystem("ext4")).toBe(false);
    expect(isMemoryFilesystem(undefined)).toBe(false);
  });
});

describe("browser lane statistics and failures", () => {
  it("reports the median and a nearest-rank p95", () => {
    expect(summarize([5, 1, 4, 2, 3])).toEqual({ median: 3, p95: 5, best: 1, worst: 5, count: 5 });
    expect(summarize([1, 2, 3, 4]).median).toBe(2.5);
    expect(() => summarize([])).toThrow();
  });

  it("classifies the failure modes the baseline records", () => {
    const f = (name: string, message: string, timeout = false) =>
      classifyFailure({ name, message, timeout });
    expect(f("DeadlineError", "no answer", true)).toBe("timeout");
    expect(
      f(
        "QueryResourceLimitError",
        "Columnar table events_wide requested 75,139,744 accounted bytes",
      ),
    ).toBe("budget");
    expect(
      f(
        "StorageResourceLimitError",
        "temp page would reach 16385; the fixed safety limit is 16384",
      ),
    ).toBe("spill-limit");
    expect(f("StorageCorruptionError", "Temp owner record must be created at revision zero")).toBe(
      "storage-corruption",
    );
    expect(f("Error", "Out of Memory Error: could not allocate block")).toBe("out-of-memory");
    expect(f("TypeError", "something else")).toBe("error");
    expect(classifyFailure({ crashed: true })).toBe("tab-crash");
  });
});

describe("browser lane result checks", () => {
  const cell = (id: string) => {
    const match = analyticsCells(analyticsDataset(id.split("/")[0] ?? "")).find((c) => c.id === id);
    if (match === undefined) throw new Error(`Missing ${id}`);
    return match;
  };
  it.each([["--only"], ["--measure-margin=true", "--update"]])(
    "rejects a malformed CLI selection %j",
    (...args) => {
      expect(() => laneOptions(["--minnow=next-idb", "--scale=W50K", ...args])).toThrow(
        /Invalid option form/,
      );
    },
  );

  it("applies the float bound only to a declared aggregate and uses zero for a singleton", () => {
    const q = cell("S01/S_fact_fact").query;
    expect(floatBound(1, 1, true)).toBe(0);
    expect(floatBound(1, 1)).toBe(0);
    expect(floatBound(2, 2)).toBeCloseTo(2 ** -51, 28);
    for (const sql of [
      q.sql.replace("i.unit_price)", "i.unit_price ORDER BY i.item_id)"),
      q.sql.replace("SUM(i.quantity * i.unit_price)", "SUM(i.quantity)"),
      q.sql.replace("SUM(i.quantity * i.unit_price)", "MAX(i.quantity * i.unit_price)"),
    ]) {
      expect(() => floatCompanion({ ...q, sql })).toThrow(
        /missing declared unordered float8 aggregate/,
      );
    }
    expect(floatCompanion(cell("W50K/win_median_pct").query)).toBeUndefined();
  });

  it("refuses a constant in place of the declared outer window MAX", () => {
    const q = cell("W50K/win_running_sum").query;
    const sql = q.sql.replace("MAX(rs) AS mx", "CAST(123 AS DOUBLE PRECISION) AS mx");
    expect(sql).not.toBe(q.sql);
    expect(() => floatCompanion({ ...q, sql })).toThrow(/invalid declared float8 window/);
  });

  it("traces a declared float through the ranked CTE", () => {
    const q = cell("S01/S_q7").query;
    expect(floatCompanion(q)?.columns).toEqual(["revenue"]);
    const sql = q.sql.replace(
      "revenue, DENSE_RANK()",
      "CAST(123 AS DOUBLE PRECISION) AS revenue, DENSE_RANK()",
    );
    expect(sql).not.toBe(q.sql);
    expect(() => floatCompanion({ ...q, sql })).toThrow(
      /missing declared unordered float8 aggregate/,
    );
  });

  it.each([
    ["--update", "--provisional", "--final"],
    ["--update", "--measure-margin"],
    ["--measure-margin", "--provisional"],
    ["--measure-margin", "--final"],
    ["--limits", "--update"],
    ["--limits", "--measure-margin"],
  ])("rejects contradictory CLI flags %j %j", (...args) => {
    expect(() => laneOptions(["--minnow=next-idb", "--scale=W50K", ...args])).toThrow(/cannot/);
  });

  it("keeps #100's legacy digest verdict and approximate fallback without a SQL type check", () => {
    const ref = { hash: "old-ref", dump: [[123, 2679.6300000000265]] };
    const candidate = { hash: "old-candidate", dump: [[123, 2679.630000000013]] };
    expect(compareLegacyResults(ref, ref, false)).toBe("match");
    expect(compareLegacyResults(ref, candidate, false)).toBe("tolerance");
    expect(compareLegacyResults(ref, { ...candidate, dump: [[124, 2679.63]] }, false)).toBe(
      "mismatch",
    );
  });

  it("canonicalizes each engine's representation of the same value", () => {
    expect(canonicalValue("12.50", "decimal")).toBe(canonicalValue("12.5", "decimal"));
    expect(canonicalValue("12.50", "text")).not.toBe(canonicalValue("12.5", "text"));
    expect(canonicalValue("2024-01-01", "date")).toBe(
      canonicalValue(new Date("2024-01-01T00:00:00Z")),
    );
    expect(canonicalValue(true, "boolean")).toBe(canonicalValue(1, "boolean"));
    expect(canonicalValue(10n, "integer")).toBe(canonicalValue(10, "integer"));
  });
});

describe("next/ results in the lane's canonical form", () => {
  it("reads zone-less TIMESTAMP text as UTC whatever the host's zone", () => {
    const zone = process.env.TZ;
    process.env.TZ = "America/New_York";
    try {
      const utc = new Date("2024-01-01T10:00:00.123Z");
      expect(canonicalValue("2024-01-01T10:00:00.123456", "timestamp")).not.toBe(
        canonicalValue(utc),
      );
      expect(canonicalValue("2024-01-01 10:00:00.123", "timestamp")).toBe(canonicalValue(utc));
      expect(canonicalValue("2024-01-01T05:00:00.123-05:00", "timestamp")).toBe(
        canonicalValue(utc),
      );
    } finally {
      if (zone === undefined) delete process.env.TZ;
      else process.env.TZ = zone;
    }
  });
});

describe("generated-row check", () => {
  it("checks only the declared unordered LIMIT as a subset", () => {
    const query = WIDE_QUERIES.find(({ id }) => id === "scan_first_page");
    if (query === undefined) throw new Error("missing first-page workload");
    expect(generatedReferenceLimit(query.sql)).toBe(100);
    for (const extra of [
      "ORDER BY id",
      "WHERE id > 100",
      "JOIN dim_d03 ON events_wide.d03 = dim_d03.k",
    ]) {
      expect(generatedReferenceLimit(query.sql.replace("LIMIT", `${extra} LIMIT`))).toBeUndefined();
    }
    expect(generatedReferenceLimit(query.sql.replace(" LIMIT 100", ""))).toBeUndefined();
  });
});

describe("browser lane datasets", () => {
  it("covers every table at every configured scale in the independent manifest", () => {
    expect(Object.keys(DATASET_COUNTS).sort()).toEqual(
      ANALYTICS_DATASETS.map(({ id }) => id).sort(),
    );
    for (const dataset of ANALYTICS_DATASETS) {
      const population =
        dataset.kind === "W"
          ? {
              events_wide: dataset.rows,
              ...Object.fromEntries(dimensionTables().map(({ name, rows }) => [name, rows.length])),
            }
          : Object.fromEntries(
              datasetEntities(dataset.kind).map(({ name, rows }) => [name, rows(dataset.scale)]),
            );
      expect(DATASET_COUNTS[dataset.id], dataset.id).toEqual(population);
    }
  });

  it("generates the same values on every call", () => {
    const spec = wideSpec(200);
    expect(spec).toHaveLength(200);
    expect(wideSpec(500)).toHaveLength(500);
    const a = wideBatch(spec, 1000, 3, 1_000_000);
    const b = wideBatch(spec, 1000, 3, 1_000_000);
    expect(a).toEqual(b);
    const id = spec.find((c) => c.name === "id");
    const fk = spec.find((c) => c.name === "i20");
    expect(id && wideValue(id, 41, 100)).toBe(42);
    expect(fk && Number(wideValue(fk, 7, 100))).toBeLessThanOrEqual(100);
  });

  it("puts the wide spill shapes only on 1M-row tables, under both caps", () => {
    const w1m = analyticsCells(analyticsDataset("W1M")).map((c) => c.id);
    expect(w1m).toContain("W1M/spill_group_1m@64MiB");
    expect(w1m).toContain("W1M/spill_sort_wide_text@256MiB");
    expect(w1m).not.toContain("W1M/spill_group_1m");
    expect(analyticsCells(analyticsDataset("W500")).some((c) => c.query.family === "spill")).toBe(
      false,
    );
    expect(new Set(w1m).size).toBe(w1m.length);
    // The long texts are enough to spill on their own, under one smaller cap.
    expect(
      analyticsCells(analyticsDataset("T5K")).flatMap(({ id, budget }) => budget && id),
    ).toEqual(
      expect.arrayContaining([
        "T5K/spill_text_group@22MiB",
        "T5K/spill_text_distinct@22MiB",
        "T5K/spill_text_sort@22MiB",
      ]),
    );
  });

  it("substitutes row-relative offsets", () => {
    const query = WIDE_QUERIES.find((q) => q.id === "sort_deep_offset");
    expect(query && sqlFor(query, "minnow", 1_000_000)).toContain("OFFSET 900000");
  });
});

const workload = "a".repeat(64);
describe("browser lane baseline", () => {
  const observation = (
    minnowMs: number,
    referenceMs: number,
    extra: Partial<CellObservation["minnow"]> = {},
  ): CellObservation => ({
    cell: "W1M/q",
    workload,
    reference: "duckdb",
    minnow: { ok: true, timing: timing(minnowMs), check: "match", ...extra },
    referenceOutcome: { ok: true, timing: timing(referenceMs) },
  });

  it("keys profiles by OS, architecture and Chromium major", () => {
    expect(browserPerfProfile("151.0.7000.1", "linux", "x64", false)).toBe("linux-x64-chromium151");
    expect(browserPerfProfile("151.0.7000.1", "linux", "x64", true)).toBe(
      "linux-x64-chromium151-ci",
    );
    expect(() => browserPerfProfile("nightly")).toThrow();
  });

  it("cannot calibrate an overflowed ratio or threshold", () => {
    expect(() => calibrate(observation(Number.MAX_VALUE, 1e-6))).toThrow(
      /ratio must be a positive finite number/,
    );
    expect(() => calibrate(observation(Number.MAX_VALUE * 0.75, 1))).toThrow(
      /threshold must be a positive finite number/,
    );
  });

  it("calibrates a ratio with bounded headroom, and a known failure with its class", () => {
    const cell = calibrate(observation(40, 10));
    expect(cell.status).toBe("completes");
    expect(cell.ratio).toBe(4);
    expect(cell.threshold).toBeGreaterThanOrEqual(6);
    expect(cell.threshold).toBeLessThanOrEqual(12);
    expect(calibrate({ ...observation(1, 1), minnow: { ok: false, failure: "budget" } })).toEqual({
      workload,
      reference: "duckdb",
      status: "fails",
      failure: "budget",
    });
    expect(thresholdFor(timing(10), timing(10), true)).toBe(3);
  });

  it("flags only a ratio whose whole sampled range is past the threshold", () => {
    const baseline = {
      workload,
      reference: "duckdb" as const,
      status: "completes" as const,
      ratio: 4,
      threshold: 6,
    };
    expect(evaluate(observation(50, 10), baseline).map((v) => v.kind)).toEqual(["ok"]);
    const slow = evaluate(observation(100, 10), baseline);
    expect(slow.map((v) => v.kind)).toEqual(["ratio-regression"]);
    expect(slow[0]?.confirmable).toBe(true);
  });

  it("treats status changes, reopen failures and wrong results differently", () => {
    const completes = { workload, reference: "duckdb" as const, status: "completes" as const };
    const fails = {
      workload,
      reference: "duckdb" as const,
      status: "fails" as const,
      failure: "budget" as const,
    };
    const failed = { ...observation(1, 1), minnow: { ok: false, failure: "timeout" as const } };
    expect(evaluate(failed, completes)[0]).toMatchObject({
      kind: "newly-failing",
      confirmable: true,
      fatal: false,
    });
    expect(evaluate(failed, fails)[0]).toMatchObject({
      kind: "failure-changed",
      confirmable: false,
      fatal: false,
    });
    expect(evaluate(observation(1, 1), fails)[0]?.kind).toBe("newly-completing");
    const corrupt = { ...failed, minnow: { ...failed.minnow, reopenFailed: true } };
    expect(evaluate(corrupt, fails)[0]).toMatchObject({ kind: "reopen-failure", fatal: true });
    expect(evaluate(observation(1, 1, { check: "mismatch" }), completes)[0]).toMatchObject({
      kind: "wrong-result",
      fatal: true,
    });
    expect(evaluate(observation(1, 1), undefined)[0]).toMatchObject({
      kind: "uncalibrated",
      fatal: true,
    });
  });

  it("confirms only flags that repeat in the re-run", () => {
    const flag = (cell: string) => ({
      cell,
      kind: "ratio-regression" as const,
      fatal: false,
      confirmable: true,
      message: "",
    });
    expect(confirmedFlags([flag("a"), flag("b")], [flag("b")]).map((v) => v.cell)).toEqual(["b"]);
  });

  it("merges one profile's cells and keeps targets and other profiles", () => {
    const parsed = parseBrowserPerfBaseline({
      schemaVersion: 2,
      targets: { "W1M/q": { gate: "B", ratio: 1 } },
      limits: {
        "next-opfs": {
          recorded: "x",
          cells: { "W50K/q": { workload, coldMs: 10, warmMs: 5 }, "W50K/r": { pending: "why" } },
        },
      },
      profiles: {
        other: {
          provisional: false,
          recorded: "x",
          cells: {
            "W1M/q": { workload, reference: "duckdb", status: "completes", ratio: 2, threshold: 3 },
          },
        },
      },
    });
    const next = updatedBaseline(
      parsed,
      "mine",
      { "W1M/q": { workload, reference: "duckdb", status: "fails", failure: "budget" } },
      { provisional: true, recorded: "y" },
    );
    expect(next.targets).toEqual(parsed.targets);
    expect(next.limits).toEqual(parsed.limits);
    expect(next.limits["next-opfs"]?.cells["W50K/q"]).toEqual({ workload, coldMs: 10, warmMs: 5 });
    expect(next.profiles.other).toEqual(parsed.profiles.other);
    expect(next.profiles.mine?.cells["W1M/q"]?.status).toBe("fails");
    expect(() =>
      parseBrowserPerfBaseline({
        schemaVersion: 2,
        profiles: { p: { cells: { c: { status: "maybe" } } } },
      }),
    ).toThrow();
  });

  it("reports progress toward a target without judging it", () => {
    const minnow = { ok: true, timing: timing(40) };
    const reference = { ok: true, timing: timing(10) };
    expect(targetProgress({ gate: "B", ratio: 1 }, minnow, reference, undefined)).toBe(
      "B: ≤1×: 4× to go",
    );
    expect(targetProgress({ gate: "point", ms: 50 }, minnow, reference, undefined)).toBe(
      "point: ≤50 ms: met",
    );
    expect(
      targetProgress({ gate: "A", completes: true }, { ok: false }, reference, undefined),
    ).toBe("not met: fails");
  });
});

describe("lane options", () => {
  it("refuses an --only that names no cell, which would otherwise select every cell", () => {
    // A `cells=","` dispatch reaches the driver as `--update --only=,`.
    for (const only of [",", ",,,", ""])
      expect(() => laneOptions(["--update", `--only=${only}`])).toThrow(/--only/);
    expect(laneOptions(["--update"]).only).toEqual([]);
  });

  it("refuses an --only name that selects nothing at the chosen scale", () => {
    expect(() => laneOptions(["--only=lookup_point_pk,lookup_pont_pk"])).toThrow(
      "--only names no selected cell: lookup_pont_pk",
    );
    // W5M is only in the large scale; the point suite has no analytics query ids.
    expect(() => laneOptions(["--only=W5M/lookup_point_pk"])).toThrow("W5M/lookup_point_pk");
    expect(() => laneOptions(["--suite=point", "--only=lookup_point_pk"])).toThrow(
      "lookup_point_pk",
    );
  });

  it("selects a query on every dataset of the scale, and nothing else", () => {
    const names = "--only=lookup_point_pk,lookup_range_pk";
    expect(laneOptions(["--update", names]).selected).toEqual([
      "W1M/lookup_point_pk",
      "W1M/lookup_range_pk",
      "W500/lookup_point_pk",
      "W500/lookup_range_pk",
    ]);
    expect(laneOptions(["--scale=large", names]).selected).toEqual([
      "W5M/lookup_point_pk",
      "W5M/lookup_range_pk",
    ]);
  });

  it("defaults rebuild variants to analytics, supports point/all, and keeps legacy's default", () => {
    expect(laneOptions([]).minnowVariant).toBe("legacy");
    expect(laneOptions([]).selected.some((cell) => cell.startsWith("point/"))).toBe(true);
    for (const variant of ["next-opfs", "next-idb"]) {
      const options = laneOptions([`--minnow=${variant}`]);
      expect(options.suite).toBe("analytics");
      expect(options.selected.length).toBeGreaterThan(0);
      expect(options.selected.some((cell) => cell.startsWith("point/"))).toBe(false);
      const point = laneOptions([`--minnow=${variant}`, "--suite=point"]);
      expect(point.pointSelected).toBe(true);
      expect(point.selected.every((cell) => cell.startsWith("point/"))).toBe(true);
      expect(point.selected).not.toContain("point/pk_read_compacted");
      expect(point.selected).not.toContain("point/pk_read_after_2k_writes");
      for (const unsupported of ["pk_read_compacted", "pk_read_after_2k_writes"]) {
        expect(() =>
          laneOptions([`--minnow=${variant}`, "--suite=point", `--only=${unsupported}`]),
        ).toThrow(`unsupported on ${variant}`);
      }
      const all = laneOptions([`--minnow=${variant}`, "--suite=all"]);
      expect(all.pointSelected).toBe(true);
      expect(all.selected.some((cell) => cell.startsWith("point/"))).toBe(true);
      expect(all.selected.some((cell) => !cell.startsWith("point/"))).toBe(true);
    }
    expect(() => laneOptions(["--minnow=next"])).toThrow("--minnow must be one of");
    expect(() => laneOptions(["--minnow=next-idb", "--with-sqlite"])).toThrow(
      "only with --minnow=legacy",
    );
    expect(() => laneOptions(["--limits"])).toThrow("--limits requires next-opfs or next-idb");
    expect(laneOptions(["--minnow=legacy", "--with-sqlite"]).flag("with-sqlite")).toBe(true);
    expect(() => laneOptions(["--minnow=legacy", "--with-competitors"])).toThrow(
      "only with --minnow=next-opfs or next-idb",
    );
    expect(laneOptions(["--minnow=next-opfs", "--with-competitors"]).flag("with-competitors")).toBe(
      true,
    );
  });
});
