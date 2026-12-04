import { createHash } from "node:crypto";
import { describe, expect, it } from "vitest";
import { PGlite } from "@electric-sql/pglite";
import { commerceEntities } from "../apps/site/bench/benchmark.ts";
import {
  ANALYTICS_DATASETS,
  analyticsCells,
  analyticsDataset,
  sqlFor,
  STAR_TABLES,
  WIDE_QUERIES,
} from "./browser-perf/catalogue.ts";
import { DATASET_COUNTS } from "./browser-perf/dataset-counts.ts";
import { canonicalValue, digestResult } from "./browser-perf/page/canonical.ts";
import { nextResultView } from "./browser-perf/page/next-engine.ts";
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
  compareAnalytics,
  consumeWideExport,
  generatedRowMismatch,
  generatedSubsetLimit,
} from "./lib/browser-perf-comparison.mts";
import { floatBound, floatCompanion } from "./lib/browser-perf-float.mts";
import { laneOptions } from "./lib/browser-perf-options.mts";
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
  const noPg = (): never => {
    throw new Error("Unexpected PostgreSQL lookup");
  };
  const evidence = (names: string[], types: string[], dump: Array<Array<number | string>>) => ({
    names,
    types,
    rows: dump.length,
    columns: names.length,
    dump,
  });

  it.each([["--only"], ["--measure-margin=true", "--update"]])(
    "rejects a malformed CLI selection %j",
    (...args) => {
      expect(() => laneOptions(["--minnow=next-idb", "--scale=W50K", ...args])).toThrow(
        /Invalid option form/,
      );
    },
  );

  it("rejects a change to the singleton SUM rather than budgeting a rounding error", async () => {
    const q = cell("W50K/agg_highcard_text");
    const key = "s:row-36522";
    const row = [key, "n:1e0", 999.99];
    const reference = {
      ...evidence(["h00", "n", "s"], ["varchar", "bigint", "double"], [row]),
      companion: evidence(
        ["h00", "n0", "s0", "v0"],
        ["varchar", "bigint", "double", "double"],
        [[key, "n:1e0", 999.99, 999.99]],
      ),
    };
    const candidate = { ...reference, types: ["text", "bigint", "double precision"] };
    await expect(compareAnalytics(q, reference, candidate, "next-idb", noPg)).resolves.toBe(
      "match",
    );
    await expect(
      compareAnalytics(
        q,
        reference,
        { ...candidate, dump: [[...row.slice(0, 2), 999.9900005000001]] },
        "next-idb",
        noPg,
      ),
    ).resolves.toBe("mismatch");
  });

  it("checks all float samples and rejects a dropped join row or off-by-one companion", async () => {
    const q = cell("W50K/join_fact_fact_text");
    const sum = 25133604022.985897;
    const row = ["n:5e4", sum];
    const companion = evidence(
      ["n0", "s0", "v0"],
      ["bigint", "double", "double"],
      [["n:5e4", 25133604023, sum]],
    );
    const sample = evidence(["n", "s"], ["bigint", "double"], [row]);
    const duck = {
      ...sample,
      companion,
      sampleAnswers: [sample, sample],
    };
    const got = ["n:5e4", 25133604022.986126];
    const own = evidence(["n", "s"], ["bigint", "double precision"], [got]);
    const minnow = { ...duck, ...own, sampleAnswers: [own, own] };
    const check = (answer: typeof minnow) => compareAnalytics(q, duck, answer, "next-idb", noPg);
    await expect(check(minnow)).resolves.toBe("match");
    await expect(
      check({
        ...minnow,
        sampleAnswers: [own, { ...own, dump: [["n:49999e0", 25133603522.986126]] }],
      }),
    ).resolves.toBe("mismatch");
    await expect(
      check({
        ...minnow,
        companion: { ...companion, dump: [["n:50001e0", 25133604023, sum]] },
      }),
    ).resolves.toBe("mismatch-unverifiable");
    await expect(
      check({
        ...minnow,
        sampleAnswers: [own, { ...own, dump: [["n:5e4", 25133573159.994427]] }],
        companion: { ...companion, dump: [["n:5e4", 16810025362977254, sum]] },
      }),
    ).resolves.toBe("mismatch-unverifiable");
  });

  it("rejects a running sum shifted by one row", async () => {
    const q = cell("W50K/win_running_sum");
    // One partition, operands 2, 5, 11. Prefixes are 2, 7, 18, not 0, 2, 7.
    const companion = evidence(
      ["id", "n", "s", "value", "mx"],
      ["bigint", "bigint", "double", "double", "double"],
      [
        ["n:-1e0", "n:3e0", 27, 27, 18],
        ["n:1e0", "n:1e0", 2, 2, "null"],
        ["n:2e0", "n:2e0", 7, 7, "null"],
        ["n:3e0", "n:3e0", 18, 18, "null"],
      ],
    );
    const duck = {
      ...evidence(["n", "total", "mx"], ["bigint", "double", "double"], [["n:3e0", 27, 18]]),
      companion,
    };
    const minnow = { ...duck, types: ["bigint", "double precision", "double precision"] };
    await expect(compareAnalytics(q, duck, minnow, "next-idb", noPg)).resolves.toBe("match");
    await expect(
      compareAnalytics(q, duck, { ...minnow, dump: [["n:3e0", 9, 7]] }, "next-idb", noPg),
    ).resolves.toBe("mismatch");
  });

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
  ])("rejects contradictory CLI flags %j %j", (...args) => {
    expect(() => laneOptions(["--minnow=next-idb", "--scale=W50K", ...args])).toThrow(/cannot/);
  });

  it.each([2_000, 2_001])(
    "rejects matching descending results for ASC at %i rows",
    async (rows) => {
      const q = cell("W50K/sort_full_text");
      const digest = await digestResult(
        {
          rows,
          columns: 2,
          names: ["id", "h01"],
          sqlType: (c) => (c === 0 ? "bigint" : "varchar"),
          get: (r, c) => (c === 0 ? rows - r : "same"),
        },
        true,
      );
      const reference = {
        ...digest,
        hash:
          digest.hash ??
          createHash("sha256")
            .update(digest.canonical?.join("") ?? "")
            .digest("hex"),
      };
      await expect(
        compareAnalytics(
          q,
          reference,
          { ...reference, types: ["bigint", "text"] },
          "next-idb",
          noPg,
        ),
      ).resolves.toBe("mismatch");
    },
  );

  it("rejects identical large arrays with missing columns", async () => {
    const q = cell("W50K/sort_full_text");
    const chunk = "[]\n".repeat(2_001);
    const reference = {
      rows: 2_001,
      columns: 2,
      names: ["id", "h01"],
      types: ["bigint", "varchar"],
      canonical: [chunk],
      hash: createHash("sha256").update(chunk).digest("hex"),
    };
    await expect(
      compareAnalytics(q, reference, { ...reference, types: ["bigint", "text"] }, "next-idb", noPg),
    ).resolves.toBe("mismatch-unverifiable");
  });

  it("distinguishes DuckDB HUGEINT from a DECIMAL carried by identical Arrow metadata", async () => {
    const q = cell("S01/S_m2m");
    const reference = evidence(
      ["supplier_id", "n", "units"],
      ["integer", "bigint", "hugeint"],
      [["n:7e0", "n:3e0", "n:12e0"]],
    );
    const candidate = { ...reference, types: ["integer", "bigint", "bigint"] };
    const actual = await Promise.all([
      compareAnalytics(q, reference, candidate, "next-idb", noPg),
      compareAnalytics(
        q,
        { ...reference, types: ["integer", "bigint", "decimal(38,0)"] },
        candidate,
        "next-idb",
        noPg,
      ),
    ]);
    expect(actual).toEqual(["match", "mismatch"]);
  });

  it("rejects a narrower SQL integer even when every value fits", async () => {
    const q = cell("S01/S_q6");
    const ref = evidence(["customer_id", "orders"], ["integer", "bigint"], [["n:14e0", "n:5e0"]]);
    await expect(compareAnalytics(q, ref, ref, "next-idb", noPg)).resolves.toBe("match");
    await expect(
      compareAnalytics(q, ref, { ...ref, types: ["integer", "integer"] }, "next-idb", noPg),
    ).resolves.toBe("mismatch");
  });

  it("hashes unordered rows as sorted, framed canonical values including duplicates", async () => {
    const rows = [
      [16, 5],
      [14, 5],
      [16, 5],
    ];
    const digest = await digestResult(
      {
        rows: rows.length,
        columns: 2,
        names: ["customer_id", "orders"],
        get: (row, column) => rows[row]?.[column],
      },
      false,
    );
    const expected = '["n:14e0","n:5e0"]\n["n:16e0","n:5e0"]\n["n:16e0","n:5e0"]\n';
    expect(digest.hash).toBe(createHash("sha256").update(expected).digest("hex"));
  });

  it("uses the entire canonical sequence even when a large result has the same digest", async () => {
    const q = cell("S1/S_q6");
    const rows = 8_200;
    const result = await digestResult(
      {
        rows,
        columns: 2,
        names: ["customer_id", "orders"],
        sqlType: (column) => (column === 0 ? "integer" : "bigint"),
        kind: () => "integer",
        get: (row, column) => (column === 0 ? row + 1 : 5),
      },
      false,
    );
    if (result.canonical === undefined) throw new Error("expected multiple canonical chunks");
    const base = { ...result, hash: "same SHA-256" };
    const altered = result.canonical.map((chunk, index) =>
      index === 1 ? chunk.replace("n:5e0", "n:3e0") : chunk,
    );
    await expect(compareAnalytics(q, base, base, "next-idb", noPg)).resolves.toBe("match");
    await expect(
      compareAnalytics(q, base, { ...base, canonical: altered }, "next-idb", noPg),
    ).resolves.toBe("mismatch");
  });

  it("requires the PostgreSQL cohort type, exact instant and exact quarter-unit revenue", async () => {
    const q = cell("S01/S_q8");
    const reference = evidence(
      ["cohort_month", "customers", "revenue"],
      ["date", "bigint", "double"],
      [["t:17119296e5", "n:1e0", 265980]],
    );
    const good = {
      ...reference,
      types: ["timestamp without time zone", "bigint", "double precision"],
    };
    const check = (candidate: typeof good) =>
      compareAnalytics(q, reference, candidate, "next-opfs", noPg);
    await expect(check(good)).resolves.toBe("match");
    await expect(check(reference)).resolves.toBe("mismatch");
    await expect(
      check({ ...good, types: ["timestamp with time zone", ...good.types.slice(1)] }),
    ).resolves.toBe("mismatch");
    await expect(
      check({ ...good, dump: [["t:1711929600000001e-3", "n:1e0", 265980]] }),
    ).resolves.toBe("mismatch");
    await expect(check({ ...good, dump: [["t:17119296e5", "n:1e0", 265980.00001]] })).resolves.toBe(
      "mismatch",
    );
  });

  it("compares the exact PostgreSQL rate even when distinct NUMERICs round to one DOUBLE", async () => {
    const pg = new PGlite();
    try {
      const q = cell("S01/S_q10");
      const reference = evidence(
        ["category", "items", "returns", "return_rate"],
        ["varchar", "bigint", "bigint", "double"],
        [["s:Hardware", "n:6e3", "n:1e3", 1 / 6]],
      );
      const candidate = (rate: string) => ({
        ...reference,
        types: ["text", "bigint", "bigint", "numeric"],
        dump: [["s:Hardware", "n:6e3", "n:1e3", canonicalValue(rate, "decimal")]],
      });
      const correct = "0.16666666666666666667";
      const wrong = "0.16666666666666666668";
      expect(Number(correct)).toBe(Number(wrong));
      await expect(
        compareAnalytics(q, reference, candidate(correct), "next-opfs", () => pg),
      ).resolves.toBe("match");
      await expect(
        compareAnalytics(q, reference, candidate(wrong), "next-opfs", () => pg),
      ).resolves.toBe("mismatch");
      await expect(
        compareAnalytics(
          q,
          {
            ...reference,
            dump: [["s:Hardware", "n:6e3", "n:1e3", 0.167]],
          },
          candidate(correct),
          "next-opfs",
          () => pg,
        ),
      ).resolves.toBe("mismatch-unverifiable");
    } finally {
      await pg.close();
    }
  });

  it("keeps #100's legacy digest verdict and approximate fallback without a SQL type check", async () => {
    const q = cell("W50K/join_fact_fact_int");
    const ref = { hash: "old-ref", dump: [[123, 2679.6300000000265]] };
    const candidate = { hash: "old-candidate", dump: [[123, 2679.630000000013]] };
    await expect(compareAnalytics(q, ref, ref, "legacy", noPg)).resolves.toBe("match");
    await expect(compareAnalytics(q, ref, candidate, "legacy", noPg)).resolves.toBe("tolerance");
    await expect(
      compareAnalytics(q, ref, { ...candidate, dump: [[124, 2679.63]] }, "legacy", noPg),
    ).resolves.toBe("mismatch");
  });

  it("checks the exact NUMERIC AVG and rejects a DuckDB AVG two binary64 steps away", async () => {
    const pg = new PGlite();
    try {
      const q = cell("W50K/agg_numeric_sum");
      const exact = "n:-78313042e-7";
      const sums = [
        "n:24875978632e-2",
        "n:2498242488105e-2",
        "n:25027912668e-2",
        "n:2504482626967e-2",
      ];
      const names = ["s0", "s1", "s2", "s3", "a4"];
      const minnow = evidence(names, Array<string>(5).fill("numeric"), [[...sums, exact]]);
      const duck = (avg: number) => ({
        ...evidence(names, [...Array<string>(4).fill("decimal(38,2)"), "double"], [[...sums, avg]]),
        numericAverageInputs: ["-391565.21", "50000"] as const,
      });
      const check = (avg: number) => compareAnalytics(q, duck(avg), minnow, "next-idb", () => pg);
      await expect(check(-7.8313042)).resolves.toBe("match");
      await expect(check(-7.831304200000001)).resolves.toBe("match");
      await expect(check(-7.831304200000002)).resolves.toBe("mismatch-unverifiable");
      const cold = duck(-7.8313042);
      const judgeWarm = (warm: number) =>
        compareAnalytics(
          q,
          {
            ...cold,
            sampleAnswers: [cold, duck(warm)],
          },
          { ...minnow, sampleAnswers: [minnow, minnow] },
          "next-idb",
          () => pg,
        );
      await expect(judgeWarm(-7.831304199999999)).resolves.toBe("match");
      await expect(judgeWarm(-7.831304199999998)).resolves.toBe("mismatch-unverifiable");
    } finally {
      await pg.close();
    }
  });

  it("bounds the declared W5M float SUM but still rejects a one-unit change in the integer numerator", async () => {
    const q = cell("W5M/scan_proj3_agg");
    const count = 2_500_364;
    const sum = 11_252_440;
    const reference = {
      ...evidence(
        ["n", "s", "a"],
        ["bigint", "double", "double"],
        [["n:2500364e0", 15.11, sum / count]],
      ),
      companion: evidence(
        ["n0", "s0", "v0"],
        ["bigint", "double", "double"],
        [["n:2500364e0", 20, 15.11]],
      ),
    };
    const check = (s: number, a: number) =>
      compareAnalytics(
        q,
        reference,
        {
          ...reference,
          types: ["bigint", "double precision", "double precision"],
          dump: [["n:2500364e0", s, a]],
        },
        "next-opfs",
        noPg,
      );
    await expect(check(15.11, sum / count)).resolves.toBe("match");
    await expect(check(15.1100000001, sum / count)).resolves.toBe("match");
    await expect(check(15.110001, sum / count)).resolves.toBe("mismatch");
    await expect(check(15.11, (sum + 1) / count)).resolves.toBe("mismatch");
  });

  it("requires comparable floating results in descending order", async () => {
    const q = cell("S01/S_q5");
    const reference = {
      ...evidence(
        ["category", "net_revenue"],
        ["varchar", "double"],
        [
          ["s:p", 4],
          ["s:q", 4],
          ["s:z", 3],
        ],
      ),
      companion: evidence(
        ["category", "n0", "s0", "v0"],
        ["varchar", "bigint", "double", "double"],
        [
          ["s:p", "n:1e0", 4, 4],
          ["s:q", "n:1e0", 4, 4],
          ["s:z", "n:1e0", 3, 3],
        ],
      ),
    };
    const check = (dump: typeof reference.dump) =>
      compareAnalytics(
        q,
        reference,
        {
          ...reference,
          types: ["text", "double precision"],
          dump,
        },
        "next-opfs",
        noPg,
      );
    await expect(
      check([
        ["s:p", 4.000000001],
        ["s:q", 4.000000001],
        ["s:z", 3],
      ]),
    ).resolves.toBe("mismatch");
    await expect(
      check([
        ["s:p", 4.000000001],
        ["s:q", 4],
        ["s:z", 3],
      ]),
    ).resolves.toBe("mismatch");
    await expect(
      check([
        ["s:p", 4],
        ["s:q", 4.000000001],
        ["s:z", 3],
      ]),
    ).resolves.toBe("mismatch");
    await expect(
      check([
        ["s:z", 3],
        ["s:q", 4],
        ["s:p", 4],
      ]),
    ).resolves.toBe("mismatch");
  });

  it("lets verified ties exchange places at a top-k cutoff but rejects a singleton stealing its score", async () => {
    const original = cell("W50K/agg_highcard_text");
    const q = {
      ...original,
      query: { ...original.query, sql: original.query.sql.replace("LIMIT 100", "LIMIT 1") },
    };
    const companion = evidence(
      ["h00", "n0", "s0", "v0"],
      ["varchar", "bigint", "double", "double"],
      [
        ["s:a", "n:2e0", 2, 2],
        ["s:b", "n:2e0", 2, 2],
        ["s:c", "n:1e0", 0.014, 0.014],
      ],
    );
    const duck = {
      ...evidence(["h00", "n", "s"], ["varchar", "bigint", "double"], [["s:a", "n:2e0", 2]]),
      companion,
    };
    const check = (key: string, value: number) =>
      compareAnalytics(
        q,
        duck,
        {
          ...duck,
          types: ["text", "bigint", "double precision"],
          dump: [[key, key === "s:c" ? "n:1e0" : "n:2e0", value]],
        },
        "next-idb",
        noPg,
      );
    await expect(check("s:b", 2 - 2 ** -52)).resolves.toBe("match");
    await expect(check("s:c", 0.014)).resolves.toBe("mismatch");
    await expect(check("s:c", 2)).resolves.toBe("mismatch");
  });

  it("canonicalizes each engine's representation of the same value", async () => {
    expect(canonicalValue("12.50", "decimal")).toBe(canonicalValue("12.5", "decimal"));
    expect(canonicalValue("12.50", "text")).not.toBe(canonicalValue("12.5", "text"));
    expect(canonicalValue("2024-01-01", "date")).toBe(
      canonicalValue(new Date("2024-01-01T00:00:00Z")),
    );
    expect(canonicalValue(true, "boolean")).toBe(canonicalValue(1, "boolean"));
    expect(canonicalValue(10n, "integer")).toBe(canonicalValue(10, "integer"));
    const rows = [
      [1, "a"],
      [2, "b"],
    ];
    const view = (data: Array<Array<number | string>>) => ({
      names: ["a", "b"],
      rows: data.length,
      columns: 2,
      get: (r: number, c: number) => data[r]?.[c],
    });
    expect((await digestResult(view(rows), false)).hash).toBe(
      (await digestResult(view([...rows].reverse()), false)).hash,
    );
    expect((await digestResult(view(rows), true)).hash).not.toBe(
      (await digestResult(view([...rows].reverse()), true)).hash,
    );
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

  it("digests next/'s value forms like DuckDB's forms of the same values", async () => {
    // int8 bigint, NUMERIC text at scale 0 and 24 (PostgreSQL's scale for COUNT * 1.0 / COUNT),
    // zone-less timestamp and date text, against DuckDB's doubles and Dates.
    const values = [
      7n,
      "5",
      "0.250000000000000000000000",
      "2024-01-01T10:00:00",
      "2024-01-01",
      null,
    ];
    const kinds = ["int64", "decimal", "decimal", "timestamp", "date", "decimal"];
    let decoded = 0;
    const result = {
      rowCount: 1,
      columns: kinds.map((kind, i) => ({ name: `c${String(i)}`, type: { kind } })),
      values: (column: number) => {
        decoded++;
        return [values[column]];
      },
    };
    const next = nextResultView(result as unknown as Parameters<typeof nextResultView>[0]);
    expect(decoded).toBe(0);
    const duck = [
      7,
      5,
      0.25,
      new Date("2024-01-01T10:00:00Z"),
      new Date("2024-01-01T00:00:00Z"),
      null,
    ];
    const duckView = {
      names: next.names,
      rows: 1,
      columns: duck.length,
      get: (_: number, c: number) => duck[c],
    };
    expect((await digestResult(next, true)).hash).toBe((await digestResult(duckView, true)).hash);
  });
});

describe("generated-row check", () => {
  const spec = wideSpec(200);
  const names = spec.map((column) => column.name);
  const view = (rows: unknown[][]) => ({
    names,
    rows: rows.length,
    columns: names.length,
    get: (r: number, c: number) => rows[r]?.[c],
  });
  const row = (id: number): unknown[] => spec.map((column) => wideValue(column, id - 1, 1000));

  it("accepts real rows in any order, in each engine's representation", () => {
    expect(generatedRowMismatch(view([row(42), row(7)]), 200, 1000, 2)).toBeUndefined();
    const duck = row(42).map((value, c) =>
      spec[c]?.family === "ts" ? new Date(Number(value)) : value,
    );
    expect(generatedRowMismatch(view([duck]), 200, 1000, 1)).toBeUndefined();
  });

  it("checks only the declared unordered LIMIT as a subset", () => {
    const query = WIDE_QUERIES.find(({ id }) => id === "scan_first_page");
    if (query === undefined) throw new Error("missing first-page workload");
    expect(generatedSubsetLimit(query)).toBe(100);
    expect(() =>
      generatedSubsetLimit({ ...query, sql: query.sql.replace("LIMIT", "ORDER BY id LIMIT") }),
    ).toThrow(/declared unordered LIMIT/);
    expect(() =>
      generatedSubsetLimit({ ...query, sql: query.sql.replace(" LIMIT 100", "") }),
    ).toThrow(/declared unordered LIMIT/);
    expect(() => generatedSubsetLimit({ ...query, id: "sort_full_text" })).toThrow(
      /declared unordered LIMIT/,
    );
  });

  it("rejects a changed value, a repeated row and an id outside the table", () => {
    const changed = row(42);
    changed[names.indexOf("n03")] = "0.01";
    expect(generatedRowMismatch(view([changed]), 200, 1000, 1)).toMatch(/^id 42 n03:/);
    expect(generatedRowMismatch(view([row(3), row(3)]), 200, 1000, 2)).toBe("id 3 twice");
    const outside = row(5);
    outside[0] = 1001;
    expect(generatedRowMismatch(view([outside]), 200, 1000, 1)).toBe("row 0: id 1001");
    const good = Array.from({ length: 100 }, (_, i) => row(i + 1));
    expect(generatedRowMismatch(view(good), 200, 1000)).toBeUndefined();
    expect(generatedRowMismatch(view(good.slice(1)), 200, 1000)).toBe("expected 100 rows, got 99");
    const shifted = row(42);
    shifted[1] = Number(shifted[1]) + 1;
    expect(generatedRowMismatch(view([shifted]), 200, 1000, 1)).toMatch(/^id 42 ts:/);
    const duplicate = { ...view([row(42)]), names: [...names.slice(0, -1), "id"] };
    expect(generatedRowMismatch(duplicate, 200, 1000, 1)).toBe("wrong wide schema");
  });

  it("verifies every export batch, not just row counts, ids and nullness", async () => {
    const width = { columns: 200, rows: 2 } as const;
    const one = spec.map((column) => wideValue(column, 0, width.rows));
    const two = spec.map((column) => wideValue(column, 1, width.rows));
    async function* stream(second: unknown[]) {
      yield view([one]);
      yield view([second]);
    }
    await expect(consumeWideExport(stream(two), width)).resolves.toMatchObject({ rows: 2 });
    await expect(consumeWideExport(stream(one), width)).rejects.toThrow("id 1 twice");
    await expect(
      consumeWideExport(stream([...two.slice(0, -1), "changed"]), width),
    ).rejects.toThrow(/^id 2 x46:/);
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
              commerceEntities
                .filter(({ name }) => STAR_TABLES.includes(name))
                .map(({ name, rows }) => [name, rows(dataset.scale)]),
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

  it("puts the spill shapes only on 1M-row tables, under both caps", () => {
    const w1m = analyticsCells(analyticsDataset("W1M")).map((c) => c.id);
    expect(w1m).toContain("W1M/spill_group_1m@64MiB");
    expect(w1m).toContain("W1M/spill_sort_wide_text@256MiB");
    expect(w1m).not.toContain("W1M/spill_group_1m");
    expect(analyticsCells(analyticsDataset("W500")).some((c) => c.query.family === "spill")).toBe(
      false,
    );
    expect(new Set(w1m).size).toBe(w1m.length);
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

  it("runs the rebuild on the analytics suite only, and keeps legacy's default", () => {
    expect(laneOptions([]).minnowVariant).toBe("legacy");
    expect(laneOptions([]).selected.some((cell) => cell.startsWith("point/"))).toBe(true);
    for (const variant of ["next-opfs", "next-idb"]) {
      const options = laneOptions([`--minnow=${variant}`]);
      expect(options.suite).toBe("analytics");
      expect(options.selected.length).toBeGreaterThan(0);
      expect(options.selected.some((cell) => cell.startsWith("point/"))).toBe(false);
      for (const suite of ["point", "all"])
        expect(() => laneOptions([`--minnow=${variant}`, `--suite=${suite}`])).toThrow(
          "runs only --suite=analytics",
        );
    }
    expect(() => laneOptions(["--minnow=next"])).toThrow("--minnow must be one of");
  });
});
