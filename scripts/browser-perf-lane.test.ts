import { describe, expect, it } from "vitest";
import { PGlite } from "@electric-sql/pglite";
import {
  analyticsCells,
  analyticsDataset,
  POINT_CELLS,
  sqlFor,
  WIDE_QUERIES,
} from "./browser-perf/catalogue.ts";
import { canonicalValue, digestResult, type ValueKind } from "./browser-perf/page/canonical.ts";
import { nextResultView } from "./browser-perf/page/next-engine.ts";
import { consumeWideExport, generatedRowMismatch } from "./browser-perf/page/wide-check.ts";
import { wideBatch, wideSpec, wideValue } from "./browser-perf/page/wide-data.ts";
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
import { compareNumericRatio } from "./lib/browser-perf-numeric.mts";
import { laneOptions } from "./lib/browser-perf-options.mts";
import {
  classifyFailure,
  compareCohortMonth,
  compareResults,
  summarize,
} from "./lib/browser-perf-results.mts";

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
  it("requires each engine's cohort type and the exact same month start", () => {
    const digest = (kind: ValueKind, month: string) =>
      digestResult(
        {
          names: ["cohort_month", "revenue"],
          rows: 1,
          columns: 2,
          kind: (c) => (c === 0 ? kind : "float"),
          get: (_, c) => (c === 0 ? month : 119.25),
        },
        true,
      );
    const reference = digest("date", "2024-04-01");
    const good = digest("timestamp", "2024-04-01 00:00:00");
    const zoned = digest("timestamptz", "2024-04-01 00:00:00+00");
    expect(good.hash).toBe(zoned.hash);
    expect(compareCohortMonth(reference, good)).toBe("match");
    expect(compareCohortMonth(reference, zoned)).toBe("mismatch");
    expect(compareCohortMonth(reference, reference)).toBe("mismatch");
    expect(compareCohortMonth(good, good)).toBe("mismatch");
    expect(compareCohortMonth(reference, digest("timestamp", "2024-04-01 00:00:00.000001"))).toBe(
      "mismatch",
    );
  });

  it("compares the exact PostgreSQL rate even when distinct NUMERICs round to one DOUBLE", async () => {
    const pg = new PGlite();
    try {
      const reference = {
        names: ["category", "items", "returns", "return_rate"],
        dump: [["s:Hardware", "n:6e3", "n:1e3", 1 / 6]],
      };
      const candidate = (rate: string) => ({
        ...reference,
        dump: [["s:Hardware", "n:6e3", "n:1e3", canonicalValue(rate, "decimal")]],
      });
      const correct = "0.16666666666666666667";
      const wrong = "0.16666666666666666668";
      expect(Number(correct)).toBe(Number(wrong));
      await expect(compareNumericRatio(pg, "S_q10", reference, candidate(correct))).resolves.toBe(
        "match",
      );
      await expect(compareNumericRatio(pg, "S_q10", reference, candidate(wrong))).resolves.toBe(
        "mismatch",
      );
      await expect(
        compareNumericRatio(
          pg,
          "S_q10",
          {
            ...reference,
            dump: [["s:Hardware", "n:6e3", "n:1e3", 0.167]],
          },
          candidate(correct),
        ),
      ).resolves.toBe("mismatch");
    } finally {
      await pg.close();
    }
  });

  it("requires legacy's rate to equal the nearest PostgreSQL double, not DuckDB's adjacent double", async () => {
    const pg = new PGlite();
    try {
      const nearest = 0.16666666666666666;
      const adjacent = 0.16666666666666669;
      const result = (rate: number, items = "n:6e3") => ({
        names: ["category", "items", "returns", "return_rate"],
        dump: [["s:Hardware", items, "n:1e3", rate]],
      });
      const reference = result(adjacent);
      await expect(
        compareNumericRatio(pg, "S_q10", reference, result(nearest), true),
      ).resolves.toBe("match");
      await expect(
        compareNumericRatio(pg, "S_q10", reference, result(adjacent), true),
      ).resolves.toBe("mismatch");
      await expect(
        compareNumericRatio(pg, "S_q10", reference, result(nearest, "n:6001e0"), true),
      ).resolves.toBe("mismatch");
    } finally {
      await pg.close();
    }
  });

  it("rejects a permutation under a total order", () => {
    const digest = (data: number[]) =>
      digestResult(
        {
          names: ["id"],
          rows: data.length,
          columns: 1,
          get: (r) => data[r],
        },
        true,
      );
    expect(compareResults(digest([1, 2]), digest([2, 1]), true)).toBe("mismatch");
  });

  it("rejects a one-cent error and a one-second timestamp error", () => {
    const digest = (value: unknown, kind: ValueKind) =>
      digestResult(
        {
          names: ["value"],
          rows: 1,
          columns: 1,
          kind: () => kind,
          get: () => value,
        },
        true,
      );
    expect
      .soft(
        compareResults(
          digest("24982424881.05", "decimal"),
          digest("24982424881.06", "decimal"),
          true,
        ),
      )
      .toBe("mismatch");
    expect
      .soft(
        compareResults(
          digest(new Date(1704067200000), "timestamp"),
          digest("2024-01-01 00:00:01.000", "timestamp"),
          true,
        ),
      )
      .toBe("mismatch");
    expect(
      compareResults(
        digest(9007199254740992n, "integer"),
        digest(9007199254740993n, "integer"),
        true,
      ),
    ).toBe("mismatch");
  });

  it("accepts equal hashes and float noise, and rejects different values", () => {
    expect(compareResults({ hash: "a" }, { hash: "a" }, true)).toBe("match");
    const reference = { hash: "a", names: ["id", "x", "float"], dump: [[1, "x", 0.1 + 0.2]] };
    const candidate = { ...reference, hash: "b", dump: [[1, "x", 0.3]] };
    expect(compareResults(reference, candidate, true, ["float"])).toBe("tolerance");
    expect(compareResults(reference, candidate, true)).toBe("mismatch");
    expect(
      compareResults(reference, { ...candidate, dump: [[1, "x", 0.31]] }, true, ["float"]),
    ).toBe("mismatch");
    expect(
      compareResults(reference, { ...reference, names: ["id", "id", "float"] }, true, ["float"]),
    ).toBe("mismatch");
    expect(compareResults({ hash: "a" }, { hash: "b" }, false)).toBe("mismatch-unverifiable");
  });

  it("separates tie reordering from a wrong order", () => {
    const reference = {
      hash: "a",
      names: ["label", "key"],
      dump: [
        ["p", 1],
        ["q", 1],
      ],
    };
    const reversed = {
      ...reference,
      hash: "b",
      dump: [
        ["q", 1],
        ["p", 1],
      ],
    };
    expect(compareResults(reference, reversed, true, ["key"], "key")).toBe("ties");
    expect(compareResults(reference, reversed, false)).toBe("tolerance");
    expect(
      compareResults(
        {
          ...reference,
          dump: [
            ["p", 1.0000000000001],
            ["q", 1],
          ],
        },
        reversed,
        true,
        ["key"],
        "key",
      ),
    ).toBe("mismatch");
  });

  it("canonicalizes each engine's representation of the same value", () => {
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
    expect(digestResult(view(rows), false).hash).toBe(
      digestResult(view([...rows].reverse()), false).hash,
    );
    expect(digestResult(view(rows), true).hash).not.toBe(
      digestResult(view([...rows].reverse()), true).hash,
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

  it("digests next/'s value forms like DuckDB's forms of the same values", () => {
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
    expect(digestResult(next, true).hash).toBe(digestResult(duckView, true).hash);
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

  it("rejects a changed value, a repeated row and an id outside the table", () => {
    const changed = row(42);
    changed[names.indexOf("n03")] = "0.01";
    expect(generatedRowMismatch(view([changed]), 200, 1000, 1)).toMatch(/^id 42 n03:/);
    expect(generatedRowMismatch(view([row(3), row(3)]), 200, 1000, 2)).toBe("id 3 twice");
    const outside = row(5);
    outside[0] = 1001;
    expect(generatedRowMismatch(view([outside]), 200, 1000, 1)).toBe("row 0: id 1001");
    expect(generatedRowMismatch(view([row(3)]), 200, 1000)).toBe("expected 100 rows, got 1");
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
    await expect(consumeWideExport(stream(two), width)).resolves.toBe(2);
    await expect(consumeWideExport(stream(one), width)).rejects.toThrow("id 1 twice");
    await expect(
      consumeWideExport(stream([...two.slice(0, -1), "changed"]), width),
    ).rejects.toThrow(/^id 2 x46:/);
  });
});

describe("browser lane datasets", () => {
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
      expect(() => laneOptions(["--update", `--only=${only}`])).toThrow("--only names no cell");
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

  it("runs 11 point cells on the rebuild when requested, without changing either default", () => {
    const legacy = laneOptions([]);
    expect(legacy.minnowVariant).toBe("legacy");
    expect(legacy.selected.filter((cell) => cell.startsWith("point/"))).toEqual(
      POINT_CELLS.map((cell) => `point/${cell}`),
    );
    for (const variant of ["next-opfs", "next-idb"]) {
      const options = laneOptions([`--minnow=${variant}`]);
      expect(options.suite).toBe("analytics");
      expect(options.selected.length).toBeGreaterThan(0);
      expect(options.selected.some((cell) => cell.startsWith("point/"))).toBe(false);
      const point = laneOptions([`--minnow=${variant}`, "--suite=point"]);
      expect(point.selected).toHaveLength(11);
      expect(point.selected).toEqual(
        POINT_CELLS.filter(
          (cell) => cell !== "pk_read_compacted" && cell !== "pk_read_after_2k_writes",
        ).map((cell) => `point/${cell}`),
      );
      expect(laneOptions([`--minnow=${variant}`, "--suite=all"]).selected).toEqual([
        ...point.selected,
        ...options.selected,
      ]);
    }
    expect(() => laneOptions(["--minnow=next"])).toThrow("--minnow must be one of");
  });

  it("refuses an explicitly named legacy maintenance cell on next, even with a valid name", () => {
    for (const unsupported of ["pk_read_compacted", "point/pk_read_after_2k_writes"]) {
      expect(() =>
        laneOptions([
          "--minnow=next-opfs",
          "--suite=point",
          `--only=pk_read_cross_tab,${unsupported}`,
        ]),
      ).toThrow(/pk_read_.* requires explicit table compaction.*legacy/);
    }
  });
});
