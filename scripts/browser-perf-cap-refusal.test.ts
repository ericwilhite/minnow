// Run the real analytics producer and CLI verdict against controlled page replies.
import { mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import path from "node:path";
import { DatabaseSync } from "node:sqlite";
import { expect, it, vi } from "vitest";
import { DATASET_COUNTS } from "./browser-perf/dataset-counts.ts";
import { browserWorkload } from "./lib/browser-perf-workload.mts";
import type { BrowserPerfApi } from "./browser-perf/page/app.ts";
import type { OpenRequest } from "./browser-perf/protocol.ts";
import { referenceManifest, referenceSchema } from "./lib/browser-perf-reference-store.mts";
import type { LanePage } from "./lib/browser-perf-session.mts";

const state = vi.hoisted(() => ({
  mode: "",
  n: 64,
  capReadback: "",
  capSet: "",
  duckCloses: 0,
}));
const marginFields = [
  { name: "n", type: "bigint", oid: 20 },
  { name: "s", type: "double precision", oid: 701 },
];
vi.mock("./lib/browser-perf-session.mts", async (original) => {
  const session = await original<typeof import("./lib/browser-perf-session.mts")>();
  return {
    ...session,
    LaneBrowser: class extends session.LaneBrowser {
      override async start() {
        this.browserVersion = "151.0.7922.34";
      }
      override async stop() {
        // The fake session owns no browser.
      }
      override bundleHash() {
        return "test-worker";
      }
      override async openPage() {
        let samples = 0;
        let engine: OpenRequest["engine"] | undefined;
        return {
          close: async () => undefined,
          call: async (method: string, input: unknown) => {
            const { mode, n } = state;
            const cap = mode === "display-mismatch" ? `${String(n)}.5 MiB` : `${String(n)}.0 MiB`;
            const fail = (
              name: string,
              message: string,
              timeout = false,
              infrastructure = false,
            ) => ({ ok: false, failure: { name, message, timeout, infrastructure } });
            switch (method) {
              case "open": {
                const request = input as OpenRequest;
                engine = request.engine;
                if (engine === "duckdb" && mode === "open-fault" && request.duckdbMemoryLimitBytes)
                  return fail("Error", "Unexpected DuckDB memory_limit: 256.0 MiB");
                return {
                  ok: true,
                  openMs: 1,
                  config:
                    (request.duckdbMemoryLimitBytes || mode === "uncapped") &&
                    mode !== "absent-config"
                      ? {
                          memoryLimitBytes: n * 2 ** 20,
                          memory_limit: cap,
                        }
                      : {},
                };
              }
              case "loadWide":
                return { ok: true, totalMs: 1, engineMs: 1, rows: 50_000 };
              case "settle":
                return { ok: true, observable: true, settledMs: 1 };
              case "count": {
                const table = (input as { sql: string }).sql.split(" ").at(-1) ?? "";
                const count = DATASET_COUNTS.W50K?.[table] ?? 0;
                return { ok: true, ms: 1, count };
              }
              case "close":
                return true;
              case "startMeasuredSample":
                if (engine === "duckdb") {
                  let msg = `Out of Memory Error: could not allocate block of size 256.0 KiB (63.9 MiB/${cap} used)`;
                  if (mode === "other-cap") msg = msg.replace(`/${cap}`, "/256.0 MiB");
                  if (mode === "disk-full")
                    msg = `Out of Memory Error: failed to offload data block of size 16.0 MiB (63.9 MiB/${cap} used).\nThis limit was set by the 'max_temp_directory_size' setting.`;
                  if (mode === "generic-oom")
                    msg = "Out of Memory Error: Array buffer allocation failed";
                  if (mode === "pin")
                    msg = `Out of Memory Error: failed to pin block of size 256.0 KiB (63.9 MiB/${cap} used)\nAdditional diagnostic`;
                  if (mode === "resize")
                    msg = `Out of Memory Error: failed to resize block from 128 bytes to 256.0 KiB (63.9 MiB/${cap} used)`;
                  if (mode === "reserve")
                    msg = `Out of Memory Error: failed to reserve memory data of size 256.0 KiB (63.9 MiB/${cap} used)`;
                  if (mode === "trailing-diagnostic") msg += ". This isn't the buffer diagnostic";
                  if (mode === "duck-timeout")
                    return fail("DeadlineError", "worker terminated", true);
                  return fail("Error", msg, false, mode === "duck-worker-fault");
                }
                samples++;
                if (mode === "next-lost-warm" && samples === 2) throw new Error("no worker answer");
                return { ok: true, rows: 1, timeMs: 1 };
              case "describeMeasuredSample":
                return { ok: true, fields: marginFields };
              case "takeMeasuredRows":
                return {
                  ok: true,
                  rows: [["2", mode === "next-wrong-warm" && samples === 2 ? 8 : 7]],
                };
              default:
                throw new Error(`unexpected method: ${method}`);
            }
          },
        } as unknown as LanePage;
      }
    },
  };
});

const join = "W50K/spill_hash_join_text@64MiB";
const cases = [
  ["next-checked", join, 0],
  ["pin", join, 0],
  ["resize", join, 0],
  ["reserve", join, 0],
  ["next-lost-warm", join, 1],
  ["next-wrong-warm", join, 1],
  ["next-normal", join, 1],
  ["disk-full", join, 1],
  ["duck-timeout", join, 1],
  ["duck-worker-fault", join, 1],
  ["generic-oom", join, 1],
  ["trailing-diagnostic", join, 1],
  ["other-cap", join, 1],
  ["open-fault", join, 1],
  ["absent-config", join, 1],
  ["display-mismatch", join, 1],
  ["uncapped", "W50K/scan_proj3_agg", 1],
] as const;
it.each(cases)("%s on %s => exit %d", async (mode, cell, expected) => {
  vi.resetModules();
  state.mode = mode;
  state.n = cell.endsWith("@64MiB") ? 64 : 256;
  const root = path.resolve(".amp/in/orb-backup");
  mkdirSync(root, { recursive: true });
  const scratch = mkdtempSync(path.join(root, "review-case-"));
  const baseline = path.join(scratch, "baseline.json");
  let before = readFileSync("packages/core/browser-perf-baseline.json");
  if (mode === "next-normal") {
    // A calibrated profile where Minnow failed; without --measure-margin no refusal stands in.
    const parsed = JSON.parse(before.toString()) as { profiles: Record<string, unknown> };
    parsed.profiles["linux-x64-chromium151-ci-next-opfs"] = {
      provisional: true,
      recorded: "test",
      cells: {
        [cell]: {
          reference: "duckdb",
          status: "fails",
          failure: "budget",
          workload: browserWorkload(cell, "next-opfs"),
        },
      },
    };
    before = Buffer.from(JSON.stringify(parsed));
  }
  writeFileSync(baseline, before);
  vi.stubEnv("MINNOW_BROWSER_PERF_BASELINE", baseline);
  vi.stubEnv("MINNOW_BROWSER_PERF_DIR", scratch);
  vi.stubEnv("CI", "true");
  const oldArgs = process.argv,
    oldExit = process.exitCode;
  const host = { platform: process.platform, arch: process.arch };
  const own = { configurable: true, enumerable: true, writable: false } as const;
  const pretend = (platform: string, arch: string) => {
    Object.defineProperty(process, "platform", { ...own, value: platform });
    Object.defineProperty(process, "arch", { ...own, value: arch });
  };
  const silent = vi.spyOn(console, "log").mockImplementation(() => undefined);
  try {
    const db = new DatabaseSync(path.join(scratch, "W50K.sqlite"));
    db.exec(referenceSchema);
    for (const query of ["spill_hash_join_text", "scan_proj3_agg"]) {
      db.prepare("INSERT INTO queries VALUES (?, ?)").run(
        query,
        JSON.stringify({ fields: marginFields, rows: 1, storedRows: 1, order: [], identity: [0] }),
      );
      db.prepare("INSERT INTO answers VALUES (?, ?, ?, ?)").run(
        query,
        0,
        '["2"]',
        '{"values":["2","7"]}',
      );
    }
    db.close();
    writeFileSync(
      path.join(scratch, "W50K.json"),
      JSON.stringify(referenceManifest(scratch, "W50K")),
    );
    vi.stubEnv("MINNOW_BROWSER_PERF_REFERENCE", scratch);
    process.argv = [
      ...oldArgs.slice(0, 2),
      "--suite=analytics",
      "--scale=W50K",
      `--only=${cell}`,
      "--no-confirm",
      `--out=${scratch}`,
      "--minnow=next-opfs",
      ...(mode === "next-normal" ? [] : ["--measure-margin"]),
      "--warm=1",
    ];
    pretend("linux", "x64");
    await import("./browser-perf.mts");
    const actual = Number(process.exitCode);
    expect(readFileSync(baseline)).toEqual(before);
    expect(actual).toBe(expected);
    if (expected === 0)
      expect(readFileSync(path.join(scratch, "summary.txt"), "utf8")).toContain(
        "reference-exceeded-cap",
      );
  } finally {
    silent.mockRestore();
    vi.unstubAllEnvs();
    pretend(host.platform, host.arch);
    process.argv = oldArgs;
    process.exitCode = oldExit;
    rmSync(scratch, { recursive: true, force: true });
  }
});

// Exercise the real page open/readback. Only the worker transport is replaced; a fake
// settings query can deliberately echo a cap different from the statement the page sent.
vi.mock("@duckdb/duckdb-wasm", () => ({
  PACKAGE_VERSION: "1.32.0",
  DuckDBAccessMode: { READ_WRITE: 2 },
  VoidLogger: class {
    log = vi.fn();
  },
  AsyncDuckDB: class {
    instantiate = async () => undefined;
    open = async () => undefined;
    terminate = async () => undefined;
    async connect() {
      return {
        close: async () => {
          state.duckCloses++;
        },
        async query(sql: string) {
          if (sql.startsWith("SET memory_limit=")) state.capSet = sql;
          return { toArray: () => [{ toJSON: () => ({ memory_limit: state.capReadback }) }] };
        },
      };
    }
  },
}));

it("checks the byte cap returned by the page connection", async () => {
  vi.resetModules();
  const page: Partial<Window> = {};
  vi.stubGlobal("location", { search: "?minnow=next-opfs" });
  vi.stubGlobal("window", page);
  vi.stubGlobal(
    "Worker",
    class extends EventTarget {
      terminate = vi.fn();
    },
  );
  vi.stubGlobal("navigator", {
    storage: {
      getDirectory: () => ({ getFileHandle: () => ({ getFile: () => ({ size: 1 }) }) }),
    },
  });
  try {
    await import("./browser-perf/page/app.ts");
    const api = page.BrowserPerf as BrowserPerfApi;
    const request: OpenRequest = {
      engine: "duckdb",
      db: "cap",
      duckdbMemoryLimitBytes: 67_108_864,
    };
    state.capReadback = "64.0 MiB";
    expect(await api.open(request)).toMatchObject({
      ok: true,
      config: { memoryLimitBytes: 67_108_864, memory_limit: "64.0 MiB" },
    });
    expect(state.capSet).toBe("SET memory_limit='67108864B'");
    state.duckCloses = 0;
    await api.close(true); // after a failed query: stopped like a closing tab
    expect(state.duckCloses).toBe(0);
    await api.open(request);
    await api.close();
    expect(state.duckCloses).toBe(1);
    state.capReadback = "61.0 MiB";
    expect(await api.open(request)).toMatchObject({
      ok: false,
      failure: { message: "Unexpected DuckDB memory_limit: 61.0 MiB" },
    });
  } finally {
    vi.unstubAllGlobals();
  }
});
