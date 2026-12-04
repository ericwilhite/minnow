import { mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import path from "node:path";
import { afterEach, expect, it, vi } from "vitest";
import { GENERATOR_VERSION } from "./browser-perf/catalogue.ts";
import type { LanePage } from "./lib/browser-perf-session.mts";

const replies = vi.hoisted(() => ({
  engine: "",
  fault: "lost-page",
  injected: false,
  trace: [] as string[],
}));
const s01: Record<string, number> = {
  regions: 160,
  customers: 2_000,
  products: 2_000,
  product_suppliers: 4_000,
  orders: 10_000,
  order_items: 30_000,
  order_discounts: 2_500,
  order_taxes: 30_000,
  tax_rates: 480,
  tax_jurisdictions: 240,
  payments: 10_000,
  payment_transactions: 20_000,
  returns: 1_000,
};

// Only replace the browser: selection, measuring, judging and the baseline writer stay real.
vi.mock("./lib/browser-perf-session.mts", async (original) => {
  const session = await original<typeof import("./lib/browser-perf-session.mts")>();
  class Browser extends session.LaneBrowser {
    override async start() {
      this.browserVersion = "151.0.7922.34";
    }
    override async stop() {
      /* no browser was launched */
    }
    override bundleHash() {
      return "test-worker";
    }
    override async openPage() {
      const call = async (
        method: string,
        input: {
          engine?: string;
          sql?: string;
          digest?: boolean;
          reps?: number;
          sampleEvidence?: string;
          typedVerification?: boolean;
        },
      ) => {
        switch (method) {
          case "open":
            replies.engine = input.engine ?? "";
            replies.trace.push(`open:${replies.engine}${input.typedVerification ? ":replay" : ""}`);
            return { ok: true, openMs: 1, config: {} };
          case "close":
            replies.trace.push("close");
            return true;
          case "count": {
            const table = input.sql?.split(" ").at(-1) ?? "";
            const count = s01[table];
            if (count === undefined) throw new Error(`Unexpected count of ${table}`);
            if (replies.fault === "short-load" || replies.fault === "short-cache") {
              replies.injected = true;
              return { ok: true, count: count / 10, ms: 1 };
            }
            if (replies.fault === "short-dimension" && table === "regions") {
              replies.injected = true;
              return { ok: true, count: count - 1, ms: 1 };
            }
            return { ok: true, count, ms: 1 };
          }
          case "loadStar":
            if (replies.fault === "short-load") replies.injected = true;
            return {
              ok: true,
              rows: { order_items: replies.fault === "short-load" ? 3_000 : 30_000 },
              totalMs: 10,
              engineMs: 9,
            };
          case "settle":
            return { ok: true, observable: true, settledMs: 1 };
          case "runQuery": {
            replies.trace.push(`query:${String(input.reps)}:${String(input.digest)}`);
            let count = input.reps ?? 1;
            let time = 1;
            let withheld = false;
            if (input.sql?.includes("FROM payments") && replies.engine === "minnow") {
              if (replies.fault === "lost-page") {
                replies.injected = true;
                throw new Error("candidate page closed before dispatch");
              }
              if (replies.fault === "short-samples" && count > 1) {
                replies.injected = true;
                count = 1;
              }
              if (replies.fault === "nonfinite-samples" && count > 1) {
                replies.injected = true;
                time = NaN;
              }
              if (replies.fault === "lost-reply" && count > 1) {
                replies.injected = true;
                return {
                  ok: false,
                  failure: {
                    name: "DeadlineError",
                    message: "page ran but worker never replied",
                    timeout: true,
                  },
                };
              }
              if (replies.fault === "missing-answer" && count > 1) {
                replies.injected = true;
                withheld = true;
              }
            }
            const answer = {
              rows: 1,
              columns: 1,
              names: ["n"],
              types: ["bigint"],
              dump: [["n:1e0"]],
            };
            return {
              ok: true,
              times: Array.from({ length: count }, () => time),
              ...(input.sampleEvidence === undefined
                ? {}
                : {
                    sampleRows: Array.from({ length: count }, () => 1),
                    sampleAnswers: Array.from({ length: count - Number(withheld) }, () => answer),
                  }),
              ...(input.digest === true || input.sampleEvidence !== undefined
                ? { ...answer, hash: "mock-cold-digest" }
                : {}),
            };
          }
          default:
            throw new Error(`Unexpected page call: ${method}`);
        }
      };
      return {
        async close() {
          /* no page was opened */
        },
        call,
      } as unknown as LanePage;
    }
  }
  return { ...session, LaneBrowser: Browser };
});

afterEach(() => vi.unstubAllEnvs());

it("keeps #100's cold digest, warm timings and single close for each legacy cell", async () => {
  vi.resetModules();
  replies.fault = "ok";
  replies.trace.length = 0;
  const root = path.resolve(".amp/in/orb-backup");
  mkdirSync(root, { recursive: true });
  const scratch = mkdtempSync(path.join(root, "legacy-control-"));
  const baseline = path.join(scratch, "baseline.json");
  writeFileSync(baseline, '{"schemaVersion":2,"targets":{},"profiles":{}}\n');
  vi.stubEnv("MINNOW_BROWSER_PERF_BASELINE", baseline);
  vi.stubEnv("MINNOW_BROWSER_PERF_DIR", scratch);
  vi.stubEnv("GITHUB_ACTIONS", "false");
  const oldArgs = process.argv;
  const oldExit = process.exitCode;
  process.argv = [
    ...oldArgs.slice(0, 2),
    "--suite=analytics",
    "--scale=S01",
    "--only=S_semi",
    "--update",
    `--out=${scratch}`,
  ];
  try {
    await import("./browser-perf.mts");
    const calls = replies.trace;
    for (const engine of ["minnow", "duckdb"]) {
      const start = calls.findIndex(
        (call, i) => call === `open:${engine}` && calls[i + 1]?.startsWith("query:"),
      );
      expect(calls.slice(start, start + 4)).toEqual([
        `open:${engine}`,
        "query:1:true",
        "query:5:false",
        "close",
      ]);
    }
    expect(calls.filter((call) => call.startsWith("query:"))).toHaveLength(4);
    expect(calls).not.toContain("open:duckdb:replay");
    expect(process.exitCode).toBe(0);
  } finally {
    process.argv = oldArgs;
    process.exitCode = oldExit;
    rmSync(scratch, { force: true, recursive: true });
  }
});

it.each([
  ["ok", "--update"],
  ["lost-page", "--update"],
  ["lost-reply", "--update"],
  ["lost-reply", "--measure-margin"],
  ["missing-answer", "--update"],
  ["short-load", "--update"],
  ["short-cache", "--update"],
  ["short-dimension", "--update"],
  ["short-samples", "--update"],
  ["nonfinite-samples", "--update"],
])("requires complete evidence: %s with %s", async (fault, mode) => {
  vi.resetModules();
  replies.fault = fault;
  replies.injected = false;
  const root = path.resolve(".amp/in/orb-backup");
  mkdirSync(root, { recursive: true });
  const scratch = mkdtempSync(path.join(root, "calibration-control-"));
  const baseline = path.join(scratch, "baseline.json");
  const before = '{"schemaVersion":2,"targets":{},"profiles":{}}\n';
  writeFileSync(baseline, before);
  if (fault === "short-cache") {
    writeFileSync(
      path.join(scratch, "datasets.json"),
      JSON.stringify({
        "minnow@next-idb:S01": {
          generatorVersion: GENERATOR_VERSION,
          engineVersion: "next-idb test-worker",
          expectedCount: 3000,
        },
      }),
    );
  }
  vi.stubEnv("MINNOW_BROWSER_PERF_BASELINE", baseline);
  vi.stubEnv("MINNOW_BROWSER_PERF_DIR", scratch);
  vi.stubEnv("GITHUB_ACTIONS", "false");
  const oldArgs = process.argv;
  const oldExit = process.exitCode;
  process.argv = [
    ...oldArgs.slice(0, 2),
    "--minnow=next-idb",
    "--scale=S01",
    "--only=S_semi,S_anti",
    mode,
    `--out=${scratch}`,
  ];
  try {
    await import("./browser-perf.mts");
    expect(replies.injected).toBe(fault !== "ok");
    const log = readFileSync(path.join(scratch, "lane.log"), "utf8");
    if (fault === "lost-page") {
      expect(readFileSync(path.join(scratch, "summary.txt"), "utf8")).toMatch(/S_semi.+match/);
      expect(log).toContain("required transport step");
    }
    if (fault === "short-cache")
      expect(log).toContain("cached copy failed verification (regions: count 16, expected 160)");
    if (fault === "ok") {
      expect(log).toContain("updated for 2 cell(s)");
      expect(readFileSync(baseline, "utf8")).not.toBe(before);
      expect(process.exitCode).toBe(0);
    } else {
      expect(readFileSync(baseline, "utf8")).toBe(before);
      expect(process.exitCode).toBe(1);
    }
  } finally {
    process.argv = oldArgs;
    process.exitCode = oldExit;
    rmSync(scratch, { force: true, recursive: true });
  }
});
