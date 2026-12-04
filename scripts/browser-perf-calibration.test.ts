import { mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import path from "node:path";
import { afterEach, expect, it, vi } from "vitest";
import type { LanePage } from "./lib/browser-perf-session.mts";

const replies = vi.hoisted(() => ({ engine: "", transportLost: false }));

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
        input: { engine?: string; sql?: string; digest?: boolean; reps?: number },
      ) => {
        switch (method) {
          case "open":
            replies.engine = input.engine ?? "";
            return { ok: true, openMs: 1, config: {} };
          case "close":
            return true;
          case "count":
            return { ok: true, count: 30_000, ms: 1 };
          case "loadStar":
            return { ok: true, rows: { order_items: 30_000 }, totalMs: 10, engineMs: 9 };
          case "settle":
            return { ok: true, observable: true, settledMs: 1 };
          case "runQuery":
            if (input.sql?.includes("FROM payments") && replies.engine === "minnow") {
              replies.transportLost = true;
              throw new Error("candidate page closed before dispatch");
            }
            return {
              ok: true,
              times: Array.from({ length: input.reps ?? 1 }, () => 1),
              ...(input.digest === true
                ? { rows: 1, columns: 1, names: ["n"], types: ["bigint"], dump: [["n:1e0"]] }
                : {}),
            };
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

it("a page lost on the second selected cell must not publish a partial calibration", async () => {
  const root = path.resolve(".amp/in/orb-backup");
  mkdirSync(root, { recursive: true });
  const scratch = mkdtempSync(path.join(root, "calibration-control-"));
  const baseline = path.join(scratch, "baseline.json");
  const before = '{"schemaVersion":2,"targets":{},"profiles":{}}\n';
  writeFileSync(baseline, before);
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
    "--update",
    `--out=${scratch}`,
  ];
  try {
    await import("./browser-perf.mts");
    expect(replies.transportLost).toBe(true);
    expect(readFileSync(path.join(scratch, "summary.txt"), "utf8")).toMatch(/S_semi.+match/);
    expect(readFileSync(path.join(scratch, "lane.log"), "utf8")).toContain(
      "required transport step",
    );
    expect(readFileSync(baseline, "utf8")).toBe(before);
    expect(process.exitCode).toBe(1);
  } finally {
    process.argv = oldArgs;
    process.exitCode = oldExit;
    rmSync(scratch, { force: true, recursive: true });
  }
});
