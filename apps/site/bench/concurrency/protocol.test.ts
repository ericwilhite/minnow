import { describe, expect, it } from "vitest";
import {
  aggregateRunSummary,
  summarizeLatencies,
  verifyLedgerIntegrity,
  type TabRunReport,
} from "./protocol";

function makeReport(overrides: Partial<TabRunReport> = {}): TabRunReport {
  return {
    tabId: "tab-1",
    label: "Tab 1",
    role: "controller",
    hostedOwner: true,
    ownerBoots: 1,
    commits: 2,
    reads: 10,
    retries: 0,
    errors: 0,
    tornReads: 0,
    liveUpdates: 2,
    durationMs: 2_000,
    commitLatenciesMs: [4, 8],
    readLatenciesMs: [0.5, 1.0, 1.5],
    livePropagationLatenciesMs: [2.5, 5.0],
    committedTransfers: [
      { transferId: "tab-1:1", tabId: "tab-1", seq: 1, amount: 10, committedAtMs: 1000 },
      { transferId: "tab-1:2", tabId: "tab-1", seq: 2, amount: 20, committedAtMs: 1010 },
    ],
    ...overrides,
  };
}

describe("concurrency benchmark protocol & invariants", () => {
  it("computes min, p50, p95, p99, and max latencies accurately", () => {
    expect(summarizeLatencies([])).toEqual({
      count: 0,
      minMs: 0,
      p50Ms: 0,
      p95Ms: 0,
      p99Ms: 0,
      maxMs: 0,
    });
    const samples = Array.from({ length: 100 }, (_, index) => index + 1);
    expect(summarizeLatencies(samples)).toEqual({
      count: 100,
      minMs: 1,
      p50Ms: 50,
      p95Ms: 95,
      p99Ms: 99,
      maxMs: 100,
    });
  });

  it("verifies balance conservation, zero lost commits, monotonicity, and snapshot consistency", () => {
    const tab1 = makeReport();
    const tab2 = makeReport({
      tabId: "tab-2",
      label: "Tab 2",
      role: "companion",
      hostedOwner: false,
      ownerBoots: 0,
      committedTransfers: [
        { transferId: "tab-2:1", tabId: "tab-2", seq: 1, amount: 15, committedAtMs: 1020 },
      ],
      commits: 1,
    });
    const ok = verifyLedgerIntegrity({
      expectedTotalBalance: 80_000,
      observedTotalBalance: 80_000,
      reports: [tab1, tab2],
      storedTransfers: [
        { transferId: "tab-1:1", tabId: "tab-1", seq: 1 },
        { transferId: "tab-1:2", tabId: "tab-1", seq: 2 },
        { transferId: "tab-2:1", tabId: "tab-2", seq: 1 },
      ],
      storageCheckOk: true,
    });
    expect(ok.passed).toBe(true);
    expect(ok.missingCommitIds).toEqual([]);
    expect(ok.duplicateTransfers).toBe(0);
    expect(ok.balanceConserved).toBe(true);
    expect(ok.tornReads).toBe(0);
  });

  it("detects lost commits, broken balance conservation, duplicates, and torn reads", () => {
    const tab1 = makeReport({ tornReads: 1 });
    const bad = verifyLedgerIntegrity({
      expectedTotalBalance: 80_000,
      observedTotalBalance: 79_990,
      reports: [tab1],
      storedTransfers: [
        { transferId: "tab-1:1", tabId: "tab-1", seq: 1 },
        { transferId: "tab-1:1", tabId: "tab-1", seq: 1 },
      ],
      storageCheckOk: true,
    });
    expect(bad.passed).toBe(false);
    expect(bad.balanceConserved).toBe(false);
    expect(bad.missingCommitIds).toEqual(["tab-1:2"]);
    expect(bad.duplicateTransfers).toBe(1);
    expect(bad.tornReads).toBe(1);
  });

  it("accounts for surviving pre-close commits from tabs abruptly closed mid-flight", () => {
    const surviving = makeReport();
    const verified = verifyLedgerIntegrity({
      expectedTotalBalance: 80_000,
      observedTotalBalance: 80_000,
      reports: [surviving],
      storedTransfers: [
        { transferId: "tab-1:1", tabId: "tab-1", seq: 1 },
        { transferId: "tab-1:2", tabId: "tab-1", seq: 2 },
        { transferId: "tab-closed:1", tabId: "tab-closed", seq: 1 },
      ],
      storageCheckOk: true,
      closedTabIds: ["tab-closed"],
    });
    expect(verified.passed).toBe(true);
    expect(verified.survivingClosedTabCommits).toBe(1);
    expect(verified.missingCommitIds).toEqual([]);
  });

  it("aggregates multi-tab throughput, retry rates, and failover timing", () => {
    const reports = [
      makeReport({ commits: 50, reads: 150, retries: 2 }),
      makeReport({
        tabId: "tab-2",
        label: "Tab 2",
        role: "companion",
        hostedOwner: false,
        commits: 48,
        reads: 152,
        retries: 0,
        committedTransfers: [],
      }),
    ];
    const integrity = verifyLedgerIntegrity({
      expectedTotalBalance: 80_000,
      observedTotalBalance: 80_000,
      reports,
      storedTransfers: [
        { transferId: "tab-1:1", tabId: "tab-1", seq: 1 },
        { transferId: "tab-1:2", tabId: "tab-1", seq: 2 },
      ],
      storageCheckOk: true,
    });
    const summary = aggregateRunSummary({
      runId: "run-1",
      mode: "multi-tab",
      storage: "opfs",
      durability: "strict",
      elapsedMs: 2_000,
      reports,
      failovers: [
        {
          triggeredAtMs: 1_000,
          recoveredAtMs: 1_120,
          recoveryMs: 120,
          crashedHostLabel: "Tab 1",
          recoveredByLabel: "Tab 2",
        },
      ],
      integrity,
    });
    expect(summary.totalCommits).toBe(98);
    expect(summary.totalReads).toBe(302);
    expect(summary.totalOps).toBe(400);
    expect(summary.aggregateOpsPerSec).toBeCloseTo(200, 3);
    expect(summary.retryRatePct).toBeCloseTo(2, 3);
    expect(summary.failovers[0]?.recoveryMs).toBe(120);
  });

  it("fails verification when non-retryable errors occurred, zero commits ran, or unexpected rows exist", () => {
    const withErrors = verifyLedgerIntegrity({
      expectedTotalBalance: 80_000,
      observedTotalBalance: 80_000,
      reports: [makeReport({ errors: 2 })],
      storedTransfers: [
        { transferId: "tab-1:1", tabId: "tab-1", seq: 1 },
        { transferId: "tab-1:2", tabId: "tab-1", seq: 2 },
      ],
      storageCheckOk: true,
    });
    expect(withErrors.passed).toBe(false);
    expect(withErrors.nonRetryableErrors).toBe(2);

    const zeroCommits = verifyLedgerIntegrity({
      expectedTotalBalance: 80_000,
      observedTotalBalance: 80_000,
      reports: [makeReport({ commits: 0, committedTransfers: [] })],
      storedTransfers: [],
      storageCheckOk: true,
    });
    expect(zeroCommits.passed).toBe(false);

    const extraRow = verifyLedgerIntegrity({
      expectedTotalBalance: 80_000,
      observedTotalBalance: 80_000,
      reports: [makeReport()],
      storedTransfers: [
        { transferId: "tab-1:1", tabId: "tab-1", seq: 1 },
        { transferId: "tab-1:2", tabId: "tab-1", seq: 2 },
        { transferId: "uninvited:1", tabId: "uninvited", seq: 1 },
      ],
      storageCheckOk: true,
    });
    expect(extraRow.passed).toBe(false);
    expect(extraRow.unexpectedExtraTransfers).toBe(1);
  });

  it("permits atomic tail-commit rollback on abrupt crash only under relaxed durability with failover", () => {
    const tab1 = makeReport(); // committed tab-1:1 and tab-1:2
    // tab-1:2 was an un-flushed tail commit lost on abrupt worker crash, balance still conserved
    const relaxedWithFailover = verifyLedgerIntegrity({
      expectedTotalBalance: 80_000,
      observedTotalBalance: 80_000,
      reports: [tab1],
      storedTransfers: [{ transferId: "tab-1:1", tabId: "tab-1", seq: 1 }],
      storageCheckOk: true,
      durability: "relaxed",
      hadFailover: true,
    });
    expect(relaxedWithFailover.passed).toBe(true);
    expect(relaxedWithFailover.relaxedCrashLossAllowed).toBe(true);
    expect(relaxedWithFailover.missingCommitIds).toEqual(["tab-1:2"]);

    // Under strict durability, any missing commit MUST still fail even after failover
    const strictWithFailover = verifyLedgerIntegrity({
      expectedTotalBalance: 80_000,
      observedTotalBalance: 80_000,
      reports: [tab1],
      storedTransfers: [{ transferId: "tab-1:1", tabId: "tab-1", seq: 1 }],
      storageCheckOk: true,
      durability: "strict",
      hadFailover: true,
    });
    expect(strictWithFailover.passed).toBe(false);
    expect(strictWithFailover.relaxedCrashLossAllowed).toBeFalsy();

    // Under relaxed durability WITHOUT failover, a missing commit MUST still fail
    const relaxedNoFailover = verifyLedgerIntegrity({
      expectedTotalBalance: 80_000,
      observedTotalBalance: 80_000,
      reports: [tab1],
      storedTransfers: [{ transferId: "tab-1:1", tabId: "tab-1", seq: 1 }],
      storageCheckOk: true,
      durability: "relaxed",
      hadFailover: false,
    });
    expect(relaxedNoFailover.passed).toBe(false);
    expect(relaxedNoFailover.relaxedCrashLossAllowed).toBeFalsy();
  });
});
