import { expect } from "@playwright/test";
import { requireWorkerOpfs, test } from "./fixtures.js";
import type { FoldWaitRound, FoldWaitSample } from "../browser/next-owner/fold-wait-run.js";

/**
 * A measurement, gated behind MINNOW_FOLD_WAIT_BENCH=1 so the ordinary run never depends on wall
 * time: the added wait of foreground reads and writes that arrive while the idle fold (F8)
 * flushes and publishes, over the shipped native owner on real OPFS and IndexedDB. Rounds
 * alternate the fold arm with the settled control. The only assertion is that folds overlapped
 * the probes; the timings are printed for the handoff and are not published numbers.
 */
const ROUNDS = Number(process.env.MINNOW_FOLD_WAIT_ROUNDS ?? "4");

function quantiles(values: readonly number[]) {
  const sorted = [...values].sort((a, b) => a - b);
  const at = (q: number) => sorted[Math.min(sorted.length - 1, Math.floor(q * sorted.length))];
  const round = (value: number | undefined) =>
    value === undefined ? null : Math.round(value * 100) / 100;
  return { n: sorted.length, p50: round(at(0.5)), p99: round(at(0.99)), max: round(sorted.at(-1)) };
}

test.describe("idle fold foreground wait", () => {
  test.skip(process.env.MINNOW_FOLD_WAIT_BENCH !== "1", "Set MINNOW_FOLD_WAIT_BENCH=1 to measure");
  for (const store of ["opfs", "indexeddb"] as const) {
    test(`${store}: reads and writes during folds against the settled control`, async ({
      page,
    }, info) => {
      test.setTimeout(900_000);
      await page.goto("/packages/core/browser/");
      if (store === "opfs") await requireWorkerOpfs(page);
      const rounds: FoldWaitRound[] = [];
      for (let round = 0; round < ROUNDS; round++)
        for (const arm of round % 2 === 0
          ? (["fold", "settled"] as const)
          : (["settled", "fold"] as const))
          rounds.push(
            await page.evaluate(
              async ({ store, arm }) => {
                const url = "/packages/core/browser/next-owner/fold-wait-run.ts";
                return (
                  (await import(url)) as typeof import("../browser/next-owner/fold-wait-run.js")
                ).runFoldWait(store, arm);
              },
              { store, arm },
            ),
          );
      const during = (round: FoldWaitRound, sample: FoldWaitSample) =>
        round.folds.some(([from, to]) => sample.start >= from && sample.start <= to);
      const summary: Record<string, unknown> = {
        browser: info.project.name,
        store,
        rounds: ROUNDS,
      };
      for (const kind of ["point", "group", "write"] as const) {
        const pick = (arm: string, test: (round: FoldWaitRound, s: FoldWaitSample) => boolean) =>
          rounds
            .filter((round) => round.arm === arm)
            .flatMap((round) =>
              round.samples.filter((s) => s.kind === kind && test(round, s)).map((s) => s.ms),
            );
        summary[kind] = {
          settled: quantiles(pick("settled", () => true)),
          duringFold: quantiles(pick("fold", during)),
          foldArmOutside: quantiles(pick("fold", (round, s) => !during(round, s))),
        };
      }
      // Where in its fold window each waiting write arrived and finished (ms from the window's
      // start; the window's length last): writes released together at the end waited the fold.
      summary.writesInFold = rounds
        .filter((round) => round.arm === "fold")
        .flatMap((round) =>
          round.samples
            .filter((s) => s.kind === "write")
            .flatMap((s) => {
              const fold = round.folds.find(([from, to]) => s.start >= from && s.start <= to);
              return fold === undefined
                ? []
                : [
                    [s.start - fold[0], s.start + s.ms - fold[0], fold[1] - fold[0]].map(
                      Math.round,
                    ),
                  ];
            }),
        );
      const windows = rounds
        .filter((round) => round.arm === "fold")
        .flatMap((round) => round.folds);
      summary.foldWindowsMs = quantiles(windows.map(([from, to]) => to - from));
      summary.folded = rounds.map((round) => `${round.arm}:${String(round.folded)}`);
      console.log(`FOLD_WAIT ${JSON.stringify(summary)}`);
      await info.attach("fold-wait", {
        body: Buffer.from(JSON.stringify({ summary, rounds }, null, 2)),
        contentType: "application/json",
      });
      expect(windows.length, "folds overlapped the probes").toBeGreaterThan(0);
    });
  }
});
