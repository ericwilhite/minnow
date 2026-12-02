/**
 * An import cancelled at each step, before and after publication (#71 r6 P1, lead ruling
 * 2026-11-29). Law (next/README.md "Import replaces the target"; owner/native.ts): publication is
 * atomic, and a recovered new incarnation proves it, so a late cancellation can finish
 * successfully. A cancellation before publication rejects with the signal's reason and keeps the
 * old data. A cancellation after publication still ends any wait at once: when the owner's reopen
 * cannot be funded then, the import rejects with a typed 53200 saying the snapshot was published,
 * the owner steps down, and a fresh open sees the imported data. No step waits, and the governor
 * drains to zero.
 *
 * The reopen's two admissions (`native owner startup`, `write owner minimum`) keep the import's
 * funding (its transport, its spool credit until the spool owns it): their precheck counts it
 * and their bound names it (memory/README.md "Holder inventory").
 */
import { afterEach, expect, it, vi } from "vitest";
import { Governor, type Grant, type WaitingHoldings } from "../memory/governor.js";
import { ScratchSpillService } from "../spill/scratch-spill.js";
import { WriteCredits } from "../write/credits.js";
import { snapshotOwner } from "./snapshot-owner-support.js";

afterEach(() => {
  WriteCredits.observeComplete = null;
  Governor.stallAfterMs = null;
  vi.restoreAllMocks();
});

type Step =
  | "before the spool"
  | "the sweep fails before the spool"
  | "during the load"
  | "the reopen fits"
  | "the startup waits"
  | "the owner minimum waits";

const code = (error: unknown) =>
  (error as { sqlState?: string } | null)?.sqlState ?? (error as Error | null)?.message;

async function importCancelled(step: Step) {
  const source = await snapshotOwner("OPFS", "source"),
    target = await snapshotOwner("OPFS", "target");
  const g = target.current.governor;
  // A stall would end the test with GovernorStallError: none may wait.
  Governor.stallAfterMs = 2_000;
  const from = await source.current.connect(),
    into = await target.current.connect();
  await from.query("CREATE TABLE t (v INT)");
  await from.query("INSERT INTO t VALUES (1)");
  await into.query("CREATE TABLE t (v INT)");
  await into.query("INSERT INTO t VALUES (-1)");
  const archive = await from.exportSnapshot();
  await source.close();
  const stop = new AbortController(),
    reason = new Error("cancelled by the caller");
  let filler: Grant | null = null;
  // Fills ordinary room so that the reopen's next admission must wait, then cancels.
  const fillAndCancel = async (leave: number) => {
    filler = await g.admit({
      label: "finite holder",
      minimumBytes: Math.max(1, g.capBytes - g.reserveBytes - g.usedBytes - leave),
      spillable: false,
    });
    setImmediate(() => stop.abort(reason));
  };
  const group = g.admitGroup.bind(g),
    single = g.admit.bind(g);
  const seen: Array<{ label: string; missing: number }> = [];
  let funding: readonly Grant[] = [];
  // What a reopen admission reports beside the import's live funding (each must name it all).
  const check = (label: string, holdings: WaitingHoldings | undefined) => {
    const named = new Set(holdings?.grants ?? []);
    let missing = 0;
    for (const grant of funding) if (grant.held > 0 && !named.has(grant)) missing += grant.held;
    seen.push({ label, missing });
  };
  g.admitGroup = async (options) => {
    if (options.label === "portable snapshot import") {
      const grants = await group(options);
      funding = grants;
      return grants;
    }
    if (options.label === "portable snapshot load" && step === "during the load")
      stop.abort(reason);
    if (options.label === "write owner minimum") {
      check(options.label, options.holdings?.());
      if (step === "the owner minimum waits") await fillAndCancel(1 << 20);
    }
    return group(options);
  };
  g.admit = async (options) => {
    if (options.label === "native owner startup") {
      check(options.label, options.holdings?.());
      if (step === "the reopen fits") {
        // It must fit at once to be this step: memory a just-closed path still frees (its caches
        // release asynchronously) is waited for first. Then it is admitted and the import is
        // cancelled in the same turn.
        for (let i = 0; i < 200 && !g.canAdmitNow(options.minimumBytes, false); i++)
          await new Promise((resolve) => setTimeout(resolve, 5));
        expect(g.canAdmitNow(options.minimumBytes, false), "the reopen fits at once").toBe(true);
        const admitted = single(options);
        stop.abort(reason);
        return admitted;
      }
      if (step === "the startup waits") await fillAndCancel(1 << 20);
    }
    return single(options);
  };
  if (step === "the sweep fails before the spool")
    // An I/O failure before the spool owns its funding (the review's import.test.ts): the
    // spool copy and source credit are still the import's through its reopen.
    vi.spyOn(ScratchSpillService.prototype, "sweep").mockRejectedValueOnce(
      new Error("sweep failed before the spool"),
    );
  if (step === "before the spool") {
    // eslint-disable-next-line @typescript-eslint/unbound-method -- called with its own instance.
    const sweep = ScratchSpillService.prototype.sweep;
    vi.spyOn(ScratchSpillService.prototype, "sweep").mockImplementationOnce(function (
      this: ScratchSpillService,
    ) {
      // Cancelled while the old path closes, before the spool owns its funding.
      stop.abort(reason);
      return sweep.call(this);
    });
  }
  const started = performance.now();
  const outcome = await into.importSnapshot(archive, { signal: stop.signal }).then(
    () => "imported",
    (error: unknown) => error,
  );
  const elapsed = performance.now() - started;
  g.admitGroup = group;
  g.admit = single;
  (filler as Grant | null)?.close();
  const fatal = target.fatalEvents > 0;
  await target.close();
  // A fresh open reads what was published (the support checks the governor drained).
  const fresh = await target.restart();
  const reader = await fresh.connect();
  const rows = (await reader.query("SELECT v FROM t")).rows();
  await target.close();
  return { outcome, elapsed, rows, seen, fatal, reason };
}

it("rejects with the abort's reason before publication, keeping the old data", async () => {
  for (const step of ["before the spool", "during the load"] as const) {
    const r = await importCancelled(step);
    expect(r.outcome, step).toBe(r.reason);
    // The old database is recovered in place: the owner stays up.
    expect(r.fatal, step).toBe(false);
    // Its reopen named all of the import's live funding (before the spool: its spool credit too).
    expect(
      r.seen.map((s) => s.label),
      step,
    ).toEqual(["native owner startup", "write owner minimum"]);
    expect(
      r.seen.every((s) => s.missing === 0),
      step,
    ).toBe(true);
    expect(r.rows, step).toEqual([[-1]]);
    expect(r.elapsed, step).toBeLessThan(2_000);
  }
});

it("names the spool credit through the reopen after a failure before the spool", async () => {
  const r = await importCancelled("the sweep fails before the spool");
  expect((r.outcome as Error).message).toMatch(/sweep failed before the spool/u);
  expect(r.fatal).toBe(false);
  expect(r.rows).toEqual([[-1]]);
  // Before: the reopen named only the transport (1,115,136 + 1,024 bytes of spool credit missing).
  expect(r.seen.map((s) => s.label)).toEqual(["native owner startup", "write owner minimum"]);
  expect(r.seen.filter((s) => s.missing > 0)).toEqual([]);
});

it("finishes a cancellation after publication when the reopen fits", async () => {
  const r = await importCancelled("the reopen fits");
  expect(r.outcome).toBe("imported");
  expect(r.rows).toEqual([[1]]);
  // Both reopen admissions named all of the import's live funding.
  expect(r.seen.map((s) => s.label)).toEqual(["native owner startup", "write owner minimum"]);
  expect(r.seen.every((s) => s.missing === 0)).toBe(true);
});

it("ends a reopen wait after publication with a typed 53200 saying it was published", async () => {
  for (const step of ["the startup waits", "the owner minimum waits"] as const) {
    const r = await importCancelled(step);
    expect(code(r.outcome), step).toBe("53200");
    expect((r.outcome as Error).message, step).toMatch(/published/u);
    expect(r.elapsed, step).toBeLessThan(2_000);
    expect(r.fatal, step).toBe(true);
    // A fresh open sees the imported data.
    expect(r.rows, step).toEqual([[1]]);
    expect(
      r.seen.every((s) => s.missing === 0),
      step,
    ).toBe(true);
  }
});
