/**
 * The writer's own growth queued in the governor (`WriteCredits.growTo`), as a statement holding
 * the writer turn is bounded beside it (`servableNow`, `NativeGrantGroupOptions.returns` and
 * `onLeave`). Real concurrent `growTo` calls, observed through the drain.
 *
 * Law (memory/README.md, GOVERNOR-WAIT-POLICY point 5; lead ruling 2026-11-24 on #71's review):
 * each queued job returns the credit its own completion returns, and an account several jobs name
 * is credited once. A job withdrawn leaves the owner's record before the drain its withdrawal
 * starts, as a served one does in the drain that serves it.
 */
import fc from "fast-check";
import { expect, it } from "vitest";
import { Governor, type Grant, type WaitingHoldings } from "../memory/governor.js";
import { createReach, OWN_CREDIT_WAIT_REACH } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import { need } from "./bytes.js";
import { WriteCredits } from "./credits.js";

const MiB = 1 << 20;
const CAP = 20 * MiB;

const turn = () =>
  new Promise<"pending">((resolve) =>
    setImmediate(() => {
      resolve("pending");
    }),
  );

/** `kept`: a holding the writer lends that no growth returns (as its lifetime holdings). */
async function setting(kept = 0) {
  const governor = new Governor(CAP);
  const credits = await WriteCredits.open(governor, {
    rows: 5 * MiB,
    metadata: 0,
    commits: 0,
    merge: 0,
  });
  expect(credits.rows.allocate(5 * MiB)).toBe(true);
  const statement = await governor.admit({
    label: "statement",
    minimumBytes: 8 * MiB,
    spillable: false,
  });
  const extra = await governor.admit({
    label: "writer kept",
    minimumBytes: kept,
    spillable: false,
  });
  const writerHeld = () => credits.grants().reduce((sum, grant) => sum + grant.held, 0);
  // Ordinary admissions fit cap − reserve: hold up to it, so each 3 MiB growth waits for this.
  const finite = await governor.admit({
    label: "independent holder",
    minimumBytes: governor.capBytes - governor.reserveBytes - governor.usedBytes,
    spillable: false,
  });
  return { governor, credits, statement, finite, writerHeld, extra };
}

/** Whether the account's `free` is the grant's own: no growth waits (`WriteCredits.#watchFrees`). */
const ownFree = (account: Grant) =>
  Object.getOwnPropertyDescriptor(account, "free")?.value ===
  (Object.getPrototypeOf(account) as Grant).free;

const grow = (credits: WriteCredits, account: Grant, bytes: number, signal: AbortSignal) =>
  credits.growTo(account, account.held + bytes, signal, true).then(
    () => "served",
    (error: unknown) => (error as Error).message,
  );

it("credits the writer's accounts once across its concurrent queued growth", async () => {
  const { governor, credits, statement, finite, writerHeld, extra } = await setting(2 * MiB);
  const stop = new AbortController();
  const metadata = grow(credits, credits.metadata, 3 * MiB, stop.signal);
  const merge = grow(credits, credits.merge, 3 * MiB, stop.signal);
  expect(await Promise.race([metadata, turn()])).toBe("pending");
  expect(credits.queuedGrowth.progress, "both queued").toBe(6 * MiB);
  // The writer also lends a 2 MiB holding no growth returns.
  const holdings: WaitingHoldings = {
    grants: [statement],
    lent: {
      grants: [...credits.grants(), extra],
      retained: () => writerHeld() + extra.held,
    },
  };
  // Both jobs fit beside the statement and its writer (8 + 5 + 2 + 3, then + 3 after the first
  // returns the accounts): the statement keeps its 8 and the writer's 2. Counted per job, the
  // accounts' credit would be returned twice and the bound would rise by it.
  expect(governor.servableNow(holdings, true)).toBe(CAP - 10 * MiB);
  stop.abort(new Error("done"));
  expect([await metadata, await merge]).toEqual(["done", "done"]);
  extra.close();
  finite.close();
  statement.close();
  credits.close();
  expect(governor.usedBytes).toBe(0);
});

it("drops a withdrawn growth's record before the drain its withdrawal starts", async () => {
  const { governor, credits, statement, finite, writerHeld, extra } = await setting();
  const first = new AbortController();
  const second = new AbortController();
  const metadata = grow(credits, credits.metadata, 3 * MiB, first.signal);
  const merge = grow(credits, credits.merge, 3 * MiB, second.signal);
  expect(await Promise.race([merge, turn()])).toBe("pending");
  // A statement step waiting beside the writer: its bound is checked in every drain, and its
  // holdings callback reads the owner's record there (as the writer's own `retained` does).
  const seen: number[] = [];
  const holdings = (): WaitingHoldings => ({
    grants: [statement],
    lent: {
      grants: credits.grants(),
      retained: () => {
        seen.push(credits.queuedGrowth.progress);
        return writerHeld();
      },
    },
  });
  const step = governor
    .admitGroup({
      label: "statement step",
      grants: [{ label: "statement step", minimumBytes: MiB, spillable: false }],
      includesProgress: true,
      holdings,
    })
    .then(
      (grants) => {
        for (const grant of grants) grant.close();
        return "served";
      },
      (error: unknown) => (error as { sqlState?: string }).sqlState ?? (error as Error).message,
    );
  expect(await Promise.race([step, turn()])).toBe("pending");
  seen.length = 0;
  second.abort(new Error("merge cancelled"));
  // Synchronously, in the drain the cancel ran: only the first growth's record is left.
  expect(seen.length, "the cancel's drain checked the bound").toBeGreaterThan(0);
  expect(new Set(seen)).toEqual(new Set([3 * MiB]));
  expect(credits.queuedGrowth.progress).toBe(3 * MiB);
  expect(await merge).toBe("merge cancelled");
  first.abort(new Error("metadata cancelled"));
  expect(credits.queuedGrowth.progress).toBe(0);
  expect(await metadata).toBe("metadata cancelled");
  // With the writer's growth gone, nothing queued holds the step back: 1 MiB fits now.
  expect(await step).toBe("served");
  extra.close();
  finite.close();
  statement.close();
  credits.close();
  expect(governor.usedBytes).toBe(0);
});

it("bounds a statement without the writer turn by what the writer's queued growth holds (r2 N1b)", async () => {
  // #71 r2 P2 with the real owner: the writer holds 8 MiB of rows and queues 5 of metadata growth
  // (its own work: it names its accounts); a statement that does not hold the turn keeps 8 and
  // asks 1. The growth never fits beside the statement (8 + 8 + 5 > 20), and the writer cannot
  // release its rows before it is served: refused at once, never a stall.
  Governor.stallAfterMs = 2_000;
  try {
    const governor = new Governor(CAP);
    const credits = await WriteCredits.open(governor, {
      rows: 8 * MiB,
      metadata: 0,
      commits: 0,
      merge: 0,
    });
    expect(credits.rows.allocate(8 * MiB)).toBe(true);
    const statement = await governor.admit({
      label: "statement",
      minimumBytes: 8 * MiB,
      spillable: false,
    });
    const stop = new AbortController();
    const grew = credits.growTo(credits.metadata, 5 * MiB, stop.signal, false).then(
      () => "served",
      (error: unknown) => (error as { sqlState?: string }).sqlState ?? (error as Error).message,
    );
    expect(await Promise.race([grew, turn()])).toBe("pending");
    const answer = await governor
      .admitGroup({
        label: "statement step",
        grants: [{ label: "statement step", minimumBytes: MiB, spillable: false }],
        holdings: () => ({ grants: [statement] }),
      })
      .then(
        () => "served",
        (error: unknown) => (error as { sqlState?: string }).sqlState ?? (error as Error).name,
      );
    expect(answer).toBe("53200");
    statement.close();
    expect(await grew).toBe("served");
    credits.rows.free(8 * MiB);
    credits.close();
    expect(governor.usedBytes).toBe(0);
  } finally {
    Governor.stallAfterMs = null;
  }
});

it("counts the writer's holdings finite while its other work runs, and decides again when it ends", async () => {
  // Per-work release (R* PR 2, lead ruling 2026-11-24): as N1b, but another job of the writer is
  // running (served, not queued). It returns what the writer holds when it ends, and that end
  // wakes the queue: until then the statement's step waits; then it is decided exactly (here
  // 8 + 8 + 5 > 20: refused).
  Governor.stallAfterMs = 2_000;
  try {
    const governor = new Governor(CAP);
    const credits = await WriteCredits.open(governor, {
      rows: 8 * MiB,
      metadata: 0,
      commits: 0,
      merge: 0,
    });
    let running = 1;
    credits.bindRunningWork(() => running);
    expect(credits.rows.allocate(8 * MiB)).toBe(true);
    const statement = await governor.admit({
      label: "statement",
      minimumBytes: 8 * MiB,
      spillable: false,
    });
    const stop = new AbortController();
    const grew = credits.growTo(credits.metadata, 5 * MiB, stop.signal, false).then(
      () => "served",
      (error: unknown) => (error as { sqlState?: string }).sqlState ?? (error as Error).message,
    );
    expect(await Promise.race([grew, turn()])).toBe("pending");
    const step = governor
      .admitGroup({
        label: "statement step",
        grants: [{ label: "statement step", minimumBytes: MiB, spillable: false }],
        holdings: () => ({ grants: [statement] }),
      })
      .then(
        () => "served",
        (error: unknown) => (error as { sqlState?: string }).sqlState ?? (error as Error).name,
      );
    expect(await Promise.race([step, turn()]), "beside running work: it waits").toBe("pending");
    // The running work ends (its release wakes the queue).
    running = 0;
    credits.notifyReclaimable();
    expect(await step).toBe("53200");
    statement.close();
    expect(await grew).toBe("served");
    credits.rows.free(8 * MiB);
    credits.close();
    expect(governor.usedBytes).toBe(0);
  } finally {
    Governor.stallAfterMs = null;
  }
});

it("leaves nothing listed when the growth throws before its wait (#131 gate P3-3)", async () => {
  const { governor, credits, statement, finite, extra } = await setting();
  // A queued-growth listener that throws: the growth was listed (its record, its watched frees)
  // before the wait it never reaches.
  const unsubscribe = credits.onQueuedGrowth(() => {
    throw new Error("listener");
  });
  const grew = await grow(credits, credits.metadata, 3 * MiB, new AbortController().signal);
  unsubscribe();
  expect(grew).toBe("listener");
  expect(credits.queuedGrowth, "no growth recorded").toEqual({ ordinary: 0, progress: 0 });
  expect(credits.queuedOwnWork, "no work recorded").toBe(0);
  for (const account of [credits.commits, credits.merge])
    expect(ownFree(account), `${account.label}'s own free`).toBe(true);
  expect(governor.queueLengths.holders, "nothing queued").toBe(0);
  extra.close();
  finite.close();
  statement.close();
  credits.close();
  expect(governor.usedBytes).toBe(0);
});

interface OwnCreditCase {
  /**
   * How the writer's own credit goes idle while the growth waits: freed on the commit or merge
   * account, or with no free at all: the commit window closing (its working floor dropping, then
   * `retireMetadataHeadroom`, as a commit's end and its log's drain run it), the merge step
   * ending (`releaseMerge`, its buffers freed on the step's own grant), a funded commit taken up
   * (`prepareCommit` again: its funding floor gone, its unused window left), or a merge preparation
   * that ends without its step (`acquireMerge`'s floor gone: the step's admission refused).
   */
  readonly idle:
    "commitFree" | "mergeFree" | "commitWindow" | "mergeStep" | "commitTaken" | "mergePrepared";
  /** Free memory the other holder leaves, below the growth's ask. */
  readonly leftKiB: number;
  /** What the growth asks beyond that. */
  readonly beyondKiB: number;
  /** The credit gone idle covers the whole ask (`own`), covers it with the free memory the other
   * holder leaves, to the byte (`withFree`, OWN_CREDIT_WITH_FREE), or with it falls one byte short
   * (`short`). */
  readonly funding: "own" | "withFree" | "short";
  /** `withFree`: the credit gone idle is half the free memory more than the growth lacks, or
   * exactly what it lacks. Only what it lacks may leave the writer's account. */
  readonly spare: boolean;
  /** The re-check runs first, or the governor serves the growth in the same turn. */
  readonly order: "recheck" | "served";
  /** A later admission queued behind the growth. */
  readonly later: boolean;
  /** The growth is a merge preparation's (`prepareMerge`): its merge credit already held, short of
   * the metadata it needs beside it, which is all it asks. Else the metadata account's own. */
  readonly beside: boolean;
  /** Another growth of the writer's own (its row account's), queued behind this one, leaves before
   * the credit goes idle (its caller cancels): this one still waits, so the frees stay watched. */
  readonly second: boolean;
}

/**
 * OWN_CREDIT_HOLD_AND_WAIT. Law: `WriteCredits.#growTo`'s contract, "retaining a warm window must
 * never turn into hold-and-wait": the owner's own unused forecasts fund its growth before memory
 * another holder must release. Its passes ran only before the wait, so credit of its own that went
 * idle while the growth waited stayed beside it (a flush's metadata growth waited beside 10.9 MB of
 * the writer's own idle commit and merge credit until another holder released, for good beside one
 * that never did). Each transition that leaves commit or merge credit idle now withdraws each queued
 * growth that credit funds, and the passes move it. Exactly one of the re-check and the governor
 * serves it, whichever comes first, and every account balances after either: nothing leaked to the
 * governor or counted twice.
 */
it("funds the writer's queued growth from its own credit gone idle while it waits, or the governor first, generated", async () => {
  const reach = createReach("own credit wait", OWN_CREDIT_WAIT_REACH);
  const arbitrary = fc.record<OwnCreditCase>({
    idle: fc.constantFrom(
      "commitFree",
      "mergeFree",
      "commitWindow",
      "mergeStep",
      "commitTaken",
      "mergePrepared",
    ),
    leftKiB: fc.integer({ min: 0, max: 512 }),
    beyondKiB: fc.integer({ min: 1, max: 2048 }),
    funding: fc.constantFrom("own", "withFree", "short"),
    spare: fc.boolean(),
    order: fc.constantFrom("recheck", "served"),
    later: fc.boolean(),
    beside: fc.boolean(),
    second: fc.boolean(),
  });
  for (const seed of seedsFor("next-own-credit-wait", [0x3c01, 0x3c02]))
    for (const c of fc.sample(arbitrary, { seed, numRuns: 64 })) {
      reach.beginHistory();
      const label = JSON.stringify({ seed, ...c });
      const governor = new Governor(CAP);
      // The commit account has no minimum (its credit grown, as a commit's window is), so the
      // first pass may move it; the merge account keeps its minimum there, and only the second
      // pass moves it.
      // A funded commit needs a commit minimum: its funding is the minimum `prepareCommit` grows to.
      const credits = await WriteCredits.open(governor, {
        rows: MiB,
        metadata: 0,
        commits: c.idle === "commitTaken" ? 4 * MiB : 0,
        merge: 4 * MiB,
      });
      if (c.idle !== "commitTaken") {
        const [window4] = await governor.admitGroup({
          label: "commit window",
          grants: [{ label: "commit window", minimumBytes: 4 * MiB, spillable: false }],
        });
        expect(governor.transferCredit(need(window4), credits.commits, 4 * MiB)).toBe(true);
        need(window4).close();
      }
      // Each growth the writer asks the governor for, and the merge step's admission, which a
      // `mergePrepared` history refuses when it chooses.
      let asks = 0;
      let refuseStep: ((error: Error) => void) | null = null;
      const admitGroup = governor.admitGroup.bind(governor);
      governor.admitGroup = (options) => {
        // The growth under test's asks: the second growth's (`second`) is the row account's.
        if (
          options.label.startsWith("complete grow") &&
          options.label !== "complete grow write path"
        )
          asks++;
        if (c.idle === "mergePrepared" && options.label === "merge")
          return new Promise((_resolve, reject) => {
            refuseStep = reject;
          });
        return admitGroup(options);
      };
      let window = false;
      credits.bindWorkingMinimum(() => (window ? { commits: 4 * MiB } : {}));
      const left = c.leftKiB * 1024;
      const ask = left + c.beyondKiB * 1024;
      // What goes idle: all the growth asks; what it asks beyond free memory, or half the free
      // memory more; or one byte short of that.
      const idle =
        c.funding === "own"
          ? ask
          : c.funding === "withFree"
            ? ask - left + (c.spare ? Math.floor(left / 2) : 0)
            : Math.max(1, ask - left - 1);
      if (c.funding === "short") reach.reach("own credit short of the growth");
      if (c.funding === "withFree") reach.reach("own credit and free memory fund it together");
      // Every account in use: no idle credit funds the growth before it waits.
      expect(credits.rows.allocate(credits.rows.held)).toBe(true);
      let step: Grant | null = null;
      if (c.idle === "commitWindow") {
        // The commit's window protects its unused credit while the commit runs.
        window = true;
        expect(credits.commits.allocate(4 * MiB - idle)).toBe(true);
      } else if (c.idle !== "commitTaken") expect(credits.commits.allocate(4 * MiB)).toBe(true);
      let prepared: Promise<string> | null = null;
      if (c.idle === "mergeStep") {
        step = await credits.acquireMerge("merge", idle);
        expect(step.allocate(idle)).toBe(true);
        expect(credits.merge.allocate(credits.merge.held)).toBe(true);
      } else if (c.idle === "mergePrepared") {
        // The preparation's floor protects all 4 MiB while the step's admission is pending.
        expect(credits.merge.allocate(4 * MiB - idle)).toBe(true);
        prepared = credits.acquireMerge("merge", 4 * MiB).then(
          () => "a step",
          (error: unknown) => (error as Error).message,
        );
        expect(refuseStep, `${label}: the step's admission is pending`).not.toBe(null);
      } else expect(credits.merge.allocate(4 * MiB)).toBe(true);
      if (c.idle === "commitTaken") {
        // A funded commit: its window grown back to the commit minimum (`prepareCommit`'s
        // funding, its floor while the commit has not resumed), all of it unused but `idle`.
        credits.commits.release(4 * MiB);
        await credits.prepareCommit();
        expect(credits.commits.allocate(4 * MiB - idle)).toBe(true);
      }
      // A merge preparation's growth: its merge credit held, short of its metadata step by `ask`
      // (the step's headroom beside the metadata already allocated).
      if (c.beside) {
        const [funding] = await governor.admitGroup({
          label: "metadata step",
          grants: [{ label: "metadata step", minimumBytes: ask, spillable: false }],
        });
        expect(governor.transferCredit(need(funding), credits.metadata, ask)).toBe(true);
        need(funding).close();
        expect(credits.prepareMetadata(ask)).toBe(undefined);
        expect(credits.metadata.allocate(ask)).toBe(true);
        reach.reach("metadata short beside its funded target");
      }
      const other = await governor.admit({
        label: "other holder",
        minimumBytes: governor.capBytes - governor.reserveBytes - governor.usedBytes - left,
        spillable: false,
      });
      const wanted = c.beside
        ? credits.metadata.allocated + credits.metadataHeadroom
        : credits.metadata.held + ask;
      const stop = new AbortController();
      let settled = false;
      asks = 0;
      const grew = (
        c.beside
          ? Promise.resolve(credits.prepareMerge(0, stop.signal))
          : credits.growTo(credits.metadata, wanted, stop.signal)
      ).then(
        () => {
          settled = true;
          return "served";
        },
        (error: unknown) => {
          settled = true;
          return (error as Error).message;
        },
      );
      expect(await Promise.race([grew, turn()]), `${label}: the growth waits`).toBe("pending");
      // A later admission behind it, asking just past what is free: it must leave the queue once,
      // served, after the growth whichever way the growth leaves.
      let laterLeaves = 0;
      let laterGrant: Grant | null = null;
      const later = c.later
        ? governor
            .admitGroup({
              label: "later",
              grants: [{ label: "later", minimumBytes: left + 1, spillable: false }],
              onLeave: () => {
                laterLeaves++;
              },
            })
            .then(([grant]) => {
              laterGrant = grant ?? null;
              return "served";
            })
        : null;
      if (c.later) reach.reach("a later waiter queued behind it");
      if (c.second) {
        // Asking past free memory, so the holder tier's scan never serves it beside this one.
        const secondStop = new AbortController();
        const second = credits
          .growTo(credits.rows, credits.rows.held + left + 64 * 1024, secondStop.signal)
          .then(
            () => "served",
            (error: unknown) => (error as Error).message,
          );
        expect(await Promise.race([second, turn()]), `${label}: the second growth waits`).toBe(
          "pending",
        );
        expect(governor.queueLengths.holders, `${label}: both growths queued`).toBe(2);
        secondStop.abort(new Error("second cancelled"));
        expect(await second, label).toBe("second cancelled");
        expect(governor.queueLengths.holders, `${label}: this one still queued`).toBe(1);
        reach.reach("another growth of its own left while it waited");
      }
      const source =
        c.idle === "commitFree" || c.idle === "commitWindow" || c.idle === "commitTaken"
          ? credits.commits
          : credits.merge;
      if (c.idle === "commitFree") {
        reach.reach("freed on the commit account");
        credits.commits.free(idle);
      } else if (c.idle === "mergeFree") {
        reach.reach("freed on the merge account");
        credits.merge.free(idle);
      } else if (c.idle === "commitWindow") {
        reach.reach("a commit window closed with no free");
        window = false;
        // As a commit's end and its log's drain do (engine.ts `#streamCommit`, the appender's
        // settle callback).
        credits.retireMetadataHeadroom(0);
      } else if (c.idle === "mergeStep") {
        reach.reach("a merge step ended with no free");
        // Its buffers are the step's own grant's: the merge account sees no free.
        need(step).free(idle);
        credits.releaseMerge(need(step));
      } else if (c.idle === "commitTaken") {
        reach.reach("a funded commit taken up with no free");
        // The commit resumes (`prepareCommit` again): its funding floor is gone.
        expect(credits.prepareCommit()).toBe(undefined);
      } else {
        reach.reach("a merge preparation ended without its step");
        // The step's admission refused: `acquireMerge` ends, its floor gone, in the microtasks.
        (refuseStep as ((error: Error) => void) | null)?.(new Error("merge step refused"));
      }
      const sourceBefore = source.held;
      const writerBefore = credits.grants().reduce((sum, grant) => sum + grant.held, 0);
      const usedBefore = governor.usedBytes;
      if (c.order === "served") {
        // The governor serves it in this turn, before the re-check runs.
        other.close();
        expect(await grew, label).toBe("served");
        reach.reach("served by the governor first");
        expect(source.held, `${label}: its own credit stayed`).toBe(sourceBefore);
        expect(
          credits.grants().reduce((sum, grant) => sum + grant.held, 0),
          `${label}: the writer holds what the governor gave`,
        ).toBe(writerBefore + ask);
      } else {
        await turn();
        if (c.idle === "commitTaken") reach.reach("a funded commit taken up, then re-checked");
        if (c.idle === "mergePrepared") reach.reach("a merge preparation ended, then re-checked");
        if (c.beside && c.funding === "short") reach.reach("metadata short beside it, re-checked");
        if (c.second && (c.idle === "commitFree" || c.idle === "mergeFree"))
          reach.reach("freed after another growth of its own left, then re-checked");
        if (c.funding === "own") {
          expect(settled, `${label}: its own idle credit funds it`).toBe(true);
          expect(await grew, label).toBe("served");
          reach.reach("served by the re-check");
          expect(source.held, `${label}: moved from its own account`).toBe(sourceBefore - ask);
          expect(governor.usedBytes, `${label}: nothing new from the governor`).toBe(usedBefore);
        } else if (c.funding === "withFree") {
          // Its own idle credit and the free memory fund it, though the other holder never releases.
          expect(settled, `${label}: its own idle credit and free memory fund it`).toBe(true);
          expect(await grew, label).toBe("served");
          reach.reach("served by the re-check");
          expect(source.held, `${label}: only what free memory lacked left its account`).toBe(
            sourceBefore - (ask - left),
          );
          expect(governor.usedBytes, `${label}: the free memory, no more`).toBe(usedBefore + left);
          // Served first: a later admission never took the credit the growth waited for.
          if (later !== null)
            expect(await Promise.race([later, turn()]), `${label}: the later one waits`).toBe(
              "pending",
            );
        } else expect(settled, `${label}: short, it keeps waiting`).toBe(false);
        other.close();
        expect(await grew, label).toBe("served");
        if (c.funding === "short") {
          reach.reach("served by the governor first");
          expect(source.held, `${label}: its own credit stayed`).toBe(sourceBefore);
        }
      }
      expect(credits.metadata.held, label).toBeGreaterThanOrEqual(wanted);
      // It asked the governor once: a re-check never withdrew it to queue again as the youngest.
      expect(asks, `${label}: the growth asked the governor once`).toBe(1);
      // Once no growth waits, each account's `free` is the grant's own again (`#watchFrees`).
      for (const account of [credits.metadata, credits.commits, credits.merge])
        expect(ownFree(account), `${label}: ${account.label}'s own free reinstalled`).toBe(true);
      if (prepared !== null) expect(await prepared, label).toBe("merge step refused");
      if (later !== null) {
        expect(await later, label).toBe("served");
        expect(laterLeaves, `${label}: the later admission left the queue once`).toBe(1);
      }
      expect(governor.queueLengths, label).toEqual({
        loans: 0,
        reads: 0,
        holders: 0,
        session: 0,
        admissions: 0,
      });
      // Every byte the governor counts is held by one live grant: none leaked, none twice.
      const held =
        credits.grants().reduce((sum, grant) => sum + grant.held, 0) +
        ((laterGrant as Grant | null)?.held ?? 0);
      expect(governor.usedBytes, `${label}: every account balances`).toBe(held);
      (laterGrant as Grant | null)?.close();
      for (const grant of [credits.rows, credits.metadata, credits.commits, credits.merge])
        grant.free(grant.allocated);
      credits.close();
      expect(governor.usedBytes, label).toBe(0);
    }
  reach.assertReached();
}, 120_000);

it("recomputes prepareCommit metadata demand when a concurrent metadata buffer frees while waiting", async () => {
  const governor = new Governor(24 * MiB);
  const credits = await WriteCredits.open(governor, {
    rows: 2 * MiB,
    metadata: 1 * MiB,
    commits: 4 * MiB,
    merge: 0,
  });
  const tempBytes = 64 * 1024;
  const headroom = 1 * MiB;
  expect(credits.rows.allocate(credits.rows.held)).toBe(true);
  expect(credits.metadata.allocate(tempBytes)).toBe(true);
  await credits.prepareMetadata(headroom);
  // Drain commit credit below its floor so prepareCommit must grow commits while preserving headroom.
  credits.commits.release(credits.commits.held - 128 * 1024);
  // Pin enough memory in another holder so commits + (tempBytes + headroom) is 32 KiB short,
  // while commits + headroom alone fits with 32 KiB to spare once tempBytes frees.
  const usable = governor.capBytes - governor.reserveBytes;
  const missingCommits = credits.minimum.commits - credits.commits.held;
  const otherBytes = usable - governor.usedBytes - (missingCommits - 32 * 1024);
  const other = await governor.admit({
    label: "other holder",
    minimumBytes: otherBytes,
    spillable: false,
  });
  try {
    let settled = false;
    const ready = Promise.resolve(credits.prepareCommit()).then(() => {
      settled = true;
    });
    await turn();
    expect(settled, "waits while temporary metadata buffer keeps demand 32 KiB over free").toBe(
      false,
    );
    // Freeing the temporary metadata buffer lowers live metadata demand so prepareCommit completes
    // without waiting for `other` to release.
    credits.metadata.free(tempBytes);
    await ready;
    expect(settled).toBe(true);
    expect(credits.commits.held).toBeGreaterThanOrEqual(credits.minimum.commits);
    expect(credits.metadata.held).toBeGreaterThanOrEqual(headroom);
    for (const account of [credits.metadata, credits.commits, credits.merge])
      expect(ownFree(account)).toBe(true);
  } finally {
    other.close();
    for (const grant of [credits.rows, credits.metadata, credits.commits, credits.merge])
      grant.free(grant.allocated);
    credits.close();
  }
  expect(governor.usedBytes).toBe(0);
});
