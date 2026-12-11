/**
 * Generated histories for GOVERNOR-WAIT-POLICY point 5 over the governor's real holder queue
 * (servable-queue.test.ts holds the pinned law tests).
 *
 * Each history: a statement holding a grant (and sometimes a loan), an owner lending it 1–3
 * accounts, 0–2 independent finite holders, and 1–3 jobs of the owner queued as holder growth
 * (each of either capacity class, each naming some of the owner's accounts it returns, the same
 * account possibly by several), then the statement's step (either class). One job may be cancelled
 * before the step's decision, or inside a drain (from another job's leave hook, as it is served).
 * The finite holders then release one at a time.
 *
 * Law (memory/README.md, lead rulings 2026-11-24): the step is refused 53200 if and only if it
 * could never be served beside what its statement keeps, judged when it is decided and again when
 * the queue changes; otherwise it is served once the finite holders release, never left waiting.
 * "Could never be served" is the shadow model below, written from the policy, not from the
 * governor: every finite holder released; the owner's queued growth served in any order (the
 * maintenance tier is scanned) by the room rule
 * (every request fits the cap; one that is not a private-progress group also fits cap − reserve,
 * where loans do not count); each served job returns the open accounts it names (each once); a
 * job that never fits blocks the step behind it.
 */
import fc from "fast-check";
import { afterEach, expect, it } from "vitest";
import { createReach, SERVABLE_QUEUE_REACH } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import { Governor, holderChain, type Grant, type Loan, type WaitingHoldings } from "./governor.js";
import { Owner, failure, take, turn } from "./servable-queue.test-support.js";
import { HOLDER_REPORTS, type HolderReport } from "./holder-reports.test-support.js";

const UNIT = 1 << 19; // half a MiB
/** The cap and its reserve (`reserveFor`: an eighth), in units. */
const C = 40,
  R = 5;
const CAP = C * UNIT;

afterEach(() => {
  Governor.stallAfterMs = null;
});

interface Job {
  readonly ask: number;
  readonly progress: boolean;
  /** Indexes of the owner's accounts it returns. */
  readonly returns: readonly number[];
}

interface History {
  readonly statement: number;
  readonly loan: number;
  readonly accounts: readonly number[];
  readonly finite: readonly number[];
  readonly jobs: readonly Job[];
  readonly step: { readonly bytes: number; readonly progress: boolean };
  /**
   * #71 r2 dimensions: whether the statement holds the writer turn (the owner's holdings are lent
   * to it; else the owner is another holder whose queued work holds its accounts), a loan on the
   * owner's first account, and the floor the owner keeps on each account when its work finishes.
   */
  readonly turn?: boolean;
  readonly lentLoan?: number;
  readonly floor?: number;
  /**
   * #71 r3 dimensions: the owner's registered lifetime holding and the statement's pin, both
   * inside the owner's first account (the owner's one figure leaves them out), and a job that
   * names neither its returns nor its owner (credit nobody named).
   */
  readonly lifetime?: number;
  readonly pinned?: number;
  readonly unnamed?: number | null;
  /**
   * #71 r5: how the job at `unnamed` reports what it keeps, drawn from every kind a holder may
   * report by (`HOLDER_REPORTS`; absent: "nameless"). "held grants and a lent owner" is a
   * statement step beside the owner's lent holdings; "kept bytes" and "permanent only" add a
   * holder of their own just ahead of that job, on an owner chain (a snapshot load's retained
   * input, a startup step beside permanent holdings), and that job stays the owner's work.
   */
  readonly report?: HolderReport;
  /**
   * #71 r5 X1: the "held grants and a lent owner" holder's statement keeps a grant of its own
   * (`holderGrant`, in units) and a pin inside the owner's first account (`holderPin`), as an
   * engine statement step beside the writer's own queued work does.
   */
  readonly holderGrant?: number;
  readonly holderPin?: number;
  /**
   * #71 r6 P1, the import's reopen: the "permanent only" holder's caller keeps a grant through
   * its wait (`keptGrant`, in units: an import's transport and spool credit), named by its
   * holdings and released once it is served, and the holder asks `standaloneAsk` units (default
   * 1), at the boundary of what fits beside that grant.
   */
  readonly keptGrant?: number;
  readonly standaloneAsk?: number;
  readonly cancel:
    | { readonly kind: "none" }
    | { readonly kind: "before"; readonly job: number }
    | { readonly kind: "during"; readonly job: number; readonly trigger: number };
}

const anyHistory: fc.Arbitrary<History> = fc
  .record({
    statement: fc.integer({ min: 0, max: 16 }),
    loan: fc.oneof(fc.constant(0), fc.integer({ min: 1, max: 5 })),
    accounts: fc.array(fc.integer({ min: 1, max: 8 }), { minLength: 1, maxLength: 3 }),
    finite: fc.array(fc.integer({ min: 1, max: 8 }), { maxLength: 2 }),
    jobs: fc.array(
      fc.record({
        ask: fc.integer({ min: 1, max: 20 }),
        progress: fc.boolean(),
        returns: fc.array(fc.integer({ min: 0, max: 2 }), { maxLength: 3 }),
      }),
      { minLength: 1, maxLength: 3 },
    ),
    step: fc.record({ bytes: fc.integer({ min: 1, max: 28 }), progress: fc.boolean() }),
    cancel: fc.oneof(
      { weight: 2, arbitrary: fc.constant({ kind: "none" as const }) },
      { weight: 1, arbitrary: fc.record({ kind: fc.constant("before" as const), job: fc.nat(2) }) },
      {
        weight: 2,
        arbitrary: fc.record({
          kind: fc.constant("during" as const),
          job: fc.nat(2),
          trigger: fc.nat(2),
        }),
      },
    ),
  })
  .map((drawn) => ({
    ...drawn,
    loan: drawn.statement === 0 ? 0 : drawn.loan,
    // A cancel from a drain withdraws a job that arrived after the one being served (a served
    // growth cancelled before it runs is servable-queue.test.ts's).
    cancel:
      drawn.cancel.kind !== "during"
        ? drawn.cancel
        : drawn.cancel.job === drawn.cancel.trigger
          ? { kind: "none" as const }
          : {
              kind: "during" as const,
              job: Math.max(drawn.cancel.job, drawn.cancel.trigger),
              trigger: Math.min(drawn.cancel.job, drawn.cancel.trigger),
            },
    jobs: drawn.jobs.map((job) => ({
      ...job,
      returns: [...new Set(job.returns.filter((index) => index < drawn.accounts.length))],
    })),
  }));

/**
 * Histories shaped toward a cancel that matters: a job queued behind the trigger is the only one
 * returning an account the step needs, behind a finite holder large enough to queue both.
 */
const cancelShaped: fc.Arbitrary<History> = fc
  .record({
    statement: fc.integer({ min: 0, max: 6 }),
    account: fc.integer({ min: 4, max: 8 }),
    finite: fc.integer({ min: 10, max: 14 }),
    trigger: fc.record({ ask: fc.integer({ min: 8, max: 16 }), progress: fc.boolean() }),
    // At least the trigger's ask, in its class: the scan never serves it before the trigger.
    extra: fc.integer({ min: 0, max: 4 }),
    progress: fc.boolean(),
    offset: fc.nat(7),
  })
  .map(({ statement, account, finite, trigger, extra, progress, offset }) => {
    const victim = { ask: trigger.ask + extra, progress: trigger.progress };
    // The step lands between its bound without the victim's return and its bound with it.
    const kept = statement + account;
    const without = progress ? C - kept : Math.min(C - kept, C - R - kept);
    return {
      statement,
      loan: 0,
      accounts: [account],
      finite: [finite],
      jobs: [
        { ...trigger, returns: [] },
        { ...victim, returns: [0] },
      ],
      step: { bytes: Math.max(1, without + 1 + (offset % account)), progress },
      cancel: { kind: "during" as const, job: 1, trigger: 0 },
    };
  });

/** #71 r2 dimensions on top of any history: no turn, a lent loan, owner floors. */
const r2History: fc.Arbitrary<History> = fc
  .record({
    base: anyHistory,
    turn: fc.boolean(),
    lentLoan: fc.oneof(fc.constant(0), fc.integer({ min: 1, max: 4 })),
    floor: fc.integer({ min: 0, max: 2 }),
  })
  .map(({ base, turn, lentLoan, floor }) => ({
    ...base,
    turn,
    lentLoan: turn ? lentLoan : 0,
    floor,
  }));

/** #71 r3 dimensions on top of the r2 ones: lifetime and pin inside the first account, an unnamed job. */
const r3History: fc.Arbitrary<History> = fc
  .record({
    base: r2History,
    lifetime: fc.integer({ min: 0, max: 3 }),
    pinned: fc.integer({ min: 0, max: 3 }),
    unnamed: fc.option(fc.nat(2), { nil: null }),
    report: fc.constantFrom(...HOLDER_REPORTS),
    holderGrant: fc.integer({ min: 0, max: 1 }),
    holderPin: fc.integer({ min: 0, max: 2 }),
  })
  .map(({ base, lifetime, pinned, unnamed, report, holderGrant, holderPin }) => {
    const first = base.accounts[0] ?? 0;
    const inside = Math.min(first, lifetime + pinned);
    const life = Math.min(lifetime, inside);
    const holder = unnamed !== null && unnamed < base.jobs.length ? unnamed : null;
    const statementHolder = holder !== null && report === "held grants and a lent owner";
    return {
      ...base,
      lifetime: life,
      pinned: inside - life,
      unnamed: holder,
      report,
      // Its pin lies inside the owner's first account, beside the lifetime holding and the pin.
      holderGrant: statementHolder ? holderGrant : 0,
      holderPin: statementHolder ? Math.min(holderPin, first - inside) : 0,
    };
  });

/**
 * #71 r5 X1-shaped (units, ordinary C − R = 35): a turn-less step beside a statement holder of
 * the owner's chain whose pin lies in the owner's one account. The holder waits for a finite
 * holder, then fits; counted twice, its pin would make it never fit, and the step refused. The
 * owner's own work may queue behind it.
 */
const x1Shaped: fc.Arbitrary<History> = fc
  .record({
    account: fc.integer({ min: 4, max: 10 }),
    statement: fc.integer({ min: 1, max: 6 }),
    pin: fc.integer({ min: 1, max: 3 }),
    slack: fc.integer({ min: 0, max: 2 }),
    extra: fc.integer({ min: 0, max: 2 }),
    grant: fc.integer({ min: 0, max: 1 }),
    // The owner's own work queued behind it (the review's "C then J").
    work: fc.boolean(),
  })
  .map(({ account, statement, pin, slack, extra, grant, work }) => {
    const p = Math.min(pin, account);
    // It fits once the finite holder goes, within less than its pin: counted twice it never fits.
    const ask = C - R - account - statement - grant - Math.min(slack, p - 1);
    const finite = C - R - (account + statement + grant + ask) + 1 + extra;
    return {
      statement,
      loan: 0,
      accounts: [account],
      finite: [finite],
      jobs: [
        { ask, progress: false, returns: [0] },
        // R* (#77): the maintenance tier is scanned, so work that fits now is served at once; it
        // asks what fits only once the finite holder and the statement holder are gone.
        ...(work ? [{ ask: ask - extra, progress: false, returns: [0] }] : []),
      ],
      step: { bytes: 1, progress: false },
      cancel: { kind: "none" },
      turn: false,
      lentLoan: 0,
      floor: 0,
      lifetime: 0,
      pinned: 0,
      unnamed: 0,
      report: "held grants and a lent owner",
      holderGrant: grant,
      holderPin: p,
    } satisfies History;
  });

/**
 * #71 r6 P1 import-shaped (units, ordinary C − R = 35): a reopen holder on an owner chain keeping
 * its caller's grant (`keptGrant`), asking what fits beside it exactly (`over` 0) or one unit
 * more (`over` 1), behind a finite holder; the owner's work and the statement's step behind it.
 * One unit more never fits while the grant is kept: the step behind it is refused, never left
 * waiting. Exactly at the boundary, both are served once the finite holder goes.
 */
const importShaped: fc.Arbitrary<History> = fc
  .record({
    account: fc.integer({ min: 1, max: 4 }),
    statement: fc.integer({ min: 1, max: 3 }),
    kept: fc.integer({ min: 1, max: 3 }),
    over: fc.integer({ min: 0, max: 1 }),
    step: fc.integer({ min: -1, max: 1 }),
  })
  .map(({ account, statement, kept, over, step }) => {
    const ask = C - R - statement - account - kept + over;
    return {
      statement,
      loan: 0,
      accounts: [account],
      finite: [Math.max(1, C - R - statement - account - kept - ask + 1)],
      jobs: [{ ask: 1, progress: false, returns: [0] }],
      step: { bytes: C - R - statement - account + step, progress: false },
      cancel: { kind: "none" },
      turn: true,
      lentLoan: 0,
      floor: 0,
      lifetime: 0,
      pinned: 0,
      unnamed: 0,
      report: "permanent only",
      keptGrant: kept,
      standaloneAsk: ask,
    } satisfies History;
  });

/**
 * #77 (R*): a job naming nothing that does not fit beside what is held now but fits once the
 * finite holder goes, and a small step behind it: the order serves nothing below such a job, so
 * the step is refused conservatively where waiting would have served it (the reach "refused
 * behind a holder naming nothing", which the other shapes reach too rarely under R*).
 */
const namelessShaped: fc.Arbitrary<History> = fc
  .record({
    account: fc.integer({ min: 2, max: 6 }),
    statement: fc.integer({ min: 1, max: 4 }),
    ask: fc.integer({ min: 3, max: 6 }),
    extra: fc.integer({ min: 0, max: 2 }),
    step: fc.integer({ min: 1, max: 4 }),
  })
  .map(({ account, statement, ask, extra, step }) => ({
    statement,
    loan: 0,
    accounts: [account],
    finite: [C - R - statement - account - ask + 1 + extra],
    jobs: [{ ask, progress: false, returns: [] }],
    step: { bytes: Math.min(step, C - R - statement - account - ask), progress: false },
    cancel: { kind: "none" as const },
    turn: true,
    lentLoan: 0,
    floor: 0,
    lifetime: 0,
    pinned: 0,
    unnamed: 0,
    report: "nameless" as const,
  }));

const history: fc.Arbitrary<History> = fc.oneof(
  { weight: 1, arbitrary: namelessShaped },
  { weight: 1, arbitrary: x1Shaped },
  { weight: 1, arbitrary: importShaped },
  { weight: 3, arbitrary: anyHistory },
  { weight: 1, arbitrary: cancelShaped },
  { weight: 3, arbitrary: r2History },
  { weight: 3, arbitrary: r3History },
);

// ---- the shadow model (in units) ----

interface Room {
  used: number;
  readonly loaned: number;
}
const fits = (room: Room, ask: number, whole: boolean) =>
  room.used + ask <= C && (whole || room.used - room.loaned + ask <= C - R);
const most = (room: Room, whole: boolean) =>
  whole ? C - room.used : Math.min(C - room.used, C - R - (room.used - room.loaned));

interface Predicted {
  /** "served at once", "refused at once", "refused after a cancel" or "served after release". */
  readonly outcome: string;
  /** Jobs queued when the step is decided, in order. */
  readonly queued: readonly number[];
}

function predict(h: History): Predicted {
  const open = new Set(h.accounts.map((_, index) => index));
  const room: Room = {
    used:
      h.statement +
      h.loan +
      h.accounts.reduce((a, b) => a + b, 0) +
      h.finite.reduce((a, b) => a + b, 0),
    loaned: h.loan,
  };
  const queue: number[] = [];
  const running: number[] = [];
  const cancelled = new Set<number>();
  const cancelOf = (job: number) => {
    if (cancelled.has(job) || h.jobs[job] === undefined) return;
    cancelled.add(job);
    const at = queue.indexOf(job);
    if (at >= 0) queue.splice(at, 1);
  };
  const serve = (job: number) => {
    const spec = h.jobs[job];
    if (spec === undefined) return;
    room.used += spec.ask;
    running.push(job);
    const cancel = h.cancel;
    if (cancel.kind === "during" && cancel.trigger === job && cancel.job !== job) {
      // Its leave hook cancels the other job, unless that one was served already.
      if (!running.includes(cancel.job)) cancelOf(cancel.job);
    }
  };
  // The maintenance tier is scanned: in arrival order, every queued job that fits is served.
  const drain = () => {
    for (const job of [...queue]) {
      const spec = h.jobs[job];
      if (spec === undefined || !queue.includes(job) || !fits(room, spec.ask, spec.progress))
        continue;
      queue.splice(queue.indexOf(job), 1);
      serve(job);
    }
  };
  // Enqueued in order, synchronously: one served at once runs until a later turn.
  h.jobs.forEach((spec, job) => {
    if (cancelled.has(job)) return;
    if (fits(room, spec.ask, spec.progress)) serve(job);
    else queue.push(job);
  });
  const settle = () => {
    // Running jobs finish (their growth and the open accounts they name return), and each return
    // drains the queue; to the fixpoint.
    while (running.length > 0) {
      const job = running.shift();
      const spec = job === undefined ? undefined : h.jobs[job];
      if (spec === undefined) continue;
      room.used -= spec.ask;
      for (const index of spec.returns) if (open.delete(index)) room.used -= h.accounts[index] ?? 0;
      drain();
    }
  };
  settle();
  if (h.cancel.kind === "before") {
    cancelOf(h.cancel.job);
    drain();
    settle();
  }
  const queued = [...queue];
  if (queue.length === 0 && fits(room, h.step.bytes, h.step.progress))
    return { outcome: "served at once", queued };
  // The bound: finite holders released, the statement's and the open accounts' credit kept,
  // except what running jobs name (they finish and return it).
  const bound = (jobs: readonly number[]) => {
    const returning = new Set(running.flatMap((job) => h.jobs[job]?.returns ?? []));
    const kept: Room = {
      used:
        h.statement +
        h.loan +
        [...open]
          .filter((index) => !returning.has(index))
          .reduce((sum, index) => sum + (h.accounts[index] ?? 0), 0),
      loaned: h.loan,
    };
    // Any order (the tier is scanned): serve whatever fits until nothing does.
    const credited = new Set<number>();
    const left = new Set(jobs);
    for (let moved = true; moved;) {
      moved = false;
      for (const job of left) {
        const spec = h.jobs[job];
        if (spec === undefined || !fits(kept, spec.ask, spec.progress)) continue;
        left.delete(job);
        moved = true;
        for (const index of spec.returns)
          if (open.has(index) && !returning.has(index) && !credited.has(index)) {
            credited.add(index);
            kept.used -= h.accounts[index] ?? 0;
          }
      }
    }
    return left.size > 0 ? Math.min(0, most(kept, h.step.progress)) : most(kept, h.step.progress);
  };
  if (h.step.bytes > bound(queue)) return { outcome: "refused at once", queued };
  // The finite holders release one at a time; each release drains the queue (a served trigger may
  // withdraw a job), and the step's bound is checked after every drain, as the governor does.
  // Only a withdrawal can lower it.
  for (const bytes of h.finite) {
    room.used -= bytes;
    drain();
    if (h.step.bytes > bound(queue)) return { outcome: "refused after a cancel", queued };
    while (running.length > 0) {
      const job = running.shift();
      const spec = job === undefined ? undefined : h.jobs[job];
      if (spec === undefined) continue;
      room.used -= spec.ask;
      for (const index of spec.returns) if (open.delete(index)) room.used -= h.accounts[index] ?? 0;
      drain();
      if (h.step.bytes > bound(queue)) return { outcome: "refused after a cancel", queued };
    }
  }
  return { outcome: "served after release", queued };
}

// ---- the real run ----

/** What a history's own holder ("kept bytes") keeps before it queues, in units. */
const standaloneUnits = (h: History) =>
  (h.unnamed !== null && h.unnamed !== undefined && h.report === "kept bytes" ? 1 : 0) +
  (h.holderGrant ?? 0) +
  (h.keptGrant ?? 0);

/** Whether a history stays in the dimensions the shadow model covers (`predict`). */
const modelled = (h: History) =>
  h.turn !== false &&
  (h.lentLoan ?? 0) === 0 &&
  (h.floor ?? 0) === 0 &&
  (h.lifetime ?? 0) === 0 &&
  (h.pinned ?? 0) === 0 &&
  (h.unnamed ?? null) === null;

async function run(
  h: History,
  reach: ReturnType<typeof createReach<(typeof SERVABLE_QUEUE_REACH)[number]>>,
  bounded = true,
) {
  const predicted = predict(h);
  const governor = new Governor(CAP);
  const owner = new Owner(
    governor,
    (h.floor ?? 0) * UNIT,
    h.turn === false,
    (h.lifetime ?? 0) * UNIT,
    // The waiting statement's pin and the statement holder's, both inside the first account.
    ((h.pinned ?? 0) + (h.holderPin ?? 0)) * UNIT,
  );
  const statement = await take(governor, "statement", h.statement * UNIT);
  let loan: Loan | null = null;
  if (h.loan > 0) loan = await statement.borrow(h.loan * UNIT);
  const accounts: Grant[] = [];
  for (const [index, bytes] of h.accounts.entries())
    accounts.push(await owner.account(`account ${String(index)}`, bytes * UNIT));
  const lentLoan =
    (h.lentLoan ?? 0) > 0 && accounts[0] !== undefined
      ? await accounts[0].borrow((h.lentLoan ?? 0) * UNIT)
      : null;
  const finite: Grant[] = [];
  for (const [index, bytes] of h.finite.entries())
    finite.push(await take(governor, `finite ${String(index)}`, bytes * UNIT));
  const stops = h.jobs.map(() => new AbortController());
  // Whether the trigger withdrew its victim before the step was decided.
  let decidedYet = false;
  let cancelledBefore = false;
  const cancelReason = () => new Error("cancelled");
  // The job that names nothing, and which jobs left their queue. When the step was refused:
  // whether a job still queued at or before the nameless one did not fit beside what was held
  // then (the conservative default judges every holder up to a nameless one beside what is held
  // now and refuses what waits behind it, #71 r3 P2 and r4 E2).
  const left = new Set<number>();
  let unnamedBlocked = false;
  // What the governor held when it last checked the step (its holdings are read synchronously,
  // just before each decision), and the jobs still queued then: the refusal's moment.
  let atCheck: { used: number; queued: readonly number[] } = { used: 0, queued: [] };
  const report: HolderReport = h.report ?? "nameless";
  const unnamedAt = h.unnamed ?? null;
  // A holder of its own (`report` "kept bytes" or "permanent only"), on an owner chain.
  const standaloneChain = holderChain(governor, "standalone holder");
  const standalone: Array<Promise<string>> = [];
  // Its retained input, taken before any holder queues (an admission waits behind them).
  // The statement holder's own grant, taken before any holder queues.
  const holderGrant =
    (h.holderGrant ?? 0) > 0
      ? await take(governor, "holder statement", (h.holderGrant ?? 0) * UNIT)
      : null;
  const keptInput =
    unnamedAt !== null && report === "kept bytes" ? await take(governor, "kept input", UNIT) : null;
  // The reopen's caller's grant (an import's funding), kept through the holder's wait.
  const keptGrant =
    unnamedAt !== null && report === "permanent only" && (h.keptGrant ?? 0) > 0
      ? await take(governor, "caller's kept grant", (h.keptGrant ?? 0) * UNIT)
      : null;
  const queueStandalone = (kind: "kept bytes" | "permanent only", spec: Job) => {
    const bytes = kind === "kept bytes" ? keptInput : null;
    const kept = kind === "permanent only" ? keptGrant : null;
    standalone.push(
      governor
        .admitGroup({
          label: `standalone ${kind}`,
          grants: [{ label: kind, minimumBytes: (h.standaloneAsk ?? 1) * UNIT, spillable: false }],
          holdsCredit: standaloneChain,
          ...(spec.progress ? { includesProgress: true } : {}),
          holdings: () =>
            bytes !== null
              ? { grants: [], pinned: () => bytes.held }
              : { grants: kept === null ? [] : [kept] },
        })
        .then(
          (grants) => {
            for (const grant of grants) grant.close();
            bytes?.close();
            kept?.close();
            return "served";
          },
          (error: unknown) => {
            bytes?.close();
            kept?.close();
            return failure(error);
          },
        ),
    );
  };
  // How the job at `unnamed` reports, for every kind (typed: a new kind needs its builder here).
  const reportBy: Record<
    HolderReport,
    (spec: Job) => { named?: false; holdings?: () => WaitingHoldings; pin?: number }
  > = {
    "owner work": () => ({}),
    nameless: () => ({ named: false }),
    "held grants and a lent owner": () => {
      const pin = (h.holderPin ?? 0) * UNIT;
      return {
        // Its statement's pin leaves the owner's account once it leaves.
        ...(pin > 0 ? { pin } : {}),
        holdings: () => ({
          grants: holderGrant === null ? [] : [holderGrant],
          lent: owner.lent,
          ...(pin > 0 ? { pinned: () => pin } : {}),
        }),
      };
    },
    "kept bytes": (spec) => {
      queueStandalone("kept bytes", spec);
      return {};
    },
    "permanent only": (spec) => {
      queueStandalone("permanent only", spec);
      return {};
    },
  };
  const loanedNow = (h.loan + (h.lentLoan ?? 0)) * UNIT;
  const unnamedFits = (spec: Job, used: number) =>
    used + spec.ask * UNIT <= CAP &&
    (spec.progress || used - loanedNow + spec.ask * UNIT <= CAP - R * UNIT);
  const jobs: Array<Promise<string>> = [];
  for (const [job, spec] of h.jobs.entries()) {
    const cancel = h.cancel;
    const reported = job === unnamedAt ? reportBy[report](spec) : {};
    jobs.push(
      // The statement holder's statement ends once its step is served (or refused).
      (job === unnamedAt && holderGrant !== null
        ? (promise: Promise<string>) =>
            promise.finally(() => {
              holderGrant.close();
            })
        : (promise: Promise<string>) => promise)(
        owner.job(`job ${String(job)}`, spec.ask * UNIT, {
          progress: spec.progress,
          // Without the turn, the owner's work holds all its accounts while it waits, as the real
          // writer's names all four.
          returns:
            reported.holdings !== undefined
              ? []
              : h.turn === false
                ? accounts
                : spec.returns
                    .map((index) => accounts[index])
                    .filter((grant) => grant !== undefined),
          signal: (stops[job] ?? new AbortController()).signal,
          ...reported,
          onLeave: () => {
            left.add(job);
            if (cancel.kind === "during" && cancel.trigger === job && cancel.job !== job) {
              if (!decidedYet && stops[cancel.job]?.signal.aborted === false)
                cancelledBefore = true;
              stops[cancel.job]?.abort(cancelReason());
            }
          },
        }),
      ),
    );
  }
  await turn();
  await turn();
  if (h.cancel.kind === "before") {
    stops[h.cancel.job]?.abort(cancelReason());
    await turn();
  }
  const step = governor
    .admitGroup({
      label: "statement step",
      grants: [{ label: "statement step", minimumBytes: h.step.bytes * UNIT, spillable: false }],
      ...(h.step.progress ? { includesProgress: true } : {}),
      // Unbounded (the refusal oracle's replay): it waits until served, or stalls.
      ...(bounded
        ? {
            holdings: () => {
              atCheck = {
                used: governor.usedBytes,
                queued: h.jobs.map((_, job) => job).filter((job) => !left.has(job)),
              };
              const pin = (h.pinned ?? 0) * UNIT;
              const pinned = pin > 0 ? { pinned: () => pin } : {};
              return h.turn === false
                ? { grants: [statement], ...pinned }
                : { grants: [statement], lent: owner.lent, ...pinned };
            },
          }
        : {}),
    })
    .then(
      (grants) => {
        for (const grant of grants) grant.close();
        return "served";
      },
      (error: unknown) => {
        if (
          report === "nameless" &&
          unnamedAt !== null &&
          atCheck.queued.includes(unnamedAt) &&
          atCheck.queued.some((job) => {
            const spec = h.jobs[job];
            return job <= unnamedAt && spec !== undefined && !unnamedFits(spec, atCheck.used);
          })
        )
          unnamedBlocked = true;
        return failure(error);
      },
    );
  const decided = await Promise.race([step, turn()]);
  decidedYet = true;
  for (const grant of finite) {
    grant.close();
    await turn();
  }
  let final: string;
  if (bounded) {
    final = await new Promise<string>((resolve) => {
      const timer = setTimeout(() => {
        resolve("still waiting");
      }, 4_000);
      void step.then((value) => {
        clearTimeout(timer);
        resolve(value);
      });
    });
  } else {
    // Unbounded replay: all finite holders have closed and the governor drains synchronously
    // plus promise microtasks (no timers when stallAfterMs is null). Two full event-loop turns
    // settle every microtask cascade without sleeping 1,000 ms per refused history.
    final = await Promise.race([
      step,
      turn()
        .then(() => turn())
        .then(() => "still waiting"),
    ]);
  }
  const actual =
    final === "served"
      ? decided === "served"
        ? "served at once"
        : "served after release"
      : final === "53200"
        ? decided === "53200"
          ? "refused at once"
          : "refused after a cancel"
        : final;
  // Cleanup: the statement ends, so every job fits; any left waiting is withdrawn.
  loan?.repay();
  lentLoan?.repay();
  statement.close();
  await turn();
  for (const stop of stops) stop.abort(cancelReason());
  await Promise.all(jobs);
  await Promise.all(standalone);
  standaloneChain.close();
  owner.close();
  // Reach: from the model's inputs and the observed outcome.
  const queued = predicted.queued.map((job) => h.jobs[job]).filter((job) => job !== undefined);
  if (queued.length >= 2) reach.reach("simultaneous writer growth");
  if (
    queued.some((job) => job.progress !== h.step.progress) ||
    new Set(queued.map((job) => job.progress)).size > 1
  )
    reach.reach("mixed capacity classes");
  if (h.loan > 0 && queued.length > 0) reach.reach("loan held beside queued growth");
  const shared = queued.flatMap((job) => job.returns);
  if (new Set(shared).size < shared.length) reach.reach("shared account named twice");
  if (h.cancel.kind === "before") reach.reach("cancel before the decision");
  if (h.cancel.kind === "during" && predicted.queued.includes(h.cancel.trigger))
    reach.reach("cancel during a drain");
  for (const state of SERVABLE_QUEUE_REACH) if (state === actual) reach.reach(state);
  if ((h.keptGrant ?? 0) > 0 && report === "permanent only" && h.finite.length > 0)
    reach.reach("a reopen holder keeping its caller's grant at the boundary");
  if (queued.length > 0) {
    if (h.turn === false) reach.reach("statement without the turn beside queued growth");
    if ((h.lentLoan ?? 0) > 0 && h.turn !== false) reach.reach("loan on a lent grant");
    if ((h.floor ?? 0) > 0) reach.reach("owner keeps floors");
    if ((h.lifetime ?? 0) > 0) reach.reach("lifetime holding inside the owner's account");
    if ((h.pinned ?? 0) > 0) reach.reach("statement's pin inside the owner's account");
    if (h.unnamed !== null && h.unnamed !== undefined && predicted.queued.includes(h.unnamed)) {
      if (report === "nameless") reach.reach("a queued holder naming nothing");
      reach.reach(`a queued holder reporting ${report}`);
      if ((h.holderPin ?? 0) > 0 && queued.length >= 2)
        reach.reach("a statement holder's pin inside the owner beside its queued work");
    }
  }
  return {
    predicted: predicted.outcome,
    actual,
    used: governor.usedBytes,
    cancelledBefore,
    unnamedBlocked,
  };
}

for (const seed of seedsFor("next-servable-queue", [0x71a1, 0x71a2]))
  it(`decides each step as the wait policy does over the real holder queue (${String(seed)})`, async () => {
    const reach = createReach("servable queue", SERVABLE_QUEUE_REACH);
    const quiet = createReach("servable queue (replays)", SERVABLE_QUEUE_REACH);
    quiet.beginHistory();
    Governor.stallAfterMs = 2_000;
    await fc.assert(
      fc.asyncProperty(history, async (h) => {
        const feasible =
          h.statement +
            h.accounts.reduce((a, b) => a + b, 0) +
            h.finite.reduce((a, b) => a + b, 0) +
            standaloneUnits(h) <=
            C - R &&
          h.statement +
            h.loan +
            (h.lentLoan ?? 0) +
            h.accounts.reduce((a, b) => a + b, 0) +
            h.finite.reduce((a, b) => a + b, 0) +
            standaloneUnits(h) <=
            C;
        fc.pre(feasible);
        reach.beginHistory();
        const result = await run(h, reach);
        const context = JSON.stringify(h);
        // Liveness: the step settles once the finite holders release: served or refused (53200),
        // never left waiting or ended by the stall guard.
        expect(result.actual, `${context}: served or refused, never left waiting`).toMatch(
          /^(served at once|served after release|refused at once|refused after a cancel)$/u,
        );
        if (modelled(h)) expect(result.actual, context).toBe(result.predicted);
        // Zero false refusal, by replay (no shadow model): the same history with the step
        // unbounded must never be served; served, the refusal was false.
        if (result.actual.startsWith("refused")) {
          // Every refusal is replayed (#71 r3), with no stall guard: served is served.
          Governor.stallAfterMs = null;
          // The state the refusal judged: before a later cancel (refused at once), or with the
          // cancel that preceded it already made (refused after a cancel).
          const judged: History =
            h.cancel.kind === "during" &&
            result.actual === "refused at once" &&
            !result.cancelledBefore
              ? { ...h, cancel: { kind: "none" } }
              : h;
          const replay = await run(judged, quiet, false);
          Governor.stallAfterMs = 2_000;
          // Behind a holder that names nothing and did not fit beside what was held then, the
          // refusal is the conservative default's (#71 r3 P2): a wait could have served it.
          if (replay.actual.startsWith("served") && result.unnamedBlocked)
            reach.reach("refused behind a holder naming nothing");
          // A figure pin of a statement that lends no owner counts beside the owner's figure,
          // not inside it (#77 r3: placed in the one owner counted, it hid an account when it lay
          // in an owner no waiter names, and a knot went unrefused): early, a declared limit
          // (memory/README.md "Knots"; engine statements pin by identity). Only that double count
          // is accepted (#77 r3 review finding 4): the policy with the pin counted once more
          // beside the owner (as memory the statement keeps outside it) must refuse it too.
          else if (replay.actual.startsWith("served") && (h.pinned ?? 0) > 0 && !h.turn) {
            const doubled = predict({ ...judged, statement: judged.statement + (h.pinned ?? 0) });
            expect(
              doubled.outcome.startsWith("refused"),
              `${context}: refused beyond the pin's double count (${doubled.outcome})`,
            ).toBe(true);
            reach.reach("a loose figure pin counted beside its owner, early");
          } else
            expect(
              replay.actual.startsWith("served"),
              `${context}: refused, yet served unbounded (${replay.actual})`,
            ).toBe(false);
          reach.reach("refusal confirmed by an unbounded replay");
        }
        expect(result.used, "every byte returned").toBe(0);
      }),
      { seed, numRuns: 1000 },
    );
    reach.assertReached();
  }, 1_200_000);
