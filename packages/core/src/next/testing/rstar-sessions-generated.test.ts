/**
 * The R* admission order over SQL sessions on a real owner (council 2026-11-24: S1, S5, S8, S9,
 * S11; L-P's probes R1, R2, R3, R4). Session A keeps credit (a writable transaction's uncommitted
 * rows, or a read-only transaction's pin over a dropped table); session B's wide read is sent and
 * observed queued in the governor; then A takes its next step: a read, a write, a write that fires
 * a trigger (the native root), or an EXPLAIN (owner inspection). A then ends; B is answered.
 *
 * Laws (memory/README.md GOVERNOR-WAIT-POLICY; council laws; lead ruling 2026-11-24):
 * - Liveness: every request settles, served or refused typed (53200); never a stall
 *   (`GovernorStallError`) or an untyped error.
 * - No early refusal: a step A completes alone at a cap, it completes with B queued at that cap
 *   ("completes alone ⇒ completes beside finite holders"). B is a finite holder of nothing: A's
 *   step is a session request and goes before it.
 * - B is served, or refused typed, once A ends; nothing stays held after both end.
 *
 * #77 review dimensions: a third waiter C (the same wide read, queued after B), B cancelled once
 * A's step is answered, six autocommit writers pipelined while B (a holding request: its
 * prepared grants put it in the session tier) waits, and a flush of the writer held writing its
 * groups through A's setup and step (running writer work, in a world of four-row memtables; it
 * ends on its own once A's step is sent, or after 400 ms). Each settles: served or refused typed;
 * C is served once A ends; every writer completes, or meets the write path's memtable refusal
 * that R* PR 3 removes (at these caps every one does beside B, so none reaches the turnstile here:
 * memory/rstar-ordering.test.ts holds the turnstile beside a holding request).
 */
import fc from "fast-check";
import { expect, it } from "vitest";
import { createReach, RSTAR_SESSIONS_REACH } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import type { ProtocolClient } from "../owner/client.js";
import { MiB, sqlWorld } from "./sql-world.test-support.js";

interface History {
  readonly cap: 28 | 32;
  /** What A keeps while B waits. */
  readonly a: "writable" | "read-only";
  readonly step: "read" | "write" | "trigger write" | "explain";
  readonly end: "COMMIT" | "ROLLBACK";
  /**
   * What B waits for: a finite holder (another query's buffers), or A's own credit (B fits only
   * once A ends: the hang on main, where A's next step queued behind B).
   */
  readonly b: "finite holder" | "A's credit";
  readonly third: boolean;
  readonly cancel: boolean;
  readonly writers: boolean;
  readonly running: boolean;
  /** A log recycle between the writers' turns (#77 r3 review P1: it ended a turn silently). */
  readonly recycle: boolean;
}

const history: fc.Arbitrary<History> = fc
  .record({
    cap: fc.constantFrom<History["cap"]>(28, 32),
    a: fc.constantFrom<History["a"]>("writable", "read-only"),
    step: fc.constantFrom<History["step"]>("read", "write", "trigger write", "explain"),
    end: fc.constantFrom<History["end"]>("COMMIT", "ROLLBACK"),
    b: fc.constantFrom<History["b"]>("finite holder", "A's credit"),
    third: fc.boolean(),
    cancel: fc.boolean(),
    writers: fc.boolean(),
    running: fc.boolean(),
    recycle: fc.boolean(),
  })
  // A read-only transaction does not write.
  .map((h) =>
    h.a === "read-only" && (h.step === "write" || h.step === "trigger write")
      ? { ...h, step: "read" as const }
      : h,
  )
  // Writers beside a read-only A only: beside a writable A they wait for its turn, not at the
  // turnstile, and the DDL in A's setup makes a queued autocommit's plan stale (0A000) on this
  // base (#69 plans on the turn instead).
  .map((h) => (h.a === "writable" && h.writers ? { ...h, writers: false } : h));

/**
 * A refusal: "53200", or "53200 memtable" for the write path's own memtable step (design note §7:
 * the fresh memtable and staging charges a writer-turn step does not fund yet; R* PR 3 funds the
 * whole step).
 */
const describe = (error: unknown) => {
  const e = error as { name?: string; sqlState?: string; message?: string };
  if (e.sqlState === "57014") return "cancelled";
  if (e.sqlState !== "53200") return `${String(e.name)} ${e.sqlState ?? ""}`;
  return String(e.message).startsWith("write path memtable ") ? "53200 memtable" : "53200";
};

const STEPS: Record<History["step"], string> = {
  read: "SELECT id FROM small",
  write: "INSERT INTO small VALUES (100)",
  "trigger write": "INSERT INTO watched VALUES (100)",
  explain: "SELECT id, v FROM big WHERE id = 1",
};

/** Runs one history; `withB`: B's wide read is queued before A's step. */
async function run(h: History, withB: boolean) {
  let holdFlush = false;
  const flush = { held: false };
  let releaseFlush: () => void = () => undefined;
  const w = await sqlWorld(
    h.cap,
    5,
    {
      beforeFlushPublish: () => {
        if (!holdFlush) return Promise.resolve();
        holdFlush = false;
        flush.held = true;
        return new Promise<void>((resolve) => {
          const end = () => {
            flush.held = false;
            resolve();
          };
          releaseFlush = end;
          setTimeout(end, 400);
        });
      },
    },
    h.running ? 4 : undefined,
  );
  const [a, b, other, c, writer] = w.clients as [
    ProtocolClient,
    ProtocolClient,
    ProtocolClient,
    ProtocolClient,
    ProtocolClient,
  ];
  try {
    await other.query("CREATE TABLE big (id integer PRIMARY KEY, v text)");
    await other.query("CREATE TABLE small (id integer PRIMARY KEY)");
    await other.query("CREATE TABLE watched (id integer PRIMARY KEY)");
    await other.query("CREATE TABLE audit (id integer PRIMARY KEY, n integer)");
    await other.query("INSERT INTO audit VALUES (1, 0)");
    await other.query(
      "CREATE TRIGGER bump AFTER INSERT ON watched BEGIN UPDATE audit SET n = n + 1 WHERE id = 1; END",
    );
    for (let k = 1; k <= 6; k++)
      await other.query("INSERT INTO big VALUES ($1, $2)", [k, "b".repeat(3_000_000)]);
    await other.query("INSERT INTO small VALUES (1)");
    await w.h.path.quiesce();
    if (h.running) {
      // A flush of the writer is held writing its groups (running work) through A's setup: four
      // rows of a table of their own (B's read stays as it is) freeze a memtable (this world's
      // memtables hold four rows) and it flushes.
      await other.query("CREATE TABLE flushed (id integer PRIMARY KEY)");
      holdFlush = true;
      const held = () => flush.held;
      for (let k = 1; k <= 8 && !held(); k++) {
        await other.query(`INSERT INTO flushed VALUES (${String(k)})`);
        for (let wait = 0; wait < 5 && !held(); wait++)
          await new Promise((resolve) => setTimeout(resolve, 2));
      }
      holdFlush = false;
    }
    if (h.a === "writable") {
      await a.query("BEGIN");
      for (let k = 2; k <= 3; k++)
        await a
          .query("INSERT INTO small VALUES ($1)", [k])
          .then(() => a.query("UPDATE small SET id = id WHERE id = $1", [k]));
      await a.query("CREATE TABLE scratch (id integer PRIMARY KEY, v text)");
      for (let k = 1; k <= (h.b === "A's credit" ? 2 : 1); k++)
        await a.query("INSERT INTO scratch VALUES ($1, $2)", [k, "s".repeat(3_000_000)]);
    } else {
      await other.query("CREATE TABLE dropped (id integer PRIMARY KEY, v text)");
      for (let k = 1; k <= 2; k++)
        await other.query("INSERT INTO dropped VALUES ($1, $2)", [
          k,
          "d".repeat(h.b === "A's credit" ? 3_000_000 : 1_500_000),
        ]);
      await a.query("BEGIN READ ONLY");
      await a.query("SELECT id FROM small");
      await other.query("DROP TABLE dropped");
    }
    let bAnswer: Promise<string> | null = null;
    let bQueued = false;
    // A finite holder (another query's buffers) leaves about 3 MiB of ordinary room: B's wide
    // read waits for it, A's step does not need it.
    const free = w.governor.capBytes - w.governor.reserveBytes - w.governor.usedBytes;
    const finite =
      withB && h.b === "finite holder"
        ? w.governor.tryAdmit({
            label: "finite holder",
            // With writers, 8 MiB: their steps fit, B's wide read still waits.
            minimumBytes: Math.max(0, free - (h.writers ? 8 : 3) * MiB),
            spillable: false,
          })
        : null;
    const stopB = new AbortController();
    let cAnswer: Promise<string> | null = null;
    let cQueued = false;
    if (withB) {
      bAnswer = b.query("SELECT id, v FROM big", [], { signal: stopB.signal }).then(
        () => "served",
        // B's own cancellation: the client rejects with the abort's reason (or the owner's 57014).
        (error: unknown) =>
          stopB.signal.aborted &&
          (error === stopB.signal.reason ||
            (error as { cause?: unknown }).cause === stopB.signal.reason)
            ? "cancelled"
            : describe(error),
      );
      const deadline = Date.now() + 5_000;
      for (;;) {
        const queued = w.governor.queueLengths;
        if (queued.admissions + queued.session > 0) {
          bQueued = true;
          break;
        }
        const early = await Promise.race([
          bAnswer,
          new Promise<null>((resolve) => setTimeout(() => resolve(null), 2)),
        ]);
        if (early !== null || Date.now() > deadline) break;
      }
      if (h.third) {
        // A third waiter, queued after B.
        cAnswer = c.query("SELECT id, v FROM big").then(() => "served", describe);
        const before = w.governor.queueLengths;
        const deadline = Date.now() + 2_000;
        for (;;) {
          const now = w.governor.queueLengths;
          if (now.admissions + now.session > before.admissions + before.session) {
            cQueued = true;
            break;
          }
          const early = await Promise.race([
            cAnswer,
            new Promise<null>((resolve) => setTimeout(() => resolve(null), 2)),
          ]);
          if (early !== null || Date.now() > deadline) break;
        }
      }
    }
    // Writers pipelined while B waits (past the turn limit they would wait at the turnstile).
    const writes: Array<Promise<string>> = [];
    let writersBesideB = false;
    let recycled: Promise<void> | null = null;
    if (withB && h.writers)
      for (let k = 0; k < 6; k++) {
        writes.push(
          writer
            .query(`INSERT INTO small VALUES (${String(200 + k)})`)
            .then(() => "served", describe),
        );
        await new Promise((resolve) => setTimeout(resolve, 1));
        if (bQueued) writersBesideB = true;
        // The log recycled between the writers' turns: it takes the writer slot and ends its turn.
        if (h.recycle && k === 2) recycled = w.h.path.recycleLog();
      }
    const sent = STEPS[h.step];
    const runningAtStep = flush.held;
    const step =
      h.step === "explain"
        ? a
            .send({ t: "admin", session: 0, op: "explain", args: [sent] })
            .promise.then(() => "served", describe)
        : a.query(sent).then(() => "served", describe);
    // The finite holder releases on its own (another query ending), not after A's step: once A's
    // step is queued or answered.
    if (finite !== null) {
      const before = w.governor.queueLengths;
      const deadline = Date.now() + 5_000;
      for (;;) {
        const now = w.governor.queueLengths;
        const queued = now.session + now.holders > before.session + before.holders;
        const done = await Promise.race([
          step.then(() => true),
          new Promise<false>((resolve) => setTimeout(() => resolve(false), 2)),
        ]);
        if (done || queued || Date.now() > deadline) break;
      }
      finite.close();
    }
    // The running flush ends on its own once A's step is sent.
    setTimeout(releaseFlush, 20);
    const stepAnswer = await step;
    if (h.cancel) stopB.abort(new Error("B went away"));
    await a.query(h.end).catch(() => a.query("ROLLBACK"));
    const finalB = bAnswer === null ? null : await bAnswer;
    const finalC = cAnswer === null ? null : await cAnswer;
    const written = await Promise.all(writes);
    await recycled;
    releaseFlush();
    await w.h.path.quiesce();
    return {
      step: stepAnswer,
      b: finalB,
      c: finalC,
      cQueued,
      written,
      writersBesideB,
      recycledBesideB: recycled !== null && bQueued,
      runningAtStep,
      bQueued,
      used: w.governor.usedBytes,
    };
  } finally {
    await w.close();
  }
}

/** Finite holders release; nothing else is waited for. */

for (const seed of seedsFor("next-rstar-sessions", [0x72a1, 0x72a2]))
  it(`a session keeping credit is never starved or refused early by a queued reader (${String(seed)})`, async () => {
    const reach = createReach("R* sessions", RSTAR_SESSIONS_REACH);
    await fc.assert(
      fc.asyncProperty(history, async (h) => {
        reach.beginHistory();
        const context = JSON.stringify(h);
        const alone = await run(h, false);
        const beside = await run(h, true);
        for (const answer of [alone.step, beside.step, beside.c ?? "served", ...beside.written])
          expect(answer, `${context}: settled, served or 53200`).toMatch(
            /^(served|53200|53200 memtable)$/u,
          );
        expect(beside.b ?? "served", `${context}: B settled`).toMatch(
          h.cancel ? /^(served|53200|cancelled)$/u : /^(served|53200)$/u,
        );
        // C asks what B asks: once A has ended it is served, as B is when not cancelled.
        if (beside.c !== null && (beside.b === "served" || beside.b === "cancelled"))
          expect(beside.c, `${context}: C served once A ends`).toBe("served");
        // Every writer completes, except the write path's own memtable step refused early (§7,
        // R* PR 3's, as A's step above).
        for (const written of beside.written)
          if (written === "53200 memtable") reach.reach("early memtable refusal (PR 3)");
          else expect(written, `${context}: every writer completes`).toBe("served");
        // Completes alone ⇒ completes beside B. Except the write path's own memtable step
        // refused early (§7, R* PR 3's): stated in the commit's Limits, and reached below so a
        // run that never meets it says so.
        if (alone.step === "served" && beside.step === "53200 memtable")
          reach.reach("early memtable refusal (PR 3)");
        else if (alone.step === "served")
          expect(beside.step, `${context}: completes beside B as it does alone`).toBe("served");
        reach.reach(h.a === "writable" ? "writable transaction" : "read-only transaction");
        if (beside.bQueued) reach.reach(`B waits for ${h.b}` as const);
        reach.reach(`step: ${h.step}` as const);
        if (beside.bQueued) reach.reach("B observed queued");
        if (beside.bQueued && beside.step === "served") reach.reach("A served past queued B");
        if (beside.b === "served") reach.reach("B served after A ends");
        if (beside.cQueued) reach.reach("C waits beside B");
        if (beside.c === "served") reach.reach("C served");
        if (beside.b === "cancelled") reach.reach("B cancelled");
        if (beside.runningAtStep) reach.reach("flush running during A's step");
        if (beside.writersBesideB) reach.reach("writers beside a waiting B");
        if (beside.recycledBesideB) reach.reach("a log recycle between writer turns beside B");
      }),
      { seed, numRuns: 48 },
    );
    reach.assertReached();
  }, 900_000);
