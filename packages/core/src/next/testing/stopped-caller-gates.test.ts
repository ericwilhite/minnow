/**
 * A native statement cancelled at any of its owner gates fails with the caller's reason and rolls
 * back, whatever an earlier listener of the caller's signal does with the abort event (#84 round 2
 * review, P1: a cancelled zero-growth metadata preparation reported success, and the UPDATE
 * committed 24 parent rows and 24 audit rows where main rolled back). Law: the pipeline contract
 * (cancellation ends the work with the caller's reason) and main's results. Generated: the gate (a
 * native step, root funding, row bindings, registry commands and following, a unique check, a
 * prepaid admission), which of its calls is cancelled, how (already aborted, aborted during the
 * call, or a turn later), whether an earlier listener stops the event's propagation, and the
 * statement (a trigger UPDATE, or a key UPDATE that cascades to a child table).
 *
 * Round 3 (#84 round 3 review): ten more gates, the command execution's, prefix images' and child
 * inputs' (a raw listener on the caller's signal there let a stopped abort commit 24 parents, 24
 * child references and 24 audit rows), with a key UPDATE over an informational foreign key for
 * the prefix visit; and the signal's lifetime: the gate's call alone, or the whole statement's
 * (the public signal too). An abort a turn later reached only the call, which had returned, so
 * every such statement committed and the property took that as a pass: with the statement's
 * signal, an abort before the transaction's commit began must roll it back.
 *
 * The gates are the native commands': batches and rows that write as they go (next/README.md, "Row
 * triggers in batches") would serve these statements without them, and their cancellation is
 * trigger-batches-work.test.ts's.
 */
import fc from "fast-check";
import { afterAll, beforeAll, expect, it } from "vitest";
import { createReach, STOPPED_CALLER_GATES_REACH } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import { NativeCommandChecks } from "../owner/command-checks.js";
import { NativeRootCredits } from "../owner/native-root-credits.js";
import { PrepaidQueryGovernor } from "../owner/prepaid-query.js";
import { RegistryCommands } from "../owner/registry-commands.js";
import { RegistryFollowing } from "../owner/registry-following.js";
import { RegistryImages } from "../owner/registry-images.js";
import { NativeWriteSteps } from "../write/native-step.js";
import { TransactionImpl } from "../write/transaction.js";
import { rowHooksTuning } from "../owner/row-trigger-hooks.js";
import { triggerBatchTuning } from "../owner/trigger-batches.js";
import { NativeCommandExecution } from "../owner/command-execution.js";
import { NativePrefixImages } from "../owner/prefix-images.js";
import { NativeChildInputs } from "../owner/child-inputs.js";
import { vi } from "vitest";
import { publicOwner } from "./public-owner.test.fixture.js";

type Patched = Record<string, (...args: unknown[]) => unknown>;
/** Each gate, the method that takes the caller's signal, and which argument it is (-1: an
 * options object's `signal`). */
const GATES = [
  ["native step", NativeWriteSteps.prototype, "prepare", 2],
  ["root funding", NativeRootCredits.prototype, "prepareMetadata", 1],
  ["row bindings", RegistryImages.prototype, "readRowBindings", 2],
  ["registry commands", RegistryCommands.prototype, "verify", 3],
  ["registry following", RegistryFollowing.prototype, "prepare", 1],
  ["unique check", NativeCommandChecks.prototype, "verifyUnique", 1],
  ["prepaid admission", PrepaidQueryGovernor.prototype, "admitGroup", -1],
  ["command row bindings", NativeCommandExecution.prototype, "readRowBindings", 2],
  ["command unique", NativeCommandExecution.prototype, "verifyCommandUnique", 1],
  ["command references", NativeCommandExecution.prototype, "verifyCommandReferences", 1],
  ["referential execution", NativeCommandExecution.prototype, "executeReferentialId", 2],
  ["prefix capture", NativePrefixImages.prototype, "capture", 2],
  ["prefix visit", NativePrefixImages.prototype, "visit", 3],
  ["child seal", NativeChildInputs.prototype, "seal", 2],
  ["child describe", NativeChildInputs.prototype, "describe", 1],
  ["child row", NativeChildInputs.prototype, "row", 2],
  ["child retire", NativeChildInputs.prototype, "retire", 1],
] as const;

const reach = createReach("stopped caller gates", STOPPED_CALLER_GATES_REACH);
beforeAll(() => {
  triggerBatchTuning.enabled = false;
  rowHooksTuning.enabled = false;
});
afterAll(() => {
  triggerBatchTuning.enabled = true;
  rowHooksTuning.enabled = true;
  reach.assertReached();
});

interface Case {
  readonly gate: number;
  readonly call: number;
  readonly when: "before" | "during" | "later";
  readonly stopped: boolean;
  readonly statement: "trigger" | "cascade" | "informational";
  readonly primitive: boolean;
  /** The signal is the gate's call's alone, or the statement's too (its public signal). */
  readonly lifetime: "call" | "statement";
  /** Cancelled at the gate, or while the client captures the statement's parameters (a getter
   * on them aborts the statement's signal; #84 round 4 review: the INSERT was sent anyway). */
  readonly point: "gate" | "capture";
}

const caseArb: fc.Arbitrary<Case> = fc.record({
  gate: fc.integer({ min: 0, max: GATES.length - 1 }),
  call: fc.integer({ min: 1, max: 3 }),
  when: fc.constantFrom<"before" | "during" | "later">("before", "during", "later"),
  stopped: fc.boolean(),
  statement: fc.constantFrom<Case["statement"]>("trigger", "cascade", "informational"),
  primitive: fc.boolean(),
  lifetime: fc.constantFrom<Case["lifetime"]>("call", "statement"),
  point: fc.constantFrom<Case["point"]>("gate", "gate", "capture"),
});

/** The round 2 review's matrix: every gate's second call, cancelled during the call and already
 * cancelled, behind a stopping listener, with the primitive reason 17. */
const PINNED: Array<[Case]> = [
  ...GATES.slice(0, 7).flatMap((_, gate) =>
    (["during", "before"] as const).map((when): [Case] => [
      {
        gate,
        call: 2,
        when,
        stopped: true,
        statement: "trigger",
        primitive: true,
        lifetime: "call",
        point: "gate",
      },
    ]),
  ),
  // Round 3: each new gate's first call, cancelled during it behind a stopping listener (the
  // prefix visit over the informational foreign key), and the root funding gate's later abort
  // with the statement's signal, stopped.
  ...GATES.slice(7).map((gate): [Case] => [
    {
      gate: GATES.indexOf(gate),
      call: 1,
      when: "during",
      stopped: true,
      statement: gate[0] === "prefix visit" ? "informational" : "cascade",
      primitive: true,
      lifetime: "call",
      point: "gate",
    },
  ]),
  [
    {
      gate: 1,
      call: 2,
      when: "later",
      stopped: true,
      statement: "trigger",
      primitive: false,
      lifetime: "statement",
      point: "gate",
    },
  ],
  // Round 4: an abort while the client clones the parameters, behind a stopping listener, on
  // both statements.
  ...(["trigger", "cascade"] as const).map((statement): [Case] => [
    {
      gate: 0,
      call: 1,
      when: "during",
      stopped: true,
      statement,
      primitive: false,
      lifetime: "statement",
      point: "capture",
    },
  ]),
];

const turn = () => new Promise<void>((resolve) => setImmediate(resolve));
const count = async (db: MinnowDatabaseClient, sql: string): Promise<number> =>
  Number((await db.query(sql)).rows()[0]?.n);

for (const seed of seedsFor("next-stopped-caller-gates", [0x84a1, 0x84a2]))
  it(`a cancelled owner gate rolls the statement back (seed ${String(seed)})`, async () => {
    await fc.assert(
      fc.asyncProperty(caseArb, async (c) => {
        reach.beginHistory();
        const [name, prototype, method, index] = need(GATES[c.gate]);
        const owner = await publicOwner();
        const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
        const target = prototype as unknown as Patched;
        const original = need(target[method]);
        const caller = new AbortController();
        const reason: unknown = c.primitive ? 17 : new Error("caller");
        if (c.stopped)
          caller.signal.addEventListener("abort", (event) => event.stopImmediatePropagation(), {
            once: true,
          });
        let hits = 0;
        const cancel = { done: false };
        let terminal: unknown = "none";
        const capture = c.point === "capture";
        // Parameter capture needs the statement's signal: the getter aborts the public call.
        const lifetime = capture ? "statement" : c.lifetime;
        try {
          // One history, which may end early: the cleanup and the byte checks after it run for
          // every history (#84 round 4 review: early returns skipped them).
          await (async () => {
            for (const sql of [
              "CREATE TABLE p (id int PRIMARY KEY, v int)",
              c.statement === "informational"
                ? "CREATE TABLE c (id int PRIMARY KEY, pid int REFERENCES p(id) NOT ENFORCED)"
                : "CREATE TABLE c (id int PRIMARY KEY, pid int REFERENCES p(id) ON UPDATE CASCADE)",
              "CREATE TABLE audit (id int, v int)",
              "CREATE TRIGGER tr AFTER UPDATE ON p BEGIN INSERT INTO audit VALUES (NEW.id, NEW.v); END",
              "INSERT INTO p SELECT i, i FROM generate_series(1, 24) AS i",
              "INSERT INTO c SELECT i, i FROM generate_series(1, 24) AS i",
            ])
              await db.execute(sql);
            // The transaction's commit, to tell an abort before it from one after (#84 round 3
            // review: the later aborts all came before the commit, and all committed).
            const commits = vi.spyOn(TransactionImpl.prototype, "commit");
            // Whether the gate's call had started and had not settled when the abort came: an
            // abort before the call is not one during its wait (#84 round 4 review: the witness
            // credited aborts that came before the call had run).
            const atAbort = { commits: -1, pending: false };
            let entered = false,
              settled = false;
            const abort = (): void => {
              atAbort.commits = commits.mock.calls.length;
              atAbort.pending = entered && !settled;
              caller.abort(reason);
            };
            if (!capture)
              target[method] = async function (this: unknown, ...args: unknown[]) {
                if (++hits !== c.call) return original.apply(this, args);
                cancel.done = true;
                if (index < 0) args[0] = { ...(args[0] as object), signal: caller.signal };
                else args[index] = caller.signal;
                if (c.when === "before") abort();
                try {
                  entered = true;
                  const result = original.apply(this, args);
                  void Promise.resolve(result).then(
                    () => {
                      settled = true;
                    },
                    () => {
                      settled = true;
                    },
                  );
                  if (c.when === "during") abort();
                  else if (c.when === "later") void turn().then(abort);
                  const value = await result;
                  // A gate that resolved before a later abort was due: the statement may go on
                  // and meet the abort at its next check, or finish first (then nothing was
                  // cancelled).
                  terminal = caller.signal.aborted ? "served after abort" : "served";
                  return value;
                } catch (error) {
                  terminal = error;
                  throw error;
                }
              };
            // The statement's one parameter; at the capture point, a getter that aborts the
            // statement's signal while the client clones it, before anything is sent.
            const param = c.statement === "trigger" ? 1 : 100;
            const params: unknown[] = [param];
            if (capture)
              Object.defineProperty(params, 0, {
                enumerable: true,
                get: () => {
                  if (!cancel.done) {
                    cancel.done = true;
                    abort();
                  }
                  return param;
                },
              });
            // What the client posts for the statement: at the capture point, nothing.
            const posted = vi.spyOn(owner.channel.port1, "postMessage");
            let outcome: unknown = "committed";
            const failed = await db
              .execute(
                c.statement === "trigger" ? "UPDATE p SET v = v + $1" : "UPDATE p SET id = id + $1",
                params as number[],
                lifetime === "statement" ? { signal: caller.signal } : {},
              )
              .then(
                () => false,
                (error: unknown) => {
                  outcome = error;
                  return true;
                },
              );
            const sent = posted.mock.calls.map(([message]) => (message as { t?: string }).t);
            posted.mockRestore();
            // A later abort's turn has come by now.
            await turn();
            target[method] = original;
            const committing = atAbort.commits > 0;
            commits.mockRestore();
            const changed = await count(
              db,
              c.statement === "trigger"
                ? "SELECT count(*) AS n FROM p WHERE v <> id"
                : "SELECT count(*) AS n FROM p WHERE id > 100",
            );
            const children = await count(db, "SELECT count(*) AS n FROM c WHERE pid > 100");
            const audits = await count(db, "SELECT count(*) AS n FROM audit");
            if (!cancel.done) {
              // The statement never made that many calls to the gate: it ran uncancelled.
              expect(failed, `${name}: an uncancelled statement fails`).toBe(false);
              return;
            }
            if (capture) {
              // Never sent: the caller's own reason, nothing written (#84 round 4 review: it was
              // sent, then cancelled, and with a stopping listener committed).
              expect(sent, "parameter capture: the statement was sent").not.toContain("statement");
              expect(outcome, "parameter capture: the caller's reason, itself").toBe(reason);
              expect([changed, children, audits], "parameter capture: nothing written").toEqual([
                0, 0, 0,
              ]);
              reach.reach("cancelled at parameter capture");
              if (c.stopped) reach.reach("stopped propagation");
              return;
            }
            if (lifetime === "statement" && caller.signal.aborted && !committing) {
              // The statement's own signal aborted before its commit began: it rolls back, with
              // the caller's reason, whatever the gate's call had done (#84 round 3 review, P2).
              expect(failed, `${name}: the statement failed`).toBe(true);
              // The caller's reason: itself when the client's cancellation answered, else as the
              // engine failed with it, sent over the protocol (a reconstructed Error).
              expect(
                outcome === reason ||
                  (outcome instanceof Error &&
                    outcome.message ===
                      (reason instanceof Error ? reason.message : String(reason))),
                `${name}: the statement's error is the caller's reason: ${String(outcome)}`,
              ).toBe(true);
              if (atAbort.pending) reach.reach("abort during a pending wait");
              reach.reach("statement signal aborted before commit");
            } else if (terminal === "served" && !failed) {
              // The abort reached only the gate's call, after it and the statement both
              // finished: committed, as on main (the call's signal is not the statement's).
              return;
            }
            if (terminal !== "served" && terminal !== "served after abort")
              expect(terminal, `${name}: the gate's outcome`).toBe(reason);
            expect(failed, `${name}: the statement failed`).toBe(true);
            expect(changed, `${name}: parent rows changed`).toBe(0);
            expect(children, `${name}: child rows cascaded`).toBe(0);
            expect(audits, `${name}: audit rows`).toBe(0);
            reach.reach(`cancelled at ${name}`);
            if (c.stopped) reach.reach("stopped propagation");
            if (c.statement === "cascade") reach.reach("cascading statement");
            if (c.statement === "informational") reach.reach("informational foreign key");
            if (atAbort.pending) reach.reach("abort during a pending wait");
          })();
        } finally {
          target[method] = original;
          await owner.close();
        }
        expect(owner.core.harness.governor.usedBytes, "governed bytes after close").toBe(0);
        expect(owner.core.spill.bytesInUse, "spilled bytes after close").toBe(0);
      }),
      // The pinned examples count toward numRuns: 24 generated histories beyond them.
      { seed, numRuns: PINNED.length + 24, endOnFailure: true, examples: PINNED },
    );
  }, 300_000);

function need<T>(value: T | undefined): T {
  if (value === undefined) throw new Error("missing");
  return value;
}
