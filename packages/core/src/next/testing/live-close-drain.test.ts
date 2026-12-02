/**
 * An owner's close returns every byte its runs charged before it resolves, while a cancelled
 * run's outcome does not wait for a read still in flight (#83). Law: the governor contract
 * (memory/governor.ts rule 8, "Close returns every holding"), checked at once when close resolves;
 * and the lead's ruling (#83 round 3): `executed` rejects promptly with the abort reason, as on
 * main, while `Run.cleaned`, memory retirement and so the owner's close wait for the read, whose
 * memory it may still write into.
 *
 * The race it pins: a run cancelled by the close can have a table scan's memtable read in
 * flight, parked at a task yield. The driver stops waiting for it on cancellation
 * (exec/pipeline.ts `abortable`), and the read frees its memory only when it resumes. Two scans:
 * the plan's own (`selection`, under load live-runtime.test.ts saw 4.4 MB charged after close)
 * and a late fetch's payload scan (`payload`, 26 MB in the round 2 review).
 *
 * No timer decides the order. The read is released on an event: the close resolving (then it
 * must already be at 0 B, and on a build without the fence it is not), or the cancelled run's
 * cleanup reaching the read's fence (`QueryRuntime.readFenced`), after which the close must still
 * be pending and an ordinary query's outcome must already be settled.
 */
import { describe, expect, it } from "vitest";
import { closeBesideParkedRead } from "./parked-scan-read.test-support.js";

describe("an owner's close beside a cancelled run's parked scan read", () => {
  for (const kind of ["selection", "payload"] as const)
    for (const consumer of ["ordinary", "live"] as const)
      it(`${kind} scan, ${consumer} query`, async () => {
        const { atClose, fenced } = await closeBesideParkedRead(kind, consumer);
        expect(atClose, "charged when close resolved").toBe(0);
        expect(fenced, "the cleanup waited for the read").toBeGreaterThan(0);
      });
});
