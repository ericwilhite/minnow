/**
 * A connected client's cancelled query is answered with the caller's own reason while the
 * query's scan read is still parked, before the read is released (#83 round 3 review, P2).
 *
 * The client stays connected: its port open and the client not closed. A fixture that closes the
 * client rejects every pending request locally (`ClientClosedError`), which hid the owner's reply:
 * with the server's cancellation reply moved after `await run.cleaned`, all 40 owner tests of the
 * fence suites and the generated live suite still passed, while a connected caller then waited
 * for the read (review83-r3 `post-after-cleanup.patch`). This test fails on that mutant: the reason
 * arrives only after release.
 *
 * Law: the lead's ruling on #83. A cancelled run's outcome, through the owner the client's request
 * promise, rejects promptly with the caller's reason, whatever read it waits on; retirement waits
 * for the read (`Run.cleaned`), and the owner's close returns every byte (memory/governor.ts rule
 * 8, "Close returns every holding").
 */
import { expect, it } from "vitest";
import { setup } from "./live-runtime.test-support.js";
import { EVENT_TURNS, parkScanRead, turns } from "./parked-scan-read.test-support.js";

it("a connected caller receives its cancellation reason before the parked scan read resumes", async () => {
  const owner = await setup();
  let read: ReturnType<typeof parkScanRead> | null = null;
  try {
    await owner.client.query("CREATE TABLE t(k TEXT)");
    await owner.client.query("INSERT INTO t VALUES('one'),('two')");
    const parked = parkScanRead("selection");
    read = parked;
    const stop = new AbortController();
    const caller = new Error("connected caller");
    // Set by the request's callbacks: held in an object, so no read of it is narrowed.
    const request: { outcome: unknown } = { outcome: undefined };
    const result = owner.client.query("SELECT k FROM t", [], { signal: stop.signal }).then(
      () => {
        request.outcome = "success";
      },
      (error: unknown) => {
        request.outcome = error;
      },
    );
    for (let i = 0; i < EVENT_TURNS && !parked.parked && request.outcome === undefined; i++)
      await turns(1);
    expect(parked.parked, "the scan read parked").toBe(true);
    stop.abort(caller);
    for (let i = 0; i < EVENT_TURNS && request.outcome === undefined; i++) await turns(1);
    const beforeRelease = request.outcome;
    expect(parked.parked, "the read is still parked").toBe(true);
    parked.release();
    await result;
    expect(request.outcome, "the request rejects with the caller's reason").toBe(caller);
    expect(beforeRelease, "the reason arrived while the read was parked").toBe(caller);
  } finally {
    read?.release();
    await owner.close();
  }
  expect(owner.h.governor.usedBytes, "charged after the owner closed").toBe(0);
});
