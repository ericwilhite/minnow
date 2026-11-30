/**
 * A cancelled execution's outcome does not wait for a read still in flight; its resource fence
 * does (#83 round 3). Law, the lead's ruling: `executed` rejects promptly with the abort reason,
 * as on main, and must not wait on the fence; `settled()` (the run's `cleaned`) and memory
 * retirement wait for it, because memory a read in flight may still write into cannot be
 * returned early. An execution on its own governor shows both at once: at `settled()` the query
 * holds nothing.
 *
 * Two reads in flight at cancellation:
 * - a plan scan's chunk open that has not answered (the I/O is the test's, rejected on purpose);
 * - a late fetch's payload scan parked at its memtable task yield (round 2's review: 25.8 MB
 *   still charged at `settled()`).
 * No timer orders them: the read is released once the outcome has settled, or after a bound of
 * event-loop turns on a build whose outcome waits for the read (which then fails).
 */
import { expect, it, vi } from "vitest";
import { chunkReads, type ChunkReads } from "../exec/scan.js";
import { Governor, type Grant } from "../memory/governor.js";
import { EVENT_TURNS, parkScanRead, turns } from "./parked-scan-read.test-support.js";
import { StorageCore } from "./storage-core.js";

function stack(): string {
  const limit = Error.stackTraceLimit;
  Error.stackTraceLimit = 64;
  const trace = new Error().stack ?? "";
  Error.stackTraceLimit = limit;
  return trace;
}

async function cancelBeside(
  db: StorageCore,
  sql: string,
  reads: ChunkReads,
  parked: () => boolean,
  release: () => void,
): Promise<{ outcomeBeforeRelease: boolean; settledBeforeRelease: boolean; atSettled: number }> {
  const governor = new Governor(256 << 20);
  const held = queryHoldings(governor);
  const pin = db.harness.path.pin();
  const run = db.prepare(sql).execute({
    snapshot: pin,
    statement: null,
    parameters: [],
    statementTime: 0n,
    governor,
    spill: db.spill,
    queryId: 83,
    reads,
    sequences: null,
    sequenceSession: null,
    returning: "atExecuted",
  });
  const consume = (async () => {
    for (;;) {
      const frame = await run.results.next();
      if (frame === null) break;
      frame.release();
    }
  })();
  consume.catch(() => undefined);
  const settledOf = () => {
    const settled = run.settled?.();
    if (settled === undefined) throw new Error("a native execution has settled()");
    return settled;
  };
  try {
    let entered = false;
    for (let i = 0; i < EVENT_TURNS && !entered; i++) {
      await turns(1);
      entered = parked();
    }
    expect(entered, "the read is in flight").toBe(true);
    const state = { outcome: false, settled: false, atSettled: Number.NaN };
    void run.executed.then(
      () => undefined,
      () => (state.outcome = true),
    );
    const fence = settledOf().then(() => {
      state.settled = true;
      state.atSettled = held();
    });
    run.cancel();
    for (let i = 0; i < EVENT_TURNS && !state.outcome; i++) await turns(1);
    const outcomeBeforeRelease = state.outcome,
      settledBeforeRelease = state.settled;
    release();
    await fence;
    return { outcomeBeforeRelease, settledBeforeRelease, atSettled: state.atSettled };
  } finally {
    release();
    run.cancel();
    await settledOf();
    await consume.catch(() => undefined);
    pin.release();
  }
}

/**
 * What the query's own grants hold (`query#…`, children carved from its preparation credit
 * included): the governor also counts its caches (a directory or page the scan cached, evictable),
 * which are not the query's.
 */
function queryHoldings(governor: Governor): () => number {
  const grants = new Set<Grant>();
  const keep = <T extends Grant | null>(grant: T): T => {
    if (grant?.label.startsWith("query#") === true) grants.add(grant);
    return grant;
  };
  const tryAdmit = governor.tryAdmit.bind(governor),
    admit = governor.admit.bind(governor),
    admitGroup = governor.admitGroup.bind(governor),
    carve = governor.carve.bind(governor);
  vi.spyOn(governor, "tryAdmit").mockImplementation((options) => keep(tryAdmit(options)));
  vi.spyOn(governor, "carve").mockImplementation((...args) => keep(carve(...args)));
  vi.spyOn(governor, "admit").mockImplementation((options) => admit(options).then(keep));
  vi.spyOn(governor, "admitGroup").mockImplementation((options) =>
    admitGroup(options).then((parts) => {
      parts.forEach(keep);
      return parts;
    }),
  );
  return () => {
    let bytes = 0;
    for (const grant of grants) bytes += grant.held;
    return bytes;
  };
}

it("a plan scan's unanswered chunk open: the outcome is prompt, the fence waits for the I/O", async () => {
  const db = await new StorageCore().open();
  const answer: { reject: ((error: Error) => void) | null } = { reject: null };
  let open = false;
  try {
    await db.execute("CREATE TABLE t (v INT)");
    await db.execute("INSERT INTO t VALUES (1), (2)");
    await db.harness.path.recycleLog();
    await db.harness.path.quiesce();
    const reads: ChunkReads = {
      ...chunkReads,
      open: (...args) => {
        if (!open && stack().includes("exec/table-scan")) {
          open = true;
          return new Promise<never>((_, reject) => {
            answer.reject = reject;
          });
        }
        return chunkReads.open(...args);
      },
    };
    const result = await cancelBeside(
      db,
      "SELECT v FROM t",
      reads,
      () => open,
      () => answer.reject?.(new Error("the test answers the read")),
    );
    expect(result.outcomeBeforeRelease, "executed rejected with the I/O unanswered").toBe(true);
    expect(result.settledBeforeRelease, "settled() waits for the I/O").toBe(false);
    expect(result.atSettled, "the query's memory at settled()").toBe(0);
  } finally {
    answer.reject?.(new Error("cleanup"));
    await db.close();
  }
});

it("a late fetch's payload scan parked at its memtable yield: nothing charged at settled()", async () => {
  const db = await new StorageCore().open();
  const columns = Array.from({ length: 24 }, (_, c) => `c${String(c)}`);
  let read: ReturnType<typeof parkScanRead> | null = null;
  try {
    await db.execute(`CREATE TABLE t (${columns.map((c) => `${c} INT`).join(", ")})`);
    await db.writeBatch(
      "insertBatch",
      "t",
      Array.from({ length: 64 }, (_, i) =>
        Object.fromEntries(columns.map((name, c) => [name, (64 - i) * 2 + c])),
      ),
    );
    const parked = (read = parkScanRead("payload"));
    const result = await cancelBeside(
      db,
      "SELECT * FROM t ORDER BY c0, c1 LIMIT 5",
      chunkReads,
      () => parked.parked,
      () => parked.release(),
    );
    expect(result.outcomeBeforeRelease, "executed rejected with the read parked").toBe(true);
    expect(result.settledBeforeRelease, "settled() waits for the parked read").toBe(false);
    expect(result.atSettled, "the query's memory at settled()").toBe(0);
  } finally {
    read?.release();
    await db.close();
  }
});
