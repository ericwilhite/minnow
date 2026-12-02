/**
 * Every scan kind's cancelled execution retires only once its reads in flight have ended, and
 * then holds nothing: 0 bytes at `settled()` and at the adapter's close. #83 round 4 review, P1:
 * the ordered index fetch retired while its payload read still owned memory (the late fetch's
 * read fence was never registered on that path: 1,011,737 B at a public owner's close, and
 * `settled()` resolved with 415,922 B outstanding); the changed regression test sampled zero
 * counters after its gate's read had returned. Law: the lead's ruling on #83 (a cancelled outcome
 * is prompt; retirement waits for its reads) and memory/governor.ts rule 8 (close returns every
 * holding).
 *
 * Generated: the scan kind (a filtered scan, the ordered index fetch and its payload, a generic
 * top-N, an index range, a point read, an aggregate), which of the stored chunk loads is parked
 * (the adapter holds 4 KiB of charged scratch across it, as a page-reader adapter may), and the
 * caller's reason (an Error or a primitive).
 */
import fc from "fast-check";
import { afterAll, expect, it } from "vitest";
import { createReach, SCAN_RETIREMENT_REACH } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import { Governor } from "../memory/governor.js";
import { ChunkReader } from "../page/reader.js";
import { createExecutor } from "../exec/create.js";
import type { Snapshot } from "../access/snapshot.js";
import type { Execution } from "../exec/executor.js";
import type { ChunkReads } from "../exec/scan.js";
import { StorageCore } from "./storage-core.js";

const reach = createReach("scan retirement", SCAN_RETIREMENT_REACH);
afterAll(() => {
  reach.assertReached();
});

const SCANS = {
  filtered: "SELECT id, c3 FROM t WHERE c1 > 150",
  "ordered index fetch": "SELECT * FROM t ORDER BY id LIMIT 8",
  "generic top-N": "SELECT * FROM t ORDER BY c5 DESC LIMIT 8",
  "index range": "SELECT * FROM t WHERE id BETWEEN 40 AND 200",
  "point read": "SELECT * FROM t WHERE id = 77",
  aggregate: "SELECT c2 % 7 AS k, SUM(c4) AS s FROM t GROUP BY c2 % 7",
} as const;
type Scan = keyof typeof SCANS;

interface Case {
  readonly scan: Scan;
  /** The 1-based stored chunk load the adapter parks. */
  readonly load: number;
  readonly reason: "error" | "primitive";
}

const caseArb: fc.Arbitrary<Case> = fc.record({
  scan: fc.constantFrom(...(Object.keys(SCANS) as Scan[])),
  load: fc.integer({ min: 1, max: 2 }),
  reason: fc.constantFrom<Case["reason"]>("error", "primitive"),
});

/** The review's case first, then every scan at its first load. */
const PINNED: Array<[Case]> = (Object.keys(SCANS) as Scan[]).map((scan) => [
  { scan, load: 1, reason: "error" },
]);

const COLUMNS = ["id", ...Array.from({ length: 16 }, (_, i) => `c${String(i)}`)];
const turn = () => new Promise<void>((resolve) => setImmediate(resolve));

async function check(c: Case): Promise<void> {
  reach.beginHistory();
  const core = await new StorageCore(8192).open();
  const governor = new Governor(64 << 20);
  const native = createExecutor();
  core.executor.prepare = native.prepare.bind(native);
  let release: () => void = () => undefined;
  const gate = new Promise<void>((resolve) => {
    release = resolve;
  });
  let pin: Snapshot | undefined, execution: Execution | undefined;
  const state = { loads: 0, parked: false, inFlight: 0 };
  try {
    await core.execute(
      `CREATE TABLE t(id INT PRIMARY KEY, ${COLUMNS.slice(1)
        .map((name) => `${name} INT`)
        .join(", ")})`,
    );
    await core.writeBatch(
      "insertBatch",
      "t",
      Array.from({ length: 257 }, (_, i) =>
        Object.fromEntries(COLUMNS.map((name, j) => [name, j === 0 ? i : i * 3 + j])),
      ),
    );
    await core.harness.path.recycleLog();
    await core.harness.path.quiesce();
    pin = core.harness.path.pin();
    const reads: ChunkReads = {
      async open(pages, chunk, options) {
        const reader = await ChunkReader.open(pages, chunk, options);
        return new Proxy(reader, {
          get(target, key) {
            if (key === "load")
              return async (ids: readonly number[]) => {
                // Scratch held across the load, charged to the reader's budget.
                expect(options.budget.allocate(4096), "the adapter's scratch").toBe(true);
                state.inFlight++;
                try {
                  if (++state.loads === c.load) {
                    state.parked = true;
                    await gate;
                  }
                  await target.load(ids);
                } finally {
                  options.budget.free(4096);
                  state.inFlight--;
                }
              };
            const value: unknown = Reflect.get(target, key, target);
            return typeof value === "function" ? (value as () => unknown).bind(target) : value;
          },
        });
      },
    };
    execution = core.prepare(SCANS[c.scan]).execute({
      snapshot: pin,
      statement: null,
      parameters: [],
      statementTime: 0n,
      governor,
      spill: core.spill,
      queryId: 83,
      sequences: null,
      sequenceSession: null,
      returning: "atExecuted",
      resultWindowBytes: 256,
      resultFrameRows: 1,
      reads,
    });
    const outcome = execution.executed.then(
      () => "executed" as const,
      (error: unknown) => error,
    );
    for (let i = 0; i < 2000 && !state.parked; i++) {
      if (await Promise.race([outcome.then(() => true), turn().then(() => false)])) break;
    }
    if (!state.parked) {
      // This scan made fewer stored loads than the one to park: nothing in flight to retire.
      return;
    }
    const reason: unknown = c.reason === "error" ? new Error(`cancel ${c.scan}`) : 17;
    let atSettled: { bytes: number; inFlight: number } | null = null;
    const settled = execution.settled().then(() => {
      atSettled = { bytes: governor.usedBytes, inFlight: state.inFlight };
    });
    execution.cancel(reason);
    for (let i = 0; i < 20; i++) await turn();
    // The outcome is the caller's at once, while the read is still parked.
    const early = await Promise.race([outcome, Promise.resolve("pending")]);
    expect(early, `${c.scan}: the outcome while parked`).not.toBe("pending");
    expect(
      early === reason || (early instanceof Error && early.cause === reason),
      `${c.scan}: the caller's reason`,
    ).toBe(true);
    // Retirement waits for the read, which still owns its scratch.
    for (let i = 0; i < 200; i++) await turn();
    expect(atSettled, `${c.scan}: settled() while the read was parked`).toBeNull();
    release();
    await settled;
    expect(atSettled, `${c.scan}: at settled()`).toEqual({ bytes: 0, inFlight: 0 });
    reach.reach(`retired ${c.scan}`);
    reach.reach(c.load === 1 ? "first load parked" : "a later load parked");
    reach.reach(c.reason === "error" ? "error reason" : "primitive reason");
  } finally {
    release();
    execution?.cancel();
    await execution?.settled();
    pin?.release();
    await core.close();
  }
  expect(governor.usedBytes, `${c.scan}: at the adapter's close`).toBe(0);
}

for (const seed of seedsFor("next-scan-retirement", [0x83d1, 0x83d2]))
  it(`every scan kind retires at zero once its reads end (seed ${String(seed)})`, async () => {
    await fc.assert(fc.asyncProperty(caseArb, check), {
      seed,
      examples: PINNED,
      numRuns: PINNED.length + 12,
      endOnFailure: true,
    });
  }, 300_000);
