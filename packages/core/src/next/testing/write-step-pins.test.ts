/**
 * An INSERT's row growth reports every live view of its statement (#71 r7 review P2). An internal
 * statement opens `readOwn()` (a prefix view), a real flush publishes so that view blocks a
 * release, and the real executor then runs an INSERT on the same statement.
 *
 * Law (memory/README.md "Holder inventory"; `WaitingHoldings.pins`): what a statement's snapshots
 * pin stays held while it waits, so each write step's holdings report the union of every live
 * view's pins, the same as the statement-wide `waitingHoldings()`. Before the fix the row step
 * reported only the primary view (0 B) beside a 1,098 B prefix: the bound was that much too high.
 */
import { expect, it, vi } from "vitest";
import { chunkReads } from "../exec/scan.js";
import { StatementRules } from "../exec/statement-rules.js";
import type { WaitingHoldings } from "../memory/governor.js";
import { NO_RULES } from "../write/test-support.js";
import { StatementImpl } from "../write/transaction.js";
import type { SnapshotImpl } from "../write/view.js";
import { StorageCore } from "./storage-core.js";

const deferred = () => {
  let resolve!: () => void;
  const promise = new Promise<void>((done) => {
    resolve = done;
  });
  return { promise, resolve };
};
const pinned = (holdings: WaitingHoldings | undefined): number => {
  const set = holdings?.pins?.();
  return set === undefined ? 0 : set.space.union([set]);
};

it("an INSERT's row-growth holdings report a prefix view opened earlier", async () => {
  const reached = deferred(),
    resume = deferred();
  let pause = false;
  const core = await new StorageCore(2, {
    beforeFlushPublish: async () => {
      if (pause) {
        reached.resolve();
        await resume.promise;
      }
    },
  }).open();
  const path = core.harness.path,
    reports: Array<{ rowStep: number; whole: number; prefix: number }> = [];
  let tx: Awaited<ReturnType<typeof path.begin>> | undefined, prefix: SnapshotImpl | undefined;
  try {
    await core.execute("CREATE TABLE t (id INT, v TEXT)");
    pause = true;
    for (let n = 0; n < 3; n++)
      await core.execute("INSERT INTO t VALUES ($1, $2)", [n, "v".repeat(16_384)]);
    await reached.promise;
    tx = await path.begin();
    const lowered = core.lowerer.lower("INSERT INTO t VALUES (7, 'x')", core.context());
    if (lowered.kind !== "modify") throw new Error("not a modification");
    const plan = lowered.plan,
      root = plan.root;
    if (root.op !== "modify") throw new Error("not a modification root");
    const rules = new StatementRules(tx.catalog, root.tableId, () => NO_RULES, root);
    const statement = tx.statement({ rules: () => NO_RULES, targets: rules.targets });
    const own = statement.readOwn();
    prefix = own;
    resume.resolve();
    const until = performance.now() + 3_000;
    while (own.blockedBytes() === 0 && performance.now() < until)
      await new Promise((resolve) => setTimeout(resolve, 2));
    expect(own.blockedBytes(), "the prefix view blocks a release").toBeGreaterThan(0);
    // eslint-disable-next-line @typescript-eslint/unbound-method -- Explicit .call/.apply(this) below.
    const memoryWait = StatementImpl.prototype.memoryWait;
    vi.spyOn(StatementImpl.prototype, "memoryWait").mockImplementation(function (
      this: StatementImpl,
    ) {
      const wait = memoryWait.call(this);
      reports.push({
        rowStep: pinned(wait?.holdings?.()),
        whole: pinned(this.waitingHoldings()),
        prefix: own.blockedBytes(),
      });
      return wait;
    });
    // eslint-disable-next-line @typescript-eslint/unbound-method -- Explicit .call/.apply(this) below.
    const end = StatementImpl.prototype.end;
    vi.spyOn(StatementImpl.prototype, "end").mockImplementation(function (
      this: StatementImpl,
      ...args: Parameters<StatementImpl["end"]>
    ) {
      if (this === statement && !own.released) own.release();
      return end.apply(this, args);
    });
    const op = core.executor.prepare(plan).execute({
      snapshot: null,
      statement,
      rowRules: rules,
      parameters: [],
      statementTime: 0n,
      governor: core.harness.governor,
      spill: core.spill,
      queryId: 55,
      reads: chunkReads,
      sequences: null,
      sequenceSession: null,
      returning: "atCommit",
    });
    await op.executed;
    const receipt = await tx.commit(null);
    await receipt.durable;
    tx = undefined;
    op.acknowledgeCommit();
    for (;;) {
      const frame = await op.results.next();
      if (frame === null) break;
      frame.release();
    }
    await op.delivered;
  } finally {
    resume.resolve();
    vi.restoreAllMocks();
    if (prefix !== undefined && !prefix.released) prefix.release();
    tx?.rollback();
    await core.close();
  }
  expect(core.harness.governor.usedBytes).toBe(0);
  expect(reports.length, "the row step waited on memory at least once").toBeGreaterThan(0);
  expect(reports.some((r) => r.prefix > 0)).toBe(true);
  for (const r of reports) expect(r.rowStep, JSON.stringify(r)).toBe(r.whole);
}, 15_000);
