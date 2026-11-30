/**
 * A statement's holdings report the pins of every live view it made (#71 r6 P2): its statement
 * view, its `current()` view and its `readOwn()` prefix pins, each held object once.
 *
 * Law (memory/README.md "Holder inventory"; `Snapshot.blockedBytes`: none of what a view keeps
 * from release returns while it stays open): a statement waiting while it holds a view keeps all
 * of that view's pin, so its bound counts it, and a request it can never get is refused 53200,
 * never left waiting for its own pin.
 */
import { expect, it } from "vitest";
import { Governor, type WaitingHoldings } from "../memory/governor.js";
import {
  Harness,
  INT,
  NO_RULES,
  TEXT,
  autocommit,
  batch,
  column,
  ints,
  tableInput,
  texts,
} from "./test-support.js";

const M = 1 << 20;
/** What a statement's holdings report its snapshots keep, by identity (`StatementHoldings`). */
const pinnedBy = (holdings: WaitingHoldings): number => {
  const set = holdings.pins?.();
  return set === undefined ? 0 : set.space.union([set]);
};
const deferred = () => {
  let resolve!: () => void;
  const promise = new Promise<void>((done) => {
    resolve = done;
  });
  return { promise, resolve };
};
const VIEWS = ["view", "current", "readOwn"] as const;

for (const which of VIEWS)
  it(`counts a hold registered after opening only ${which}`, async () => {
    const h = new Harness("strict", "memory");
    const g = new Governor(32 * M);
    Object.defineProperty(h, "governor", { value: g });
    const path = await h.open();
    await path.quiesce();
    const tx = await path.begin();
    try {
      const statement = tx.statement({ rules: () => NO_RULES });
      const view = which === "view" ? statement.view : statement[which]();
      const retained = await g.admit({
        label: "retired bytes",
        minimumBytes: 8 * M,
        spillable: false,
      });
      // As a retired memtable: only closing the view returns it.
      path.shared.readers.holdUntilOlderClose(
        () => retained.close(),
        () => retained.held,
      );
      const holdings = view.holdings;
      if (holdings === null) throw new Error("a statement view carries its holdings");
      // Before: `current()` and `readOwn()` reported 0.
      expect(pinnedBy(holdings())).toBe(view.blockedBytes());
      expect(view.blockedBytes()).toBe(8 * M);
      const stop = new AbortController();
      const ask = g.servableNow(holdings(), true) + 1;
      const work = g
        .admitGroup({
          label: "bounded statement holder",
          holdsCredit: path.shared.holderChain,
          holdings,
          includesProgress: true,
          signal: stop.signal,
          grants: [{ label: "part", minimumBytes: ask, spillable: false }],
        })
        .then(
          (grants) => {
            for (const grant of grants) grant.close();
            return "served";
          },
          (error: unknown) => String((error as { sqlState?: string }).sqlState ?? error),
        );
      const first = await Promise.race([
        work,
        new Promise<string>((resolve) => setTimeout(() => resolve("pending"), 35)),
      ]);
      stop.abort(new Error("cleanup"));
      await work;
      expect(first).toBe("53200");
    } finally {
      tx.rollback();
      await h.close();
    }
    expect(g.usedBytes).toBe(0);
  });

for (const which of VIEWS)
  it(`reports what a real flush leaves pinned through ${which}`, async () => {
    const reached = deferred(),
      resume = deferred();
    let pause = false;
    const h = new Harness("strict", "memory", 2, undefined, {
      beforeFlushPublish: async () => {
        if (pause) {
          reached.resolve();
          await resume.promise;
        }
      },
    });
    const path = await h.open();
    let tx: Awaited<ReturnType<typeof path.begin>> | undefined;
    try {
      let table = 0;
      await autocommit(path, async (s) => {
        table =
          (
            await s.changeCatalog({
              kind: "createTable",
              table: tableInput("t", [column("id", INT, false), column("v", TEXT, false)]),
            })
          ).id ?? 0;
      });
      pause = true;
      for (let n = 0; n < 3; n++)
        await autocommit(path, (s) =>
          s.table(table).insert(batch(ints([n]), texts(["v".repeat(16384)])), null),
        );
      await reached.promise;
      tx = await path.begin({ signal: AbortSignal.timeout(2500) });
      const statement = tx.statement({ rules: () => NO_RULES });
      const view = which === "view" ? statement.view : statement[which]();
      resume.resolve();
      const until = performance.now() + 3000;
      while (view.blockedBytes() === 0 && performance.now() < until)
        await new Promise((resolve) => setTimeout(resolve, 4));
      expect(view.blockedBytes()).toBeGreaterThan(0);
      const holdings = view.holdings;
      if (holdings === null) throw new Error("a statement view carries its holdings");
      expect(pinnedBy(holdings())).toBe(view.blockedBytes());
    } finally {
      resume.resolve();
      tx?.rollback();
      await h.close();
    }
    expect(h.governor.usedBytes).toBe(0);
  }, 10_000);

for (const which of VIEWS)
  it(`refuses an unfunded index cursor that can never fit beside its ${which} view's pin`, async () => {
    const h = new Harness("strict", "memory");
    const g = new Governor(32 * M);
    Object.defineProperty(h, "governor", { value: g });
    const path = await h.open();
    let table = 0;
    await autocommit(path, async (s) => {
      table =
        (
          await s.changeCatalog({
            kind: "createTable",
            table: tableInput("t", [column("id", INT, false)]),
          })
        ).id ?? 0;
    });
    await autocommit(path, (s) => s.table(table).insert(batch(ints([1, 2])), null));
    await path.quiesce();
    const tx = await path.begin();
    const statement = tx.statement({ rules: () => NO_RULES });
    const view = which === "view" ? statement.view : statement[which]();
    const key = path.catalog.table(table)?.primaryKey;
    if (key === undefined || key === null) throw new Error("no primary key");
    const cursor = view.index(table, key).range({ lower: null, upper: null }, "asc");
    const holdings = view.holdings;
    if (holdings === null) throw new Error("a statement view carries its holdings");
    try {
      // Everything the statement could get, kept for its view alone: the cursor never fits.
      const retained = await g.admit({
        label: "retired, returned on reader close",
        minimumBytes: g.servableNow(holdings()),
        spillable: false,
        holdings,
        signal: AbortSignal.timeout(2000),
      });
      path.shared.readers.holdUntilOlderClose(
        () => retained.close(),
        () => retained.held,
      );
      const next = Promise.resolve()
        .then(() => cursor.next(new Float64Array(4)))
        .then(
          (n) => String(n),
          (error: unknown) => String((error as { sqlState?: string }).sqlState ?? error),
        );
      // Before: through `current()` and `readOwn()` it waited for its own pin.
      const first = await Promise.race([
        next,
        new Promise<string>((resolve) => setTimeout(() => resolve("pending"), 40)),
      ]);
      cursor.close();
      await next;
      expect(first).toBe("53200");
    } finally {
      cursor.close();
      tx.rollback();
      await h.close();
    }
    expect(g.usedBytes).toBe(0);
  });
