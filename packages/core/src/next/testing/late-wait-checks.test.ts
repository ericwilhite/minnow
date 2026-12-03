/**
 * Cancellation is rechecked after a late wait ends (#84 round 3 review): a one-pass read refused
 * after its caller cancelled does not start the fallback read, a native-root opening grant that
 * arrives after its scope cancelled is closed, and the registry rechecks the caller's signal after
 * loading a row, whether the row was verified before or not.
 */
import { expect, it } from "vitest";
import type { ReadLease } from "../access/space.js";
import { ReadStep } from "../exec/read-step.js";
import { ReadDeniedError } from "../access/space.js";
import { NativeRootCredits } from "../owner/native-root-credits.js";
import { StorageCore } from "./storage-core.js";
import { NO_RULES } from "../write/test-support.js";
import { RegistryCommands } from "../owner/registry-commands.js";
import { RegistryDirectory } from "../owner/registry-directory.js";
import { MemorySpillService } from "../spill/memory-spill.js";
import { countingBudget } from "../storage/space-test-support.js";
const turn = () => new Promise((resolve) => setImmediate(resolve));
function withResolvers<T>() {
  let resolve!: (value: T) => void, reject!: (reason: unknown) => void;
  const promise = new Promise<T>((res, rej) => {
    resolve = res;
    reject = rej;
  });
  return { promise, resolve, reject };
}

it("a late one-pass refusal does not launch an already-cancelled fallback read", async () => {
  const budget = countingBudget(Infinity),
    a = new AbortController(),
    step = new ReadStep(budget, a.signal);
  const first = withResolvers<ReadLease>(),
    fallback = withResolvers<ReadLease>();
  let reads = 0;
  const p = step
    .reader({
      peek: () => null,
      async read() {
        if (++reads === 1) return first.promise;
        return fallback.promise;
      },
    })
    .read([], { once: true, budget })
    .catch((e: unknown) => e);
  a.abort(new Error("caller"));
  first.reject(new ReadDeniedError(64));
  expect(await p).toBe(a.signal.reason);
  await turn();
  console.log({ reads, busy: step.busy });
  try {
    expect(reads).toBe(1);
  } finally {
    fallback.resolve({ bytes: [], release: () => undefined });
    await step.closed;
    expect(budget.used).toBe(0);
  }
});
it("a late native-root opening grant is closed when its opening scope cancelled", async () => {
  const core = await new StorageCore(64).open(),
    g = core.harness.governor,
    a = new AbortController();
  // eslint-disable-next-line @typescript-eslint/unbound-method -- Invoked with .call(this).
  const original = g.admitGroup,
    tx = await core.harness.path.begin(),
    stmt = tx.statement({ rules: () => NO_RULES });
  try {
    g.admitGroup = async function (options) {
      const grants = await original.call(this, options);
      if (options.label === "native root open") a.abort(new Error("caller"));
      return grants;
    };
    const result = await NativeRootCredits.open({
      governor: g,
      signal: a.signal,
      statement: stmt,
    }).catch((e: unknown) => e);
    console.log({
      returnedCredits: result instanceof NativeRootCredits,
      metadata: (result as { metadata?: { allocated: number } }).metadata?.allocated,
    });
    if (result instanceof NativeRootCredits) await result.close();
    expect(result).toBe(a.signal.reason);
  } finally {
    g.admitGroup = original;
    stmt.rollback();
    tx.rollback();
    await core.close();
    expect(g.usedBytes).toBe(0);
  }
});
it.each(["unverified", "already verified"])(
  "registry rechecks cancellation after loading an %s row",
  async (mode) => {
    const root = new AbortController(),
      caller = new AbortController(),
      charge = countingBudget(Infinity);
    const spill = new MemorySpillService(),
      dir = new RegistryDirectory(charge, spill, 1, root.signal);
    const registry = new RegistryCommands({
      rootId: 27,
      frames: 3,
      rowEvents: 4,
      directory: dir,
      charge,
      signal: root.signal,
      checkpoint: () => undefined,
      referentialName: () => "",
    });
    let visits = 0,
      armed = false;
    // eslint-disable-next-line @typescript-eslint/unbound-method -- Applied with the original receiver.
    const original = dir.get;
    dir.get = async function (...args) {
      const found = await original.apply(this, args);
      if (armed) caller.abort(new Error("caller"));
      return found;
    };
    try {
      const cmd = registry.beginCommand(1, 1);
      await registry.accept({
        command: cmd,
        tableId: 7,
        event: "insert",
        images: { spoolId: 27, row: 1 },
        oldRowId: null,
        newRowId: 100001,
      });
      if (mode === "already verified")
        await registry.verify(cmd, "unique", () => Promise.resolve(), root.signal);
      armed = true;
      const result = await registry
        .verify(
          cmd,
          "unique",
          async () => {
            visits++;
          },
          caller.signal,
        )
        .then(
          () => "served",
          (e: unknown) => e,
        );
      console.log({
        mode,
        visits,
        result: result === caller.signal.reason ? "caller" : result,
      });
      expect(caller.signal.aborted).toBe(true);
      expect.soft(result).toBe(caller.signal.reason);
      expect(visits).toBe(0);
    } finally {
      await registry.close();
      await dir.close();
      expect(charge.used).toBe(0);
      expect(spill.bytesInUse).toBe(0);
    }
  },
);
