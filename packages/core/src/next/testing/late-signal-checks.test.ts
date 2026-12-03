/**
 * Cancellation that lands late is still seen (#84 round 3 review): zero-growth root funding fails
 * with the caller's reason when the caller cancels as an already-prepared native boundary comes
 * back, and a read on a capture's signal, cancelled while its lease is handed over and with the
 * abort event stopped by an earlier listener, settles with the reason and releases its lease once.
 */
import { expect, it } from "vitest";
import { NativeRootCredits } from "../owner/native-root-credits.js";
import { StorageCore } from "./storage-core.js";
import { NO_RULES } from "../write/test-support.js";
import type { RegistryDirectory } from "../owner/registry-directory.js";
import { RegistryTargets } from "../owner/registry-targets.js";
import { ReadStep } from "../exec/read-step.js";
import { countingBudget } from "../storage/space-test-support.js";

it("zero-growth funding checks the caller after receiving an already-prepared native boundary", async () => {
  const core = await new StorageCore(64).open(),
    tx = await core.harness.path.begin();
  const root = new AbortController(),
    caller = new AbortController(),
    g = core.harness.governor;
  const stmt = tx.statement({ signal: root.signal, rules: () => NO_RULES });
  let armed = false,
    credits;
  try {
    credits = await NativeRootCredits.open({
      signal: root.signal,
      governor: g,
      statement: {
        async prepareNativeStep(...args) {
          const boundary = await stmt.prepareNativeStep(...args);
          if (armed) caller.abort(new Error("caller"));
          return boundary;
        },
      },
    });
    armed = true;
    const result = await credits.prepareMetadata(0, caller.signal).then(
      () => "served",
      (e: unknown) => e,
    );
    expect(result).toBe(caller.signal.reason);
  } finally {
    await credits?.close();
    stmt.rollback();
    tx.rollback();
    await core.close();
    expect(g.usedBytes).toBe(0);
  }
});

it("a read that inherits its caller's capture signal settles across transfer cancellation", async () => {
  const root = new AbortController(),
    charge = countingBudget(Infinity),
    reason = new Error("caller");
  const registry = new RegistryTargets({
    rootId: 1,
    signal: root.signal,
    charge,
    checkpoint: () => undefined,
    directory: { put: () => Promise.resolve() } as unknown as RegistryDirectory,
  });
  let observed: unknown,
    releases = 0;
  try {
    const capture = registry
      // eslint-disable-next-line require-yield -- The capture yields no rows.
      .capture(async function* (signal) {
        signal.addEventListener("abort", (e) => e.stopImmediatePropagation(), {
          once: true,
        });
        const step = new ReadStep(charge, signal);
        const read = step
          .reader({
            peek: () => null,
            async read(_, opts) {
              opts.budget.allocate(8);
              return {
                bytes: [],
                release() {
                  releases++;
                  opts.budget.free(8);
                },
              };
            },
          })
          .read([], {
            budget: {
              allocate() {
                queueMicrotask(() => root.abort(reason));
                return true;
              },
              free: () => undefined,
            },
          })
          .catch((e: unknown) => e);
        await step.closed;
        observed = await Promise.race([read, new Promise((r) => setImmediate(() => r("pending")))]);
      })
      .catch((e: unknown) => e);
    expect(await capture).toBe(reason);
    expect(releases).toBe(1);
    expect(observed).toBe(reason);
  } finally {
    await registry.close();
    expect(charge.used).toBe(0);
  }
});
