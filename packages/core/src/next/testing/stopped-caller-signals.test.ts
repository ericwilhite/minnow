/**
 * Cancellation reaches the engine whatever a caller's listener, or an I/O's, does with the abort
 * event (#84 round 2 review). Law: the pipeline contract (cancellation reaches waits and I/O at
 * once and ends with the caller's reason) and main's behavior, which never put an engine listener
 * on a signal code outside the engine also listens on: it listened on its own `AbortSignal.any`
 * composites, which the native abort marks before the source's listeners run. Here an earlier
 * listener stops the abort event's immediate propagation (next/signals.ts: `ownedSignal`,
 * `ioLink`), and:
 *
 * - a page read wakes its caller although the I/O's listener consumed the event, and settles
 *   when the cancel lands during the lease's transfer (it stayed pending);
 * - a pending native step, prepaid admission and FK capture see the caller's abort before the
 *   next turn, not when unrelated work frees memory;
 * - a queued scoped sort loan rejects with the caller's reason, also when the caller's own
 *   listener closes the grant;
 * - a page read whose two sources both aborted takes the first one's reason in argument order;
 * - one caller's 128 credit growths compose at most once, served at once or each waiting.
 *
 * The SQL gates (a cancelled preparation must roll the statement back) are generated in
 * testing/stopped-caller-gates.test.ts.
 */
import { expect, it } from "vitest";
import { scopedGrant } from "../exec/late-fetch.js";
import { ReadStep } from "../exec/read-step.js";
import type { ByteBudget, ReadLease, SpaceReader } from "../access/space.js";
import { Governor } from "../memory/governor.js";
import { PrepaidQueryGovernor } from "../owner/prepaid-query.js";
import { RegistryTargets } from "../owner/registry-targets.js";
import { WriteCredits } from "../write/credits.js";
import { NativeWriteSteps } from "../write/native-step.js";

const turn = () => new Promise<void>((resolve) => setImmediate(resolve));
const stopping = (signal: AbortSignal): void => {
  signal.addEventListener("abort", (event) => event.stopImmediatePropagation(), { once: true });
};
const free: ByteBudget = { allocate: () => true, free: () => undefined };
const lease = (release: () => void = () => undefined): ReadLease =>
  ({ bytes: [], release }) satisfies ReadLease;

it("a page read wakes its caller when the I/O's listener consumes the abort event", async () => {
  const statement = new AbortController(),
    caller = new AbortController(),
    reason = new Error("caller");
  const step = new ReadStep(free, statement.signal);
  let finish: () => void = () => undefined,
    releases = 0,
    ioAborted = false;
  const gate = new Promise<void>((resolve) => {
    finish = resolve;
  });
  const pages = {
    async read(_refs: unknown, options: { signal?: AbortSignal }) {
      options.signal?.addEventListener(
        "abort",
        (event) => {
          ioAborted = true;
          event.stopImmediatePropagation();
        },
        { once: true },
      );
      await gate;
      return lease(() => releases++);
    },
  } as unknown as SpaceReader;
  const outcome = step
    .reader(pages)
    .read([], { budget: free, signal: caller.signal })
    .catch((error: unknown) => error);
  caller.abort(reason);
  const first = await Promise.race([outcome, turn().then(() => "pending")]);
  finish();
  expect(await outcome).toBe(reason);
  await step.closed;
  expect(ioAborted, "the I/O saw the abort").toBe(true);
  expect(first, "the caller woke before the I/O ended").toBe(reason);
  expect(releases).toBe(1);
});

it("a page read cancelled while its lease moves to the caller settles with the reason", async () => {
  const a = new AbortController(),
    b = new AbortController(),
    reason = new Error("caller");
  let charged = 0,
    destination = 0,
    releases = 0;
  const step = new ReadStep(
    {
      allocate: (bytes) => ((charged += bytes), true),
      free: (bytes) => {
        charged -= bytes;
      },
    },
    a.signal,
  );
  const pages = {
    read(_refs: unknown, options: { signal?: AbortSignal; budget: ByteBudget }) {
      if (options.signal !== undefined) stopping(options.signal);
      options.budget.allocate(8);
      return Promise.resolve(
        lease(() => {
          releases++;
          options.budget.free(8);
        }),
      );
    },
  } as unknown as SpaceReader;
  const outcome = step
    .reader(pages)
    .read([], {
      signal: b.signal,
      budget: {
        allocate: (bytes) => {
          destination += bytes;
          queueMicrotask(() => {
            b.abort(reason);
          });
          return true;
        },
        free: (bytes) => {
          destination -= bytes;
        },
      },
    })
    .then(
      (value) => value,
      (error: unknown) => error,
    );
  await step.closed;
  const first = await Promise.race([outcome, turn().then(() => "pending")]);
  expect(first, "the read settled").toBe(reason);
  expect(releases).toBe(1);
  expect(charged + destination).toBe(0);
  expect(step.busy).toBe(false);
});

it("a page read with two already-aborted sources takes the first one's reason in order", async () => {
  const first = new AbortController(),
    second = new AbortController();
  const step = new ReadStep(free, first.signal);
  let io = 0;
  const reader = step.reader({
    read: () => {
      io++;
      return Promise.resolve(lease());
    },
  } as unknown as SpaceReader);
  const read = () => reader.read([], { signal: second.signal, budget: free });
  (await read()).release();
  second.abort(new Error("earlier operation"));
  first.abort(new Error("statement"));
  const actual = await read().catch((error: unknown) => error);
  await step.closed;
  expect(actual, "AbortSignal.any's reason: the first source's").toBe(first.signal.reason);
  expect(io).toBe(1);
});

for (const site of ["native step", "prepaid admission", "prepaid group", "FK capture"] as const)
  it(`a stopped abort reaches the pending ${site} before the next turn`, async () => {
    const governor = new Governor(4 << 20),
      caller = new AbortController(),
      root = new AbortController(),
      reason = new Error("caller");
    const control = await governor.admit({
      label: "control",
      minimumBytes: 65536,
      spillable: true,
    });
    const source = await governor.admit({ label: "source", minimumBytes: 0, spillable: true });
    stopping(caller.signal);
    let enter: () => void = () => undefined,
      unblock: () => void = () => undefined,
      io: AbortSignal | null = null,
      close: () => unknown = () => undefined;
    const entered = new Promise<void>((resolve) => {
      enter = resolve;
    });
    const blocked = async (_bytes: number, signal: AbortSignal): Promise<void> => {
      io = signal;
      enter();
      await new Promise<void>((resolve) => {
        unblock = resolve;
        signal.addEventListener("abort", () => resolve(), { once: true });
      });
      signal.throwIfAborted();
    };
    let outcome: Promise<unknown>;
    try {
      if (site === "native step") {
        const steps = new NativeWriteSteps({
          governor,
          charge: control,
          check: () => undefined,
          protectedBytes: () => 0,
          stabilize: (_owner: unknown, bytes: number, _capacity: number, signal: AbortSignal) =>
            blocked(bytes, signal),
        } as unknown as ConstructorParameters<typeof NativeWriteSteps>[0]);
        close = () => steps.close();
        outcome = steps.prepare({}, 16, caller.signal).then(
          (boundary) => {
            boundary.release();
            return "served";
          },
          (error: unknown) => error,
        );
      } else if (site === "FK capture") {
        const registry = new RegistryTargets({
          rootId: 1,
          signal: caller.signal,
          charge: control,
          checkpoint: () => undefined,
          directory: { put: () => Promise.resolve() },
        } as unknown as ConstructorParameters<typeof RegistryTargets>[0]);
        close = () => registry.close();
        outcome = registry
          .capture(async function* (signal: AbortSignal) {
            await blocked(0, signal);
            yield* [];
          })
          .then(
            () => "served",
            (error: unknown) => error,
          );
      } else {
        const query = new PrepaidQueryGovernor({
          governor,
          signal: root.signal,
          source,
          metadata: {
            allocate: (bytes: number) => bytes <= 4096 && control.allocate(bytes),
            free: (bytes: number) => {
              control.free(bytes);
            },
            get allocated() {
              return control.allocated;
            },
          },
          prepare: blocked,
          prepareMetadata: blocked,
        } as unknown as ConstructorParameters<typeof PrepaidQueryGovernor>[0]);
        close = () => query.close();
        const options = {
          label: "w",
          signal: caller.signal,
          minimumBytes: 131072,
          spillable: true,
          grants: [{ label: "producer", minimumBytes: 131072, spillable: true }],
        };
        outcome = Promise.resolve(
          site === "prepaid admission" ? query.admit(options) : query.admitGroup(options),
        ).then(
          () => "served",
          (error: unknown) => error,
        );
      }
      await Promise.race([
        entered,
        outcome.then(() => {
          throw new Error("the work missed its gate");
        }),
      ]);
      caller.abort(reason);
      const immediate = await Promise.race([outcome, turn().then(() => "pending")]);
      const ioAborted = (io as AbortSignal | null)?.aborted;
      unblock();
      expect(immediate, "settled before the next turn").toBe(reason);
      expect(ioAborted, "the dependency's signal ended").toBe(true);
      expect(await outcome).toBe(reason);
    } finally {
      await close();
      source.close();
      control.close();
    }
    expect(governor.usedBytes).toBe(0);
  });

for (const mode of ["ordinary", "stopped", "nested", "before"] as const)
  it(`a queued scoped sort loan rejects with the caller's reason (${mode})`, async () => {
    const governor = new Governor(4 << 20);
    const filler = await governor.admit({
      label: "reader",
      minimumBytes: governor.capBytes - governor.reserveBytes,
      spillable: false,
    });
    filler.allocate(filler.held);
    const parent = await governor.admit({ label: "sort", minimumBytes: 0, spillable: true });
    const held = await filler.borrow(governor.reserveBytes);
    const view = scopedGrant(parent, 0);
    const caller = new AbortController();
    const reason = mode === "before" ? 17 : new Error("caller");
    if (mode === "stopped") stopping(caller.signal);
    if (mode === "nested")
      caller.signal.addEventListener("abort", () => view.close(), { once: true });
    if (mode === "before") caller.abort(reason);
    let outcome: unknown = "pending";
    const borrowed = view.borrow(1, caller.signal).then(
      (loan) => {
        loan.repay();
        outcome = "served";
      },
      (error: unknown) => {
        outcome = error;
      },
    );
    await turn();
    if (mode !== "before") expect(outcome).toBe("pending");
    caller.abort(reason);
    await turn();
    const immediate = outcome;
    held.repay(); // The independent holder releases only after the cancellation is sampled.
    await borrowed;
    view.close();
    parent.close();
    filler.free(filler.allocated);
    filler.close();
    expect(immediate, "settled before the holder left").toBe(reason);
    expect(outcome).toBe(reason);
    expect(governor.usedBytes).toBe(0);
  });

// A growth joins its two cancellations only when it waits (write/credits.ts `#growTo`): growths
// served at once make no composite, and growths that each wait reach the join every time (#95
// review, P2: with every growth served at once, an `AbortSignal.any` per wait passed this check).
it.each(["served at once", "that each wait"] as const)(
  "one caller's 128 credit growths %s compose at most once",
  async (mode) => {
    const MiB = 1 << 20;
    const governor = new Governor(mode === "served at once" ? 4 * MiB : 32 * MiB);
    const credits = await WriteCredits.open(
      governor,
      mode === "served at once"
        ? { rows: 65536, metadata: 65536, commits: 65536, merge: 65536 }
        : { rows: 4 * MiB, metadata: MiB, commits: MiB / 4, merge: MiB / 4 },
    );
    credits.rows.onReclaimRequest(() => credits.reclaimRows());
    credits.metadata.onReclaimRequest(() => credits.reclaimMetadata());
    const caller = new AbortController(),
      any = AbortSignal.any.bind(AbortSignal);
    let calls = 0,
      waited = 0;
    AbortSignal.any = (signals: AbortSignal[]) => {
      calls++;
      return any(signals);
    };
    try {
      for (let i = 0; i < 128; i++) {
        if (mode === "served at once") {
          const wanted = credits.metadata.held + 4096;
          await credits.growTo(credits.metadata, wanted, caller.signal);
          expect(credits.metadata.held).toBeGreaterThanOrEqual(wanted);
          continue;
        }
        // A competitor holds the spare memory, so the growth queues; it leaves once seen queued.
        const spare = governor.capBytes - governor.reserveBytes - governor.usedBytes;
        const competitor = await governor.admit({
          label: "competitor",
          minimumBytes: spare,
          spillable: false,
        });
        expect(competitor.allocate(spare)).toBe(true);
        const wanted = credits.metadata.allocated + 8 * MiB;
        const growth = credits.growTo(credits.metadata, wanted, caller.signal);
        await turn();
        const q = governor.queueLengths;
        if (q.loans + q.reads + q.holders + q.session + q.admissions === 1) waited++;
        competitor.free(competitor.allocated);
        competitor.close();
        await growth;
        expect(credits.metadata.held).toBeGreaterThanOrEqual(wanted);
        credits.retireMetadataHeadroom(0);
      }
      if (mode === "that each wait") expect(waited, "growths that waited").toBe(128);
      // The pair's one composite (next/signals.ts `sharedSignal`), never one per growth (#84
      // round 2 review, P2: the per-growth mutant passed the statement bound).
      expect(calls, "composites over 128 growths").toBeLessThanOrEqual(1);
    } finally {
      AbortSignal.any = any;
      credits.close();
    }
    expect(governor.usedBytes).toBe(0);
  },
);
