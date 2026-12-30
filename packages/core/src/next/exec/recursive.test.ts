/** Borrow/close fences of the recursive work table, independent of the SQL adapter. */
import fc from "fast-check";
import { expect, it } from "vitest";
import { seedsFor } from "../../testing/seeds.js";
import { createReach, RECURSIVE_LIFECYCLE_REACH } from "../../testing/reach.js";
import type { Rel } from "../ir/ir.js";
import type { SpillService } from "../spill/contract.js";
import { MemorySpillService } from "../spill/memory-spill.js";
import { Governor } from "../memory/governor.js";
import { col } from "./kernels/test-support.js";
import { INT, ArraySource, batchesOf } from "./join-fixtures.js";
import { drive, type Operator } from "./pipeline.js";
import { Recursion, recursiveStep } from "./recursive.js";
import { WorkQueue, workLayout } from "./work-queue.js";
const output = [{ name: "n", type: INT, nullable: false }];
const phases = [
  "append",
  "read",
  "consumer",
  "append failure",
  "read failure",
  "consumer failure",
  "consumer throw",
  "abort before push",
] as const;
it.each(seedsFor("next-recursive-lifecycle", [0xb672, 0xb673]))(
  "waits for borrows and returns all bytes on cancellation/fault (seed %i)",
  async (seed) => {
    const reach = createReach<string>("Recursive lifecycle", RECURSIVE_LIFECYCLE_REACH);
    const examples: Array<[number, number, boolean]> = phases.flatMap((_, i) => [
      [i, 127, true],
      [i, 127, false],
    ]);
    await fc.assert(
      fc.asyncProperty(
        fc.integer({ min: 0, max: phases.length - 1 }),
        fc.integer({ min: 17, max: 1024 }),
        fc.boolean(),
        async (phaseIndex, batchRows, streaming) => {
          reach.beginHistory();
          const phase = phases[phaseIndex];
          if (!phase) throw new Error("Missing phase");
          const governor = new Governor(8 << 20),
            grants = await Promise.all(
              [0, 1].map((id) =>
                governor.admit({
                  label: `recursive fence ${String(id)}`,
                  minimumBytes: 2 << 20,
                  spillable: true,
                }),
              ),
            );
          const memory = new MemorySpillService(),
            reason = new Error(phase);
          let entered!: () => void, resume!: () => void;
          const begun = new Promise<void>((resolve) => {
              entered = resolve;
            }),
            blocked = new Promise<void>((resolve) => {
              resume = resolve;
            });
          let gated = false,
            released = 0,
            consumerBlocked = false;
          const gate = async (at: string) => {
            if (gated || !phase.startsWith(at)) return;
            gated = true;
            entered();
            if (phase.endsWith("failure")) throw reason;
            await blocked;
          };
          const spill: SpillService = {
            get bytesInUse() {
              return memory.bytesInUse;
            },
            sweep: () => memory.sweep(),
            create: async (queryId) => {
              const file = await memory.create(queryId);
              return {
                queryId,
                get length() {
                  return file.length;
                },
                close: file.close.bind(file),
                readInto: file.readInto.bind(file),
                append: async (page) => {
                  await gate("append");
                  return file.append(page);
                },
                read: async (ref) => {
                  await gate("read");
                  return file.read(ref);
                },
              };
            },
          };
          const sink: Operator = {
            push: () => {
              if (phase === "consumer throw") {
                gated = true;
                throw reason;
              }
              if (!gated && phase.startsWith("consumer")) {
                consumerBlocked = true;
                return "blocked";
              }
              return "ready";
            },
            ready: async () => {
              if (consumerBlocked) {
                consumerBlocked = false;
                await gate("consumer");
              }
            },
            finish: () => undefined,
            abort: () => undefined,
          };
          let op: Recursion | null = null;
          const [current, next] = grants.map(
            (grant, id) =>
              new WorkQueue([INT], id, {
                grant,
                spill,
                queryId: 1,
                budget: { bytes: workLayout([INT]).memory },
                check: () => op?.check(),
                pace: () => op?.pace() ?? null,
              }),
          );
          if (current === undefined || next === undefined) throw new Error("Missing queue");
          const recursion = (op = new Recursion(
            {
              streaming,
              queues: [current, next],
              seen: null,
              signal: new AbortController().signal,
              stopped: () => false,
            },
            sink,
          ));
          // The recursive term of this recursion keeps no row.
          const step: Operator = {
            push: () => "ready",
            ready: () => Promise.resolve(),
            finish: () => undefined,
            abort: () => undefined,
          };
          const source = new ArraySource(
            batchesOf(
              [INT],
              Array.from({ length: 4001 }, (_, i) => [i]),
              { batchRows },
            ),
          );
          // Use a transfer on the first source batch: no byte may be returned while append or consumer holds it.
          const pull = source.next.bind(source);
          let first = true;
          source.next = () => {
            const item = pull();
            if (item === null) return null;
            if (first) {
              first = false;
              if (phase === "abort before push") {
                gated = true;
                recursion.abort(reason);
              }
              return {
                ...item,
                transfer: {
                  release: () => {
                    released++;
                  },
                },
              };
            }
            return item;
          };
          let closed = false;
          const running = (async () => {
            try {
              await drive(source, recursion.base);
              await recursion.run(() => recursion.scan(step));
            } finally {
              await Promise.all([current.close(), next.close()]);
              closed = true;
            }
          })();
          const outcome = running.then(
            () => null,
            (error: unknown) => error,
          );
          try {
            if (phase === "append" || phase === "read" || phase === "consumer") {
              await Promise.race([
                begun,
                running.then(() => {
                  throw new Error("Fence not reached");
                }),
              ]);
              recursion.abort(reason);
              await new Promise<void>((resolve) => setImmediate(resolve));
              expect(closed).toBe(false);
              if (phase === "consumer") expect(released).toBe(0);
              resume();
              expect(await outcome).toBe(reason);
              reach.reach("borrow fence");
            } else {
              expect(await outcome).toBe(reason);
              reach.reach(phase.endsWith("failure") ? "fault cleanup" : "synchronous throw");
            }
            expect(gated).toBe(true);
            expect(released).toBe(1);
            expect(closed).toBe(true);
            reach.reach(phase);
            reach.reach(streaming ? "streaming step" : "repeated step");
          } finally {
            resume();
            recursion.abort(reason);
            await outcome;
            for (const grant of grants) grant.close();
          }
          expect(memory.bytesInUse).toBe(0);
          expect(governor.usedBytes).toBe(0);
          expect(governor.peakBytes).toBeLessThanOrEqual(governor.capBytes);
          reach.reach("returned all bytes");
        },
      ),
      { seed, numRuns: 6 + examples.length, examples },
    );
    reach.assertReached();
  },
  120000,
);

const work: Rel = { op: "workTableScan", id: 3, output, workTable: 1 };
const table = (id: number): Rel => ({
  op: "scan",
  id,
  tableId: 1,
  columns: [1],
  filter: null,
  runtimeFilters: [],
  emitLocator: false,
  output,
});
const join = (
  id: number,
  left: Rel,
  right: Rel,
  kind: Extract<Rel, { op: "join" }>["kind"] = "inner",
): Extract<Rel, { op: "join" }> => ({
  op: "join",
  id,
  kind,
  algorithm: "hash",
  nullSafe: [false],
  left,
  right,
  leftKeys: [col(0, INT)],
  rightKeys: [col(0, INT)],
  residual: null,
  publishes: [],
  output,
});
const recursive = (step: Rel): Extract<Rel, { op: "recursive" }> => ({
  op: "recursive",
  id: 1,
  output,
  workTable: 1,
  all: true,
  base: { op: "values", id: 2, output, rows: [] },
  step,
});
it("streams a step whose work rows only probe, and keeps the build sides of every other step", () => {
  const shape = (step: Rel) => {
    const { streaming, keptJoins } = recursiveStep(recursive(step));
    return [streaming, ...keptJoins];
  };
  expect(shape(work)).toEqual([true]);
  expect(shape(join(6, join(5, work, table(7)), table(8)))).toEqual([true, 6, 5]);
  // The work rows under an operator that needs its whole input.
  const distinct: Rel = { op: "distinct", id: 9, input: join(5, work, table(7)), output };
  expect(shape(distinct)).toEqual([false, 5]);
  // On the build side, the work rows change it at every level.
  expect(shape(join(5, table(7), work))).toEqual([false]);
  expect(shape(join(5, work, table(7), "full"))).toEqual([false]);
});
it("refuses a base that reads the work table, and terms of another type", () => {
  expect(() => recursiveStep({ ...recursive(work), base: work })).toThrow(
    expect.objectContaining({ construct: "recursive", sqlState: "0A000" }),
  );
  const text = [{ name: "n", type: { kind: "text" } as const, nullable: false }];
  expect(() => recursiveStep(recursive({ ...work, output: text }))).toThrow(/types differ/u);
});
