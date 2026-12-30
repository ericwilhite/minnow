/**
 * Who gives back a batch that was handed to a window.
 *
 * Law (exec/pipeline.ts, `Transfer`): the operator that receives a transfer owns the batch until
 * it calls `release()`, once. That holds on every route the rows take (kept top rows, grouped
 * rows, the spilling sort, a compaction, and a change from one to the next), and also when the
 * push throws, the spill fails, or the query is cancelled.
 *
 * Limits: one window over synthetic rows. The row stores refuse a batch where the history says
 * so, and not only where the grant is really full; `window-topk-refusal.test.ts` covers that.
 */
import fc from "fast-check";
import { afterAll, expect, it, vi } from "vitest";
import { createReach, WINDOW_TRANSFER_REACH } from "../../testing/reach.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import { Governor } from "../memory/governor.js";
import { MemorySpillService } from "../spill/memory-spill.js";
import { batchesOf, BIG, CollectSink, INT, TEXT } from "./join-fixtures.js";
import { GroupedRows, GroupedTopK } from "./window-sort.js";
import { WindowOperator, windowMinimumBytes } from "./window.js";

const reach = createReach("window transfers", WINDOW_TRANSFER_REACH);
afterAll(() => {
  reach.assertReached();
});

type WindowTransferState = (typeof WINDOW_TRANSFER_REACH)[number];
const PUSHES = 7;
const ROWS = 2048;
const types = [INT, INT, TEXT];

const histories = fc.record({
  // The plan changes start from the top rows, so most histories do too.
  route: fc.oneof(
    { weight: 3, arbitrary: fc.constant("top rows" as const) },
    { weight: 1, arbitrary: fc.constantFrom("grouped rows" as const, "sort" as const) },
  ),
  end: fc.constantFrom(
    "finished",
    "cancelled before a push",
    "cancelled in a push",
    "spill failed",
    "a row store threw",
  ),
  /** The push where the end above happens; the call of `add` for a row store that throws. */
  at: fc.integer({ min: 1, max: 6 }),
  /** The calls of `add` that a row store refuses. */
  refused: fc.uniqueArray(fc.integer({ min: 0, max: 9 }), { maxLength: 4 }),
  // Repeated values are the ones a change to grouped rows and back needs.
  topK: fc.constantFrom(3, 40, 40),
  partitions: fc.constantFrom(100, 100, 900),
  /** Each row sorts before the ones already kept, which leaves dead rows and changes the plan. */
  improving: fc.constantFrom(true, true, false),
  /** What another holder leaves the window to grow into; null: there is no other holder. */
  room: fc.constantFrom(null, 64 << 10),
  values: fc.integer(),
});

type History = typeof histories extends fc.Arbitrary<infer T> ? T : never;

/**
 * Rare in the histories: a query that ends while its grouped rows go back to top rows. Call 5 of
 * `add` is refused in push 3; calls 6 to 8 then move the kept rows, and call 9 adds the batch.
 */
const BACK: Omit<History, "end" | "at"> = {
  route: "top rows",
  refused: [5],
  topK: 40,
  partitions: 100,
  improving: true,
  room: null,
  values: 1,
};
const EXAMPLES: Array<[History]> = [
  [{ ...BACK, end: "cancelled in a push", at: 3 }],
  [{ ...BACK, end: "a row store threw", at: 6 }],
  [{ ...BACK, end: "a row store threw", at: 9 }],
];

it.each(seedsFor("next-window-transfer", [0x7f11, 0x7f12, 0x7f13]))(
  "a window releases each batch once, however its input ends (seed %i)",
  async (seed) => {
    await fc.assert(
      fc.asyncProperty(histories, async (history) => {
        const { route, end, at } = history;
        reach.beginHistory();
        const random = mulberry32(history.values);
        const failure = new Error(end);
        const governor = new Governor(24 << 20);
        const spill = new MemorySpillService();
        let spilled = false;
        if (end === "spill failed") {
          const create = spill.create.bind(spill);
          spill.create = async (...args) => {
            const file = await create(...args);
            file.append = () => {
              spilled = true;
              return Promise.reject(failure);
            };
            return file;
          };
        }
        const grant = await governor.admit({
          label: "window",
          minimumBytes: windowMinimumBytes(types),
          spillable: true,
        });
        const other = await governor.admit({ label: "other", minimumBytes: 0, spillable: true });
        if (history.room !== null) {
          const free = governor.capBytes - governor.reserveBytes - governor.usedBytes;
          expect(other.allocate(free - history.room)).toBe(true);
        }

        /** What each store answered, in order, for the push that is running. */
        let answers: string[] = [];
        let calls = 0;
        let threw = false;
        const answer = (store: string, add: () => boolean): boolean => {
          const call = calls++;
          if (end === "a row store threw" && call >= at) {
            threw = true;
            throw failure;
          }
          const took = !history.refused.includes(call) && add();
          answers.push(`${store} ${took ? "took" : "refused"}`);
          return took;
        };
        // eslint-disable-next-line @typescript-eslint/unbound-method -- called with its receiver below
        const addTopK = GroupedTopK.prototype.add;
        // eslint-disable-next-line @typescript-eslint/unbound-method -- called with its receiver below
        const addGrouped = GroupedRows.prototype.add;
        const spies = [
          vi.spyOn(GroupedTopK.prototype, "add").mockImplementation(function (
            this: GroupedTopK,
            ...args
          ) {
            return answer("top rows", () => addTopK.apply(this, args));
          }),
          vi.spyOn(GroupedRows.prototype, "add").mockImplementation(function (
            this: GroupedRows,
            ...args
          ) {
            return answer("grouped rows", () => addGrouped.apply(this, args));
          }),
        ];

        const releases: number[] = [];
        try {
          const cancel = new AbortController();
          const window = new WindowOperator(
            {
              ...(route === "top rows"
                ? { topK: history.topK, estimatedRows: PUSHES * ROWS, roomBytes: 8 << 20 }
                : {}),
              ...(route === "sort" ? { sortPath: "sort" as const } : {}),
              types,
              partitionBy: [0],
              orderBy: [{ column: 1, direction: "asc", nulls: "last", collation: null }],
              functions: [{ fn: "row_number", arg: null, frame: null, type: BIG }],
            },
            { grant, spill, queryId: 1, signal: cancel.signal },
            new CollectSink(),
          );
          let error: unknown;
          try {
            for (let step = 0; step < PUSHES; step++) {
              if (end === "cancelled before a push" && step === at) cancel.abort(failure);
              const [batch] = batchesOf(
                types,
                Array.from({ length: ROWS }, (_, row) => [
                  Math.floor(random() * history.partitions),
                  history.improving ? -(step * ROWS + row) : Math.floor(random() * 1e6),
                  "x".repeat(40),
                ]),
              );
              if (batch === undefined) throw new Error("No batch");
              const id = releases.push(0) - 1;
              answers = [];
              const pushed = window.push(batch, {
                release: () => {
                  releases[id] = (releases[id] ?? 0) + 1;
                },
              });
              if (pushed === "ready") expect(releases[id]).toBe(1);
              else {
                if (end === "cancelled in a push" && step >= at) cancel.abort(failure);
                await window.ready();
              }
              const [first = "", ...later] = answers;
              if (first.endsWith("refused")) {
                const last = later.at(-1);
                // Fails here when the state is not declared.
                reach.reach(
                  (last === undefined ? first : `${first}, then ${last}`) as WindowTransferState,
                );
              }
            }
            if (end === "cancelled in a push") cancel.abort(failure);
            await window.finish();
          } catch (thrown) {
            error = thrown;
          }
          if (error === undefined) {
            // The end of the input is sealed: a late batch is refused, and given back.
            let late = 0;
            const [batch] = batchesOf(types, [[1, 1, "a"]]);
            if (batch === undefined) throw new Error("No batch");
            expect(() => window.push(batch, { release: () => void late++ })).toThrow(/sealed/u);
            expect(late).toBe(1);
            reach.reach("a push after the end");
          } else {
            expect(error).toBe(failure);
            window.abort(failure);
          }
          await window.closed.catch(() => undefined);
        } finally {
          for (const spy of spies) spy.mockRestore();
        }
        expect(releases).toEqual(releases.map(() => 1));
        grant.close();
        other.close();
        expect(governor.usedBytes).toBe(0);

        reach.reach(route);
        if (end === "spill failed" ? spilled : end === "a row store threw" ? threw : true)
          reach.reach(end);
      }),
      { seed, numRuns: 160, examples: EXAMPLES },
    );
  },
  60_000,
);
