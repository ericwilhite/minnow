/**
 * A scan's step that is refused memory gives everything back and is taken again, once.
 *
 * Law (exec/table-scan.ts `#emitPending`): a refusal that nothing needs any more does not end a
 * scan. The step is taken again from the same rows, so none is lost, repeated or moved. A step that
 * has taken rows is not taken again (they would be lost): the scan is refused, never short of rows.
 * None is taken a third time. Whatever the scan held is given back once.
 *
 * The refusals are planted at every charge of a step, one at a time, in scans without Top-N.
 *
 * Limits: one scan of one stored group under a planted budget; no loans, no real governor.
 */
import fc from "fast-check";
import { afterAll, describe, expect, it } from "vitest";
import { createReach, SCAN_STEP_RETRY_REACH } from "../../testing/reach.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import type { ColumnDef } from "../access/catalog.js";
import type { GroupSegment, PageSummary } from "../access/snapshot.js";
import {
  I32,
  TEXT,
  UNCHARGED,
  cmp,
  col,
  lit,
  texts,
  valueAt,
} from "../exec/kernels/test-support.js";
import { OutputArena } from "../exec/kernels/vectors.js";
import { chunkReads, directChunkReads } from "../exec/scan.js";
import { stepRefused, TableScan } from "../exec/table-scan.js";
import type { ScalarExpr } from "../ir/ir.js";
import { MemoryAdmissionError } from "../memory/governor.js";
import { MemoryExtentSpace } from "../page/memory-extents.js";
import { writeGroup } from "../page/test-support.js";
import { at } from "../storage/space-test-support.js";

const reach = createReach("next-scan-step-retry", SCAN_STEP_RETRY_REACH);
afterAll(() => {
  reach.assertReached();
});

const ROWS = 900;
const encoder = new TextEncoder();
const NO_PAGES = (): readonly PageSummary[] => [];

const keyIs = (key: string): ScalarExpr => cmp("=", col(1, TEXT), lit(texts([key])));
/** What the scans keep: every row, few by a pushed predicate, most or few by one that is not. */
const FILTERS = {
  none: { filter: null, keeps: () => true },
  pushed: { filter: keyIs("b"), keeps: (key: string) => key === "b" },
  "residual, most rows": {
    filter: { op: "or", args: [keyIs("a"), keyIs("b")], type: { kind: "bool" } },
    keeps: (key: string) => key === "a" || key === "b",
  },
  "residual, few rows": {
    filter: { op: "or", args: [keyIs("c"), keyIs("b")], type: { kind: "bool" } },
    keeps: (key: string) => key === "c" || key === "b",
  },
} satisfies Record<string, { filter: ScalarExpr | null; keeps: (key: string) => boolean }>;
type Kind = keyof typeof FILTERS;
const KINDS = Object.keys(FILTERS) as Kind[];

/** One stored group: an id, a key ("a" mostly) and texts of the given widths. */
async function storedGroup(widths: readonly number[], random: () => number) {
  const ids = Array.from({ length: ROWS }, (_, row) => row);
  const keys = ids.map((row) => (row % 11 === 3 ? "b" : row % 37 === 5 ? "c" : "a"));
  const wide = widths.map((width) =>
    ids.map(() =>
      encoder.encode(
        String(random())
          .repeat(1 + Math.ceil(width / 18))
          .slice(0, width),
      ),
    ),
  );
  const columns = [
    { type: I32, values: ids },
    { type: TEXT, values: keys.map((key) => encoder.encode(key)) },
    ...wide.map((values) => ({ type: TEXT, values })),
  ];
  const space = new MemoryExtentSpace();
  const { group } = await writeGroup(columns, { space, batch: 200 });
  const defs = columns.map(({ type }, c): ColumnDef => ({
    id: c + 1,
    name: `c${String(c)}`,
    type,
    declared: { name: "x" } as never,
    nullable: false,
    defaultSql: null,
    generatedSql: null,
    identitySequence: null,
    missing: null,
  }));
  const segment: GroupSegment = {
    kind: "group",
    index: 0,
    rowCount: ROWS,
    liveRowCount: ROWS,
    staged: false,
    group: {} as GroupSegment["group"],
    root: () => ({}) as Awaited<ReturnType<GroupSegment["root"]>>,
    chunk: (columnId) => group.columns[columnId - 1] ?? null,
    deletions: () => null,
    statistics: () => null,
    pages: NO_PAGES,
  };
  return { space, defs, segment, keys };
}

interface Planted {
  /** Whether the step's `charge`-th charge is refused; steps and charges count from 1. */
  readonly refuses?: (step: number, charge: number) => boolean;
  /** A step that fails after it has taken its rows. */
  readonly failsAfter?: number;
}

/**
 * The scan's ids (null: refused), its steps with their charges, how many steps were refused, and
 * whether a charge was refused after its step had taken rows.
 */
async function scanned(
  { space, defs, segment }: Awaited<ReturnType<typeof storedGroup>>,
  how: {
    filter: ScalarExpr | null;
    transactional: boolean;
    targetBytes: number;
    intervalRows: number;
  },
  planted: Planted = {},
) {
  const stored = space.view({ cache: false });
  const charges: number[] = [];
  let held = 0,
    refusedSteps = 0,
    refusedLate = false;
  /** Whether the running step has taken rows (null: no step runs). */
  let hasTaken: (() => boolean) | null = null;
  class PlantedScan extends TableScan {
    protected override *emitReserved(...args: Parameters<TableScan["emitReserved"]>) {
      const [group] = args;
      const { taken } = group;
      charges.push(0);
      hasTaken = () => group.taken !== taken;
      try {
        const item = yield* super.emitReserved(...args);
        if (planted.failsAfter === charges.length)
          throw new MemoryAdmissionError("planted", 1, 0, "was refused after the rows were taken");
        return item;
      } catch (error) {
        if (stepRefused(error)) refusedSteps++;
        throw error;
      } finally {
        hasTaken = null;
      }
    }
  }
  const scan = new PlantedScan({
    table: { tableId: 7, schemaVersion: 1, columns: defs, liveRowCount: ROWS, segments: [segment] },
    columns: defs.map((def) => def.id),
    filter: how.filter,
    pages: {
      transactionalReads: how.transactional,
      peek: () => null,
      read: (refs, options) => stored.read(refs, options),
    },
    reads: how.transactional ? directChunkReads : chunkReads,
    targetBytes: how.targetBytes,
    intervalRows: how.intervalRows,
    yieldIntervalMs: Infinity,
    emitLocator: false,
    budget: {
      allocate(bytes) {
        if (hasTaken !== null) {
          const charge = at(charges, charges.length - 1) + 1;
          charges[charges.length - 1] = charge;
          if (planted.refuses?.(charges.length, charge) === true) {
            refusedLate ||= hasTaken();
            return false;
          }
        }
        held += bytes;
        return true;
      },
      free(bytes) {
        held -= bytes;
        expect(held).toBeGreaterThanOrEqual(0);
      },
    },
    context: { arena: new OutputArena(UNCHARGED, 2048), params: { slots: [] }, input: [] },
  });
  const ids: number[] = [];
  let refused = false;
  try {
    for (let item = await scan.next(); item !== null; item = await scan.next()) {
      const { columns, length, selection } = item.batch;
      for (let k = 0; k < (selection?.count ?? length); k++)
        ids.push(Number(valueAt(at(columns, 0), selection?.rows[k] ?? k)));
    }
  } catch (error) {
    if (!stepRefused(error)) throw error;
    refused = true;
  } finally {
    scan.close();
  }
  expect(held).toBe(0);
  return { ids: refused ? null : ids, charges, refusedSteps, refusedLate };
}

describe("a scan's step that is refused memory", () => {
  it.each(seedsFor("next-scan-step-retry", [0x7501, 0x7502]))(
    "is taken again once and gives the same rows (seed %i)",
    async (seed) => {
      const scans = fc.record({
        kind: fc.constantFrom(...KINDS),
        widths: fc.array(fc.constantFrom(5, 300, 1500), { minLength: 1, maxLength: 4 }),
        transactional: fc.boolean(),
        targetBytes: fc.constantFrom(20_000, 200_000, 4 << 20),
        intervalRows: fc.constantFrom(64, 256, 2048),
        inner: fc.integer({ min: 1, max: 10_000 }),
      });
      await fc.assert(
        fc.asyncProperty(scans, async ({ kind, widths, inner, ...rest }) => {
          reach.beginHistory();
          const random = mulberry32(inner);
          const table = await storedGroup(widths, random);
          const { filter, keeps } = FILTERS[kind];
          const run = (planted?: Planted) => scanned(table, { filter, ...rest }, planted);
          const expected = table.keys.flatMap((key, row) => (keeps(key) ? [row] : []));
          const { ids, charges } = await run();
          expect(ids).toEqual(expected);

          // The first and the last step, and some between them.
          const steps = new Set([1, charges.length]);
          while (steps.size < Math.min(4, charges.length))
            steps.add(1 + Math.floor(random() * charges.length));
          for (const step of steps) {
            for (let charge = 1; charge <= at(charges, step - 1); charge++) {
              const once = await run({ refuses: (s, c) => s === step && c === charge });
              const label = `step ${String(step)}, charge ${String(charge)}`;
              if (once.refusedLate && once.ids === null) {
                expect(once.refusedSteps, label).toBe(1);
                continue;
              }
              expect(once.ids, label).toEqual(expected);
              if (once.refusedSteps === 0) continue;
              reach.reach(`taken again: ${kind}`);
              if (step > 1) reach.reach("taken again after other batches");
            }
            if (at(charges, step - 1) > 0) {
              const always = await run({ refuses: (s) => s >= step });
              if (always.ids === null) {
                expect(always.refusedSteps).toBe(always.refusedLate ? 1 : 2);
                if (!always.refusedLate) reach.reach("refused again");
              } else expect(always.ids).toEqual(expected);
            }
            const late = await run({ failsAfter: step });
            expect(late).toMatchObject({ ids: null, refusedSteps: 1 });
            if (step < charges.length) reach.reach("refused with rows left after some were taken");
          }
        }),
        { seed, numRuns: 10 },
      );
    },
  );
});
