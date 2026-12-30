/**
 * How often a spilled join reads its probe side again, over join kinds, row widths and key shapes.
 *
 * Law (exec/join.ts, `replayKeep`): a partition that does not split joins in chunks, and each chunk
 * of build rows replays the whole probe side. So a chunk holds what half of the join's room holds,
 * whatever the rows on either side are, and never one row while there is room for more: the passes
 * grow with the bytes of the build side, not with its rows. A replay whose step is at most half of
 * the pool's lasting room has that room, and does not borrow; the output buffers that earlier pages
 * grew are empty between pages and count as room (`yieldOutputs`). The rows are those of the
 * nested-loop oracle.
 *
 * Nor does it gather its probe rows again and again for the pairs of one chunk (`pairLimit`): an
 * output that has room for a few wide build rows leaves the other pairs for the next one, and of
 * the rows gathered for pairs at most half may be left out that way.
 *
 * Every growth of the join is refused, so it has its admitted minimum and one progress loan.
 *
 * Limits: passes and loans, not time. Rows of up to 3,000 bytes; a build row near the size of
 * the pool does load alone, which large-row-steps.test.ts covers.
 */
import fc from "fast-check";
import { afterAll, afterEach, beforeEach, expect, it, vi } from "vitest";
import { createReach, JOIN_REPLAY_PASS_REACH } from "../../testing/reach.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import { Governor } from "../memory/governor.js";
import { ColumnStore } from "./column-store.js";
import type { HashJoinKind, HashJoinSpec } from "./join.js";
import {
  canonical,
  INT,
  oracleJoin,
  residualOf,
  runJoin,
  TEXT,
  type Row,
} from "./join-fixtures.js";

vi.setConfig({ testTimeout: 120_000 });

const reach = createReach("join replay passes", JOIN_REPLAY_PASS_REACH);
afterAll(() => {
  reach.assertReached();
});

/** Rows gathered into a join's outputs, the stores with a byte target, and those taken out again. */
const gathered = { rows: 0, dropped: 0 };
beforeEach(() => {
  vi.spyOn(Governor.prototype, "grow").mockReturnValue(false);
  /* eslint-disable @typescript-eslint/unbound-method -- called with their own `this` below */
  const { append, appendFrom, release, truncate } = ColumnStore.prototype;
  /* eslint-enable @typescript-eslint/unbound-method */
  vi.spyOn(ColumnStore.prototype, "append").mockImplementation(function (
    this: ColumnStore,
    ...rows
  ) {
    const taken = append.apply(this, rows);
    if (this.targetBytes !== Infinity) gathered.rows += taken;
    return taken;
  });
  vi.spyOn(ColumnStore.prototype, "appendFrom").mockImplementation(function (
    this: ColumnStore,
    ...rows
  ) {
    const taken = appendFrom.apply(this, rows);
    if (this.targetBytes !== Infinity) gathered.rows += taken;
    return taken;
  });
  vi.spyOn(ColumnStore.prototype, "truncate").mockImplementation(function (
    this: ColumnStore,
    rows,
  ) {
    if (this.targetBytes !== Infinity) gathered.dropped += this.rows - rows;
    truncate.call(this, rows);
  });
  // A store that gives its buffers back empties itself of rows that were emitted.
  vi.spyOn(ColumnStore.prototype, "release").mockImplementation(function (
    this: ColumnStore,
    ...chunk
  ) {
    const { dropped } = gathered;
    release.apply(this, chunk);
    gathered.dropped = dropped;
  });
});
afterEach(() => {
  vi.restoreAllMocks();
});

const KINDS: readonly HashJoinKind[] = ["inner", "left", "right", "full", "semi", "anti", "mark"];
/** Text bytes per row; 0 is a side without text, whose join is admitted with less room. */
const WIDTHS = [0, 0, 20, 60, 100, 200, 300, 600, 900, 1500, 3000];

type Case = [
  kind: HashJoinKind,
  buildWidth: number,
  probeWidth: number,
  columns: number,
  keys: string,
  conditioned: boolean,
  history: number,
  compact: boolean,
];
/** The output buffers that one page grew left the next page no room: found by soak seeds. */
const PINNED: Case[] = [
  ["mark", 900, 200, 3, "few keys", true, -1733064728, false],
  ["right", 200, 600, 5, "few keys", false, 479179598, false],
];

/**
 * The most text the pairs of a semi, anti or mark join with a residual may have together. Those
 * joins emit no pair, but gather each one for the residual; the passes do not depend on how many.
 */
const GATHERED_BYTES = 3e8;

async function check(
  [kind, buildWidth, probeWidth, columns, keys, conditioned, history, compact]: Case,
  gatheredBytes = GATHERED_BYTES,
): Promise<void> {
  reach.beginHistory();
  const random = mulberry32(history);
  const under = (n: number) => Math.floor(random() * n);
  // Pairs of one key are many, so those joins are small or have few rows on one side.
  const hot = keys !== "spread";
  const buildRows = Math.min(1500 + under(3000), Math.floor(6e6 / (buildWidth + 1)));
  const wide = !["semi", "anti", "mark"].includes(kind);
  const pairBytes = buildRows * (buildWidth + probeWidth + 100);
  // A pair's text is gathered to be emitted, or for the residual to see.
  const most = wide ? 6e7 : conditioned ? gatheredBytes : Infinity;
  const probeRows = !hot
    ? 1500 + under(1500)
    : Math.min(60 + under(100), Math.max(3, Math.floor(most / pairBytes)));
  const domain = keys === "one key" ? 1 : keys === "few keys" ? 5 : buildRows * 2;
  // A side's text is one column, or as many bytes over several of them.
  const buildTexts = buildWidth === 0 ? 0 : 1;
  const probeTexts = probeWidth === 0 ? 0 : columns;
  const rows = (count: number, width: number, texts: number, side: string): Row[] =>
    Array.from({ length: count }, (_, i) => [
      random() < 0.02 ? null : under(domain),
      i,
      ...Array.from({ length: texts }, () => side.repeat(Math.ceil(width / texts) - under(3))),
    ]);
  const build = rows(buildRows, buildWidth, buildTexts, "b");
  const probe = rows(probeRows, probeWidth, probeTexts, "p");
  const residual = (p: Row, b: Row) => (Number(p[1]) + Number(b[1])) % 3 === 0;
  const spec: HashJoinSpec = {
    kind,
    probeTypes: [INT, INT, ...Array.from({ length: probeTexts }, () => TEXT)],
    buildTypes: [INT, INT, ...Array.from({ length: buildTexts }, () => TEXT)],
    probeKeys: [0],
    buildKeys: [0],
    nullSafe: [false],
    residual: conditioned ? residualOf(2 + probeTexts, residual, [1, 3 + probeTexts]) : null,
    publishes: [],
    compact,
  };
  gathered.rows = gathered.dropped = 0;
  // A spy keeps the arguments of every call: here, all the rows of the joins before.
  vi.clearAllMocks();
  const { rows: got, join, governor } = await runJoin(spec, build, probe);
  const name = `${kind} of ${String(buildRows)}x${String(buildWidth)} and ${String(probeRows)}x${String(probeWidth)} bytes in ${String(probeTexts)} columns, ${keys}${conditioned ? ", conditioned" : ""}${compact ? ", compact" : ""}`;
  expect(canonical(got), name).toEqual(
    canonical(
      oracleJoin(
        {
          kind,
          probeKeys: [0],
          buildKeys: [0],
          nullSafe: [false],
          probeWidth: 2 + probeTexts,
          buildWidth: 2 + buildTexts,
          ...(conditioned ? { residual } : {}),
        },
        build,
        probe,
      ),
    ),
  );
  expect(governor.usedBytes).toBe(0);
  expect(governor.loanedBytes).toBe(0);
  const {
    chunkPasses,
    spilledBytes,
    maxLevel,
    shortReplays = 0,
    replayLoans = 0,
    swappedPartitions = 0,
  } = join.profile;
  // Half of the least room a join is admitted with holds more than 64 KiB of build rows, and with
  // compact buffers more than 24 KiB.
  const buildBytes = buildRows * (buildWidth + 16);
  expect(chunkPasses, `replays: ${name}`).toBeLessThanOrEqual(
    16 + Math.ceil(buildBytes / ((compact ? 24 : 64) * 1024)),
  );
  expect(gathered.dropped, `gathered again: ${name}`).toBeLessThanOrEqual(
    gathered.rows - gathered.dropped,
  );
  // The room for a replay's step stays free beside the rows when it is at most half of the
  // pool's lasting room. If that holds for every store of the join, no replay borrows: a
  // loan is the one step that all queries share.
  if (shortReplays === 0) expect(replayLoans, `loans: ${name}`).toBe(0);
  if (spilledBytes === 0) return;
  reach.reach(`${kind} spilled`);
  if (chunkPasses > 16) reach.reach("more chunks than partitions");
  if (shortReplays === 0 && replayLoans === 0 && chunkPasses + swappedPartitions > 0)
    reach.reach("a replay found its step's room");
  if (replayLoans > 0) reach.reach("a replay borrowed for its step");
  if ((maxLevel ?? 0) > 1) reach.reach("a partition split again");
  if (buildTexts === 0 && probeTexts > 0) reach.reach("text on the probe side only");
  if (hot && chunkPasses > 0) reach.reach("rows of one key in chunks");
  if (compact && chunkPasses > 16) reach.reach("compact buffers in chunks");
  if (gathered.dropped > 0) reach.reach("an output left pairs for the next one");
}

it.each(PINNED)(
  "leaves the next page the room of its step (%s, %i and %i bytes)",
  async (...pinned) => {
    await check(pinned, Infinity);
  },
);

it.each(seedsFor("next-join-replay-passes", [0x7a51, 0x7a52, 0x7a53]))(
  "a spilled join replays its probe side per chunk, not per build row (seed %i)",
  async (seed) => {
    await fc.assert(
      fc.asyncProperty(
        fc.constantFrom(...KINDS),
        fc.constantFrom(...WIDTHS),
        fc.constantFrom(...WIDTHS),
        fc.integer({ min: 1, max: 6 }),
        fc.constantFrom("spread", "one key", "few keys"),
        fc.boolean(),
        fc.integer(),
        fc.boolean(),
        (...drawn) => check(drawn),
      ),
      { seed, numRuns: 60, endOnFailure: true },
    );
  },
);
