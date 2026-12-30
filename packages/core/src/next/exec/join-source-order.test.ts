/**
 * The order in which a join with `oldestFirst` meets the rows that match one row, spilled or not.
 *
 * Law (changelog, "`UPDATE ... FROM` with several matches", and the contract of `oldestFirst`): a
 * target row takes the first source row read. The target may be either side of the join, so a row
 * of either side meets its matches of the other in the order those were read.
 *
 * Generated: keys of one spilled partition, so that it splits again; a key's rows side by side or
 * far apart; narrow rows with wide ones between them, whose pages go on whole while narrow rows
 * still wait to be written; text on either side; growth refused from the start or later.
 *
 * Limits: inner joins on one integer key, as `UPDATE ... FROM` makes. memory-pressure-pglite.test.ts
 * has the statement itself.
 */
import fc from "fast-check";
import { afterAll, afterEach, expect, it, vi } from "vitest";
import { createReach, JOIN_SOURCE_ORDER_REACH } from "../../testing/reach.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import { Governor } from "../memory/governor.js";
import { INT, runJoin, TEXT, type Row } from "./join-fixtures.js";
import { fmix32, HASH_SEED, levelHash } from "./join-keys.js";

vi.setConfig({ testTimeout: 120_000 });

const reach = createReach("join source order", JOIN_SOURCE_ORDER_REACH);
afterAll(() => {
  reach.assertReached();
});
afterEach(() => {
  vi.restoreAllMocks();
});

/** Integer keys of the first of the 16 partitions, and one in ten of another: it does split. */
const KEYS: number[] = [];
for (let k = 1; KEYS.length < 20_000; k++)
  if (levelHash(fmix32((k ^ HASH_SEED) >>> 0), 0) >>> 28 === (KEYS.length % 10 === 9 ? 1 : 0))
    KEYS.push(k);

it.each(seedsFor("next-join-source-order", [0x0d1, 0x0d2, 0x0d3]))(
  "a row meets its matches in the order they were read (seed %i)",
  async (seed) => {
    // eslint-disable-next-line @typescript-eslint/unbound-method -- the wrapper preserves the receiver
    const { grow } = Governor.prototype;
    let growths = 0;
    vi.spyOn(Governor.prototype, "grow").mockImplementation(function (this: Governor, ...args) {
      return growths-- > 0 && grow.apply(this, args);
    });
    await fc.assert(
      fc.asyncProperty(
        fc.constantFrom(300, 3000, 9000),
        fc.constantFrom(300, 3000, 9000),
        fc.constantFrom("beside", "apart", "random", "one"),
        fc.constantFrom<"build" | "probe">("build", "probe"),
        fc.constantFrom(0, 0, 3),
        fc.integer(),
        fc.boolean(),
        async (buildRows, probeRows, repeats, wideSide, granted, history, compact) => {
          reach.beginHistory();
          const random = mulberry32(history);
          const under = (n: number) => Math.floor(random() * n);
          // Each key has about two rows on the larger side. With "one", all rows of the wide side
          // have one key, whose partition does not split, and three rows of the other side.
          const keys = Math.max(buildRows, probeRows) >> 1;
          const wide = [2000, 20_000, 70_000][under(3)] ?? 2000;
          const wideEvery = Math.ceil(
            (wide * (wideSide === "build" ? buildRows : probeRows)) / 5e6,
          );
          // Build rows of 0, 8 or 300 bytes of text: how much room the join has, and how soon it splits.
          const buildText = [0, 8, 300][under(3)] ?? 0;
          const text = { build: buildText > 0 || wideSide === "build", probe: true };
          const rows = (count: number, side: "build" | "probe"): Row[] =>
            Array.from({ length: count }, (_, i) => {
              const k =
                repeats === "one"
                  ? side === wideSide
                    ? 0
                    : i % Math.ceil(count / 3)
                  : repeats === "beside"
                    ? (i >> 1) % keys
                    : repeats === "apart"
                      ? i % keys
                      : under(keys);
              const bytes =
                side === wideSide && under(wideEvery) === 0
                  ? wide - under(100)
                  : side === "build"
                    ? buildText
                    : 8;
              return [KEYS[k] ?? 0, i, ...(text[side] ? ["x".repeat(bytes)] : [])];
            });
          const build = rows(buildRows, "build");
          const probe = rows(probeRows, "probe");
          growths = granted;
          const { rows: got, join } = await runJoin(
            {
              kind: "inner",
              oldestFirst: true,
              probeTypes: [INT, INT, TEXT],
              buildTypes: [INT, INT, ...(text.build ? [TEXT] : [])],
              probeKeys: [0],
              buildKeys: [0],
              nullSafe: [false],
              residual: null,
              publishes: [],
              compact,
            },
            build,
            probe,
          );
          const name = `${String(buildRows)} build, ${String(probeRows)} probe rows, ${repeats}, ${String(wide)}-byte ${wideSide} rows every ${String(wideEvery)}, ${String(buildText)}-byte build rows${compact ? ", compact" : ""}`;
          const matches = new Map<unknown, number>();
          for (const [key] of build) matches.set(key, (matches.get(key) ?? 0) + 1);
          expect(got.length, name).toBe(
            probe.reduce((sum, [key]) => sum + (matches.get(key) ?? 0), 0),
          );
          // Output rows are the probe row's three columns, then the build row's.
          for (const [own, other] of [
            [1, 4],
            [4, 1],
          ] as const) {
            const last = new Map<unknown, number>();
            for (const row of got) {
              const at = Number(row[other]);
              const before = last.get(row[own]) ?? -1;
              if (at <= before)
                throw new Error(
                  `${own === 1 ? "Probe" : "Build"} row ${String(row[own])} met row ${String(at)} after ${String(before)}: ${name}`,
                );
              last.set(row[own], at);
            }
          }
          const { spilledBytes, maxLevel, forwardedPages, chunkPasses } = join.profile;
          if (spilledBytes === 0) return;
          if (compact) reach.reach("compact buffers spilled");
          reach.reach(`wide rows of the ${wideSide} side spilled`);
          if ((maxLevel ?? 0) > 1) reach.reach("a partition split again");
          if (forwardedPages > 0)
            reach.reach(`pages of the ${wideSide} side with wide rows went on whole`);
          if (chunkPasses > 0) reach.reach("joined in chunks");
        },
      ),
      { seed, numRuns: 40, endOnFailure: true },
    );
  },
);
