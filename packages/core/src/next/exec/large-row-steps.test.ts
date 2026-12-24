/**
 * Joins, sorts and windows over rows that are large beside the memory they get.
 *
 * Law (memory/governor.ts rule 5, and the error reference's 53200): an operator that can hold one
 * row's step finishes, one row at a time if it must. It refuses only when a single row does not
 * fit. A row's step holds about four copies of it (its page, the page decoded, the output buffer
 * and that buffer's replacement), so a row, or a joined pair, here has at most `LARGEST` bytes of
 * text: a quarter of the shared progress lane. So every history gives the exact rows, no error of
 * any kind, and no byte left behind, however often the governor refuses growth.
 *
 * Limits: in-memory spill files, one operator per query; SQL and several queries at once are in
 * testing/spill-pressure-pglite.test.ts.
 */
import { afterAll, describe, expect, it } from "vitest";
import { createReach, LARGE_ROW_STEP_REACH } from "../../testing/reach.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import { Governor } from "../memory/governor.js";
import { MemorySpillService } from "../spill/memory-spill.js";
import type { PhysicalType } from "../types.js";
import {
  ArraySource,
  BIG,
  CollectSink,
  INT,
  NUM,
  TEXT,
  batchesOf,
  canonical,
  defined,
  oracleJoin,
  residualOf,
  type Row,
  type Value,
} from "./join-fixtures.js";
import { HashJoin, hashJoinMinimumBytes, type HashJoinSpec } from "./join.js";
import { drive } from "./pipeline.js";
import { SortOperator, sortMinimumBytes } from "./sort.js";
import type { SortColumn } from "./sort-keys.js";
import { Pool } from "./spill-pool.js";
import { WindowOperator, windowMinimumBytes, type WindowSpec } from "./window.js";

const reach = createReach("next large row steps", LARGE_ROW_STEP_REACH);
afterAll(() => reach.assertReached());

const LARGEST = 256 << 10;

/** Runs `body` while the governor refuses each growth with probability `refuse`. */
async function underPressure(refuse: () => boolean, body: () => Promise<void>): Promise<void> {
  const prototype = Governor.prototype as unknown as { grow: (...a: unknown[]) => boolean };
  const { grow } = prototype;
  // eslint-disable-next-line @typescript-eslint/unbound-method -- restored in finally
  const { close } = Pool.prototype;
  prototype.grow = function (this: unknown, ...args: unknown[]) {
    if (!refuse()) return grow.apply(this, args);
    reach.reach("growth refused");
    return false;
  };
  Pool.prototype.close = function (this: Pool) {
    if (this.loans > 0) reach.reach("a step borrowed the progress lane");
    close.call(this);
  };
  try {
    await body();
  } finally {
    prototype.grow = grow;
    Pool.prototype.close = close;
  }
}

/** A cap that leaves an operator its minimum and `slack` bytes beside the governor's reserve. */
const capFor = (minimum: number, slack: number) =>
  Math.max(minimum + slack + (1 << 20), Math.ceil(((minimum + slack) * 8) / 7));

for (const seed of seedsFor(
  "next-large-row-steps",
  [1, 5, 8, 31, 32, 0x1a26, 128, 223, 225, 436, 458, 3081],
))
  describe(`rows large beside their memory (seed ${String(seed)})`, () => {
    const setup = (salt: number) => {
      const random = mulberry32(seed * 7919 + salt);
      const under = (n: number) => Math.floor(random() * n);
      const pick = <T>(from: readonly T[]): T => from[under(from.length)] as T;
      const text = (width: number, letter: number): Value =>
        under(10) === 0
          ? null
          : String.fromCharCode(97 + (letter % 26)).repeat(
              1 + (random() < 0.5 ? width : under(width)),
            );
      const refusals = pick([0, 0.5, 1, 1]);
      return { random, under, pick, text, refuse: () => random() < refusals };
    };

    it("joins", async () => {
      for (let history = 0; history < 12; history++) {
        reach.beginHistory();
        const { random, under, pick, text, refuse } = setup(history * 2);
        const texts = pick([1, 3, 6, 10]);
        const width = pick(
          [900, 5000, 25_000, 60_000, 120_000].filter((w) => w * texts * 2 <= LARGEST),
        );
        const numbers = pick([0, 1, 10]);
        const integers = pick([0, 4, 20]);
        // Where decimals change representation: all rows, from some row on, or now and then.
        const every = pick([1, 7, 50]);
        const largest = pick([10n ** 60n, 10n ** 45n, 12_345_678_901_234_567_890n]);
        const decimal = (i: number) =>
          i % every === every - 1 ? BigInt(i) * largest : i % 5 === 0 ? 1n << 70n : BigInt(i);
        const types: PhysicalType[] = [
          INT,
          INT,
          ...Array.from({ length: texts }, () => TEXT),
          ...Array.from({ length: numbers }, () => NUM),
          ...Array.from({ length: integers }, () => BIG),
        ];
        const keys = pick([2, 40, 1000]);
        const most = Math.max(4, Math.floor(3e6 / (texts * width)));
        const side = (rows: number, shift: number): Row[] =>
          Array.from({ length: Math.min(rows, most) }, (_, i) => [
            i,
            under(9) === 0 ? null : under(keys) + (under(3) === 0 ? shift : 0),
            ...Array.from({ length: texts }, (_, c) => text(width, i + c)),
            ...Array.from({ length: numbers }, () => (under(13) === 0 ? null : decimal(i))),
            ...Array.from({ length: integers }, () =>
              under(17) === 0 ? null : i % 11 === 0 ? BigInt(i) << 49n : BigInt(i),
            ),
          ]);
        const build = side(pick([5, 60, 900]), keys);
        const kind = pick(["inner", "left", "right", "full", "full"] as const);
        const residual =
          under(4) === 0 ? (p: Row, b: Row) => (Number(p[0]) + Number(b[0])) % 3 !== 0 : undefined;
        // Few enough pairs to compare in a moment.
        let pairs = 0;
        const probe = side(pick([5, 60, 900]), 0).filter((row) => {
          pairs += build.filter((other) => other[1] === row[1]).length;
          return pairs * texts * width < 1.2e7;
        });
        const spec: HashJoinSpec = {
          kind,
          probeTypes: types,
          buildTypes: types,
          probeKeys: [1],
          buildKeys: [1],
          nullSafe: [false],
          residual: residual === undefined ? null : residualOf(types.length, residual),
          publishes: [],
        };
        const minimum = hashJoinMinimumBytes(spec);
        const governor = new Governor(
          capFor(minimum, pick([0, 0, 65_536, 300_000, 1_200_000, 5_000_000])),
        );
        const spill = new MemorySpillService();
        const grant = await governor.admit({
          label: "join",
          minimumBytes: minimum,
          spillable: true,
        });
        const join = new HashJoin(spec, { grant, spill, queryId: 1, direct: random() < 0.5 });
        const sink = new CollectSink(pick([0, 0, 2]));
        const batches = (rows: Row[]) =>
          new ArraySource(
            batchesOf(types, rows, {
              batchRows: pick([5, 64, 1300]),
              int64: pick(["safe", "int64"]),
            }),
          );
        await underPressure(refuse, async () => {
          await drive(batches(build), join.build);
          await drive(batches(probe), join.probe(sink));
          await join.closed;
        });
        grant.close();
        const what = `history ${String(history)} ${kind} ${String(texts)}x${String(width)} ${String(numbers)} numbers`;
        const expected = oracleJoin(
          {
            kind,
            probeKeys: [1],
            buildKeys: [1],
            nullSafe: [false],
            probeWidth: types.length,
            buildWidth: types.length,
            ...(residual === undefined ? {} : { residual }),
          },
          build,
          probe,
        );
        const rows = canonical(sink.rows);
        const wanted = canonical(expected);
        expect(rows.length, what).toBe(wanted.length);
        expect(
          rows.findIndex((row, i) => row !== wanted[i]),
          `first wrong row: ${what}`,
        ).toBe(-1);
        expect([governor.usedBytes, governor.loanedBytes, spill.bytesInUse], what).toEqual([
          0, 0, 0,
        ]);
        reach.reach("join");
        if (join.profile.spilledBytes > 0 && keys > 2)
          reach.reach("join of several spilled partitions");
        if (expected.some((row) => row[0] === null)) reach.reach("join padded its unmatched rows");
        if (numbers > 0 && build.length >= every && largest > 1n << 128n)
          reach.reach("join with wide decimals");
      }
    });

    it("sorts and windows", async () => {
      for (let history = 0; history < 16; history++) {
        reach.beginHistory();
        const { random, pick, text, refuse } = setup(history * 2 + 1);
        const what = pick(["sort", "top rows", "lag", "lag default"] as const);
        const texts = pick([2, 3, 4, 8]);
        const width = pick([5000, 20_000, 32_000, 80_000].filter((w) => w * texts <= LARGEST));
        const types: PhysicalType[] = [INT, INT, ...Array.from({ length: texts }, () => TEXT)];
        const partitions = pick([1, 3, 10]);
        const rows: Row[] = Array.from({ length: pick([4, 13, 13, 40, 90]) }, (_, i) => [
          i % partitions,
          i,
          ...Array.from({ length: texts }, (_, c) => text(width, i + c)),
        ]);
        const order: SortColumn = { column: 1, direction: "asc", nulls: "last", collation: null };
        const minimum = what === "sort" ? sortMinimumBytes(types) : windowMinimumBytes(types, 1);
        const governor = new Governor(
          capFor(minimum, pick([0, 65_536, 400_000, 1_500_000, 6_000_000])),
        );
        const spill = new MemorySpillService();
        const grant = await governor.admit({ label: what, minimumBytes: minimum, spillable: true });
        const sink = new CollectSink(pick([0, 0, 2]));
        const context = { grant, spill, queryId: 3 };
        const window = (spec: Partial<WindowSpec>): WindowSpec => ({
          types,
          partitionBy: [0],
          orderBy: [order],
          functions: [],
          ...spec,
        });
        const lag = { fn: "lag", arg: 2, frame: null, type: TEXT } as const;
        const operator =
          what === "sort"
            ? new SortOperator(
                { types, keys: [order], limit: null, offset: 0, withTies: false },
                context,
                sink,
              )
            : new WindowOperator(
                what === "top rows"
                  ? window({
                      functions: [{ fn: "row_number", arg: null, frame: null, type: BIG }],
                      topK: 3,
                    })
                  : window({
                      functions: [
                        what === "lag"
                          ? lag
                          : { ...lag, defaultValue: (batch) => defined(batch.columns[3]) },
                      ],
                    }),
                context,
                sink,
              );
        await underPressure(refuse, async () => {
          await drive(
            new ArraySource(
              batchesOf(types, rows, {
                batchRows: pick([3, 2048]),
                dictionary: random() < 0.2,
              }),
            ),
            operator,
          );
          await operator.closed;
        });
        grant.close();
        const label = `history ${String(history)} ${what} ${String(rows.length)} rows ${String(texts)}x${String(width)} ${String(partitions)} partitions`;
        const sorted =
          what === "sort"
            ? rows
            : [...rows].sort((a, b) => Number(a[0]) - Number(b[0]) || Number(a[1]) - Number(b[1]));
        const place = new Map<Value | undefined, number>();
        const expected = sorted.flatMap((row, i): Row[] => {
          if (what === "sort") return [row];
          const n = (place.get(row[0]) ?? 0) + 1;
          place.set(row[0], n);
          if (what === "top rows") return n <= 3 ? [[...row, BigInt(n)]] : [];
          const before = n > 1 ? sorted[i - 1]?.[2] : what === "lag" ? null : row[3];
          return [[...row, before ?? null]];
        });
        expect(sink.rows.length, label).toBe(expected.length);
        expect(
          sink.rows.findIndex((row, i) => row.some((value, c) => value !== expected[i]?.[c])),
          `first wrong row: ${label}`,
        ).toBe(-1);
        expect([governor.usedBytes, governor.loanedBytes, spill.bytesInUse], label).toEqual([
          0, 0, 0,
        ]);
        if (what === "sort") reach.reach("sort");
        else if (what === "top rows") reach.reach("top rows of a window");
        else if (what === "lag") reach.reach("window value of another row");
        else reach.reach("window default of another column");
      }
    });
  });
