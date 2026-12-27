/**
 * Law: contract comment of live/equal.ts: two results are the same when their columns are and
 * their rows hold the same values, however the frames encode them. The oracle is the decoded rows.
 */
import fc from "fast-check";
import { afterAll, expect, it } from "vitest";
import { createReach } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import { decodeResult } from "../owner/result.js";
import { sameLiveValue } from "../live/rows.js";
import { LiveRowComparer, sameLiveResult } from "../live/equal.js";
import {
  ENCODINGS,
  SUMMARY,
  TYPES,
  encodeRows,
  encodedColumn,
  type Cell,
  type Draw,
} from "./live-encoded-rows.test.fixture.js";

const reach = createReach("live result equality", [
  ...Object.keys(TYPES),
  ...ENCODINGS,
  "same rows, other bytes",
  "one value changed",
]);
afterAll(() => reach.assertReached());

const encode = (names: readonly string[], rows: ReadonlyArray<readonly Cell[]>, draw: Draw) =>
  encodeRows(
    names.map((name, at) => encodedColumn(`c${String(at)}`, name)),
    rows,
    draw,
    (state) => reach.reach(state),
  );

for (const seed of seedsFor("next-live-equal", [0x5a3e01, 0x5a3e02]))
  it(`says what the decoded rows say (seed ${String(seed)})`, () => {
    fc.assert(
      fc.property(
        fc.array(fc.constantFrom(...Object.keys(TYPES)), { minLength: 1, maxLength: 4 }),
        fc.array(fc.array(fc.option(fc.nat(3)), { minLength: 4, maxLength: 4 }), { maxLength: 40 }),
        fc.option(fc.tuple(fc.nat(), fc.nat(), fc.option(fc.nat(3)))),
        fc.infiniteStream(fc.nat()),
        (types, rows, change, stream) => {
          reach.beginHistory();
          const draw: Draw = (n) => {
            const next = stream.next();
            return next.done === true ? 0 : next.value % n;
          };
          const other = rows.map((row) => [...row]);
          const row = change === null ? undefined : other[change[0] % Math.max(1, other.length)];
          if (row !== undefined && change !== null) row[change[1] % types.length] = change[2];
          const a = encode(types, rows, draw),
            b = encode(types, other, draw);
          const decoded = [a, b].map((input) =>
            decodeResult({ ...input, summary: { ...SUMMARY, rowCount: rows.length } }).rows(),
          );
          const same = sameLiveValue(decoded[0], decoded[1]);
          expect(sameLiveResult(a, b)).toBe(same);
          // Single rows in any order, as rows that moved are compared.
          const cells = new LiveRowComparer(a, b);
          const columns = types.map((_, at) => at);
          for (let i = 0; i < Math.min(rows.length, 8); i++) {
            const left = draw(rows.length),
              right = draw(rows.length);
            expect(cells.sameRow(columns, left, right)).toBe(
              sameLiveValue(decoded[0]?.[left], decoded[1]?.[right]),
            );
          }
          for (const type of types) reach.reach(type);
          if (!same) reach.reach("one value changed");
          else if (!sameLiveValue(a.frames, b.frames)) reach.reach("same rows, other bytes");
        },
      ),
      { seed, numRuns: 400 },
    );
  });

it("tells apart columns with another name or type", () => {
  reach.beginHistory();
  const draw: Draw = () => 0;
  const one = encode(["int32"], [], draw);
  expect(sameLiveResult(one, encode(["int32"], [], draw))).toBe(true);
  expect(sameLiveResult(one, encode(["text"], [], draw))).toBe(false);
});
