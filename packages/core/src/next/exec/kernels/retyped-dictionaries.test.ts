/**
 * What `retyped` shows an operator for a dictionary column that is cast in every batch.
 *
 * Law (vector/vector.ts, `DictionaryVector`): a `dictionaryId` names an entry prefix that never
 * changes; "entries may be appended under the same ID; changing an existing entry needs a new ID".
 * Operators keep hashes, ranks and codes by the dictionary's object or its id, so for an unchanged
 * source a cast must show the same object and id every time (or they start over in each batch), and
 * the views of two types must have neither in common (an enum and its text are ordered
 * differently).
 *
 * Generated: batches of several dictionaries in any order, cast to several types; entries appended
 * in place or in a new object under the same id; entries replaced under a new id, in a new object or
 * in the old one.
 *
 * Limits: the vectors only. How fast the operators are is measured, not tested.
 */
import { expect, it } from "vitest";
import { createReach, RETYPED_REACH } from "../../../testing/reach.js";
import { mulberry32, seedsFor } from "../../../testing/seeds.js";
import { samePhysicalType, type PhysicalType } from "../../types.js";
import { decodeUtf8 } from "../../vector/varlen.js";
import { newDictionaryId, type DictionaryVector, type FlatVector } from "../../vector/vector.js";
import { texts } from "./test-support.js";
import { retyped } from "./vectors.js";

const reach = createReach("next-retyped-dictionaries", RETYPED_REACH);
const LABELS = Array.from({ length: 200 }, (_, k) => `l${String(k)}`);
const mood = (name: string): PhysicalType => ({ kind: "enum", name, labels: [...LABELS] });
/** New type objects each time, as each statement plans its own. */
const TYPES: ReadonlyArray<() => PhysicalType> = [
  () => ({ kind: "text" }),
  () => ({ kind: "text", maxLength: 9 }),
  () => mood("mood"),
  () => mood("other"),
];

const read = ({ data, length }: FlatVector): string[] => {
  if (data.layout !== "varlen") throw new TypeError("Expected text");
  return Array.from({ length }, (_, k) => decodeUtf8(data, k));
};

for (const seed of seedsFor("next-retyped-dictionaries", [1, 2, 3]))
  it(`seed ${String(seed)}`, () => {
    reach.beginHistory();
    const random = mulberry32(seed),
      int = (n: number) => Math.floor(random() * n);
    let named = 0;
    const entries = (count: number) =>
      Array.from({ length: count }, () => LABELS[named++ % LABELS.length] ?? "");
    interface Source {
      readonly type: PhysicalType;
      labels: string[];
      /** Written behind the entries, and not yet among them. */
      reserve: string[];
      dictionary: FlatVector;
      id: number;
      /** By the type it was cast to: what the last cast showed. */
      shown: Map<number, DictionaryVector>;
    }
    const sources: Source[] = Array.from({ length: 4 }, (_, k) => {
      const type = (TYPES[k] ?? TYPES[0])?.() ?? { kind: "text" },
        labels = entries(1 + int(5)),
        reserve = entries(2);
      return {
        type,
        labels,
        reserve,
        dictionary: { ...texts([...labels, ...reserve], type), length: labels.length },
        id: newDictionaryId(),
        shown: new Map<number, DictionaryVector>(),
      };
    });
    const owners = new Map<number, string>();
    for (let step = 0; step < 400; step++) {
      const source = sources[int(sources.length)];
      if (source === undefined) throw new Error("no source");
      switch (int(12)) {
        case 0:
        case 1: {
          const ready = source.reserve.shift();
          if (ready !== undefined) {
            reach.reach("entries added in place");
            source.labels = [...source.labels, ready];
            source.dictionary.length++;
          } else {
            reach.reach("entries added in a new object");
            source.labels = [...source.labels, ...entries(1 + int(3))];
            source.dictionary = texts(source.labels, source.type);
          }
          for (const [to, vector] of source.shown)
            source.shown.set(to, { ...vector, dictionary: texts([]) });
          break;
        }
        case 2:
          reach.reach("entries replaced");
          source.labels = entries(1 + int(5));
          source.reserve = entries(int(3));
          {
            const next = {
              ...texts([...source.labels, ...source.reserve], source.type),
              length: source.labels.length,
            };
            if (int(2) === 0) {
              reach.reach("an object used again for other entries");
              Object.assign(source.dictionary, next);
            } else source.dictionary = next;
          }
          source.id = newDictionaryId();
          source.shown.clear();
          break;
        default: {
          const to = int(TYPES.length),
            type = TYPES[to]?.() ?? { kind: "text" };
          const vector: DictionaryVector = {
            form: "dictionary",
            type: source.type,
            length: 1,
            codes: Int32Array.of(int(source.labels.length)),
            validity: null,
            dictionary: source.dictionary,
            dictionaryId: source.id,
          };
          const cast = retyped(vector, type) as DictionaryVector;
          if (samePhysicalType(type, source.type)) {
            reach.reach("a cast that changes nothing");
            expect(cast).toBe(vector);
            break;
          }
          expect(cast.codes).toBe(vector.codes);
          expect(cast.type).toEqual(type);
          expect(cast.dictionary.type).toEqual(type);
          expect(read(cast.dictionary)).toEqual(source.labels);
          // One id, one dictionary and one type.
          const owner = `${String(source.id)} as ${String(to)}`;
          expect(owners.get(cast.dictionaryId) ?? owner).toBe(owner);
          owners.set(cast.dictionaryId, owner);
          expect(sources.some(({ id }) => id === cast.dictionaryId)).toBe(false);
          const before = source.shown.get(to);
          if (before?.dictionary.length === cast.dictionary.length) {
            reach.reach("the same dictionary again");
            expect(cast.dictionary).toBe(before.dictionary);
            expect(cast.dictionaryId).toBe(before.dictionaryId);
          }
          source.shown.set(to, cast);
        }
      }
    }
  });

it("reaches every state", () => {
  reach.assertReached();
});
