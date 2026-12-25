/**
 * `<` over enums reads ranks from a dictionary's entries, which it keeps between batches. Law: the
 * contract of `DictionaryVector.dictionaryId` (vector/vector.ts): entries may be appended under the
 * same id, another id may hold other entries, and an entry may be NULL.
 */
import { expect, it } from "vitest";
import { mulberry32, seedsFor } from "../../../testing/seeds.js";
import type { PhysicalType } from "../../types.js";
import type { DictionaryVector } from "../../vector/vector.js";
import {
  batchOf,
  cmp,
  col,
  compileFor,
  constant,
  dictionary,
  texts,
  valueAt,
} from "./test-support.js";

const LABELS = ["sad", "ok", "happy", "0", "zz"];
const MOOD: PhysicalType = { kind: "enum", name: "mood", labels: LABELS };

for (const seed of seedsFor("enum-ranks", [1, 2, 3]))
  it(`dictionaries that change and grow, seed ${String(seed)}`, () => {
    const random = mulberry32(seed),
      int = (n: number) => Math.floor(random() * n),
      entry = () => (int(8) === 0 ? null : (LABELS[int(LABELS.length)] ?? null)),
      rank = (label: string | null) => (label === null ? null : LABELS.indexOf(label));
    const compiled = compileFor(cmp("<", col(0, MOOD), col(1, MOOD)), [MOOD, MOOD]);
    let entries = [entry()],
      id = -1;
    for (let batch = 0; batch < 60; batch++) {
      const fresh = int(3) === 0;
      entries = fresh ? [entry(), entry()] : [...entries, ...(int(2) === 0 ? [entry()] : [])];
      const codes = Array.from({ length: 40 }, () => (int(9) === 0 ? null : int(entries.length)));
      const left = dictionary(texts(entries, MOOD), codes) as DictionaryVector;
      if (fresh || id < 0) id = left.dictionaryId;
      const right = entry();
      const result = compiled.evaluate(
        batchOf([{ ...left, dictionaryId: id }, constant(texts([right], MOOD), codes.length)]),
        null,
      );
      codes.forEach((code, row) => {
        const a = rank(code === null ? null : (entries[code] ?? null)),
          b = rank(right);
        expect(valueAt(result, row)).toBe(a === null || b === null ? null : a < b);
      });
    }
  });
