import { describe, expect, it } from "vitest";
import { allocateValidity, setValid } from "../vector/validity.js";
import { VarlenBuilder } from "../vector/varlen.js";
import { allocateFlat, newDictionaryId, type FlatVector } from "../vector/vector.js";
import { oracleRows } from "./differential-adapter.js";

function int32Vector(values: number[]): FlatVector {
  const vector = allocateFlat({ kind: "int32", bits: 32 }, values.length);
  if (vector.data.layout === "i32") vector.data.values.set(values);
  vector.length = values.length;
  return vector;
}

function textVector(values: string[]): FlatVector {
  const builder = new VarlenBuilder(values.length, {
    allocate: () => true,
    free: () => undefined,
  });
  for (const value of values) builder.appendString(value);
  return {
    form: "flat",
    type: { kind: "text" },
    length: values.length,
    validity: null,
    data: builder.data(),
  };
}

describe("next-core differential adapter", () => {
  it("reads dictionary, constant and selected vectors", () => {
    const dictionary = textVector(["red", "green"]);
    const validity = allocateValidity(3);
    for (let i = 0; i < 3; i++) setValid(validity, i, true);
    setValid(validity, 1, false);
    const codes = new Int32Array([1, 0, 0]);
    const constant = int32Vector([7]);
    const rows = oracleRows({
      columns: [
        { name: "c", type: { kind: "text" }, nullable: true },
        { name: "k", type: { kind: "int32", bits: 32 }, nullable: false },
      ],
      batches: [
        {
          length: 3,
          selection: { rows: new Uint16Array([0, 1]), count: 2 },
          columns: [
            {
              form: "dictionary",
              type: { kind: "text" },
              length: 3,
              codes,
              validity,
              dictionary,
              dictionaryId: newDictionaryId(),
            },
            { form: "constant", type: { kind: "int32", bits: 32 }, length: 3, value: constant },
          ],
        },
      ],
    });
    expect(rows).toEqual([
      { c: "green", k: 7 },
      { c: null, k: 7 },
    ]);
  });
});
