import fc from "fast-check";
import { expect, it } from "vitest";
import { createReach, RESULT_PACK_INT64_REACH } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import type { FlatVector, Vector, VectorData } from "../vector/vector.js";
import { materializePackedFrame, planPackedFrame, resolvePackColumns } from "./result-pack.js";

type Kind = "BIGINT" | "INTERVAL" | "NUMERIC";

function flatVector(kind: Kind, slots: ReadonlyArray<bigint | null>, leftover: bigint): FlatVector {
  const length = slots.length;
  const validity = new Uint32Array((length + 31) >>> 5);
  slots.forEach((value, i) => {
    if (value !== null) validity[i >>> 5] = (validity[i >>> 5] ?? 0) | (1 << (i & 31));
  });
  const values = {
    repr: "int64",
    values: BigInt64Array.from(slots, (value) => value ?? leftover),
  } as const;
  const zeros = () => new Int32Array(length);
  const base = { form: "flat", length, validity } as const;
  if (kind === "BIGINT")
    return { ...base, type: { kind: "int64" }, data: { layout: "int64", values } };
  if (kind === "INTERVAL")
    return {
      ...base,
      type: { kind: "interval" },
      data: { layout: "interval", months: zeros(), days: zeros(), micros: values },
    };
  return {
    ...base,
    type: { kind: "decimal", precision: null, scale: 2 },
    data: { layout: "decimal", scale: 2, scales: null, coefficients: values, specials: null },
  };
}

function words(data: VectorData) {
  if (data.layout === "int64") return data.values;
  if (data.layout === "interval") return data.micros;
  if (data.layout === "decimal" && "values" in data.coefficients) return data.coefficients;
  throw new Error(`Unexpected layout ${data.layout}`);
}

/**
 * Law: docs/sql "Dates in column views": a view holds numbers, or bigints when a value needs them.
 * Which of the two the executor computed the values in must not show. A NULL row has no value, so
 * what its slot holds counts for nothing.
 */
it.each(seedsFor("result-pack-int64", [51701, 51702]))(
  "packs 64-bit values as numbers unless a value needs a bigint, seed %i",
  (seed) => {
    const reach = createReach("result pack int64", RESULT_PACK_INT64_REACH);
    const safe = fc.bigInt({ min: -9007199254740991n, max: 9007199254740991n });
    const unsafe = fc.oneof(
      fc.constantFrom(9007199254740992n, -9007199254740992n, 2n ** 63n - 1n, -(2n ** 63n)),
      fc.bigInt({ min: 9007199254740992n, max: 2n ** 63n - 1n }),
    );
    fc.assert(
      fc.property(
        fc.constantFrom<Kind>("BIGINT", "INTERVAL", "NUMERIC"),
        fc.constantFrom("flat", "constant", "dictionary"),
        fc.array(fc.option(safe, { freq: 4 }), { minLength: 1, maxLength: 70 }),
        fc.option(unsafe),
        fc.oneof(safe, unsafe),
        fc.boolean(),
        fc.nat(),
        fc.nat(),
        (kind, form, slots, large, leftover, sparse, from, pick) => {
          reach.beginHistory();
          if (large !== null) slots[pick % slots.length] = large;
          let vector: Vector;
          let logical: Array<bigint | null>;
          if (form === "flat") {
            vector = flatVector(kind, slots, leftover);
            logical = slots;
          } else if (form === "constant") {
            const value = flatVector(kind, slots.slice(0, 1), leftover);
            vector = { form, type: value.type, length: slots.length, value };
            logical = slots.map(() => slots[0] ?? null);
          } else {
            // A valid code never names a NULL entry: the rows say which are NULL.
            const dictionary = {
              ...flatVector(
                kind,
                slots.map((value) => value ?? leftover),
                leftover,
              ),
              validity: null,
            };
            const codes = Int32Array.from(slots, (_, i) => slots.length - 1 - i);
            logical = Array.from(codes, (code) => slots[code] ?? null);
            const { validity } = flatVector(kind, logical, leftover);
            vector = {
              form,
              dictionaryId: 1,
              type: dictionary.type,
              length: slots.length,
              codes,
              dictionary,
              validity,
            };
          }
          const selection = sparse
            ? Uint16Array.from(logical.map((_, i) => i).filter((i) => i % 3 !== pick % 3))
            : null;
          const rows = selection === null ? logical : Array.from(selection, (i) => logical[i]);
          if (rows.length === 0) return;
          const at = from % rows.length;
          const expected = rows.slice(at).map((value) => value ?? null);
          const columns = resolvePackColumns([vector]);
          if (columns === null) throw new Error("64-bit columns always pack");
          const plan = planPackedFrame(columns, selection, at, expected.length, 1 << 20);
          expect(plan.rows).toBe(expected.length);
          const flat = materializePackedFrame(plan, selection, at)[0];
          if (flat === undefined) throw new Error("Missing column");
          const packed = words(flat.data);
          const needsBigint = expected.some(
            (value) => value !== null && !Number.isSafeInteger(Number(value)),
          );
          expect(packed.repr).toBe(needsBigint ? "int64" : "safe");
          expected.forEach((value, i) => {
            const valid =
              flat.validity === null || (((flat.validity[i >>> 5] ?? 0) >>> (i & 31)) & 1) !== 0;
            expect(valid).toBe(value !== null);
            if (value !== null) expect(BigInt(packed.values[i] ?? 0)).toBe(value);
          });
          reach.reach(kind);
          reach.reach(form);
          if (sparse) reach.reach("sparse");
          if (at > 0) reach.reach("part of a batch");
          reach.reach(needsBigint ? "a value needs a bigint" : "all numbers");
          if (!needsBigint && expected.includes(null) && !Number.isSafeInteger(Number(leftover)))
            reach.reach("only a NULL row's leftover needs a bigint");
        },
      ),
      { seed, numRuns: 600, endOnFailure: true },
    );
    reach.assertReached();
  },
);
