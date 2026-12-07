/**
 * A NULL scalar is shared per physical type, and lives no longer than what uses it: a type that is
 * its kind alone is shared for the module's life (a fixed, small set); a parameterized type's
 * scalar lives with its type object (#70 round 11 review, P2: a global map keyed by the whole
 * type kept one scalar per VARCHAR length after the databases using them closed).
 */
// eslint-disable-next-line no-restricted-imports -- Test-only GC access for the lifetime check.
import { setFlagsFromString } from "node:v8";
// eslint-disable-next-line no-restricted-imports -- Test-only GC access for the lifetime check.
import { runInNewContext } from "node:vm";
import { expect, it } from "vitest";
import type { ColumnDef } from "../access/catalog.js";
import type { FlatVector } from "../vector/vector.js";
import { missingScalar } from "./missing-value.js";

setFlagsFromString("--expose-gc");
const gc = runInNewContext("gc") as () => void;

const column = (type: ColumnDef["type"]): ColumnDef => ({
  id: 1,
  name: "c",
  type,
  declared: { name: "text" } as never,
  nullable: true,
  defaultSql: null,
  generatedSql: null,
  identitySequence: null,
  missing: null,
});

it("a type that is its kind alone shares one NULL scalar across columns", () => {
  const first = missingScalar(column({ kind: "text" }));
  expect(missingScalar(column({ kind: "text" })), "another column of the same kind").toBe(first);
  expect(first.validity?.[0], "null").toBe(0);
});

it("a parameterized type's NULL scalar lives with its type object", async () => {
  const refs: Array<WeakRef<FlatVector>> = [];
  const make = (): void => {
    for (let length = 1; length <= 64; length++) {
      const type = { kind: "text", maxLength: length } as ColumnDef["type"];
      const scalar = missingScalar(column(type));
      // Columns sharing the type object share the scalar (a projection of one column).
      expect(missingScalar(column(type))).toBe(scalar);
      expect(scalar.type).toBe(type);
      refs.push(new WeakRef(scalar));
    }
  };
  make();
  for (let i = 0; i < 12; i++) {
    await new Promise((resolve) => setImmediate(resolve));
    gc();
  }
  expect(refs.filter((ref) => ref.deref() !== undefined).length, "scalars kept").toBe(0);
});

it("integer columns of one width share a NULL scalar, whatever their type objects", () => {
  // #70 round 12 review, P2: recovered INT columns each had their own `{ kind, bits }` object, so
  // an index build over 1,024 unused INT columns made one scalar per column (596,624 B).
  const first = missingScalar(column({ kind: "int32", bits: 32 }));
  const again = missingScalar(column({ kind: "int32", bits: 32 }));
  expect(again, "another INT column's type object").toBe(first);
  const narrow = missingScalar(column({ kind: "int32", bits: 16 }));
  expect(narrow, "a narrower integer").not.toBe(first);
});
