/** Frozen backfill belongs to the catalog; a SQL NULL needs only one bounded scalar slot. */
import type { ColumnDef } from "../access/catalog.js";
import { allocateData, type ConstantVector, type FlatVector } from "../vector/vector.js";
/**
 * One NULL scalar per physical type, shared: every reader only reads it, and the type is all it
 * holds (#70 round 10 review: an index build's read made a scalar, its validity and its data for
 * every unused column of every chunk it returned, 645,736 B for 1,024 columns; one per column
 * would still have made one per column).
 *
 * Only a type that is its kind alone, or an integer by its width, is shared for the module's life:
 * a fixed, small set. A parameterized type (a VARCHAR length, a decimal's precision, an enum's
 * labels) has its scalar held by the type object, which lives with the catalog that uses it (#70
 * round 11 review, P2: a global map keyed by the whole type kept one scalar per distinct VARCHAR
 * length after every database that used them closed, 15 MB for 16,384 lengths).
 */
const kindScalars = new Map<string, FlatVector>();
const typeScalars = new WeakMap<ColumnDef["type"], FlatVector>();

export function missingScalar(column: ColumnDef): FlatVector {
  if (column.missing !== null) return column.missing;
  const type = column.type;
  // An integer's width is one of two: a finite set too, keyed by kind and width (#70 round 12
  // review, P2: recovered INT columns each had their own type object, so an index build over
  // 1,024 unused INT columns made one scalar per column, 596,624 B).
  const key = type.kind === "int32" ? `int32/${String(type.bits)}` : type.kind;
  const plain = type.kind === "int32" || Object.keys(type).length === 1;
  let scalar = plain ? kindScalars.get(key) : typeScalars.get(type);
  if (scalar === undefined) {
    scalar = {
      form: "flat",
      type,
      length: 1,
      validity: new Uint32Array(1),
      data: allocateData(type, 1),
    };
    if (plain) kindScalars.set(key, scalar);
    else typeScalars.set(type, scalar);
  }
  return scalar;
}

export function missingVector(column: ColumnDef, length: number): ConstantVector {
  return { form: "constant", type: column.type, length, value: missingScalar(column) };
}
