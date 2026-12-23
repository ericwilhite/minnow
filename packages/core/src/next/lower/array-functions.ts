/**
 * The array functions only next/ has (engine/next-functions.ts), typed as PostgreSQL types them:
 * `anyarray` for the shape of an array, `anycompatiblearray` and its element for array_position.
 */
import type { PhysicalType } from "../types.js";
import {
  baseType,
  canImplicitlyCast,
  coerce,
  commonType,
  nameOf,
  type ParameterTypes,
  type Typed,
  typedAs,
} from "./coerce.js";
import { PlanningError } from "./errors.js";

const INT4: PhysicalType = { kind: "int32", bits: 32 };

/** Each function's plan name and its other arguments' count. */
const FUNCTIONS: Readonly<Record<string, readonly [fn: string, least: number, most: number]>> = {
  CARDINALITY: ["cardinality", 0, 0],
  ARRAY_NDIMS: ["array_ndims", 0, 0],
  ARRAY_LENGTH: ["array_length", 1, 1],
  ARRAY_LOWER: ["array_lower", 1, 1],
  ARRAY_UPPER: ["array_upper", 1, 1],
  ARRAY_POSITION: ["array_position", 1, 2],
};

const elementOf = (value: Typed): PhysicalType | undefined =>
  value.pending === undefined && value.expr.type.kind === "array"
    ? value.expr.type.element
    : undefined;

/** A front-end call of `name`, or undefined when it is not one of these. */
export function lowerArrayCall(
  name: string,
  args: readonly Typed[],
  parameters: ParameterTypes,
): Typed | undefined {
  const spec = FUNCTIONS[name];
  if (spec === undefined) return undefined;
  const [fn, least, most] = spec;
  const missing = (): PlanningError =>
    new PlanningError(`function ${fn}(${args.map(nameOf).join(", ")}) does not exist`, "42883");
  const [array, ...rest] = args;
  if (array === undefined || rest.length < least || rest.length > most) throw missing();
  const integer = (value: Typed): Typed => {
    if (value.pending === undefined && !canImplicitlyCast(value.expr.type, INT4)) throw missing();
    return coerce(value, INT4, "implicit", parameters);
  };
  const call = (values: readonly Typed[]): Typed => ({
    expr: { op: "call", fn, args: values.map((value) => value.expr), type: INT4 },
    nullable: true,
    big: false,
  });
  const element = elementOf(array);
  if (array.pending === undefined && element === undefined) throw missing();
  if (fn !== "array_position") {
    const others = rest.map(integer);
    if (element === undefined)
      throw new PlanningError(
        "could not determine polymorphic type because input has type unknown",
        "42804",
      );
    return call([array, ...others]);
  }
  const [wanted, start] = rest;
  if (wanted === undefined) throw missing();
  // An array and an element of different types meet in their common type.
  const member: readonly Typed[] = element === undefined ? [] : [typedAs(baseType(element))];
  let common: PhysicalType;
  try {
    common = baseType(commonType([...member, wanted], fn));
  } catch (error) {
    if (error instanceof PlanningError && error.sqlState === "42804") throw missing();
    throw error;
  }
  return call([
    coerce(array, { kind: "array", element: common }, "implicit", parameters),
    coerce(wanted, common, "implicit", parameters),
    ...(start === undefined ? [] : [integer(start)]),
  ]);
}
