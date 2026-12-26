/**
 * ir/functions.ts is the authority (R19); bindings.ts binds its entries. This suite fails when an
 * entry has neither a kernel nor an explicit refusal with a construct key, when a binding names
 * no entry, when a kernel binding does not compile and evaluate, and when a refusal is not the
 * shared `UnsupportedPlanError` (stage "execute", its construct key).
 */
import { describe, expect, it } from "vitest";
import {
  FUNCTIONS,
  explicitCastAllowed,
  physicalTypeOfSql,
  type Overload,
  type SqlType,
} from "../../ir/functions.js";
import type { ScalarExpr } from "../../ir/ir.js";
import type { PhysicalType } from "../../types.js";
import { allocateFlat, type FlatVector } from "../../vector/vector.js";
import { UnsupportedPlanError } from "../errors.js";
import {
  CAST_REFUSALS,
  COMPARABLE_KINDS,
  FUNCTION_BINDINGS,
  castRefusal,
  overloadKey,
  type Binding,
} from "./bindings.js";
import { BOOL, batchOf, cmp, col, compileFor, decimals, numbers, texts } from "./test-support.js";
import { compileExpr } from "./compile.js";
import { OutputArena } from "./vectors.js";
import { arrayElementTag, encodeArrayValue } from "../../vector/array-value.js";

const SQL_TYPES: readonly SqlType[] = [
  "bool",
  "int2",
  "int4",
  "int8",
  "float4",
  "float8",
  "numeric",
  "text",
  "date",
  "time",
  "timestamp",
  "timestamptz",
  "interval",
  "json",
  "jsonb",
  "uuid",
  "bytea",
];
const ENUM: PhysicalType = { kind: "enum", name: "e", labels: ["x", "y"] };

/** A two-row vector of `type` whose values no kernel or cast of the table raises on. */
function sample(type: PhysicalType): FlatVector {
  switch (type.kind) {
    case "bool":
      return numbers(type, [1, 0]);
    case "int32":
    case "int64":
    case "float64":
    case "float32":
    case "date":
    case "time":
    case "timestamp":
      return numbers(type, [6, 3]);
    case "decimal":
      return decimals(type, [
        [6n, 0],
        [3n, 1],
      ]);
    case "text":
    case "bytes":
    case "json":
      return texts(type.kind === "json" ? ["{}", "null"] : ["a", "b"], type);
    case "enum":
      return texts(["x", "y"], type);
    case "array": {
      const bytes = encodeArrayValue(type.element, {
        dimensions: [],
        lowerBounds: [],
        elements: [],
      });
      const payload = new Uint8Array(2 * bytes.length);
      payload.set(bytes);
      payload.set(bytes, bytes.length);
      return {
        form: "flat",
        type,
        length: 2,
        validity: null,
        data: {
          layout: "varlen",
          bytes: payload,
          offsets: Int32Array.of(0, bytes.length, payload.length),
        },
      };
    }
    default: {
      const vector = allocateFlat(type, 2);
      vector.length = 2;
      return vector;
    }
  }
}

/** The argument types of one call of `overload`, with `T` as `variable`. */
function argumentTypes(overload: Overload, variable: PhysicalType): PhysicalType[] {
  const slots = overload.variadic === true ? [...overload.args, ...overload.args] : overload.args;
  return slots.map((slot, i) =>
    overload.arrayArgument === i
      ? { kind: "array", element: variable }
      : slot === "T" || slot === "any"
        ? variable
        : physicalTypeOfSql(slot),
  );
}

function callOf(fn: string, overload: Overload, types: readonly PhysicalType[]): ScalarExpr {
  const result =
    overload.result === "T"
      ? types[overload.arrayArgument ?? 0]
      : overload.result === "array"
        ? { kind: "array" as const, element: types[0] ?? BOOL }
        : overload.result === "element"
          ? types[0]?.kind === "array"
            ? types[0].element
            : BOOL
          : physicalTypeOfSql(overload.result);
  return {
    op: "call",
    fn,
    // AGAINST supplies a literal/owned parameter, not a row-dependent expression.
    args: types.map((type, k) =>
      fn === "fts_match" && k === 0 ? { op: "literal", type, value: texts(["a"]) } : col(k, type),
    ),
    type: result ?? BOOL,
  };
}

function bindingOf(fn: string, overload: Overload): Binding | undefined {
  const entry = FUNCTION_BINDINGS[fn];
  if (entry === undefined) return undefined;
  return "overloads" in entry ? entry.overloads[overloadKey(overload)] : entry;
}

function refusedWith(run: () => unknown, construct: string | null): void {
  try {
    run();
  } catch (error) {
    expect(error).toBeInstanceOf(UnsupportedPlanError);
    expect((error as UnsupportedPlanError).stage).toBe("execute");
    expect((error as UnsupportedPlanError).construct).toBe(construct);
    return;
  }
  throw new Error("expected a refusal");
}

/** Functions that take a type by its equality or its order. */
const COMPARES = new Set(["nullif", "greatest", "least"]);
const JSONB: PhysicalType = { kind: "json", binary: true };
const INT_ARRAY: PhysicalType = { kind: "array", element: { kind: "int32", bits: 32 } };

const ENTRIES = Object.entries(FUNCTIONS).flatMap(([fn, overloads]) =>
  overloads.map((overload) => [`${fn}(${overloadKey(overload)})`, fn, overload] as const),
);

describe("kernel bindings onto ir/functions.ts (R19)", () => {
  it("binds every function and overload of the table, and nothing else", () => {
    const unbound = ENTRIES.filter(([, fn, overload]) => bindingOf(fn, overload) === undefined);
    expect(unbound.map(([name]) => name)).toEqual([]);
    const stale: string[] = [];
    for (const [fn, entry] of Object.entries(FUNCTION_BINDINGS)) {
      const overloads = FUNCTIONS[fn];
      if (overloads === undefined) {
        stale.push(fn);
        continue;
      }
      if ("overloads" in entry)
        for (const key of Object.keys(entry.overloads))
          if (!overloads.some((overload) => overloadKey(overload) === key))
            stale.push(`${fn}(${key})`);
    }
    expect(stale).toEqual([]);
  });

  it.each(ENTRIES)("%s: a kernel that evaluates, or a refusal", (_name, fn, overload) => {
    const binding = bindingOf(fn, overload);
    if (binding === undefined) throw new Error("unbound (see the first test)");
    if (fn === "nextval" || fn === "currval") {
      const int8: PhysicalType = { kind: "int64" };
      const arena = new OutputArena({ allocate: () => true, free: () => undefined }, 8);
      let counter = 0n;
      const lastBySeq = new Map<number, bigint>();
      const sequences = {
        next(
          _id: number,
          count: number,
          out: { repr: "safe" | "int64"; values: Float64Array | BigInt64Array },
          offset: number,
        ) {
          for (let i = 0; i < count; i++) {
            counter += 1n;
            if (out.repr === "safe") (out.values as Float64Array)[offset + i] = Number(counter);
            else (out.values as BigInt64Array)[offset + i] = counter;
          }
          return 1;
        },
        set() {
          return 1;
        },
      };
      const sequenceSession = {
        current: (id: number) => lastBySeq.get(id) ?? 1n,
        last: () => counter,
        record: (id: number, v: bigint) => {
          lastBySeq.set(id, v);
        },
      };
      try {
        const expr: ScalarExpr = { op: "call", fn, args: [col(0, int8)], type: int8 };
        const compiled = compileExpr(expr, {
          arena,
          input: [int8],
          params: { slots: [] },
          sequences,
          sequenceSession,
        });
        expect(() => compiled.evaluate(batchOf([numbers(int8, [1, 1])]), null)).not.toThrow();
      } finally {
        arena.close();
      }
      return;
    }
    if (fn === "array_construct" || fn === "array_at" || fn === "array_any" || fn === "array_all") {
      const int4: PhysicalType = { kind: "int32", bits: 32 };
      const textType: PhysicalType = { kind: "text" };
      const intArr: PhysicalType = { kind: "array", element: int4 };
      const arrVec = sample(intArr);
      const numVec = numbers(int4, [1, 2]);
      const cmpVec = texts(["=", "<>"]);
      const expr: ScalarExpr =
        fn === "array_construct"
          ? {
              op: "call",
              fn,
              args: overload.args.length === 0 ? [] : [col(0, int4)],
              type: intArr,
            }
          : fn === "array_at"
            ? { op: "call", fn, args: [col(0, intArr), col(1, int4)], type: int4 }
            : {
                op: "call",
                fn,
                args: [col(0, int4), col(1, intArr), col(2, textType)],
                type: BOOL,
              };
      const inputTypes =
        fn === "array_construct"
          ? overload.args.length === 0
            ? []
            : [int4]
          : fn === "array_at"
            ? [intArr, int4]
            : [int4, intArr, textType];
      const vectors =
        fn === "array_construct"
          ? overload.args.length === 0
            ? []
            : [numVec]
          : fn === "array_at"
            ? [arrVec, numVec]
            : [numVec, arrVec, cmpVec];
      expect(() => compileFor(expr, inputTypes).evaluate(batchOf(vectors), null)).not.toThrow();
      return;
    }
    const variables: PhysicalType[] = overload.args.includes("T")
      ? [...SQL_TYPES.map(physicalTypeOfSql), ENUM]
      : [BOOL];
    for (const variable of variables) {
      const types = argumentTypes(overload, variable);
      if ("kernel" in binding && binding.kernel === "arrayInspect")
        types[0] = { kind: "array", element: variable };
      const run = () => {
        const compiled = compileFor(callOf(fn, overload, types), types);
        const output = compiled.evaluate(
          batchOf(
            types.map((type, index) => {
              if (fn === "date_trunc" && index === 0) return texts(["month", "day"]);
              if ((fn === "extract" || fn === "date_part") && index === 0) {
                const target = types[1]?.kind;
                return target === "time" ? texts(["hour", "minute"]) : texts(["epoch", "day"]);
              }
              if ((fn === "asin" || fn === "acos") && type.kind === "float64")
                return numbers(type, [0.5, -0.5]);
              if (fn === "width_bucket" && index === 1)
                return type.kind === "decimal"
                  ? decimals(type, [
                      [0n, 0],
                      [0n, 0],
                    ])
                  : numbers(type, [0, 0]);
              if (fn === "width_bucket" && index === 2)
                return type.kind === "decimal"
                  ? decimals(type, [
                      [10n, 0],
                      [10n, 0],
                    ])
                  : numbers(type, [10, 10]);
              if (fn === "to_char" && index === 1)
                return types[0]?.kind === "timestamp"
                  ? texts(["YYYY-MM-DD", "HH24:MI:SS"])
                  : texts(["999.99", "00009"]);
              if ((fn === "to_date" || fn === "to_timestamp") && types.length === 2)
                return index === 0
                  ? texts(["2026-01-02", "2026-03-04"])
                  : texts(["YYYY-MM-DD", "YYYY-MM-DD"]);
              if ((fn === "make_date" || fn === "make_timestamp") && index === 0)
                return numbers(type, [2026, 2024]);
              if ((fn === "make_date" || fn === "make_timestamp") && (index === 1 || index === 2))
                return numbers(type, [1, 2]);
              if (fn === "regex_match" && index === 2) return texts(["i", ""]);
              if (fn === "regexp_replace" && index === 3) return texts(["g", "i"]);
              if (fn === "json_value" || fn === "json_query" || fn === "json_exists") {
                if (index === 0 && type.kind === "text") return texts(['{"a":1}', '{"a":2}']);
                if (index === 1) return texts(["$.a", "$.a"]);
              }
              if ("kernel" in binding && ["jsonInspect", "jsonEdit"].includes(binding.kernel)) {
                // PostgreSQL refuses a scalar document in most of these, and an object where a
                // position is asked for. Their "any" is a list of keys: text[].
                if (type.kind === "json")
                  return texts(
                    fn.endsWith("array_length") || types[1]?.kind === "int32"
                      ? ["[]", "[1]"]
                      : ["{}", "[1]"],
                    type,
                  );
                if (overload.args[index] === "any")
                  return sample({ kind: "array", element: { kind: "text" } });
              }
              if (fn === "raise_kept" && index === 1) return texts([null, null]);
              if (fn === "is_json" && index === 1) return texts(["object", "value"]);
              return sample(type);
            }),
          ),
          null,
        );
        if (fn === "fts_match") {
          if (output.form !== "flat" || output.data.layout !== "bool")
            throw new TypeError("MATCH output");
          expect([...output.data.values.subarray(0, 2)]).toEqual([1, 0]);
        }
      };
      let supportedElement = true;
      if (overload.arrayArgument !== undefined) {
        try {
          arrayElementTag(variable);
        } catch {
          supportedElement = false;
        }
      }
      if (!supportedElement) refusedWith(run, "function");
      else if ("refused" in binding) refusedWith(run, binding.construct);
      else if (binding.kinds !== undefined && !binding.kinds.has(variable.kind))
        refusedWith(run, "function");
      // PostgreSQL has no `json = json`: only JSONB compares.
      else if (COMPARES.has(fn) && variable.kind === "json" && !variable.binary)
        refusedWith(run, fn === "nullif" ? null : "function");
      else expect(run).not.toThrow();
    }
  });

  it.each(
    SQL_TYPES.flatMap((from) =>
      SQL_TYPES.filter((to) =>
        explicitCastAllowed(physicalTypeOfSql(from), physicalTypeOfSql(to)),
      ).map((to) => [`${from} → ${to}`, from, to] as const),
    ),
  )("cast %s: a kernel that evaluates, or a refusal", (_name, from, to) => {
    const input =
      from === "text"
        ? to === "json" || to === "jsonb"
          ? texts(["{}", "null"])
          : to === "bool"
            ? texts(["true", "false"])
            : to === "int2" ||
                to === "int4" ||
                to === "int8" ||
                to === "float4" ||
                to === "float8" ||
                to === "numeric"
              ? texts(["42", "0"])
              : to === "date"
                ? texts(["2026-01-02", "2025-12-31"])
                : to === "time"
                  ? texts(["12:34:56", "00:00:00.5"])
                  : to === "timestamp" || to === "timestamptz"
                    ? texts(["2026-01-02 03:04:05", "2025-12-31 23:59:59+00"])
                    : to === "interval"
                      ? texts(["1 day 2 hours", "3 mons"])
                      : to === "uuid"
                        ? texts([
                            "550e8400-e29b-41d4-a716-446655440000",
                            "00000000-0000-0000-0000-000000000000",
                          ])
                        : sample(physicalTypeOfSql(from))
        : sample(physicalTypeOfSql(from));
    const run = () => {
      const compiled = compileFor(
        { op: "cast", input: col(0, input.type), type: physicalTypeOfSql(to) },
        [input.type],
      );
      compiled.evaluate(batchOf([input]), null);
    };
    if (castRefusal(from, to) === null) expect(run).not.toThrow();
    else refusedWith(run, "cast");
  });

  it("refuses only casts the table allows (no stale refusal)", () => {
    for (const key of CAST_REFUSALS.keys()) {
      const [from, to] = key.split("→") as [string, string];
      const pairs =
        from === "*"
          ? SQL_TYPES.map((type) => [type, to as SqlType] as const)
          : to === "*"
            ? SQL_TYPES.map((type) => [from as SqlType, type] as const)
            : [[from as SqlType, to as SqlType] as const];
      expect(
        pairs.some(
          ([a, b]) => a !== b && explicitCastAllowed(physicalTypeOfSql(a), physicalTypeOfSql(b)),
        ),
        key,
      ).toBe(true);
    }
  });

  it("enforces bounded text casts (truncates explicit, raises 22001 on assignment)", () => {
    const input = texts(["abcd", "ab  "]);
    const explicit = compileFor(
      { op: "cast", input: col(0, input.type), type: { kind: "text", maxLength: 2 } },
      [input.type],
    );
    const out = explicit.evaluate(batchOf([input]), null);
    expect(out.type).toEqual({ kind: "text", maxLength: 2 });
    const assign = compileFor(
      {
        op: "cast",
        input: col(0, input.type),
        type: { kind: "text", maxLength: 2 },
        assignment: true,
      },
      [input.type],
    );
    expect(() => assign.evaluate(batchOf([input]), null)).toThrow(/value too long/u);
  });

  it.each([...COMPARABLE_KINDS])("compare over %s", (kind) => {
    const type = [JSONB, INT_ARRAY, ENUM, ...SQL_TYPES.map(physicalTypeOfSql)].find(
      (candidate) => candidate.kind === kind,
    );
    if (type === undefined) throw new Error(`No type of kind ${kind}`);
    const input = sample(type);
    const compiled = compileFor(cmp("<", col(0, input.type), col(1, input.type)), [
      input.type,
      input.type,
    ]);
    expect(() => compiled.evaluate(batchOf([input, input]), null)).not.toThrow();
  });

  it("refuses functions and overloads outside the table", () => {
    refusedWith(
      () => compileFor({ op: "call", fn: "no_such_fn", args: [], type: BOOL }, []),
      "function",
    );
    // IS TRUE is lowered to distinctFrom; the kernel names of old are not functions.
    refusedWith(
      () => compileFor({ op: "call", fn: "is_true", args: [col(0, BOOL)], type: BOOL }, [BOOL]),
      "function",
    );
    const float = physicalTypeOfSql("float8");
    refusedWith(
      () =>
        compileFor({ op: "call", fn: "mod", args: [col(0, float), col(1, float)], type: float }, [
          float,
          float,
        ]),
      "function",
    );
  });
});
