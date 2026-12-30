/**
 * Unit tests for the three shared schema/domain validators in `storage/types.ts` used by 1.0:
 * `validateSqlDomain`, `validateEnumValues`, and `validateColumnDefault`.
 */
import { describe, expect, it } from "vitest";
import {
  MAX_ENUM_VALUES,
  validateColumnDefault,
  validateEnumValues,
  validateSqlDomain,
} from "./types.js";

describe("shared storage/types validators", () => {
  it("rejects unsafe integer, enum, and SQL-domain column defaults", () => {
    expect(() =>
      validateColumnDefault(
        {
          name: "count",
          type: "number",
          integer: true,
          nullable: false,
          isUniqueKey: false,
        },
        { kind: "literal", value: 1.5 },
      ),
    ).toThrow("safe integer");
    expect(() =>
      validateColumnDefault(
        {
          name: "status",
          type: "string",
          nullable: false,
          isUniqueKey: false,
          enumValues: ["open"],
        },
        { kind: "literal", value: "closed" },
      ),
    ).toThrow("one of the enum values");
    expect(() =>
      validateColumnDefault(
        {
          name: "status",
          type: "string",
          nullable: false,
          isUniqueKey: false,
          sqlDomain: { kind: "enum", name: "status", values: ["open"] },
        },
        { kind: "literal", value: "closed" },
      ),
    ).toThrow("one of the enum values");
  });

  it("rejects malformed SQL domains and oversized enum value lists", () => {
    expect(() => validateSqlDomain({ kind: "enum", name: "", values: ["open"] }, "status")).toThrow(
      "trimmed non-empty name",
    );
    expect(() =>
      validateSqlDomain(
        { kind: "array", element: { type: "number" } as unknown as string },
        "tags",
      ),
    ).toThrow(TypeError);
    expect(() =>
      validateSqlDomain(
        { kind: "array", element: { type: "number" } as unknown as string },
        "tags",
      ),
    ).toThrow(/expects a SQL element type name string/i);
    expect(() =>
      validateEnumValues(new Array<string>(MAX_ENUM_VALUES + 1).fill("value"), "status"),
    ).toThrow("cannot exceed");
  });
});
