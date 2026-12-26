import { describe, expect, it } from "vitest";
import { assertWellFormedString } from "../block-format/unicode.js";
import {
  MAX_SQL_NESTING_DEPTH,
  MAX_SQL_PARAMETERS,
  MAX_SQL_SCALAR_RESULT_CHARACTERS,
  MAX_SQL_TEXT_CHARACTERS,
  MAX_SQL_TOKENS,
} from "./cache-limits.js";
import { compileQuery, compileStatement } from "./query.js";
import {
  boundedJsonText,
  exactNumericValue,
  jsonDomainValue,
  normalizeSqlDomainValue,
} from "./sql-domains.js";

describe("SQL compilation resource limits", () => {
  it.each([
    ["", /Enter a SQL statement/],
    ["SAVEPOINT", /Expected savepoint name/],
    ["SAVEPOINT one trailing", /Unexpected input after SAVEPOINT/],
    ["RELEASE one trailing", /Unexpected input after RELEASE/],
    ["ROLLBACK TO one trailing", /Unexpected input after ROLLBACK TO/],
    ["BEGIN QUICKLY", /syntax error at or near "QUICKLY"/],
    ["START WORK", /Expected START TRANSACTION/],
    ["CREATE TYPE", /needs a name/],
    ["CREATE TYPE mood TEXT", /supports AS ENUM/],
    ["CREATE TYPE mood AS ENUM (1)", /string literals/],
    ["CREATE TYPE mood AS ENUM ('a' 'b')", /Expected comma/],
    ["CREATE TYPE mood AS ENUM ('a') trailing", /Unexpected input after ENUM/],
    ["CREATE SEQUENCE", /needs a name/],
    ["CREATE SEQUENCE seq START 1", /options are not supported/],
    ["CREATE VIEW 1 AS SELECT 1", /Expected a view name/],
    ["CREATE VIEW v (n) AS SELECT 1", /takes a name and AS/],
    ["CREATE VIEW v AS", /requires a query/],
    ["DROP DATABASE db", /DROP supports/],
    ["CREATE TRIGGER 1 AFTER INSERT ON t BEGIN DELETE FROM t END", /trigger name/],
    ["CREATE TRIGGER tr INSTEAD INSERT ON t BEGIN DELETE FROM t END", /BEFORE and AFTER/],
    ["CREATE TRIGGER tr AFTER SELECT ON t BEGIN DELETE FROM t END", /Trigger event/],
    ["CREATE TRIGGER tr AFTER INSERT t BEGIN DELETE FROM t END", /Expected ON/],
    ["CREATE TRIGGER tr AFTER INSERT ON 1 BEGIN DELETE FROM t END", /trigger table/],
    ["CREATE TRIGGER tr AFTER INSERT ON t FOR ROW BEGIN DELETE FROM t END", /FOR EACH ROW/],
    ["CREATE TRIGGER tr AFTER INSERT ON t DELETE FROM t END", /BEGIN \.\.\. END/],
    ["CREATE TRIGGER tr AFTER INSERT ON t BEGIN ; END", /at least one statement/],
    [
      "CREATE TRIGGER tr AFTER INSERT ON t BEGIN INSERT INTO t VALUES (?) END",
      /cannot contain parameters/,
    ],
    [
      "CREATE TRIGGER tr AFTER INSERT ON t BEGIN SELECT 1 END",
      /support INSERT, UPDATE, and DELETE/,
    ],
    ["CREATE TRIGGER tr AFTER INSERT ON t BEGIN INSERT INTO t SELECT 1 END", /INSERTs use VALUES/],
    [
      "CREATE TRIGGER tr AFTER INSERT ON t BEGIN INSERT INTO t (v) VALUES (1) ON CONFLICT (v) DO NOTHING END",
      /cannot carry ON CONFLICT/,
    ],
    [
      "CREATE TRIGGER tr AFTER INSERT ON t BEGIN DELETE FROM t RETURNING * END",
      /cannot carry RETURNING/,
    ],
    [
      "CREATE TRIGGER tr AFTER INSERT ON t BEGIN DELETE FROM t END trailing",
      /Unexpected input after the trigger body/,
    ],
  ] as const)("rejects malformed statement boundary: %s", (sql, message) => {
    expect(() => compileStatement(sql)).toThrow(message);
  });

  it("rejects oversized and lossy SQL before token allocation", () => {
    expect(() => compileQuery(`SELECT '${"x".repeat(MAX_SQL_TEXT_CHARACTERS)}'`)).toThrow(
      /SQL text cannot exceed/,
    );
    expect(() => compileStatement("SELECT '\uD800'")).toThrow(/unpaired surrogate/);
    expect(() => assertWellFormedString("SELECT 1", "test")).not.toThrow();
  });

  it("bounds tokens, syntax nesting, and numbered parameter slots", () => {
    const members = Array.from({ length: Math.ceil(MAX_SQL_TOKENS / 2) + 2 }, () => "1");
    expect(() => compileQuery(`SELECT ${members.join(",")}`)).toThrow(
      new RegExp(`cannot exceed ${String(MAX_SQL_TOKENS)} tokens`),
    );

    const nested =
      "SELECT " +
      "(".repeat(MAX_SQL_NESTING_DEPTH + 1) +
      "1" +
      ")".repeat(MAX_SQL_NESTING_DEPTH + 1);
    expect(() => compileQuery(nested)).toThrow(
      new RegExp(`cannot exceed ${String(MAX_SQL_NESTING_DEPTH)} levels`),
    );

    expect(() => compileQuery(`SELECT $${String(MAX_SQL_PARAMETERS + 1)}`)).toThrow(
      new RegExp(`cannot exceed ${String(MAX_SQL_PARAMETERS)} parameters`),
    );
  });
});

describe("SQL domain allocation limits", () => {
  it("bounds and canonicalizes SQL domain containers", () => {
    expect(jsonDomainValue('{"10":1,"2":2}', true)).toContain('{"10":1,"2":2}');
    expect(() =>
      jsonDomainValue(`"${"x".repeat(MAX_SQL_SCALAR_RESULT_CHARACTERS)}"`, true),
    ).toThrow(/JSON value exceeds/);
    const cyclic: unknown[] = [];
    cyclic.push(cyclic);
    expect(() => boundedJsonText(cyclic, false)).toThrow(/cycle/);
    expect(() => boundedJsonText({ value: Number.POSITIVE_INFINITY }, false)).toThrow(
      /must be finite/,
    );
    const date = new Date("2026-08-24T00:00:00.000Z");
    date.toISOString = () => "caller-controlled";
    expect(boundedJsonText(date, false)).toBe('"2026-08-24T00:00:00+00:00"');
  });

  it("does not retain every intermediate decimal power", () => {
    expect(exactNumericValue("1e100000")).toBe(
      `\u0000minnow-domain:numeric:1${"0".repeat(100_000)}`,
    );
    expect(() => exactNumericValue("1".repeat(100_001))).toThrow(/100000 significant digits/);
    expect(() => exactNumericValue("1e100001")).toThrow(/NUMERIC exponent is outside/);
  });

  it("does not reinterpret ordinary ARRAY strings as internal domain tags", () => {
    const sentinel = "\u0000minnow-domain:numeric:1";
    expect(
      normalizeSqlDomainValue({ kind: "array", element: "text" }, `[${JSON.stringify(sentinel)}]`),
    ).toBe(`\u0000minnow-domain:array:[${JSON.stringify(sentinel)}]`);
  });

  it("preserves a declared enum label in the internal tag namespace", () => {
    const sentinel = "\u0000minnow-domain:enum:not-a-tag";
    expect(
      normalizeSqlDomainValue({ kind: "enum", name: "status", values: [sentinel] }, sentinel),
    ).toBe(`\u0000minnow-domain:enum:["status",0,${JSON.stringify(sentinel)}]`);
  });
});
