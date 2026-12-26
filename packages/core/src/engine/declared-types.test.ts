/**
 * The parser records what a declared type says beyond its base type: the PostgreSQL name of a
 * numeric type (`declaredTypeName`) and a character type's length (`declaredLength`).
 */
import { describe, expect, it } from "vitest";
import type { Expression } from "../plan/model.js";
import {
  compileCheckExpression,
  compileDefaultExpression,
  compileQuery,
  compileStatement,
} from "./query.js";
import { encodeQueryIdentity } from "./query-identity.js";

function createdColumns(sql: string) {
  const statement = compileStatement(sql);
  if (statement.kind !== "create-table") throw new Error("Expected CREATE TABLE");
  return Object.fromEntries(statement.columns.map((column) => [column.name, column]));
}

/** The CAST target literal of the single select item. */
function castTarget(sql: string): Extract<Expression, { kind: "literal" }> {
  const expression = compileQuery(sql).select[0]?.expression;
  const target = expression?.kind === "call" ? expression.arguments[1] : undefined;
  if (expression?.kind !== "call" || expression.name !== "CAST" || target?.kind !== "literal")
    throw new Error("Expected a CAST");
  return target;
}

describe("declared type names", () => {
  it("records PostgreSQL's canonical name on every numeric column spelling", () => {
    const columns = createdColumns(
      "CREATE TABLE t (a SMALLINT, b INT2, c INTEGER, d INT, e INT4, f BIGINT, g INT8, " +
        "h REAL, i FLOAT4, j DOUBLE PRECISION, k FLOAT8, l FLOAT, m FLOAT(24), n FLOAT(25), " +
        "o SERIAL, p BIGSERIAL, q SMALLSERIAL, r TEXT, s NUMERIC(10, 2), t TIMESTAMP, u INT[])",
    );
    const names = Object.fromEntries(
      Object.entries(columns).map(([name, column]) => [name, column.declaredTypeName]),
    );
    expect(names).toEqual({
      a: "smallint",
      b: "smallint",
      c: "integer",
      d: "integer",
      e: "integer",
      f: "bigint",
      g: "bigint",
      h: "real",
      i: "real",
      j: "double precision",
      k: "double precision",
      l: "double precision",
      m: "real",
      n: "double precision",
      o: "integer",
      p: "bigint",
      q: "smallint",
      r: undefined,
      s: undefined,
      t: undefined,
      u: undefined,
    });
  });

  it("records VARCHAR(n) and CHAR(n) widths", () => {
    const columns = createdColumns(
      "CREATE TABLE w (a VARCHAR(20), b CHARACTER VARYING(5), c CHAR(3), d CHAR, e CHARACTER, " +
        "f VARCHAR, g TEXT)",
    );
    expect(Object.values(columns).map((column) => column.declaredLength)).toEqual([
      { length: 20, fixed: false },
      { length: 5, fixed: false },
      { length: 3, fixed: true },
      { length: 1, fixed: true },
      { length: 1, fixed: true },
      undefined,
      undefined,
    ]);
    expect(castTarget("SELECT CAST(a AS VARCHAR(4)) FROM t")).toEqual({
      kind: "literal",
      value: "string",
      declaredLength: { length: 4, fixed: false },
    });
  });

  it("records it on ADD COLUMN", () => {
    const statement = compileStatement("ALTER TABLE t ADD COLUMN n INT2");
    if (statement.kind !== "add-column") throw new Error("Expected ADD COLUMN");
    expect(statement.column).toEqual({
      name: "n",
      type: "number",
      integer: true,
      declaredTypeName: "smallint",
      nullable: true,
    });
  });

  it("records it on CAST and :: targets, an ANY placeholder's array cast, and rule text", () => {
    expect(castTarget("SELECT CAST(a AS SMALLINT) FROM t")).toEqual({
      kind: "literal",
      value: "number-integer",
      declaredTypeName: "smallint",
    });
    expect(castTarget("SELECT a::int8 FROM t")).toEqual({
      kind: "literal",
      value: "number-integer",
      declaredTypeName: "bigint",
    });
    expect(castTarget("SELECT a::real FROM t").declaredTypeName).toBe("real");
    expect(castTarget("SELECT CAST(a AS DOUBLE PRECISION) FROM t").declaredTypeName).toBe(
      "double precision",
    );
    expect(castTarget("SELECT CAST(a AS FLOAT(10)) FROM t").declaredTypeName).toBe("real");
    expect(castTarget("SELECT CAST(a AS TEXT) FROM t")).toEqual({
      kind: "literal",
      value: "string",
    });
    expect(castTarget("SELECT CAST(a AS NUMERIC(5, 1)) FROM t")).toEqual({
      kind: "literal",
      value: "numeric:5:1",
    });
    for (const [parsed, name] of [
      [compileQuery("SELECT a FROM t WHERE a = ANY($1::int2[])"), "smallint"],
      [compileCheckExpression("a::int2 > 0", "c"), "smallint"],
      [compileDefaultExpression("CAST(1 AS BIGINT)"), "bigint"],
    ] as const)
      expect(JSON.stringify(parsed)).toContain(`"declaredTypeName":"${name}"`);
  });

  it("keeps widths apart in query identity, as PostgreSQL keeps them apart", () => {
    const identity = (sql: string) => encodeQueryIdentity(compileQuery(sql).select[0]?.expression);
    expect(identity("SELECT CAST(a AS SMALLINT) FROM t")).not.toBe(
      identity("SELECT CAST(a AS BIGINT) FROM t"),
    );
    expect(identity("SELECT CAST(a AS INT) FROM t")).toBe(
      identity("SELECT CAST(a AS INTEGER) FROM t"),
    );
  });
});

describe("what the parser leaves to lowering", () => {
  it("keeps constant expressions, whose types decide their value", () => {
    const expression = (sql: string) => compileQuery(sql).select[0]?.expression;
    expect(expression("SELECT 1 + 2")).toMatchObject({ kind: "binary", operator: "+" });
    expect(expression("SELECT 32768::smallint")).toMatchObject({ kind: "call", name: "CAST" });
    const insert = compileStatement("INSERT INTO t (a) VALUES (2147483647 + 1)");
    if (insert.kind !== "insert") throw new Error("Expected INSERT");
    expect(insert.rows[0]?.[0]).toMatchObject({ expression: { kind: "binary" } });
  });

  it("marks TRUNCATE, and keeps a bare name of ON CONFLICT as written", () => {
    expect(compileStatement("TRUNCATE t")).toMatchObject({ kind: "delete", truncate: true });
    const upsert = compileStatement(
      "INSERT INTO t (id, x) VALUES (1, 3) ON CONFLICT (id) DO UPDATE SET x = x + 1",
    );
    if (upsert.kind !== "insert") throw new Error("Expected INSERT");
    expect(upsert.onConflict?.assignments?.[0]?.expression).toMatchObject({
      left: { kind: "column", reference: "x" },
    });
  });
});
