import { describe, expect, it } from "vitest";
import { compileQuery, compileStatement } from "./query.js";

describe("parameter compilation", () => {
  it("counts positional placeholders in document order", () => {
    const plan = compileQuery("SELECT name FROM people WHERE score > ? AND name != ?");
    expect(plan.parameterCount).toBe(2);
  });

  it("counts numbered placeholders by their highest number and allows reuse", () => {
    const plan = compileQuery("SELECT name FROM people WHERE score > $2 AND score < $2 + $1");
    expect(plan.parameterCount).toBe(2);
  });

  it("rejects mixing ? and $n in one statement", () => {
    expect(() => compileQuery("SELECT name FROM people WHERE score > ? AND score < $2")).toThrow(
      "not both",
    );
    expect(() => compileQuery("SELECT name FROM people WHERE score > $1 AND score < ?")).toThrow(
      "not both",
    );
  });

  it("rejects $0 and a bare $", () => {
    expect(() => compileQuery("SELECT name FROM people WHERE score > $0")).toThrow("$1");
    expect(() => compileQuery("SELECT name FROM people WHERE score > $")).toThrow(
      "parameter number",
    );
  });

  it("compiles placeholders in mutation statements", () => {
    expect(
      compileStatement("INSERT INTO people (name, score) VALUES (?, ?), (?, ?)").parameterCount,
    ).toBe(4);
    expect(compileStatement("UPDATE people SET score = $1 WHERE name = $2").parameterCount).toBe(2);
    expect(compileStatement("DELETE FROM people WHERE name = ?").parameterCount).toBe(1);
  });

  it("counts a placeholder inside an INSERT value expression", () => {
    const insert = compileStatement("INSERT INTO people (score) VALUES (? + 1), (abs(?))");
    expect(insert.parameterCount).toBe(2);
  });
});
