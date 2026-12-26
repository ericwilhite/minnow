import { describe, expect, it } from "vitest";
import { bindPlanParameters, compileQuery, compileStatement } from "./query.js";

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

  it("binds copy-on-write: the cached plan keeps its placeholders", () => {
    const plan = compileQuery("SELECT name FROM people WHERE score > ?");
    const bound = bindPlanParameters(plan, [20]);
    expect(bound).not.toBe(plan);
    expect(bound.parameterCount).toBeUndefined();
    expect(plan.parameterCount).toBe(1);
    expect(JSON.stringify(plan)).toContain('"parameter"');
    expect(JSON.stringify(bound)).not.toContain('"parameter"');
  });

  it("validates the parameter count in both directions", () => {
    const plan = compileQuery("SELECT name FROM people WHERE score > ?");
    expect(() => bindPlanParameters(plan, [])).toThrow("takes 1 parameter, got 0");
    expect(() => bindPlanParameters(plan, [1, 2])).toThrow("takes 1 parameter, got 2");
    const bare = compileQuery("SELECT name FROM people");
    expect(() => bindPlanParameters(bare, [1])).toThrow("takes 0 parameters, got 1");
  });

  it("validates parameter values", () => {
    const plan = compileQuery("SELECT name FROM people WHERE score > ?");
    expect(() => bindPlanParameters(plan, [Number.NaN])).toThrow("finite");
    expect(() => bindPlanParameters(plan, [new Date("nope")])).toThrow("valid date");
    expect(() => bindPlanParameters(plan, [{ nested: true } as unknown as string])).toThrow(
      "null, boolean, number, string, or Date",
    );
  });

  it("compiles placeholders in mutation statements", () => {
    expect(
      compileStatement("INSERT INTO people (name, score) VALUES (?, ?), (?, ?)").parameterCount,
    ).toBe(4);
    expect(compileStatement("UPDATE people SET score = $1 WHERE name = $2").parameterCount).toBe(2);
    expect(compileStatement("DELETE FROM people WHERE name = ?").parameterCount).toBe(1);
  });

  it("rejects placeholders nested inside INSERT value expressions", () => {
    expect(() => compileStatement("INSERT INTO people (score) VALUES (? + 1)")).toThrow(
      "bare ? placeholder",
    );
  });
});
