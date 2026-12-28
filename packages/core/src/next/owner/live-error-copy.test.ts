/** A live store shows a bounded copy of an error, of the class the error had. */
import { describe, expect, it } from "vitest";
import { prepareLiveError } from "../live/errors.js";
import { MemoryAdmissionError } from "../memory-values.js";
import { defaultErrorRegistry } from "./error-registry.test-support.js";
import { CancelledError, errorClasses, fromWireError } from "./errors.js";

const copy = (error: unknown, admit = true): Error => {
  const wire = prepareLiveError(error, () => admit);
  return fromWireError(wire, errorClasses(error, wire));
};
const rebuilt = (name: string, cause?: Error): Error => {
  const error = fromWireError(
    { name, message: `${name}!`, props: { code: "MINNOW_TEST" } },
    defaultErrorRegistry,
  );
  if (cause !== undefined) Object.defineProperty(error, "cause", { value: cause });
  return error;
};

describe("the copy of an error a live store shows", () => {
  it.each([...defaultErrorRegistry])("keeps the class of %s, also as a cause", (name, type) => {
    const shown = copy(rebuilt("CancelledError", rebuilt(name)));
    expect(shown).toBeInstanceOf(CancelledError);
    expect(shown.cause).toBeInstanceOf(type);
    expect(shown.cause).toMatchObject({ name, message: `${name}!`, code: "MINNOW_TEST" });
    expect(Object.getPrototypeOf(copy(rebuilt(name)))).toBe(type.prototype);
  });

  it("is a MemoryAdmissionError when the copy is refused", () => {
    const shown = copy(rebuilt("CancelledError"), false);
    expect(shown).toBeInstanceOf(MemoryAdmissionError);
    expect(shown).not.toBeInstanceOf(CancelledError);
  });

  it("is a plain Error for an application's class, whatever name its cause has", () => {
    class AppError extends Error {}
    const shown = copy(new Error("outer", { cause: new AppError("inner") }));
    expect(Object.getPrototypeOf(shown)).toBe(Error.prototype);
    expect(Object.getPrototypeOf(shown.cause)).toBe(Error.prototype);
    expect(copy(new TypeError("wrong"))).toBeInstanceOf(TypeError);
  });

  it("never runs a cause getter", () => {
    let reads = 0;
    const error = Object.defineProperty(rebuilt("CancelledError"), "cause", {
      get: () => ++reads,
    });
    expect(copy(error)).toBeInstanceOf(MemoryAdmissionError);
    expect(reads).toBe(0);
  });
});
