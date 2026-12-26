import { describe, expect, it } from "vitest";
import { copyDate, dateIsoString, dateMilliseconds } from "./date-value.js";

describe("Date intrinsic access", () => {
  it("ignores caller-controlled instance methods", () => {
    const value = new Date("2025-01-02T03:04:05.678Z");
    Object.defineProperties(value, {
      getTime: {
        value: () => {
          throw new Error("instance getTime must not run");
        },
      },
      toISOString: {
        value: () => {
          throw new Error("instance toISOString must not run");
        },
      },
    });

    expect(dateMilliseconds(value)).toBe(1_735_787_045_678);
    expect(dateIsoString(value)).toBe("2025-01-02T03:04:05.678Z");
    expect(copyDate(value)).toEqual(new Date(1_735_787_045_678));
  });

  it("preserves invalid-Date behavior", () => {
    const value = new Date(Number.NaN);

    expect(Number.isNaN(dateMilliseconds(value))).toBe(true);
    expect(copyDate(value).toString()).toBe("Invalid Date");
    expect(() => dateIsoString(value)).toThrow(RangeError);
  });
});
