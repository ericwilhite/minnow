import { describe, expect, it } from "vitest";
import { dive, glide, heading } from "./dive";

const route = [
  { y: 400, x: 980, width: 440 },
  { y: 950, x: 800, width: 140 },
  { y: 1900, x: 60, width: 85 },
] as const;

describe("the minnow's dive", () => {
  it("starts at the hero, passes each section and stays in the pond after the last stop", () => {
    expect(dive(route, 0)).toMatchObject(route[0]);
    for (const stop of route) expect(dive(route, stop.y)).toMatchObject(stop);
    expect(dive(route, 2000)).toMatchObject(route[2]);
  });

  it("follows the scroll position in either direction without cutting into the next section", () => {
    const halfway = dive(route, 675);
    expect(halfway).toMatchObject({ y: 675, x: 890, width: 290 });
    for (let y = 1899; y > 950; y -= 1) {
      const fish = dive(route, y);
      expect(fish.x).toBeGreaterThanOrEqual(60);
      expect(fish.x).toBeLessThanOrEqual(800);
      expect(fish.width).toBeGreaterThanOrEqual(85);
    }
    expect(dive(route, 675)).toEqual(halfway);
  });
});

describe("swimming nose first", () => {
  it("reverses on the same stretch of river and points up along a vertical bank", () => {
    expect(heading(-25, 10).facing).toBe(1);
    expect(heading(-25, 10).tilt).toBeLessThan(0);
    expect(heading(25, -10).facing).toBe(-1);
    expect(heading(25, -10).tilt).toBeGreaterThan(0);
    expect(heading(0, -1).tilt).toBeGreaterThan(60);
    expect(heading(0, 1).tilt).toBeLessThan(-60);
  });
});

it("glides toward the new depth over time at both 60 and 120 Hz", () => {
  const oneFrame = glide(300, 500, 16);
  expect(oneFrame).toBeGreaterThan(300);
  expect(oneFrame).toBeLessThan(330);
  expect(glide(glide(300, 500, 8), 500, 8)).toBeCloseTo(oneFrame);
  expect(glide(oneFrame, 260, 16)).toBeLessThan(oneFrame);
  expect(glide(300.1, 300, 16)).toBe(300);
});

it("limits travel after a large scroll wheel step", () => {
  expect(glide(0, 600, 16)).toBeLessThanOrEqual(16);
  expect(glide(600, 0, 16)).toBeGreaterThanOrEqual(584);
});
