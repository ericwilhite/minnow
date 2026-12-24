/** Which generation the space must still keep (root-pins.ts): the oldest that a pin or the audit's
 * hold names, whichever ends first. */
import { expect, it } from "vitest";
import { RootPins } from "./root-pins.js";

const ledger = () => {
  const seen = { changes: 0 };
  const pins = new RootPins({ charge: () => true, release: () => undefined }, () => seen.changes++);
  for (let g = 0; g < 5; g++) pins.advance();
  return { pins, seen };
};

it("keeps the older of a pin's generation and a held one, in either order of release", () => {
  for (const holdFirst of [true, false])
    for (const held of [2, 5]) {
      const { pins } = ledger();
      let release: (() => void) | null = holdFirst ? pins.hold(held) : null;
      const pin = pins.pin("reader");
      release ??= pins.hold(held);
      expect(pins.generation).toBe(5);
      expect(pins.oldestPinned).toBe(Math.min(held, 5));
      pins.advance();
      if (holdFirst) {
        release();
        expect(pins.oldestPinned).toBe(5);
        pin.release();
      } else {
        pin.release();
        expect(pins.oldestPinned).toBe(held);
        release();
      }
      expect(pins.oldestPinned).toBeNull();
    }
});

it("keeps a pin older than the held generation", () => {
  const { pins } = ledger();
  const pin = pins.pin("reader");
  for (let g = 0; g < 3; g++) pins.advance();
  const release = pins.hold(7);
  expect(pins.oldestPinned).toBe(5);
  pin.release();
  expect(pins.oldestPinned).toBe(7);
  release();
});

it("says when a hold ends, takes no memory and is one at a time", () => {
  let changes = 0;
  const pins = new RootPins({ charge: () => false, release: () => undefined }, () => changes++);
  const release = pins.hold(-1);
  expect(pins.bytes).toBe(0);
  expect(() => pins.hold(0)).toThrow("held already");
  release();
  expect(changes).toBe(1);
  pins.hold(0)();
});
