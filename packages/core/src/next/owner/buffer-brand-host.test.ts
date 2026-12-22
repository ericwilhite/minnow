/** In Node the brand checks use `util.types`: no exception per ordinary object (buffer-brand.ts). */
import { expect, it } from "vitest";
import {
  hostBrandChecksAvailable,
  isAnyArrayBufferBrand,
  isArrayBufferBrand,
  isSharedArrayBufferBrand,
  isSharedMemory,
} from "../buffer-brand.js";

it("answers from the host's internal-slot checks, matching them on disguised buffers", async () => {
  // A dynamic import: the static form is refused for shipped sources by the lint rules.
  const { types } = await import("node:util");
  expect(hostBrandChecksAvailable).toBe(true);
  const disguisedShared: unknown = Object.setPrototypeOf(
    new SharedArrayBuffer(2),
    Object.prototype,
  );
  Object.defineProperty(disguisedShared, Symbol.toStringTag, { value: "ArrayBuffer" });
  const values: unknown[] = [
    {},
    { length: 3 },
    { [Symbol.iterator]: null },
    new ArrayBuffer(2),
    new SharedArrayBuffer(2),
    disguisedShared,
    Object.setPrototypeOf(new ArrayBuffer(2), null),
    new Uint8Array(2),
  ];
  for (const value of values) {
    expect(isArrayBufferBrand(value)).toBe(types.isArrayBuffer(value));
    expect(isSharedArrayBufferBrand(value)).toBe(types.isSharedArrayBuffer(value));
    expect(isAnyArrayBufferBrand(value)).toBe(types.isAnyArrayBuffer(value));
  }
  expect(isSharedMemory(disguisedShared)).toBe(true);
  const view = new Uint8Array(new SharedArrayBuffer(2));
  Object.defineProperty(view, "buffer", { value: new ArrayBuffer(2) });
  expect(isSharedMemory(view)).toBe(true);
});
