/**
 * Runs every `localClone` case again with the host's `util.types` hidden, as in a browser: the
 * brand checks fall back to the intrinsic accessors and the typed-array probe (buffer-brand.ts,
 * local-clone.ts `isAnyBuffer`), and must refuse and copy exactly as the host checks do.
 *
 * Vitest isolates each test file's module graph, so the modules imported below are evaluated
 * fresh, while `process.getBuiltinModule` is hidden.
 */
import { expect, it } from "vitest";

const host = process as { getBuiltinModule?: unknown };
const saved = host.getBuiltinModule;
host.getBuiltinModule = undefined;
let brand: typeof import("../buffer-brand.js");
try {
  brand = await import("../buffer-brand.js");
  await import("./local-clone.test.js");
} finally {
  host.getBuiltinModule = saved;
}

it("uses the portable brand checks here, and they agree with the host's", async () => {
  expect(brand.hostBrandChecksAvailable).toBe(false);
  const { types } = await import("node:util");
  const values: unknown[] = [
    {},
    { length: 3 },
    [],
    new Date(0),
    new ArrayBuffer(2),
    new SharedArrayBuffer(2),
    Object.setPrototypeOf(new ArrayBuffer(2), Object.prototype),
    Object.setPrototypeOf(new SharedArrayBuffer(2), null),
    Object.setPrototypeOf(new SharedArrayBuffer(2), Date.prototype),
    new Uint8Array(2),
    new Uint8Array(new SharedArrayBuffer(2)),
  ];
  for (const value of values) {
    expect(brand.isArrayBufferBrand(value)).toBe(types.isArrayBuffer(value));
    expect(brand.isSharedArrayBufferBrand(value)).toBe(types.isSharedArrayBuffer(value));
    expect(brand.isAnyArrayBufferBrand(value)).toBe(types.isAnyArrayBuffer(value));
  }
});
