/** The default owner memory cap follows the device's reported memory; an explicit cap wins. */
import { afterEach, expect, it } from "vitest";
import { MemoryBackend } from "../storage/memory-store.js";
import {
  DEFAULT_MEMORY_LIMIT_BYTES,
  defaultMemoryLimitBytes,
  openNativeOwner,
} from "./native-boot.js";

const MiB = 1024 * 1024;

/** Reports `deviceMemory` on the real global `navigator` (Node's has none), as Chromium does. */
function reportDeviceMemory(value: number): void {
  Object.defineProperty(navigator, "deviceMemory", { value, configurable: true });
}

afterEach(() => {
  delete (navigator as { deviceMemory?: number }).deviceMemory;
});

it("scales the default cap down on devices that report 4 GiB or less", () => {
  // Chromium's reported values (0.25–8 GiB), then values no platform reports.
  const expected: Array<[unknown, number]> = [
    [0.25, 64 * MiB],
    [0.5, 64 * MiB],
    [1, 64 * MiB],
    [2, 64 * MiB],
    [4, 128 * MiB],
    [8, DEFAULT_MEMORY_LIMIT_BYTES],
    [16, DEFAULT_MEMORY_LIMIT_BYTES],
    [undefined, DEFAULT_MEMORY_LIMIT_BYTES],
    [0, DEFAULT_MEMORY_LIMIT_BYTES],
    [-1, DEFAULT_MEMORY_LIMIT_BYTES],
    [Number.NaN, DEFAULT_MEMORY_LIMIT_BYTES],
    ["2", DEFAULT_MEMORY_LIMIT_BYTES],
  ];
  for (const [deviceMemory, cap] of expected)
    expect([deviceMemory, defaultMemoryLimitBytes(deviceMemory)]).toEqual([deviceMemory, cap]);
  expect(DEFAULT_MEMORY_LIMIT_BYTES).toBe(256 * MiB);
  // No report (Node, Firefox, Safari): the desktop default.
  expect(defaultMemoryLimitBytes()).toBe(DEFAULT_MEMORY_LIMIT_BYTES);
});

it("boots an owner with the device default when memoryLimitBytes is omitted, and an explicit cap wins", async () => {
  reportDeviceMemory(2);
  const small = await openNativeOwner({ backend: new MemoryBackend() });
  try {
    expect(small.governor.capBytes).toBe(64 * MiB);
  } finally {
    await small.close();
  }
  const explicit = await openNativeOwner({
    backend: new MemoryBackend(),
    memoryLimitBytes: 300 * MiB,
  });
  try {
    expect(explicit.governor.capBytes).toBe(300 * MiB);
  } finally {
    await explicit.close();
  }
});
