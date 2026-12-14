import { describe, expect, it } from "vitest";
import { GZIP_MIN_PAGE_BYTES, gzipPage } from "./gzip.js";

describe("gzipPage", () => {
  it("returns null gracefully when CompressionStream is unavailable", async () => {
    const compressible = new Uint8Array(GZIP_MIN_PAGE_BYTES * 2).fill(0x41);
    const descriptor = Object.getOwnPropertyDescriptor(globalThis, "CompressionStream");
    Object.defineProperty(globalThis, "CompressionStream", {
      value: undefined,
      configurable: true,
      writable: true,
    });
    try {
      expect(await gzipPage(compressible)).toBeNull();
    } finally {
      if (descriptor !== undefined)
        Object.defineProperty(globalThis, "CompressionStream", descriptor);
    }
  });
});
