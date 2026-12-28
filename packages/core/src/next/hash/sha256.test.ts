import { describe, expect, it } from "vitest";
import { sha256 } from "./sha256.js";

const hex = (bytes: Uint8Array): string => Buffer.from(bytes).toString("hex");
const platform = async (input: Uint8Array<ArrayBuffer>): Promise<string> =>
  hex(new Uint8Array(await crypto.subtle.digest("SHA-256", input)));

describe("sha256", () => {
  it("agrees with the platform's digest at every length around a block's padding", async () => {
    for (let length = 0; length <= 200; length++) {
      const input = Uint8Array.from({ length }, (_, k) => (k * 37 + length) & 0xff);
      expect(hex(sha256(input)), String(length)).toBe(await platform(input));
    }
    const long = new Uint8Array(70_000).fill(0xa5);
    expect(hex(sha256(long))).toBe(await platform(long));
  });
});
