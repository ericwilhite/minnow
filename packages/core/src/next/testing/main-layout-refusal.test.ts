/**
 * A store in an earlier development layout is refused, typed, and left as it was (AGENTS.md: the
 * 1.0 rebuild's unreleased development formats are not supported predecessors; a refusal must not
 * mutate). The store is main's layout before #121 (manifest 16, commit body 9), written by main's
 * own code and frozen (`MAIN_LAYOUT_STORE`); this build writes manifest 17 and body 10. It is opened
 * through the ordinary write-path open over the simulated disk.
 */
import { expect, it } from "vitest";
import { MANIFEST_FORMAT_VERSION } from "../durable-format.js";
import { Harness } from "../write/test-support.js";
import { MAIN_LAYOUT_STORE } from "./main-layout-store.test.fixture.js";

it("a store in main's development layout is refused, typed, and not changed", async () => {
  expect(MANIFEST_FORMAT_VERSION).toBeGreaterThan(16);
  const gzipped = Uint8Array.from(atob(MAIN_LAYOUT_STORE), (c) => c.charCodeAt(0));
  const json = await new Response(
    new Blob([gzipped]).stream().pipeThrough(new DecompressionStream("gzip")),
  ).text();
  const image = JSON.parse(json) as { epoch: number; files: Array<[string, string]> };
  const bytes = (base64: string) => Uint8Array.from(atob(base64), (c) => c.charCodeAt(0));
  const h = new Harness("strict", "sim", 1);
  h.disk.epoch = image.epoch;
  for (const [name, contents] of image.files) {
    const file = h.disk.open(name, true);
    file.write(bytes(contents), { at: 0 });
    file.flush();
    file.close();
  }
  // Every file's durable bytes and pending writes. The epoch record is the lease's fence, which
  // every open advances once before it opens a file (storage/sim-disk.ts `acquire`).
  const files = () =>
    [...h.disk.files].map(([name, file]) => [
      name,
      [...file.durable].join(","),
      file.pending.length,
    ]);
  const before = files();
  const epoch = h.disk.epoch;
  expect(image.files.find(([name]) => name === "root-1")?.[1].length).toBeGreaterThan(0);
  await expect(h.open()).rejects.toMatchObject({
    name: "DurableFormatError",
    code: "MINNOW_FORMAT_UNSUPPORTED",
  });
  expect(files()).toEqual(before);
  expect(h.disk.epoch).toBe(epoch + 1);
});
