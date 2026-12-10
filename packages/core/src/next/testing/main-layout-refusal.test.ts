/**
 * A store in an earlier development layout is refused, typed, and left as it was (AGENTS.md: the
 * 1.0 rebuild's unreleased development formats are not supported predecessors; a refusal must not
 * mutate). The store is main's layout before #121 (manifest 16, commit body 9), written by main's
 * own code and frozen (`MAIN_LAYOUT_STORE`); this build writes manifest 17 and body 10. It is opened
 * through the ordinary write-path open over the simulated disk.
 *
 * The refusal comes from the extent space (`openExtentSpace`), before the write path opens. It
 * leaves nothing held, so a second open takes the lock and is refused the same way
 * (HARNESS_OPEN_LEASE: the harness kept the lease and its 8 MiB startup grant, and a second open
 * waited for the lock).
 */
import { expect, it } from "vitest";
import { MANIFEST_FORMAT_VERSION } from "../durable-format.js";
import type { SimBackend } from "../storage/sim-disk.js";
import { Harness, watchGrants } from "../write/test-support.js";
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
    {
      const written = bytes(contents);
      if (file.write(written, { at: 0 }) !== written.length) throw new Error("Short test write");
    }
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
  expect(
    await (h.backend as SimBackend).locks.query(),
    "the refused open let go of the lock",
  ).toEqual([]);
  expect(h.governor.usedBytes, "the refused open gave back its startup grant").toBe(0);
  // A secondary failure reporting the grant close must not hide the format refusal or skip the
  // lease release: the refusal comes first, then the close's failure. The first attempt above
  // exercises the ordinary, fault-free unwind.
  watchGrants(h.governor, (grant) => {
    if (grant.label !== "startup") return;
    const close = grant.close.bind(grant);
    grant.close = () => {
      close();
      throw new Error("startup close failed");
    };
  });
  await expect(h.open()).rejects.toMatchObject({
    name: "AggregateError",
    errors: [
      { name: "DurableFormatError", code: "MINNOW_FORMAT_UNSUPPORTED" },
      { message: "startup close failed" },
    ],
  });
  expect(await (h.backend as SimBackend).locks.query()).toEqual([]);
  expect(h.governor.usedBytes).toBe(0);
  expect(files()).toEqual(before);
  expect(h.disk.epoch).toBe(epoch + 2);
});
