/**
 * A load refused part of the way (page/reader.ts). Law: `ChunkReader.isLoaded` says whether a page
 * can be decoded, so a caller that loads what is not loaded, then decodes, never decodes too early.
 * A load takes its pages before their dictionary, so a refusal can leave the codes alone.
 */
import { expect, it } from "vitest";
import type { ByteBudget } from "../storage/extents.js";
import { defined, openChunk, targetFor, valueAt, writeGroup } from "./test-support.js";

it("a dictionary page is not loaded until its dictionary is", async () => {
  const encoder = new TextEncoder();
  const values = Array.from({ length: 500 }, (_, row) =>
    encoder.encode(`${String(row % 9)} ${"word ".repeat(200)}`),
  );
  const { space, group } = await writeGroup([{ type: { kind: "text" }, values }]);
  let room = Infinity;
  const budget: ByteBudget = {
    allocate: (bytes) => bytes <= room && ((room -= bytes), true),
    free: (bytes) => {
      room += bytes;
    },
  };
  const reader = await openChunk(space, defined(group.columns[0]), budget);
  const [page] = reader.directory.pages;
  const { dictionary } = reader.directory;
  if (page === undefined || dictionary === null) throw new Error("expected a dictionary chunk");
  const missing = (): number[] =>
    reader.directory.pages.flatMap((_, k) => (reader.isLoaded(k) ? [] : [k]));
  // Room for the codes, not for the dictionary.
  room =
    reader.directory.pages.reduce((sum, entry) => sum + entry.length, 0) + dictionary.length - 1;
  await expect(reader.load(missing())).rejects.toMatchObject({ code: "MINNOW_READ_DENIED" });
  expect(reader.dictionary).toBeNull();
  expect(missing()).not.toEqual([]);

  room = Infinity;
  await reader.load(missing());
  expect(missing()).toEqual([]);
  const target = targetFor(reader, 500, reader.varlenBytes(0, 500));
  reader.decodeRange(0, 500, target, 0);
  expect(Array.from({ length: 500 }, (_, row) => valueAt(target, row))).toEqual(values);
  reader.close();
});
