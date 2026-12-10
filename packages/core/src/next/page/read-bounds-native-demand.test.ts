/** Per-source sizing work and the widths used for admission. */
import fc from "fast-check";
import { expect, it, vi } from "vitest";
import { seedsFor } from "../../testing/seeds.js";
import { createReach, READ_DEMAND_COVERAGE_REACH } from "../../testing/reach.js";
import { type ColumnChunk, PageEncoding } from "../format/manifest.js";
import { encodeGroupRoot } from "../format/manifest-codec.js";
import { xxHash32 } from "../hash/xxhash32.js";
import { Governor } from "../memory/governor.js";
import { encodeDirectory } from "./directory.js";
import { boundSource } from "./read-bounds.js";
import { ChunkReader, dataAddress } from "./reader.js";
import { defined, openChunk, writeGroup, type Written } from "./test-support.js";

async function textBound({ space, group }: Written, chunk: ColumnChunk, single: boolean) {
  const bytes = encodeGroupRoot({
    rowCount: group.rowCount,
    columns: [chunk],
    rowIds: { kind: "dense" },
  });
  const root = defined((await space.beginWrite("sizing").write([bytes])).blobs[0]);
  const governor = new Governor(16 << 20),
    pages = space.view({ cache: false });
  try {
    return await boundSource(
      {
        pages,
        table: () => ({
          columns: [{ id: 1 }],
          segments: [{ kind: "group", rowCount: group.rowCount, group: { root } }],
        }),
      },
      {
        id: 1,
        tableId: 1,
        columns: [1],
        types: [chunk.type],
        rows: null,
        stagingBytes: 0,
        windowBytes: 0,
        batchRows: 1,
        ...(single ? { singleValueBound: true } : {}),
      },
      governor,
      new AbortController().signal,
      1,
    );
  } finally {
    expect(pages.leased).toBe(0);
    expect(governor.usedBytes).toBe(0);
  }
}

it.each([false, true])(
  "sizes a mixed text chunk once per dictionary entry (plain widest: %s)",
  async (plainWidest) => {
    const type = { kind: "text" } as const;
    const encoder = new TextEncoder();
    const dictionaryValue = encoder.encode(plainWidest ? "é" : "é".repeat(10));
    const repeated = Array.from({ length: 4096 }, (_, k) =>
      k % 7 === 0 ? null : k % 3 === 0 ? dictionaryValue : encoder.encode("x"),
    );
    // The first pages fit a two-entry dictionary. The unique tail forces plain storage in the same chunk.
    const tail = Array.from({ length: 16 }, (_, k) => encoder.encode(`plain-${String(k)}`));
    const written = await writeGroup([{ type, values: [...repeated, ...tail] }], {
      dictionaryEntries: 2,
    });
    const widths = vi.spyOn(ChunkReader.prototype, "varlenBytes");
    try {
      const bound = await textBound(written, defined(written.group.columns[0]), true);
      expect(bound.valueBytes).toBe(Math.max(dictionaryValue.length, ...tail.map((v) => v.length)));
      expect(widths.mock.calls.length, "only the plain tail needs row widths").toBeLessThanOrEqual(
        tail.length,
      );
    } finally {
      widths.mockRestore();
    }
  },
);

it("keeps the inflated page and batch sum in the bound and validates dictionary codes", async () => {
  const encoder = new TextEncoder(),
    long = encoder.encode("é".repeat(10)),
    short = encoder.encode("x");
  const values = Array.from({ length: 4096 }, (_, k) =>
    k % 7 === 0 ? null : k % 3 === 0 ? long : short,
  );
  const written = await writeGroup([{ type: { kind: "text" }, values }]);
  const chunk = defined(written.group.columns[0]),
    reader = await openChunk(written.space, chunk);
  const directory = reader.directory,
    entry = defined(directory.pages[0]);
  reader.close();
  expect(directory.pages).toHaveLength(1);
  expect(entry.encoding).toBe(PageEncoding.dictionary);
  const at = dataAddress(chunk.data) + entry.offset;
  const raw = written.space.bytes.slice(at, at + entry.length);
  // A valid gzip code page below the writer's optional compression threshold.
  const stream = new Blob([raw]).stream().pipeThrough(new CompressionStream("gzip"));
  const compressed = new Uint8Array(await new Response(stream).arrayBuffer());
  const stored = new Uint8Array(4 + compressed.length);
  new DataView(stored.buffer).setUint32(0, raw.length, true);
  stored.set(compressed, 4);
  const replace = async (payload: Uint8Array, encoding: number) => {
    expect(payload.length).toBeLessThanOrEqual(raw.length);
    written.space.write(at, payload);
    const pages = [{ ...entry, encoding, length: payload.length, checksum: xxHash32(payload) }];
    const bytes = encodeDirectory({ ...directory, pages });
    return {
      ...chunk,
      directory: defined(
        (await written.space.beginWrite("test directory").write([bytes])).blobs[0],
      ),
    };
  };
  const zipped = await replace(stored, entry.encoding | PageEncoding.gzip);
  const single = await textBound(written, zipped, true);
  expect(single.valueBytes).toBe(long.length);
  const batch = await textBound(written, zipped, false);
  expect(batch.valueBytes).toBe(values.reduce((sum, v) => sum + (v?.length ?? 0), 0));
  // Only the logical width differs. Both reads must hold the same inflated page.
  expect(single.bytes).toBe(batch.bytes);
  // The page header and payload agree, but code 2 is outside the dictionary. Rehash it so only
  // structural validation, not the checksum, can catch it.
  expect(raw[3]).toBe(1);
  new DataView(raw.buffer).setUint32(8, 2, true);
  raw[raw.length - 1] = 2;
  const forged = await replace(raw, entry.encoding);
  await expect(textBound(written, forged, true)).rejects.toThrow(/outside the dictionary/u);
});

it.each(seedsFor("next-read-demand-coverage", [0xb9e21, 0xb9e22]))(
  "uses complete hint unions and preserves partial source coverage seed %i",
  async (seed) => {
    const reach = createReach("read demand coverage", READ_DEMAND_COVERAGE_REACH);
    await fc.assert(
      fc.asyncProperty(
        fc.array(fc.integer({ min: 0, max: 2048 }), { minLength: 3, maxLength: 80 }),
        fc.boolean(),
        async (widths, prefix) => {
          reach.beginHistory();
          const total = widths.reduce((sum, width) => sum + width + 32, 0),
            target = total + 8192,
            governor = new Governor(8 << 20),
            signal = new AbortController().signal;
          const view = {
            pages: {
              peek: () => null,
              read: () => {
                throw Error("resident sizing must not read storage");
              },
            },
            table: () => ({
              columns: [{ id: 1 }],
              segments: [
                {
                  kind: "memory" as const,
                  rowCount: widths.length,
                  liveRowCount: widths.length,
                  readHint: (request: {
                    startRow: number;
                    maxRows: number;
                    targetBytes: number;
                  }) => {
                    const count = Math.min(request.maxRows, widths.length - request.startRow);
                    return {
                      rowCount: count,
                      outputBytes: widths
                        .slice(request.startRow, request.startRow + count)
                        .reduce((sum, width) => sum + width + 32, 0),
                      residentBytes: 0,
                      scratchBytes: 512 + 8 * count,
                      ioBytes: 0,
                    };
                  },
                },
              ],
            }),
          };
          const source = {
            id: 1,
            tableId: 1,
            columns: [1],
            types: [{ kind: "text" as const }],
            windowBytes: 0,
            stagingBytes: 0,
            rows: prefix ? 2 : null,
          };
          const bound = await boundSource(view, source, governor, signal, target);
          if (prefix) {
            expect(bound.progress).toBeGreaterThanOrEqual(4 * target);
            reach.reach("physical prefix is not complete chunk");
          } else {
            expect(bound.valueBytes).toBe(total);
            expect(bound.progress).toBe(Math.max(65536, 4 * total));
            for (let from = 0; from < widths.length; from++)
              for (let end = from + 1; end <= widths.length; end++) {
                const part = widths.slice(from, end).reduce((sum, width) => sum + width + 32, 0);
                expect(part).toBeLessThanOrEqual(bound.valueBytes ?? 0);
              }
            reach.reach("whole chunk covers every subinterval");
            reach.reach("unused byte target not retained");
          }
          const partial = await boundSource(
            view,
            { ...source, rows: null, batchRows: 1 },
            governor,
            signal,
            target,
            1,
          );
          // The independently summed complete source bounds every shifted interval,
          // even when each sizing request only visits one row. No target floor is
          // needed once the union of all row hints covers the physical source.
          // ReadBound.valueBytes is a logical value bound, not the sum of the
          // source. Each one-row hint has exactly the independent width +32.
          expect(partial.valueBytes).toBe(Math.max(...widths.map((width) => width + 32)));
          expect(partial.batchRows).toBe(1);
          expect(partial.progress).toBe(Math.max(65536, 4 * total));
          const whole = prefix
            ? await boundSource(view, { ...source, rows: null }, governor, signal, target)
            : bound;
          expect(partial.bytes).toBeLessThanOrEqual(whole.bytes);
          for (let from = 0; from < widths.length; from++)
            for (let end = from + 1; end <= widths.length; end++) {
              const part = widths.slice(from, end).reduce((sum, width) => sum + width + 32, 0);
              expect(part).toBeLessThanOrEqual(whole.valueBytes ?? 0);
            }
          reach.reach("one-row hints cover whole source");
          expect(governor.usedBytes).toBe(0);
          reach.reach("zero sizing credits");
        },
      ),
      { seed, numRuns: 24 },
    );
    reach.assertReached();
  },
);
