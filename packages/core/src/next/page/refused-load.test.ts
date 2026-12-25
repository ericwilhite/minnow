/**
 * A page load whose memory is refused gives back everything it took (page/reader.ts).
 *
 * Law (storage/extents.ts `ByteBudget`, `allocateOr`): a budget refuses by returning false, or by
 * throwing, as the write path's does (write/budget.ts), so that the owner of the whole step can wait
 * and try again. Either way the reader keeps no charge, no lease and no pin once it is closed: a
 * lease that is never released is memory no statement can use again.
 *
 * Every allocation of a load is refused in turn, both ways.
 */
import { describe, expect, it } from "vitest";
import { PageEncoding } from "../format/manifest.js";
import { KeyBatch } from "../keys/key-encoding.js";
import type { ByteBudget } from "../storage/extents.js";
import { InflatedPageCache } from "./inflated-cache.js";
import { ChunkReader } from "./reader.js";
import { UNLIMITED, defined, writeGroup } from "./test-support.js";

/** The write path's refusal (write/budget.ts `MetadataPressure`), not one the reader knows. */
class Pressure extends Error {}

type Refusal = "returns false" | "throws";

/** Refuses allocation number `refused` (from 0) and counts what is charged. */
function refusingBudget(refused: number, refusal: Refusal) {
  const seen = { allocations: 0, charged: 0 };
  const budget: ByteBudget = {
    allocate: (bytes) => {
      if (seen.allocations++ === refused) {
        if (refusal === "throws") throw new Pressure();
        return false;
      }
      seen.charged += bytes;
      return true;
    },
    free: (bytes) => {
      seen.charged -= bytes;
    },
  };
  return { seen, budget };
}

async function gzipGroup() {
  const encoder = new TextEncoder();
  const text = (distinct: number) =>
    Array.from({ length: 3_000 }, (_, row) =>
      encoder.encode(`event ${String(row % distinct)} ${"ok ".repeat(8)}`),
    );
  const written = await writeGroup(
    [
      { type: { kind: "text" }, values: text(9) },
      { type: { kind: "text" }, values: text(3_000) },
      {
        type: { kind: "int32", bits: 32 },
        values: Array.from({ length: 3_000 }, (_, row) => row % 7),
      },
    ],
    { dictionaryEntries: 9, pageBytes: 32 * 1024, rawPageBytes: 32 * 1024, gzip: true },
  );
  return { space: written.space, chunks: written.group.columns.map((chunk) => defined(chunk)) };
}

/** How the pages reach the reader: by reads, from the block cache, or from the inflated cache. */
type Source =
  "reads" | "stored pages cached" | "inflated pages cached" | "some inflated pages cached";
type Load = "load" | "loadTogether";

const cases = (["returns false", "throws"] as const).flatMap((refusal) =>
  (["load", "loadTogether"] as const).flatMap((load) =>
    (
      [
        "reads",
        "stored pages cached",
        "inflated pages cached",
        "some inflated pages cached",
      ] as const
    ).map((source) => [load, source, refusal] as const),
  ),
);

describe("a load refused memory gives back what it took", () => {
  it.each(cases)("%s, %s, the budget %s", async (load: Load, source: Source, refusal: Refusal) => {
    const { space, chunks } = await gzipGroup();
    const view = space.view({
      cache: source === "stored pages cached" || source === "inflated pages cached",
    });
    const cached = { used: 0 };
    const inflated = new InflatedPageCache(() => ({
      charge: (bytes) => ((cached.used += bytes), true),
      release: (bytes) => {
        cached.used -= bytes;
      },
    }));
    const allPages = (reader: ChunkReader) => reader.directory.pages.map((_, page) => page);
    const run = async (budget: ByteBudget, pagesOf = allPages) => {
      const readers: ChunkReader[] = [];
      try {
        for (const chunk of chunks)
          readers.push(await ChunkReader.open(view, chunk, { budget, inflated }));
        if (load === "loadTogether")
          await ChunkReader.loadTogether(
            readers.map((reader) => ({ reader, pages: pagesOf(reader) })),
          );
        else for (const reader of readers) await reader.load(pagesOf(reader));
      } finally {
        for (const reader of readers) reader.close();
      }
    };
    const warm = async () => {
      inflated.evict(Infinity);
      if (source === "some inflated pages cached") await run(UNLIMITED, () => [0]);
      else if (source !== "reads") await run(UNLIMITED);
      if (source === "stored pages cached") inflated.evict(Infinity);
    };
    await warm();

    for (let refused = 0; ; refused++) {
      const { seen, budget } = refusingBudget(refused, refusal);
      let error: unknown = null;
      try {
        await run(budget);
      } catch (thrown) {
        error = thrown;
      }
      const left = {
        charged: seen.charged,
        leased: view.leased,
        // A page still pinned is resident but cannot be evicted.
        pinned: inflated.residentBytes - inflated.evictableBytes,
      };
      expect(left, `allocation ${String(refused)}`).toEqual({ charged: 0, leased: 0, pinned: 0 });
      await warm();
      if (seen.allocations <= refused) {
        expect(error).toBeNull();
        // Every open, then the pages.
        expect(refused).toBeGreaterThan(chunks.length);
        break;
      }
      // (A cached page whose charge is refused by false is read instead.)
      if (refusal === "throws") expect(error).toBeInstanceOf(Pressure);
    }
  });

  it("covers gzip pages, several to a lease, and a dictionary", async () => {
    const { chunks, space } = await gzipGroup();
    const gzipped: number[] = [];
    let dictionaries = 0;
    for (const chunk of chunks) {
      const reader = await ChunkReader.open(space, chunk, { budget: UNLIMITED });
      const { pages, dictionary } = reader.directory;
      gzipped.push(pages.filter((page) => (page.encoding & PageEncoding.gzip) !== 0).length);
      if (dictionary !== null) dictionaries++;
      reader.close();
    }
    expect(Math.max(...gzipped)).toBeGreaterThan(1);
    expect(dictionaries).toBeGreaterThan(0);
  });
});

it.each(["returns false", "throws"] as const)(
  "a key batch refused its offsets holds nothing when the budget %s",
  (refusal) => {
    for (const refused of [0, 1]) {
      const { seen, budget } = refusingBudget(refused, refusal);
      expect(() => new KeyBatch(budget)).toThrow();
      expect(seen).toEqual({ allocations: refused + 1, charged: 0 });
    }
  },
);
