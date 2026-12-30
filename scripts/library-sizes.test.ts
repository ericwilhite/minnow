import { describe, expect, it } from "vitest";
import { ENGINES, measure, type EngineSpec } from "./library-sizes.mjs";

function engine(id: string): EngineSpec {
  const spec = ENGINES.find((candidate) => candidate.id === id);
  if (spec === undefined) throw new Error(`Missing size comparison engine: ${id}`);
  return spec;
}

describe("compressed download budgets", () => {
  it("counts Turso's standalone browser bundle with its inline Wasm and worker", async () => {
    const turso = await measure(engine("turso"));
    expect(turso.assets).toHaveLength(1);
    expect(turso.totalGzipBytes).toBeGreaterThan(1024 * 1024);
  });

  it("bounds the 1.0 engine plus OPFS backend and stays well below PGlite", async () => {
    const [minnow, pglite] = await Promise.all([
      measure(engine("minnow")),
      measure(engine("pglite")),
    ]);

    expect(pglite.assets.map((asset) => asset.name)).toContain("pglite.wasm");
    expect(pglite.assets.map((asset) => asset.name)).toContain("initdb.wasm");
    // 1.0.0 measured: ~1,605.4 KiB gz (1,643,929 B), under a third of PGlite.
    expect(minnow.totalGzipBytes, "1.0 engine plus OPFS gzip bytes").toBeLessThanOrEqual(
      1_640 * 1024,
    );
    expect(minnow.totalGzipBytes, "1.0 engine vs PGlite").toBeLessThan(pglite.totalGzipBytes);
  });

  it("bounds the 1.0 auto worker, main-thread client, and SharedWorker broker", async () => {
    const base = engine("minnow");
    const [worker, client, broker] = await Promise.all([
      measure({ ...base, entrySource: 'export * from "@minnowdb/core/worker/auto";' }),
      measure({ ...base, entrySource: 'export * from "@minnowdb/core/client";' }),
      measure({ ...base, entrySource: 'export * from "@minnowdb/core/broker";' }),
    ]);

    // Main-thread page code only downloads the lightweight client (~73.5 KiB gz with columnar
    // batch packing and row-object transpose) and broker (~1.2 KiB gz).
    expect(client.totalGzipBytes, "1.0 main-thread client gzip bytes").toBeLessThanOrEqual(
      75 * 1024,
    );
    expect(broker.totalGzipBytes, "1.0 SharedWorker broker gzip bytes").toBeLessThanOrEqual(
      4 * 1024,
    );
    // Worker (OPFS + IndexedDB auto-select) + client + broker combined budget (~1,657.2 KiB gz measured).
    expect(
      worker.totalGzipBytes + client.totalGzipBytes + broker.totalGzipBytes,
      "1.0 worker + client + broker gzip bytes",
    ).toBeLessThanOrEqual(1_690 * 1024);
  });
});
