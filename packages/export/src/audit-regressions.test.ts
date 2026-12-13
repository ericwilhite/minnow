import { describe, expect, it } from "vitest";
import { MinnowDatabase } from "@minnowdb/core";
import { MemoryBackend } from "@minnowdb/core/storage/memory";
import { streamCsv, streamNdjson } from "./index.js";

async function collectText(stream: ReadableStream<Uint8Array>): Promise<string> {
  const reader = stream.getReader();
  const chunks: Uint8Array[] = [];
  for (;;) {
    const next = await reader.read();
    if (next.done) break;
    chunks.push(next.value);
  }
  const total = chunks.reduce((n, c) => n + c.byteLength, 0);
  const joined = new Uint8Array(total);
  let offset = 0;
  for (const chunk of chunks) {
    joined.set(chunk, offset);
    offset += chunk.byteLength;
  }
  return new TextDecoder().decode(joined);
}

describe("export P1 audit regressions", () => {
  it("emits CSV header on 0-row queries when header is true", async () => {
    const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
    try {
      await db.execute("CREATE TABLE empty_t (id INT PRIMARY KEY, name TEXT)");
      const csv = await collectText(streamCsv(db, "SELECT id, name FROM empty_t"));
      expect(csv).toBe("id,name\r\n");
      const noHeader = await collectText(
        streamCsv(db, "SELECT id, name FROM empty_t", { header: false }),
      );
      expect(noHeader).toBe("");
    } finally {
      await db.close();
    }
  });

  it("forwards prefetchBytes to source.cursor", async () => {
    let seenPrefetch: number | undefined;
    const source = {
      cursor(_sql: string, _params?: readonly unknown[], options?: { prefetchBytes?: number }) {
        seenPrefetch = options?.prefetchBytes;
        return (async function* () {
          // empty
        })();
      },
    };
    await collectText(streamNdjson(source, "SELECT 1", { prefetchBytes: 131072 }));
    expect(seenPrefetch).toBe(131072);
  });

  it("deduplicates duplicate SQL column names last-wins in NDJSON", async () => {
    const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
    try {
      const ndjson = await collectText(streamNdjson(db, "SELECT 1 AS a, 2 AS a, 'ok' AS b"));
      expect(ndjson.trim()).toBe('{"a":2,"b":"ok"}');
    } finally {
      await db.close();
    }
  });

  it("handles cancel() cleanly while iterator.next() is in flight", async () => {
    let resolveNext!: (value: IteratorResult<{ columns: []; tuples: () => [] }>) => void;
    let markStarted!: () => void;
    const nextStarted = new Promise<void>((resolve) => {
      markStarted = resolve;
    });
    let returned = false;
    const source = {
      cursor() {
        return {
          [Symbol.asyncIterator]() {
            return this;
          },
          next: () =>
            new Promise<IteratorResult<{ columns: []; tuples: () => [] }>>((resolve) => {
              resolveNext = resolve;
              markStarted();
            }),
          return: () => {
            returned = true;
            return Promise.resolve({ done: true as const, value: undefined });
          },
        };
      },
    };
    const stream = streamNdjson(source, "SELECT 1");
    const reader = stream.getReader();
    const pendingRead = reader.read();
    await nextStarted;
    const cancelPromise = reader.cancel("done");
    resolveNext({ done: true, value: undefined });
    await cancelPromise;
    await pendingRead;
    expect(returned).toBe(true);
  });
});
