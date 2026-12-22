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

describe("export stream opening and encoding", () => {
  it("opens the cursor on the first read, and never for a stream cancelled unread", async () => {
    const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
    try {
      await db.execute("CREATE TABLE t (id INT PRIMARY KEY)");
      await db.execute("INSERT INTO t VALUES (1), (2)");
      let opened = 0;
      const source = {
        cursor: (...args: Parameters<typeof db.cursor>) => {
          opened += 1;
          return db.cursor(...args);
        },
      };
      for (const make of [streamCsv, streamNdjson]) {
        opened = 0;
        const unread = make(source, "SELECT id FROM t");
        await Promise.resolve();
        expect(opened).toBe(0);
        await unread.cancel();
        expect(opened).toBe(0);
        const read = make(source, "SELECT id FROM t ORDER BY id");
        expect(opened).toBe(0);
        const text = await collectText(read);
        expect(opened).toBe(1);
        expect(text).toBe(make === streamCsv ? "id\r\n1\r\n2\r\n" : '{"id":1}\n{"id":2}\n');
      }
    } finally {
      await db.close();
    }
  });

  it("writes no blank header line for a result with no columns", async () => {
    const frame = {
      columns: [],
      tuples: () => [[], []],
    };
    const source = {
      cursor: () =>
        (async function* () {
          yield frame;
        })() as never,
    };
    // Two zero-width records, and no header line before them.
    expect(await collectText(streamCsv(source, "SELECT"))).toBe("\r\n\r\n");
  });

  it("encodes every scalar in NDJSON exactly, arrays included", async () => {
    const frame = {
      columns: ["n", "b", "big", "d", "bytes", "arr", "s"].map((name) => ({ name })),
      tuples: () => [
        [
          null,
          true,
          12345678901234567890n,
          new Date(Date.UTC(2024, 0, 2, 3, 4, 5)),
          Uint8Array.of(0, 15, 16, 255),
          [1, [2, null]],
          'q"',
        ],
      ],
    };
    const source = {
      cursor: () =>
        (async function* () {
          yield frame;
        })() as never,
    };
    expect(await collectText(streamNdjson(source, "SELECT"))).toBe(
      '{"n":null,"b":true,"big":12345678901234567890,"d":"2024-01-02T03:04:05.000Z",' +
        '"bytes":"\\\\x000f10ff","arr":[1,[2,null]],"s":"q\\""}\n',
    );
  });
});
