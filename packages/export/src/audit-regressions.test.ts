import { describe, expect, it, vi } from "vitest";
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

  it("rejects empty, quote, newline, and multi-char delimiters before opening a cursor", () => {
    const source = {
      cursor: vi.fn(() => {
        throw new Error("must not start");
      }),
    };
    for (const delimiter of ["", '"', "\n", "ab"])
      expect(() => streamCsv(source, "SELECT", { delimiter })).toThrow(RangeError);
    expect(source.cursor).not.toHaveBeenCalled();
  });

  it("emits duplicate SQL column labels positionally in CSV and last-wins in NDJSON", async () => {
    const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
    try {
      expect(await collectText(streamCsv(db, "SELECT 1 x, 2 x"))).toBe("x,x\r\n1,2\r\n");
      expect(await collectText(streamNdjson(db, "SELECT 1 x, 2 x"))).toBe('{"x":2}\n');
    } finally {
      await db.close();
    }
  });

  it("closes the cursor when NDJSON encounters non-finite numbers (NaN, Infinity, -Infinity)", async () => {
    for (const value of [Number.NaN, Number.POSITIVE_INFINITY, Number.NEGATIVE_INFINITY]) {
      let returned = false;
      const source = {
        cursor() {
          return (async function* () {
            try {
              yield { columns: [{ name: "n" }], tuples: () => [[value]] };
            } finally {
              returned = true;
            }
          })() as never;
        },
      };
      await expect(collectText(streamNdjson(source, "SELECT"))).rejects.toThrow(RangeError);
      expect(returned).toBe(true);
    }
  });

  it("enforces AbortSignal before opening a cursor and mid-stream for CSV and NDJSON", async () => {
    const preAborted = new AbortController();
    const preReason = new Error("pre-aborted export");
    preAborted.abort(preReason);
    const unopenedSource = {
      cursor: vi.fn(() => {
        throw new Error("cursor must not open when signal is already aborted");
      }),
    };
    await expect(
      collectText(streamCsv(unopenedSource, "SELECT 1", { signal: preAborted.signal })),
    ).rejects.toBe(preReason);
    await expect(
      collectText(streamNdjson(unopenedSource, "SELECT 1", { signal: preAborted.signal })),
    ).rejects.toBe(preReason);
    expect(unopenedSource.cursor).not.toHaveBeenCalled();

    for (const mode of ["csv", "ndjson"] as const) {
      const controller = new AbortController();
      const stopReason = new Error(`stop ${mode} mid-stream`);
      let returned = false;
      let nextCalls = 0;
      const bufferedSource = {
        cursor() {
          return {
            [Symbol.asyncIterator]() {
              return this;
            },
            async next() {
              nextCalls += 1;
              return {
                done: false as const,
                value: { columns: [{ name: "id" }], tuples: () => [[nextCalls]] },
              };
            },
            async return() {
              returned = true;
              return { done: true as const, value: undefined };
            },
          } as never;
        },
      };
      const readable =
        mode === "csv"
          ? streamCsv(bufferedSource, "SELECT id", { signal: controller.signal })
          : streamNdjson(bufferedSource, "SELECT id", { signal: controller.signal });
      const reader = readable.getReader();
      expect((await reader.read()).done).toBe(false);
      controller.abort(stopReason);
      await expect(reader.read()).rejects.toBe(stopReason);
      expect(returned).toBe(true);
      expect(nextCalls).toBe(1);
    }
  });
});
