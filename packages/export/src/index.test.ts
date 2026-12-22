import { describe, expect, it, vi } from "vitest";
import { MemoryBackend } from "@minnowdb/core/storage/memory";
import { MinnowDatabase, type Value } from "@minnowdb/core";
import {
  streamCsv,
  streamNdjson,
  type ExportCursorFrame,
  type QueryCursorSource,
} from "./index.js";

async function text(stream: ReadableStream<Uint8Array>): Promise<string> {
  return new TextDecoder().decode(await new Response(stream).arrayBuffer());
}

function fakeFrame(
  columns: readonly string[],
  tuples: ReadonlyArray<readonly unknown[]>,
): ExportCursorFrame {
  const cols = columns.map((name) => ({
    name,
    sqlType: "text",
    nullable: true,
    type: { kind: "text" as const },
  }));
  return {
    columns: cols,
    tuples: () => tuples as unknown as Value[][],
  };
}

describe("streaming exports", () => {
  it("escapes CSV fields once across query pages", async () => {
    const database = await MinnowDatabase.open({ backend: new MemoryBackend() });
    await database.execute(
      `CREATE TABLE items (id DOUBLE PRECISION PRIMARY KEY, note TEXT, created TIMESTAMPTZ)`,
    );
    await database.insert("items", [
      { id: -0, note: "plain", created: "2024-01-02T03:04:05.000Z" },
      { id: 2, note: 'comma, quote " and\nline', created: null },
      { id: 3, note: null, created: "1970-01-01T00:00:00.000Z" },
    ]);

    expect(
      await text(
        streamCsv(database, "SELECT id, note, created FROM items ORDER BY id", {
          batchSize: 1,
          nullValue: "NULL",
        }),
      ),
    ).toBe(
      'id,note,created\r\n-0,plain,2024-01-02T03:04:05.000000Z\r\n2,"comma, quote "" and\nline",NULL\r\n3,NULL,1970-01-01T00:00:00.000000Z\r\n',
    );
    await database.close();
  });

  it("emits exact NDJSON scalars and rejects values JSON cannot represent", async () => {
    let returned = false;
    const batches: ExportCursorFrame[] = [
      fakeFrame(["id", "at", "name"], [[-0, new Date(0), "Minnow"]]),
    ];
    const source: QueryCursorSource = {
      cursor() {
        return (async function* () {
          try {
            yield* batches;
            return undefined;
          } finally {
            returned = true;
          }
        })() as AsyncIterableIterator<ExportCursorFrame>;
      },
    };
    expect(await text(streamNdjson(source, "SELECT"))).toBe(
      '{"id":-0,"at":"1970-01-01T00:00:00.000Z","name":"Minnow"}\n',
    );
    expect(returned).toBe(true);

    batches[0] = fakeFrame(["value"], [[Number.NaN]]);
    returned = false;
    await expect(text(streamNdjson(source, "SELECT"))).rejects.toThrow(
      "NDJSON cannot represent NaN",
    );
    expect(returned).toBe(true);

    batches[0] = fakeFrame(["value"], [[new Date(Number.NaN)]]);
    returned = false;
    await expect(text(streamNdjson(source, "SELECT"))).rejects.toThrow(
      "Cannot export an invalid Date",
    );
    expect(returned).toBe(true);
  });

  it("serializes a Date without invoking cursor-controlled methods", async () => {
    const value = new Date("2026-08-25T12:34:56.789Z");
    Object.defineProperties(value, {
      getTime: {
        value: () => {
          throw new Error("cursor getTime must not run");
        },
      },
      toISOString: {
        value: () => {
          throw new Error("cursor toISOString must not run");
        },
      },
    });
    const source: QueryCursorSource = {
      cursor() {
        return (async function* () {
          yield fakeFrame(["at"], [[value]]);
          return undefined;
        })() as AsyncIterableIterator<ExportCursorFrame>;
      },
    };

    await expect(text(streamCsv(source, "SELECT"))).resolves.toBe(
      "at\r\n2026-08-25T12:34:56.789Z\r\n",
    );
  });

  it("keeps using captured Date intrinsics after the prototype changes", async () => {
    const value = new Date("2026-08-25T12:34:56.789Z");
    const getTime = vi.spyOn(Date.prototype, "getTime").mockImplementation(() => {
      throw new Error("mutated Date.prototype.getTime must not run");
    });
    const toISOString = vi.spyOn(Date.prototype, "toISOString").mockImplementation(() => {
      throw new Error("mutated Date.prototype.toISOString must not run");
    });
    try {
      const source: QueryCursorSource = {
        cursor() {
          return (async function* () {
            yield fakeFrame(["at"], [[value]]);
            return undefined;
          })() as AsyncIterableIterator<ExportCursorFrame>;
        },
      };
      await expect(text(streamNdjson(source, "SELECT"))).resolves.toBe(
        '{"at":"2026-08-25T12:34:56.789Z"}\n',
      );
    } finally {
      getTime.mockRestore();
      toISOString.mockRestore();
    }
  });

  it("cancels the underlying cursor when the readable stream is cancelled", async () => {
    let returned = false;
    const source: QueryCursorSource = {
      cursor() {
        let page = 0;
        return {
          next: async () => ({
            done: false as const,
            value: fakeFrame(["id"], [[page++]]),
          }),
          return: async () => {
            returned = true;
            return { done: true as const, value: undefined };
          },
          [Symbol.asyncIterator]() {
            return this;
          },
        } as AsyncIterableIterator<ExportCursorFrame>;
      },
    };
    const reader = streamCsv(source, "SELECT", { batchSize: 1 }).getReader();
    expect(new TextDecoder().decode((await reader.read()).value)).toBe("id\r\n0\r\n");
    await reader.cancel();
    expect(returned).toBe(true);
  });

  it("quotes exactly the fields holding the delimiter, a quote, CR or LF for any delimiter", async () => {
    // RFC 4180's rule, applied to every delimiter, including the characters a regular expression
    // character class treats specially.
    const values = [
      "a\\b",
      "a]b",
      "a^b",
      "a-b",
      "a|b",
      "a\tb",
      "a;b",
      "a🐟b",
      "a.b",
      "plain",
      'q"q',
      "c\rr",
      "l\nl",
    ];
    for (const delimiter of ["\\", "]", "^", "-", "|", "\t", ";", "🐟", ".", ","]) {
      const source: QueryCursorSource = {
        cursor() {
          return (async function* () {
            yield fakeFrame(
              ["v"],
              values.map((value) => [value]),
            );
            return undefined;
          })() as AsyncIterableIterator<ExportCursorFrame>;
        },
      };
      const expected = values.map((value) =>
        value.includes(delimiter) || /["\r\n]/u.test(value)
          ? `"${value.replaceAll('"', '""')}"`
          : value,
      );
      expect(
        await text(streamCsv(source, "SELECT", { delimiter, header: false, newline: "\n" })),
      ).toBe(`${expected.join("\n")}\n`);
    }
  });

  it("validates CSV options at the JavaScript boundary before opening a cursor", () => {
    let opened = false;
    const source: QueryCursorSource = {
      cursor() {
        return (async function* () {
          opened = true;
          yield fakeFrame([], []);
          return undefined;
        })() as AsyncIterableIterator<ExportCursorFrame>;
      },
    };
    expect(() => streamCsv(source, "SELECT", { delimiter: "ab" })).toThrow(
      "CSV delimiter must be one character",
    );
    expect(() => streamCsv(source, "SELECT", { delimiter: null as unknown as string })).toThrow(
      "CSV delimiter must be one character",
    );
    expect(() => streamCsv(source, "SELECT", { newline: "\r" as "\n" })).toThrow(
      "CSV newline must be LF or CRLF",
    );
    expect(() => streamCsv(source, "SELECT", { newline: null as unknown as "\n" })).toThrow(
      "CSV newline must be LF or CRLF",
    );
    expect(() => streamCsv(source, "SELECT", { nullValue: null as unknown as string })).toThrow(
      "CSV nullValue must be a string",
    );
    expect(() => streamCsv(source, "SELECT", { header: "yes" as unknown as boolean })).toThrow(
      "CSV header must be a boolean",
    );
    expect(opened).toBe(false);
  });

  it("serializes 1.0 bigint, Uint8Array (BYTEA), and nested array values in CSV and NDJSON", async () => {
    const bigPositive = 9007199254740993n;
    const bigNegative = -9223372036854775808n;
    const bytes = new Uint8Array([0x00, 0x0f, 0xde, 0xad, 0xbe, 0xef]);
    const emptyBytes = new Uint8Array(0);
    const nested = [
      [1n, bigPositive],
      [null, bytes],
      [new Date("2026-08-25T12:34:56.789Z"), "a,b"],
    ];
    const source: QueryCursorSource = {
      cursor() {
        return (async function* () {
          yield fakeFrame(
            ["big", "neg", "bin", "emptyBin", "arr"],
            [[bigPositive, bigNegative, bytes, emptyBytes, nested]],
          );
          return undefined;
        })() as AsyncIterableIterator<ExportCursorFrame>;
      },
    };

    const csv = await text(streamCsv(source, "SELECT"));
    expect(csv).toBe(
      'big,neg,bin,emptyBin,arr\r\n9007199254740993,-9223372036854775808,\\x000fdeadbeef,\\x,"[[1,9007199254740993],[null,""\\\\x000fdeadbeef""],[""2026-08-25T12:34:56.789Z"",""a,b""]]"\r\n',
    );

    const ndjson = await text(streamNdjson(source, "SELECT"));
    expect(ndjson).toBe(
      '{"big":9007199254740993,"neg":-9223372036854775808,"bin":"\\\\x000fdeadbeef","emptyBin":"\\\\x","arr":[[1,9007199254740993],[null,"\\\\x000fdeadbeef"],["2026-08-25T12:34:56.789Z","a,b"]]}\n',
    );
    const parsed = JSON.parse(ndjson) as Record<string, unknown>;
    expect(parsed.bin).toBe("\\x000fdeadbeef");
    expect(parsed.emptyBin).toBe("\\x");
  });

  it("rejects cyclic arrays and non-finite array elements during export", async () => {
    const cyclic: unknown[] = [];
    cyclic.push(cyclic);
    const cyclicSource: QueryCursorSource = {
      cursor() {
        return (async function* () {
          yield fakeFrame(["arr"], [[cyclic]]);
          return undefined;
        })() as AsyncIterableIterator<ExportCursorFrame>;
      },
    };
    await expect(text(streamNdjson(cyclicSource, "SELECT"))).rejects.toThrow("cyclic");
    await expect(text(streamCsv(cyclicSource, "SELECT"))).rejects.toThrow("cyclic");

    const nanArraySource: QueryCursorSource = {
      cursor() {
        return (async function* () {
          yield fakeFrame(["arr"], [[[1n, Number.NaN]]]);
          return undefined;
        })() as AsyncIterableIterator<ExportCursorFrame>;
      },
    };
    await expect(text(streamNdjson(nanArraySource, "SELECT"))).rejects.toThrow(
      "NDJSON cannot represent NaN",
    );
    expect(await text(streamCsv(nanArraySource, "SELECT"))).toBe('arr\r\n"[1,""NaN""]"\r\n');
  });

  it("rejects invalid dates in CSV and changing cursor columns in NDJSON", async () => {
    const badDateSource: QueryCursorSource = {
      cursor() {
        return (async function* () {
          yield fakeFrame(["d"], [[new Date(Number.NaN)]]);
          return undefined;
        })() as AsyncIterableIterator<ExportCursorFrame>;
      },
    };
    await expect(text(streamCsv(badDateSource, "SELECT"))).rejects.toThrow("invalid Date");

    const driftingSource: QueryCursorSource = {
      cursor() {
        return (async function* () {
          yield fakeFrame(["a"], [[1]]);
          yield fakeFrame(["b"], [[2]]);
          return undefined;
        })() as AsyncIterableIterator<ExportCursorFrame>;
      },
    };
    await expect(text(streamNdjson(driftingSource, "SELECT"))).rejects.toThrow(
      "Query cursor columns changed",
    );
  });

  it("stops immediately when AbortSignal aborts after the first chunk arrives", async () => {
    let returned = false;
    let yielded = 0;
    const source: QueryCursorSource = {
      cursor() {
        return {
          [Symbol.asyncIterator]() {
            return this;
          },
          async next() {
            yielded += 1;
            return { done: false, value: fakeFrame(["id"], [[yielded]]) };
          },
          async return() {
            returned = true;
            return { done: true, value: undefined };
          },
        };
      },
    };
    const aborter = new AbortController();
    const reader = streamCsv(source, "SELECT", { signal: aborter.signal }).getReader();
    const first = await reader.read();
    expect(first.done).toBe(false);
    aborter.abort(new DOMException("Cancelled", "AbortError"));
    await expect(reader.read()).rejects.toThrow(/Cancelled|AbortError/i);
    expect(yielded).toBe(1);
    expect(returned).toBe(true);
  });
});
