import type { QueryRow, QueryValue } from "../types.js";
import { describe, expect, it } from "vitest";
import { describeValue, formatForInput } from "../values.js";
import { rowToJson, toCsv, toInsertSql, toJson } from "./serialize.js";

const columns = ["id", "name", "at", "ok", "note"];
const rows = [
  {
    id: 1,
    name: 'say "hi", please',
    at: new Date("2026-01-05T10:30:00.250Z"),
    ok: true,
    note: null,
  },
  { id: 2, name: "two\nlines", at: null, ok: false, note: "x" },
];

const nextColumns = ["big", "neg", "bin", "emptyBin", "arr", "emptyArr"];
const nextRow = {
  big: 9007199254740993n,
  neg: -9223372036854775808n,
  bin: new Uint8Array([0x00, 0x0f, 0xde, 0xad, 0xbe, 0xef]),
  emptyBin: new Uint8Array(0),
  arr: [
    [1n, 9007199254740993n],
    [null, new Uint8Array([0xde, 0xad])],
    ["it's", true],
  ],
  emptyArr: [],
} as unknown as QueryRow;

describe("toCsv", () => {
  it("quotes fields that carry the delimiter, quotes, or newlines, and leaves NULL empty", () => {
    expect(toCsv(columns, rows)).toBe(
      'id,name,at,ok,note\n1,"say ""hi"", please",2026-01-05T10:30:00.250Z,true,\n2,"two\nlines",,false,x\n',
    );
  });

  it("uses a tab delimiter for spreadsheet paste, quoting only what tabs need", () => {
    expect(toCsv(["a", "b"], [{ a: "x,y", b: "p\tq" }], "\t")).toBe('a\tb\nx,y\t"p\tq"\n');
  });

  it("serializes 1.0 bigint, Uint8Array (BYTEA), and nested arrays cleanly", () => {
    expect(toCsv(nextColumns, [nextRow])).toBe(
      'big,neg,bin,emptyBin,arr,emptyArr\n9007199254740993,-9223372036854775808,\\x000fdeadbeef,\\x,"[[1,9007199254740993],[null,""\\\\xdead""],[""it\'s"",true]]",[]\n',
    );
  });
});

describe("toJson", () => {
  it("writes an array of objects in column order with ISO dates", () => {
    expect(JSON.parse(toJson(columns, rows))).toEqual([
      { id: 1, name: 'say "hi", please', at: "2026-01-05T10:30:00.250Z", ok: true, note: null },
      { id: 2, name: "two\nlines", at: null, ok: false, note: "x" },
    ]);
  });

  it("writes one row as a bare object", () => {
    expect(JSON.parse(rowToJson(["a", "b"], { a: 1, b: null }))).toEqual({ a: 1, b: null });
  });

  it("serializes 1.0 bigint (> 2^53), Uint8Array, and nested arrays without throwing", () => {
    const json = toJson(nextColumns, [nextRow]);
    expect(json).toContain('"big": 9007199254740993');
    expect(json).toContain('"neg": -9223372036854775808');
    expect(json).toContain('"bin": "\\\\x000fdeadbeef"');
    expect(json).toContain('"emptyBin": "\\\\x"');
    expect(json).toContain('"emptyArr": []');
    const parsed = JSON.parse(json) as Array<Record<string, unknown>>;
    expect(parsed).toHaveLength(1);
    expect(parsed[0]?.bin).toBe("\\x000fdeadbeef");
    expect(parsed[0]?.emptyBin).toBe("\\x");
    expect(parsed[0]?.emptyArr).toEqual([]);
    expect((parsed[0]?.arr as unknown[][])[1]).toEqual([null, "\\xdead"]);
    expect((parsed[0]?.arr as unknown[][])[2]).toEqual(["it's", true]);

    const single = rowToJson(["big", "bin", "arr"], nextRow);
    expect(single).toContain('"big": 9007199254740993');
    expect(single.startsWith("{\n")).toBe(true);
    expect(JSON.parse(single)).toMatchObject({ bin: "\\x000fdeadbeef" });
  });
});

describe("toInsertSql", () => {
  it("types every literal by its value and quotes names that need it", () => {
    expect(
      toInsertSql(
        "odd names",
        ["id", "when", "x y"],
        [{ id: 1, when: new Date(0), "x y": "it's" }],
      ),
    ).toBe(
      `INSERT INTO "odd names" (id, "when", "x y") VALUES (1, TIMESTAMP '1970-01-01T00:00:00.000Z', 'it''s');`,
    );
    expect(toInsertSql("t", ["a"], [{ a: null }, { a: false }])).toBe(
      "INSERT INTO t (a) VALUES (NULL);\nINSERT INTO t (a) VALUES (FALSE);",
    );
  });

  it("emits exact integer, BYTEA hex, and ARRAY literals for 1.0 values", () => {
    expect(toInsertSql("events", nextColumns, [nextRow])).toBe(
      `INSERT INTO events (big, neg, bin, "emptyBin", arr, "emptyArr") VALUES (9007199254740993, -9223372036854775808, '\\x000fdeadbeef', '\\x', ARRAY[ARRAY[1, 9007199254740993], ARRAY[NULL, '\\xdead'], ARRAY['it''s', TRUE]], '{}');`,
    );
  });
});

describe("1.0 value formatting", () => {
  it("formats bigint, Uint8Array, and nested arrays in formatForInput and describeValue", () => {
    const big = 9007199254740993n as unknown as QueryValue;
    const bytes = new Uint8Array([0x00, 0xde, 0xad]) as unknown as QueryValue;
    const nested = [
      [1n, 9007199254740993n],
      [null, new Uint8Array([0x0f])],
    ] as unknown as QueryValue;

    expect(formatForInput(big)).toBe("9007199254740993");
    expect(formatForInput(bytes)).toBe("\\x00dead");
    expect(formatForInput(nested)).toBe('[[1,9007199254740993],[null,"\\\\x0f"]]');

    expect(describeValue(big)).toBe("9007199254740993");
    expect(describeValue(bytes)).toBe("\\x00dead");
    expect(describeValue(nested)).toBe('[[1,9007199254740993],[null,"\\\\x0f"]]');
  });
});

describe("toCsv options", () => {
  it("omits the header on request and matches the joined form otherwise", () => {
    const rows = [
      { a: 1, b: "x,y" },
      { a: null, b: 'q"t' },
    ];
    expect(toCsv(["a", "b"], rows)).toBe('a,b\n1,"x,y"\n,"q""t"\n');
    expect(toCsv(["a", "b"], rows, ",", { includeHeader: false })).toBe('1,"x,y"\n,"q""t"\n');
    expect(toCsv([], [{}, {}])).toBe("\n\n\n");
    expect(toCsv(["a"], [], "\t")).toBe("a\n");
  });
});
