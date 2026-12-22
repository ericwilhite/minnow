/** SQL TEXT retains every UTF8 character. PostgreSQL byte/length output is independent
 * authority; the FTS document bound counts the complete stored/rendered string.
 */
import fc from "fast-check";
import { PGlite } from "@electric-sql/pglite";
import { expect, it } from "vitest";
import { seedsFor } from "../../testing/seeds.js";
import { createReach, FTS_UTF8_BOM_REACH } from "../../testing/reach.js";
import { ftsValue } from "../exec/fts-value.js";
import { FtsValueTooLargeError, tokenize, MAX_INDEXED_STRING_CHARACTERS } from "../full-text.js";
import { FtsMatchNode } from "../exec/kernels/fts.js";
import { OutputArena, type Compiled } from "../exec/kernels/vectors.js";
import { MinnowDatabase } from "../owner/entries/index.js";
import { MemoryBackend } from "../owner/entries/storage/memory.js";
import { decodeUtf8 } from "../vector/varlen.js";
import type { Batch, FlatVector, Vector } from "../vector/vector.js";
const encoder = new TextEncoder();
for (const seed of seedsFor("next-fts-utf8-bom", [0xb84d, 0xb84e]))
  it(`preserves PostgreSQL text bytes and exact FTS length at BOM boundaries ${String(seed)}`, async () => {
    const pg = new PGlite(),
      reach = createReach("FTS UTF8 BOM", FTS_UTF8_BOM_REACH);
    try {
      await fc.assert(
        fc.asyncProperty(fc.constantFrom(0, 1, 31, 16382, 16383, 16384), async (n) => {
          reach.beginHistory();
          for (const [position, text] of [
            ["leading", "\ufeff" + "a".repeat(n)],
            ["interior", "a\ufeff" + "a".repeat(n)],
            ["none", "a".repeat(n)],
          ] as const) {
            const bytes = encoder.encode(text),
              data = { layout: "varlen" as const, bytes, offsets: Int32Array.of(0, bytes.length) },
              vector: FlatVector = {
                form: "flat",
                type: { kind: "text" },
                length: 1,
                validity: null,
                data,
              };
            const rows = await pg.query<{ hex: string; n: number }>(
              "SELECT encode(convert_to($1::text,'UTF8'),'hex') AS hex, length($1::text) AS n",
              [text],
            );
            const native = decodeUtf8(data, 0),
              expected = rows.rows[0];
            if (!expected) throw new Error("Missing PG text oracle");
            expect(
              Buffer.from(encoder.encode(native)).toString("hex"),
              "native U+FEFF must survive as PostgreSQL TEXT bytes",
            ).toBe(expected.hex);
            expect(native.length).toBe(expected.n);
            expect(ftsValue(vector, 0)).toBe(text);
            if (text.length > MAX_INDEXED_STRING_CHARACTERS) {
              expect(() => tokenize(native)).toThrow(FtsValueTooLargeError);
              expect(() => tokenize(native)).toThrow(RangeError);
              reach.reach("over bound");
            } else {
              expect(() => tokenize(native)).not.toThrow();
              reach.reach("within bound");
            }
            if (text.length === MAX_INDEXED_STRING_CHARACTERS) reach.reach("exact bound");
            reach.reach(position);
            if (!text.length) reach.reach("empty");
          }
        }),
        { seed, numRuns: 24 },
      );
      reach.assertReached();
    } finally {
      await pg.close();
    }
  }, 60_000);

it("treats ASCII and non-ASCII oversized cells identically in MATCH and BM25, and never swallows unrelated RangeError", async () => {
  const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
  try {
    await db.execute("CREATE TABLE docs (id integer PRIMARY KEY, body text, extra text)");
    const overAscii = "hello " + "a".repeat(MAX_INDEXED_STRING_CHARACTERS);
    const overNonAscii = "hello " + "é".repeat(MAX_INDEXED_STRING_CHARACTERS);
    await db.execute("INSERT INTO docs VALUES ($1, $2, $3)", [1, "hello world", null]);
    await db.execute("INSERT INTO docs VALUES ($1, $2, $3)", [2, overAscii, null]);
    await db.execute("INSERT INTO docs VALUES ($1, $2, $3)", [3, overNonAscii, null]);
    await db.execute("INSERT INTO docs VALUES ($1, $2, $3)", [4, overAscii, "hello"]);
    await db.execute("INSERT INTO docs VALUES ($1, $2, $3)", [5, overNonAscii, "hello"]);

    const matchSingle = (
      await db.execute("SELECT id, MATCH(body) AGAINST 'hello' AS m FROM docs ORDER BY id")
    ).rows();
    // Both oversized ASCII (row 2) and non-ASCII (row 3) cells yield NULL (never false on one path and NULL on the other).
    expect(matchSingle[0]).toEqual({ id: 1, m: true });
    expect(matchSingle[1]).toEqual({ id: 2, m: null });
    expect(matchSingle[2]).toEqual({ id: 3, m: null });
    expect(matchSingle[3]).toEqual({ id: 4, m: null });
    expect(matchSingle[4]).toEqual({ id: 5, m: null });

    const bm25Single = (
      await db.execute("SELECT id, BM25(body) AGAINST 'hello' AS s FROM docs ORDER BY id")
    ).rows();
    expect(typeof bm25Single[0]?.s).toBe("number");
    expect(bm25Single[1]).toEqual({ id: 2, s: null });
    expect(bm25Single[2]).toEqual({ id: 3, s: null });
    expect(bm25Single[3]).toEqual({ id: 4, s: null });
    expect(bm25Single[4]).toEqual({ id: 5, s: null });

    // Multi-column MATCH and BM25 skip the oversized column identically on both paths and score the valid sibling column.
    const multi = (
      await db.execute(
        "SELECT id, MATCH(body, extra) AGAINST 'hello' AS m, BM25(body, extra) AGAINST 'hello' AS s " +
          "FROM docs WHERE id IN (2, 3, 4, 5) ORDER BY id",
      )
    ).rows();
    expect(multi[0]).toEqual({ id: 2, m: null, s: null });
    expect(multi[1]).toEqual({ id: 3, m: null, s: null });
    expect(multi[2]?.m).toBe(true);
    expect(multi[3]?.m).toBe(true);
    expect(multi[2]?.s).toBe(multi[3]?.s);
    expect(typeof multi[2]?.s).toBe("number");
  } finally {
    await db.close();
  }

  // Non-oversize RangeError (e.g. a bug/overflow inside an input or byte accessor) must NEVER be swallowed!
  const arena = new OutputArena({ allocate: () => true, free: () => undefined }, 4);
  try {
    const queryBytes = encoder.encode("hello");
    const queryVec: Vector = {
      form: "constant",
      type: { kind: "text" },
      length: 1,
      value: {
        form: "flat",
        type: { kind: "text" },
        length: 1,
        validity: null,
        data: { layout: "varlen", bytes: queryBytes, offsets: Int32Array.of(0, queryBytes.length) },
      },
    };
    const throwingBytes = new Proxy(new Uint8Array(4), {
      get(_target, prop): unknown {
        if (prop === "0") throw new RangeError("unrelated internal range failure");
        return Reflect.get(_target, prop);
      },
    });
    const badVec: FlatVector = {
      form: "flat",
      type: { kind: "text" },
      length: 1,
      validity: null,
      data: { layout: "varlen", bytes: throwingBytes, offsets: Int32Array.of(0, 4) },
    };
    const qArg: Compiled = { type: { kind: "text" }, evaluate: () => queryVec };
    const colArg: Compiled = { type: { kind: "text" }, evaluate: () => badVec };
    const node = new FtsMatchNode([qArg, colArg], arena);
    const batch: Batch = { length: 1, columns: [badVec], selection: null };
    expect(() => node.evaluate(batch, null)).toThrow("unrelated internal range failure");
  } finally {
    arena.close();
  }
});
