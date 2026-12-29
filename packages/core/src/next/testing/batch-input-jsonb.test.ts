/**
 * Verifies `BatchInput` JSONB canonicalization (`exec/batch-input.ts`) against PostgreSQL (PGlite):
 * small valid documents take `canonicalJsonbSync` directly into the output varlen buffer while
 * malformed inputs, `\u0000`, unpaired surrogates, huge documents (> 64 KiB), and deep nesting
 * (> 64) fall back cleanly to resumable `canonicalJsonb` with identical results and SQLSTATEs.
 *
 * Law: PostgreSQL JSONB canonical text (object keys ordered by UTF-8 byte length then unsigned
 * bytes, last duplicate winning, canonical numeric spelling, `22P02` on syntax/surrogate errors,
 * `22P05` on `\u0000`).
 */
import { PGlite } from "@electric-sql/pglite";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { MinnowDatabase } from "../owner/entries/index.js";
import { MemoryBackend } from "../owner/entries/storage/memory.js";
import * as jsonbCanonical from "../exec/kernels/jsonb-canonical.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";

let pg: PGlite;
beforeAll(async () => {
  pg = await PGlite.create();
}, 60_000);
afterAll(async () => {
  await pg.close();
});

function randomJsonDoc(rand: () => number, depth: number): string {
  const kind = Math.floor(rand() * (depth >= 3 ? 4 : 6));
  if (kind === 0) return "null";
  if (kind === 1) return rand() < 0.5 ? "true" : "false";
  if (kind === 2) {
    const pick = Math.floor(rand() * 5);
    if (pick === 0) return "-0";
    if (pick === 1) return "-0.00";
    if (pick === 2) return String(Math.floor(rand() * 2000) - 1000);
    if (pick === 3) return String((Math.floor(rand() * 10000) - 5000) / 100);
    return `${String(Math.floor(rand() * 9) + 1)}e${String(Math.floor(rand() * 7) - 3)}`;
  }
  if (kind === 3) {
    const words = ["a", "bb", 'c\\n\\"d', "café", "\\u0041\\u00e9", "z\\t\\\\", ""];
    return `"${words[Math.floor(rand() * words.length)] ?? "x"}"`;
  }
  if (kind === 4) {
    const len = Math.floor(rand() * 4);
    const items: string[] = [];
    for (let i = 0; i < len; i++) items.push(randomJsonDoc(rand, depth + 1));
    return `[${items.join(",")}]`;
  }
  const keys = ["k", "aa", "b", "tag", "ok", "aa", "long_key", "café", "\\u006b"];
  const len = Math.floor(rand() * 5);
  const pairs: string[] = [];
  for (let i = 0; i < len; i++) {
    const key = keys[Math.floor(rand() * keys.length)] ?? "k";
    pairs.push(`"${key}":${randomJsonDoc(rand, depth + 1)}`);
  }
  return `{${pairs.join(",")}}`;
}

describe("BatchInput fast synchronous JSONB canonicalization", () => {
  it.each(seedsFor("batch-input-jsonb", [0x51a1, 0x51a2]))(
    "matches PGlite byte-for-byte on random batches without calling generator canonicalJsonb (seed %i)",
    async (seed) => {
      const rand = mulberry32(seed);
      const count = 200;
      const rows = Array.from({ length: count }, (_, i) => ({
        id: i + 1,
        doc: i % 7 === 0 ? null : randomJsonDoc(rand, 0),
      }));

      await pg.exec("DROP TABLE IF EXISTS jb_ref");
      await pg.exec("CREATE TABLE jb_ref (id INT PRIMARY KEY, doc JSONB)");
      for (const r of rows) {
        await pg.query("INSERT INTO jb_ref VALUES ($1, $2::jsonb)", [r.id, r.doc]);
      }
      const expected = (
        await pg.query<{ id: number; t: string | null }>(
          "SELECT id, doc::text AS t FROM jb_ref ORDER BY id",
        )
      ).rows;

      const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
      const genSpy = vi.spyOn(jsonbCanonical, "canonicalJsonb");
      try {
        await db.execute("CREATE TABLE jb_ref (id INT PRIMARY KEY, doc JSONB)");
        await db.insert("jb_ref", rows);
        expect(
          genSpy,
          "small valid JSONB batch must stay on canonicalJsonbSync",
        ).not.toHaveBeenCalled();
        const actual = (await db.query("SELECT id, doc::text AS t FROM jb_ref ORDER BY id")).rows();
        expect(actual).toEqual(expected);
      } finally {
        genSpy.mockRestore();
        await db.close();
      }
    },
  );

  it("falls back cleanly to resumable canonicalJsonb on >64 KiB docs, deep nesting, and PostgreSQL errors", async () => {
    const db = await MinnowDatabase.open({
      backend: new MemoryBackend(),
      memoryLimitBytes: 32 * 1024 * 1024,
    });
    try {
      await db.execute("CREATE TABLE jb_edge (id INT PRIMARY KEY, doc JSONB)");

      // > 64 KiB document + deep nesting (> 64) + small docs in the same batch (utf8 + values).
      const big = JSON.stringify({ z: "x".repeat(70_000), a: 1 });
      const deep = `${"[".repeat(70)}1${"]".repeat(70)}`;
      const small = '{"b":2,"a":1}';
      await db.insert("jb_edge", [
        { id: 1, doc: small },
        { id: 2, doc: big },
        { id: 3, doc: deep },
        { id: 4, doc: null },
      ]);
      const got = (await db.query("SELECT id, doc::text AS t FROM jb_edge ORDER BY id")).rows();
      expect(got).toEqual([
        { id: 1, t: '{"a": 1, "b": 2}' },
        { id: 2, t: `{"a": 1, "z": "${"x".repeat(70_000)}"}` },
        { id: 3, t: deep },
        { id: 4, t: null },
      ]);

      // Error SQLSTATE parity: malformed JSON (22P02), unpaired surrogate (22P02), \u0000 (22P05).
      await expect(db.insert("jb_edge", [{ id: 10, doc: '{"a": }' }])).rejects.toMatchObject({
        sqlState: "22P02",
      });
      await expect(db.insert("jb_edge", [{ id: 11, doc: '"\\ud800"' }])).rejects.toMatchObject({
        sqlState: "22P02",
      });
      await expect(db.insert("jb_edge", [{ id: 12, doc: '"\\u0000"' }])).rejects.toMatchObject({
        sqlState: "22P05",
      });
      // Nothing leaked from failed batches.
      expect((await db.query("SELECT count(*) AS n FROM jb_edge")).rows()).toEqual([{ n: 4 }]);
    } finally {
      await db.close();
    }
  });
});
