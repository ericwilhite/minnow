/** Full text of TIME, ARRAY and JSON values is PostgreSQL's output text; of others, what
 * docs/sql/full-text-search.mdx says. */
import { FTS_RENDERING_AUTHORITY } from "./divergences.js";
import { PGlite } from "@electric-sql/pglite";
import { expect, it } from "vitest";
import { seedsFor, mulberry32 } from "../../testing/seeds.js";
import { createReach, FTS_RENDER_REACH } from "../../testing/reach.js";
import { ftsValue, ftsTimeText } from "../exec/fts-value.js";
import { encodeArrayValue } from "../vector/array-value.js";
import { FTS_RENDER_VERSION, ftsMatchTruth, tokenizeQuery } from "../full-text.js";
import type { FlatVector } from "../vector/vector.js";
import type { PhysicalType } from "../types.js";

for (const seed of seedsFor("next-fts-render", [0xb7f7, 0xb7f8]))
  it(`renders values as PostgreSQL prints them, and the documented exceptions (${String(seed)})`, async () => {
    const pg = new PGlite(),
      random = mulberry32(seed),
      reach = createReach(`FTS renderer2 ${String(seed)}`, FTS_RENDER_REACH);
    try {
      await pg.waitReady;
      reach.beginHistory();
      expect(FTS_RENDER_VERSION).toBe(FTS_RENDERING_AUTHORITY.nativeRenderVersion);
      reach.reach("versioned");
      for (const micros of [
        0,
        36_000_500_000,
        86_400_000_000,
        ...Array.from({ length: 48 }, () => Math.floor(random() * 86_400_000_000)),
      ]) {
        const text = ftsTimeText(BigInt(micros));
        expect(text).toBe(
          (await pg.query<{ t: string }>("SELECT $1::time::text t", [text])).rows[0]?.t,
        );
      }
      reach.reach("TIME canonical");
      for (const values of [
        ["alpha", "beta"],
        ["alpha\nbeta", null, "NULL", "", "a,b", "a\\b", '"x"'],
        [],
        ...Array.from({ length: 24 }, () =>
          Array.from({ length: Math.floor(random() * 8) }, () =>
            random() < 0.25 ? null : `v${String(Math.floor(random() * 10))}`,
          ),
        ),
      ]) {
        const bytes = encodeArrayValue(
          { kind: "text" },
          {
            dimensions: values.length ? [values.length] : [],
            lowerBounds: values.length ? [1] : [],
            elements: values.map((value) =>
              value === null ? null : new TextEncoder().encode(value),
            ),
          },
        );
        const type: PhysicalType = { kind: "array", element: { kind: "text" } };
        const vector: FlatVector = {
          form: "flat",
          type,
          length: 1,
          validity: null,
          data: { layout: "varlen", bytes, offsets: Int32Array.of(0, bytes.length) },
        };
        const expected = (await pg.query<{ t: string }>("SELECT $1::text[]::text t", [values]))
          .rows[0]?.t;
        expect(ftsValue(vector, 0)).toBe(expected);
      }
      for (const [binary, source, canonical] of [
        [false, '{"x":"\\u0061","n":1.50}', '{"x":"\\u0061","n":1.50}'],
        [true, '{"text":"\\u0061","x":1.50}', '{"x": 1.50, "text": "a"}'],
      ] as const) {
        const expected = (
          await pg.query<{ t: string }>(`SELECT $1::${binary ? "jsonb" : "json"}::text t`, [source])
        ).rows[0]?.t;
        expect(expected).toBe(canonical);
        const bytes = new TextEncoder().encode(canonical);
        const vector: FlatVector = {
          form: "flat",
          type: { kind: "json", binary },
          length: 1,
          validity: null,
          data: { layout: "varlen", bytes, offsets: Int32Array.of(0, bytes.length) },
        };
        expect(ftsValue(vector, 0)).toBe(expected);
        const term = binary ? "50" : "u0061";
        expect(ftsMatchTruth(tokenizeQuery(term), [ftsValue(vector, 0)])).toBe(true);
      }
      reach.reach("JSON SQL text");
      reach.reach("JSONB SQL text");
      reach.reach("ARRAY canonical");
      reach.reach("NULL elements and escaping");
      // Canonical PG TIME omits trailing fractional zeros: 10:00:00.5 matches "5", not "500".
      expect(ftsMatchTruth(tokenizeQuery("500"), [ftsTimeText(36_000_500_000n)])).toBe(false);
      expect(ftsMatchTruth(tokenizeQuery("5"), [ftsTimeText(36_000_500_000n)])).toBe(true);
      // Canonical PG ARRAY text keeps real newlines (not JSON \n escapes): does not match "nbeta".
      expect(ftsMatchTruth(tokenizeQuery("nbeta"), ['{"alpha\nbeta"}'])).toBe(false);
      reach.reach("shipped unchanged");
      reach.assertReached();
    } finally {
      await pg.close();
    }
  }, 60000);
