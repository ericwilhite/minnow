/**
 * Law: PostgreSQL treats U+FEFF (UTF-8 0xEF 0xBB 0xBF) as an ordinary Unicode character and never
 * strips a leading byte order mark. Every UTF-8 TextDecoder in the engine must therefore pass
 * `{ ignoreBOM: true }`.
 *
 * Note on the PGlite oracle: PostgreSQL itself preserves U+FEFF bytes verbatim (`octet_length` and
 * `ascii` agree), while `@electric-sql/pglite`'s JS protocol wrapper uses a default `TextDecoder()`
 * on text wire cells. We therefore read PostgreSQL text values through
 * `encode(convert_to(col, 'UTF8'), 'hex')` and decode those exact PostgreSQL bytes with
 * `new TextDecoder("utf-8", { ignoreBOM: true })`.
 */
import { PGlite } from "@electric-sql/pglite";
import fc from "fast-check";
import { afterAll, beforeAll, expect, it } from "vitest";
import { BOM_UTF8_DECODE_REACH, createReach } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import { MinnowDatabase } from "../owner/entries/index.js";
import { MemoryBackend } from "../owner/entries/storage/memory.js";
import { until } from "./live-runtime.test-support.js";

const BOM = "\uFEFF";
const UTF8_KEEP_BOM = new TextDecoder("utf-8", { fatal: true, ignoreBOM: true });

function decodePgHexUtf8(hex: string): string {
  const bytes = new Uint8Array(hex.length / 2);
  for (let i = 0; i < bytes.length; i += 1) {
    bytes[i] = Number.parseInt(hex.slice(i * 2, i * 2 + 2), 16);
  }
  return UTF8_KEEP_BOM.decode(bytes);
}

type BomVariant = "empty" | "ascii" | "multibyte" | "multiple";

interface BomCase {
  readonly variant: BomVariant;
  readonly suffix: string;
}

const asciiSuffix = fc
  .array(fc.constantFrom("a", "b", "Z", "0", "9", "_", "-"), { minLength: 1, maxLength: 6 })
  .map((chars) => chars.join(""));

const multibyteSuffix = fc
  .array(fc.constantFrom("é", "Ж", "中", "😀", "λ"), { minLength: 1, maxLength: 4 })
  .map((chars) => chars.join(""));

const bomCaseArb: fc.Arbitrary<BomCase> = fc.oneof(
  fc.constant<BomCase>({ variant: "empty", suffix: "" }),
  asciiSuffix.map((suffix): BomCase => ({ variant: "ascii", suffix })),
  multibyteSuffix.map((suffix): BomCase => ({ variant: "multibyte", suffix })),
  fc
    .oneof(asciiSuffix, multibyteSuffix)
    .map((suffix): BomCase => ({ variant: "multiple", suffix })),
);

function materializeBom(item: BomCase): string {
  switch (item.variant) {
    case "empty":
      return BOM;
    case "ascii":
    case "multibyte":
      return BOM + item.suffix;
    case "multiple":
      return BOM + BOM + item.suffix;
  }
}

let pg: PGlite;

beforeAll(async () => {
  pg = new PGlite();
  await pg.waitReady;
}, 60_000);

afterAll(async () => {
  await pg.close();
});

for (const seed of seedsFor("next-bom-utf8-decode", [49601, 49602])) {
  it(`preserves leading U+FEFF across query, live, GROUP BY, SIMILAR TO, sort, casts, and ARRAY seed=${String(seed)}`, async () => {
    const reach = createReach("BOM UTF-8 decode", BOM_UTF8_DECODE_REACH);
    let tableSeq = 0;

    await fc.assert(
      fc.asyncProperty(fc.array(bomCaseArb, { minLength: 2, maxLength: 4 }), async (cases) => {
        reach.beginHistory();
        const suffix = `${String(seed)}_${String(++tableSeq)}`;
        const tbl = `bom_t_${suffix}`;
        const enumName = `bom_e_${suffix}`;

        const bomValues = cases.map(materializeBom);
        // Deduplicate while keeping a stripped twin for the first entry so equality, GROUP BY,
        // SIMILAR TO, and ORDER BY distinguish leading U+FEFF from the unprefixed string.
        const first = bomValues[0] ?? BOM;
        const strippedFirst = first.startsWith(BOM) ? first.slice(1) : first;
        const distinctValues: string[] = [];
        for (const candidate of [...bomValues, strippedFirst]) {
          if (!distinctValues.includes(candidate)) distinctValues.push(candidate);
        }

        for (const item of cases) {
          if (item.variant === "empty") reach.reach("empty after BOM");
          else if (item.variant === "ascii") reach.reach("ASCII after BOM");
          else if (item.variant === "multibyte") reach.reach("multibyte UTF-8 after BOM");
          else reach.reach("multiple leading BOMs");
        }

        const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
        try {
          const createEnumSql = `CREATE TYPE ${enumName} AS ENUM ('${BOM}alpha', 'alpha')`;
          const createBomOnlyEnumSql = `CREATE TYPE ${enumName}_only AS ENUM ('${BOM}only')`;
          const createTableSql = `CREATE TABLE ${tbl} (id INTEGER PRIMARY KEY, s TEXT NOT NULL, grp TEXT NOT NULL)`;
          await pg.exec(createEnumSql);
          await pg.exec(createBomOnlyEnumSql);
          await pg.exec(createTableSql);
          await db.execute(createEnumSql);
          await db.execute(createBomOnlyEnumSql);
          await db.execute(createTableSql);

          for (let i = 0; i < distinctValues.length; i += 1) {
            const value = distinctValues[i] ?? BOM;
            const id = i + 1;
            await pg.query(`INSERT INTO ${tbl} (id, s, grp) VALUES ($1, $2, $3)`, [
              id,
              value,
              value,
            ]);
            await db.execute(`INSERT INTO ${tbl} (id, s, grp) VALUES ($1, $2, $3)`, [
              id,
              value,
              value,
            ]);
          }

          // 1. Direct SELECT result decoding (`owner/result-values.ts`).
          const pgSelectRaw = await pg.query<{ id: number; hex: string }>(
            `SELECT id, encode(convert_to(s, 'UTF8'), 'hex') AS hex FROM ${tbl} ORDER BY id`,
          );
          const pgSelectRows = pgSelectRaw.rows.map((r) => ({
            id: r.id,
            s: decodePgHexUtf8(r.hex),
          }));
          const mnSelect = (
            await db.query<{ id: number; s: string }>(`SELECT id, s FROM ${tbl} ORDER BY id`)
          ).rows();
          expect(mnSelect).toEqual(pgSelectRows);
          expect(mnSelect[0]?.s.startsWith(BOM)).toBe(true);
          reach.reach("BOM result decode");

          // 2. Keyed live query + rekey on BOM text key (`owner/result-values.ts` + `live-store.ts`).
          const live = db.liveQuery<{ id: number; s: string }>(
            `SELECT id, s FROM ${tbl} ORDER BY id`,
            [],
            { key: "s", table: tbl },
          );
          const stop = live.subscribe(() => undefined);
          try {
            await live.refresh();
            const snap = live.getSnapshot();
            expect(snap.status).toBe("ready");
            expect(snap.rows).toEqual(pgSelectRows);
            const updatedKey = BOM + "rekeyed_" + suffix;
            await db.execute(`UPDATE ${tbl} SET s = $1 WHERE id = 1`, [updatedKey]);
            await until(() => live.getSnapshot().rows[0]?.s === updatedKey);
            expect(live.getSnapshot().rows[0]?.s).toBe(updatedKey);
            // Restore original key for subsequent parity queries against PGlite.
            await db.execute(`UPDATE ${tbl} SET s = $1 WHERE id = 1`, [distinctValues[0] ?? BOM]);
            await until(() => live.getSnapshot().rows[0]?.s === (distinctValues[0] ?? BOM));
            reach.reach("keyed live query");
          } finally {
            stop();
            await live.close();
          }

          // 3. GROUP BY with BOM keys (`exec` + `owner/result-values.ts`).
          const pgGroupRaw = await pg.query<{ hex: string; c: string | number }>(
            `SELECT encode(convert_to(grp, 'UTF8'), 'hex') AS hex, COUNT(*) AS c FROM ${tbl} GROUP BY grp ORDER BY grp COLLATE "C"`,
          );
          const pgGroupRows = pgGroupRaw.rows.map((r) => ({
            grp: decodePgHexUtf8(r.hex),
            c: Number(r.c),
          }));
          const mnGroup = (
            await db.query<{ grp: string; c: number }>(
              `SELECT grp, COUNT(*) AS c FROM ${tbl} GROUP BY grp ORDER BY grp COLLATE "C"`,
            )
          ).rows();
          expect(mnGroup).toEqual(pgGroupRows);
          reach.reach("GROUP BY");

          // 4. SIMILAR TO (`exec/kernels/like.ts`): BOM pattern matches only BOM string, and
          // unprefixed pattern must NOT match the BOM-prefixed string.
          const escapedFirst = first.replaceAll("\\", "\\\\");
          const escapedStripped = strippedFirst.replaceAll("\\", "\\\\");
          for (const pattern of [escapedFirst, escapedStripped]) {
            const pgSimilar = await pg.query<{ id: number; m: boolean }>(
              `SELECT id, (s SIMILAR TO $1) AS m FROM ${tbl} ORDER BY id`,
              [pattern],
            );
            const mnSimilar = (
              await db.query<{ id: number; m: boolean }>(
                `SELECT id, (s SIMILAR TO $1) AS m FROM ${tbl} ORDER BY id`,
                [pattern],
              )
            ).rows();
            expect(mnSimilar).toEqual(pgSimilar.rows);
          }
          reach.reach("SIMILAR TO");

          // 5. ORDER BY: byte collation against PGlite plus ICU collation (`exec/sort.ts` `#rankOrder`)
          // against `Intl.Collator("en-US")` with UTF-8 byte tie-break (PGlite WASM has no ICU locales).
          const pgOrderRaw = await pg.query<{ id: number; hex: string }>(
            `SELECT id, encode(convert_to(s, 'UTF8'), 'hex') AS hex FROM ${tbl} ORDER BY s COLLATE "C", id`,
          );
          const pgOrderRows = pgOrderRaw.rows.map((r) => ({
            id: r.id,
            s: decodePgHexUtf8(r.hex),
          }));
          const mnOrderC = (
            await db.query<{ id: number; s: string }>(
              `SELECT id, s FROM ${tbl} ORDER BY s COLLATE "C", id`,
            )
          ).rows();
          expect(mnOrderC).toEqual(pgOrderRows);

          const icu = new Intl.Collator("en-US");
          const encoder = new TextEncoder();
          const expectedIcuOrder = [...pgSelectRows].sort((a, b) => {
            const c = icu.compare(a.s, b.s);
            if (c !== 0) return c;
            const ab = encoder.encode(a.s);
            const bb = encoder.encode(b.s);
            const min = Math.min(ab.length, bb.length);
            for (let i = 0; i < min; i += 1) {
              const diff = (ab[i] ?? 0) - (bb[i] ?? 0);
              if (diff !== 0) return diff;
            }
            if (ab.length !== bb.length) return ab.length - bb.length;
            return a.id - b.id;
          });
          const mnOrderIcu = (
            await db.query<{ id: number; s: string }>(
              `SELECT id, s FROM ${tbl} ORDER BY s COLLATE "en-US-x-icu", id`,
            )
          ).rows();
          expect(mnOrderIcu).toEqual(expectedIcuOrder);
          reach.reach("ORDER BY collation");

          // 6. Text literal to JSON cast (`lower/coerce.ts`): leading U+FEFF outside JSON quotes
          // is invalid JSON in PostgreSQL and must be rejected, not silently stripped.
          const invalidJsonSql = `SELECT ('${BOM}{"a":1}'::text)::json AS j`;
          let pgRejected = false;
          try {
            await pg.query(invalidJsonSql);
          } catch {
            pgRejected = true;
          }
          expect(pgRejected).toBe(true);
          await expect(db.query(invalidJsonSql)).rejects.toThrow();

          const validJsonSql = `SELECT ('"${BOM}ok"'::text)::json AS j`;
          const pgValidJsonRaw = await pg.query<{ hex: string }>(
            `SELECT encode(convert_to((('"${BOM}ok"'::text)::json)::text, 'UTF8'), 'hex') AS hex`,
          );
          const mnValidJson = (await db.query<{ j: string }>(validJsonSql)).rows();
          expect(mnValidJson[0]?.j).toBe(decodePgHexUtf8(pgValidJsonRaw.rows[0]?.hex ?? ""));
          reach.reach("json literal cast");

          // 7. ARRAY[...] text & enum (`exec/kernels/array.ts`, `vector/array-value.ts`,
          // `owner/result-values.ts`).
          const pgArrRaw = await pg.query<{
            hex: string;
            eq_bom: boolean;
            eq_strip: boolean;
          }>(
            `SELECT encode(convert_to((ARRAY[s])[1], 'UTF8'), 'hex') AS hex, (s = ANY(ARRAY[s])) AS eq_bom, ($1 = ANY(ARRAY[s])) AS eq_strip FROM ${tbl} WHERE id = 1`,
            [strippedFirst],
          );
          const mnArr = (
            await db.query<{ arr: string[]; eq_bom: boolean; eq_strip: boolean }>(
              `SELECT ARRAY[s] AS arr, (s = ANY(ARRAY[s])) AS eq_bom, ($1 = ANY(ARRAY[s])) AS eq_strip FROM ${tbl} WHERE id = 1`,
              [strippedFirst],
            )
          ).rows();
          expect(mnArr[0]?.arr).toEqual([decodePgHexUtf8(pgArrRaw.rows[0]?.hex ?? "")]);
          expect(mnArr[0]?.eq_bom).toBe(pgArrRaw.rows[0]?.eq_bom);
          expect(mnArr[0]?.eq_strip).toBe(pgArrRaw.rows[0]?.eq_strip);

          // Enum array & quantified enum array comparison (`exec/kernels/array.ts` + `vector/array-value.ts`).
          const enumSql =
            `SELECT ARRAY['${BOM}alpha'::${enumName}, 'alpha'::${enumName}] AS e, ` +
            `('alpha'::${enumName} = ANY(ARRAY['${BOM}alpha'::${enumName}])) AS eq_strip, ` +
            `('${BOM}alpha'::${enumName} < ANY(ARRAY['alpha'::${enumName}])) AS lt_strip, ` +
            `ARRAY['${BOM}only'::${enumName}_only] AS bom_only`;
          const pgEnumRaw = await pg.query<{
            h1: string;
            h2: string;
            eq_strip: boolean;
            lt_strip: boolean;
            ho: string;
          }>(
            `SELECT encode(convert_to((ARRAY['${BOM}alpha'::${enumName}, 'alpha'::${enumName}])[1]::text, 'UTF8'), 'hex') AS h1, ` +
              `encode(convert_to((ARRAY['${BOM}alpha'::${enumName}, 'alpha'::${enumName}])[2]::text, 'UTF8'), 'hex') AS h2, ` +
              `('alpha'::${enumName} = ANY(ARRAY['${BOM}alpha'::${enumName}])) AS eq_strip, ` +
              `('${BOM}alpha'::${enumName} < ANY(ARRAY['alpha'::${enumName}])) AS lt_strip, ` +
              `encode(convert_to((ARRAY['${BOM}only'::${enumName}_only])[1]::text, 'UTF8'), 'hex') AS ho`,
          );
          const mnEnum = (
            await db.query<{
              e: string[];
              eq_strip: boolean;
              lt_strip: boolean;
              bom_only: string[];
            }>(enumSql)
          ).rows();
          expect(mnEnum[0]?.e).toEqual([
            decodePgHexUtf8(pgEnumRaw.rows[0]?.h1 ?? ""),
            decodePgHexUtf8(pgEnumRaw.rows[0]?.h2 ?? ""),
          ]);
          expect(mnEnum[0]?.eq_strip).toBe(pgEnumRaw.rows[0]?.eq_strip);
          expect(mnEnum[0]?.lt_strip).toBe(pgEnumRaw.rows[0]?.lt_strip);
          expect(mnEnum[0]?.bom_only).toEqual([decodePgHexUtf8(pgEnumRaw.rows[0]?.ho ?? "")]);
          reach.reach("ARRAY text and enum");
        } finally {
          await db.close();
          await pg.exec(
            `DROP TABLE IF EXISTS ${tbl}; DROP TYPE IF EXISTS ${enumName}; DROP TYPE IF EXISTS ${enumName}_only;`,
          );
        }
      }),
      {
        seed,
        numRuns: 10,
        examples: [
          [
            [
              { variant: "empty", suffix: "" },
              { variant: "ascii", suffix: "abc" },
              { variant: "multibyte", suffix: "中😀" },
              { variant: "multiple", suffix: "xy" },
            ],
          ],
        ],
      },
    );
    reach.assertReached();
  }, 120_000);
}
