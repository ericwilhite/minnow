/** Packing and dictionary ranks must preserve the complete normalized lexicographic order. */
import { PGlite } from "@electric-sql/pglite";
import { beforeAll, afterAll, expect, it, vi } from "vitest";
import { createReach, SORT_COMPRESSION_REACH } from "../../testing/reach.js";
import { seedsFor, mulberry32 } from "../../testing/seeds.js";
import { Governor } from "../memory/governor.js";
import { MemorySpillService } from "../spill/memory-spill.js";
import {
  ArraySource,
  CollectSink,
  INT,
  DBL,
  BIG,
  TEXT,
  batchesOf,
  type Row,
} from "./join-fixtures.js";
import { drive } from "./pipeline.js";
import { SortOperator, sortMinimumBytes } from "./sort.js";
const reach = createReach("next-sort-compress", SORT_COMPRESSION_REACH);
let pg: PGlite;
beforeAll(async () => {
  pg = new PGlite();
  await pg.waitReady;
}, 60000);
afterAll(async () => {
  await pg.close();
  reach.assertReached();
});
for (const seed of seedsFor("next-sort-compress", [0x1827, 0x91b3, 0x1826]))
  for (const ordered of [true, false])
    for (const desc of [false, true]) {
      it(`packs exact composite keys vs PG (${String(seed)}, ordered=${String(ordered)}, desc=${String(desc)})`, async () => {
        const n = seed % 2 === 0 ? 65536 : 65537,
          random = mulberry32(seed),
          types = [INT, DBL, BIG, TEXT, INT];
        // Construct two valid floats whose entire normalized tuple hashes collide, including
        // the validity header and DESC transform. Equality must still inspect all key words.
        const base = Math.imul(2166136261 ^ 1, 16777619),
          h1 = desc ? ~0xbff00000 : 0xbff00000,
          h2 = desc ? ~0xbff10000 : 0xbff10000,
          l1 = desc ? 0xffffffff : 0;
        const normalizedLow =
          (Math.imul(base ^ h1, 16777619) ^ Math.imul(base ^ h2, 16777619) ^ l1) >>> 0;
        const buffer = new ArrayBuffer(8),
          view = new DataView(buffer);
        view.setUint32(0, 0x3ff10000, false);
        view.setUint32(4, desc ? ~normalizedLow : normalizedLow, false);
        const collision = view.getFloat64(0, false);
        const ids = Array.from({ length: n }, (_, i) => i);
        if (!ordered)
          for (let i = n - 1; i > 0; i--) {
            const at = Math.floor(random() * (i + 1));
            [ids[i], ids[at]] = [ids[at] ?? 0, ids[i] ?? 0];
          }
        const f = (i: number) => {
          switch (i % 13) {
            case 0:
              return null;
            case 1:
              return NaN;
            case 2:
              return Infinity;
            case 3:
              return -Infinity;
            case 4:
              return -0;
            case 5:
              return 0;
            case 6:
              return 5e-324;
            case 7:
              return -5e-324;
            case 8:
              return 1;
            case 9:
              return collision;
            default:
              return (((i * 7919) % 29) - 14) / 7;
          }
        };
        const b = (i: number) => {
          switch (i % 9) {
            case 0:
              return null;
            case 1:
              return -9223372036854775808n;
            case 2:
              return 9223372036854775807n;
            case 3:
              return -4611686018427387905n;
            case 4:
              return -9007199254740993n;
            case 5:
              return 9007199254740993n;
            default:
              return 9007199254740992n + BigInt(i % 17);
          }
        };
        const rows: Row[] = ids.map((i) => [
          i,
          f(i >>> 1),
          b(i >>> 1),
          i % 17 === 0 ? null : `v${String(i % 7)}`,
          ((i >>> 1) * 13) % 1021,
        ]);
        const float = `CASE i%13 WHEN 0 THEN NULL WHEN 1 THEN 'NaN'::float8 WHEN 2 THEN 'Infinity'::float8 WHEN 3 THEN '-Infinity'::float8 WHEN 4 THEN '-0'::float8 WHEN 5 THEN 0::float8 WHEN 6 THEN '5e-324'::float8 WHEN 7 THEN '-5e-324'::float8 WHEN 8 THEN 1::float8 WHEN 9 THEN '${String(collision)}'::float8 ELSE (((i::bigint*7919)%29)-14)::float8/7 END`;
        const big =
          "CASE i%9 WHEN 0 THEN NULL WHEN 1 THEN '-9223372036854775808'::bigint WHEN 2 THEN '9223372036854775807'::bigint WHEN 3 THEN '-4611686018427387905'::bigint WHEN 4 THEN '-9007199254740993'::bigint WHEN 5 THEN '9007199254740993'::bigint ELSE 9007199254740992::bigint+i%17 END";
        const expected = (
          await pg.query<{ id: number }>(
            `SELECT i AS id FROM (SELECT i,i/2 AS k FROM generate_series(0,${String(n - 1)}) g(i)) q ORDER BY ${float.replaceAll(/\bi\b/g, "k")} ${desc ? "DESC NULLS LAST" : "ASC NULLS FIRST"},${big.replaceAll(/\bi\b/g, "k")} DESC NULLS LAST,(k*13)%1021,i`,
          )
        ).rows.map((r) => r.id);
        const governor = new Governor(64 << 20),
          spill = new MemorySpillService(),
          grant = await governor.admit({
            label: "compressed-sort",
            minimumBytes: sortMinimumBytes(types),
            spillable: true,
          }),
          sink = new CollectSink();
        const op = new SortOperator(
          {
            types,
            keys: [
              {
                column: 1,
                direction: desc ? "desc" : "asc",
                nulls: desc ? "last" : "first",
                collation: null,
              },
              { column: 2, direction: "desc", nulls: "last", collation: null },
              { column: 4, direction: "asc", nulls: "last", collation: null },
              { column: 0, direction: "asc", nulls: "last", collation: null },
            ],
            limit: null,
            offset: 0,
            withTies: false,
          },
          { grant, spill, queryId: 1, columnar: true },
          sink,
        );
        await drive(
          new ArraySource(
            batchesOf(types, rows, { dictionary: true, int64: "int64", batchRows: 997 }),
          ),
          op,
        );
        await op.closed;
        const actual = sink.rows.map((r) => Number(r[0]));
        expect(actual.length).toBe(expected.length);
        const mismatch = actual.findIndex((id, at) => id !== expected[at]);
        expect(
          mismatch < 0
            ? null
            : { at: mismatch, actual: actual[mismatch], expected: expected[mismatch] },
        ).toBeNull();
        for (const row of sink.rows) {
          const id = Number(row[0]);
          expect(String(row[2])).toBe(String(b(id >>> 1)));
          expect(row[1]).toBe(f(id >>> 1));
        }
        expect(op.profile).toMatchObject({
          packedWords: ordered ? 1 : 2,
          orderedSuffixKeys: ordered ? 1 : 0,
          rankedKeys: 2,
          keyBits: ordered ? 21 : 21 + Math.ceil(Math.log2(n)),
          radixPasses: ordered ? 2 : 3,
          rankRefusals: ordered || n === 65536 ? 0 : 1,
        });
        expect(governor.usedBytes).toBe(0);
        expect(spill.bytesInUse).toBe(0);
        reach.beginHistory();
        for (const state of [
          ordered ? "ordered suffix proof" : "shuffled suffix retained",
          "composite packing",
          "tuple ranks",
          "float peers",
          "wide int64",
          "NULL keys",
          "hash collision",
          "explicit tied IDs",
          n === 65536 ? "LSD threshold" : "above threshold",
          ordered ? "one word" : "word boundary",
          desc ? "desc" : "asc",
        ] as const)
          reach.reach(state);
      }, 120000);
    }

for (const seed of seedsFor("next-sort-compress-selection", [0xa6e1, 0x06b5]))
  it(`selects from exact rank and digit bounds without changing PG order (${String(seed)})`, async () => {
    const random = mulberry32(seed),
      shift = Math.floor(random() * 32768),
      n = 65536,
      types = [INT, DBL, INT];
    for (const [distinct, fifthDigit, state] of [
      [8192, false, "rank cap stays packed"],
      [8193, false, "first excess tuple goes direct"],
      [8193, true, "fifth digit stays packed"],
    ] as const) {
      const direct = distinct === 8193 && !fifthDigit;
      for (const [direction, nulls] of [
        ["asc", "first"],
        ["asc", "last"],
        ["desc", "last"],
      ] as const) {
        // DESC NULL payload words are zero, which adds a varying digit in this fixture.
        // Keep it nullable in both ASC histories; the DESC history exercises direct order.
        const nullable = direction === "asc";
        if (fifthDigit && !nullable) continue;
        const rows: Row[] = Array.from({ length: n }, (_, id) => {
          const suffix = id >>> 1,
            k = ((suffix * 7919 + shift) % 32768) % distinct;
          // Each tuple occurs twice. Give signed-zero peers the input order a signed-zero
          // tiebreak would reverse. Normal floats share the high word and vary both low-word
          // digits. Zero, NaN and infinity vary the high digit; negative infinity adds a digit.
          const key =
            k === 0
              ? nullable
                ? null
                : 1
              : k === 1
                ? NaN
                : k === 2
                  ? (id & 1) === Number(direction === "asc")
                    ? -0
                    : 0
                  : k === 3
                    ? fifthDigit
                      ? -Infinity
                      : Infinity
                    : 1 + k * 65537 * Number.EPSILON;
          return [id, key, suffix];
        });
        const domain = `(((i/2*7919+${String(shift)})%32768)%${String(distinct)})`;
        const oracle = `CASE ${domain} WHEN 0 THEN ${nullable ? "NULL" : "1::float8"} WHEN 1 THEN 'NaN'::float8 WHEN 2 THEN 0::float8 WHEN 3 THEN '${fifthDigit ? "-Infinity" : "Infinity"}'::float8 ELSE 1::float8+${domain}::float8*65537/'4503599627370496'::float8 END`;
        const expected = (
          await pg.query<{ id: number }>(
            `SELECT i AS id FROM generate_series(0,${String(n - 1)}) g(i) ORDER BY ${oracle} ${direction} NULLS ${nulls}, i/2, i`,
          )
        ).rows.map((r) => r.id);
        const governor = new Governor(64 << 20),
          spill = new MemorySpillService(),
          grant = await governor.admit({
            label: "rank-selection",
            minimumBytes: sortMinimumBytes(types),
            spillable: true,
          }),
          sink = new CollectSink();
        const op = new SortOperator(
          {
            types,
            keys: [
              { column: 1, direction, nulls, collation: null },
              { column: 2, direction: "asc", nulls: "last", collation: null },
            ],
            limit: null,
            offset: 0,
            withTies: false,
          },
          { grant, spill, queryId: 1, columnar: true },
          sink,
        );
        for (const batch of batchesOf(types, rows, { batchRows: 997 }))
          if (op.push(batch) === "blocked") await op.ready();
        const resident = grant.allocated,
          fullIdBuffers: number[] = [];
        try {
          if (direct)
            vi.stubGlobal(
              "Int32Array",
              new Proxy(Int32Array, {
                construct(target, args, newTarget) {
                  const array = Reflect.construct(target, args, newTarget) as Int32Array;
                  if (array.length === n) fullIdBuffers.push(grant.allocated);
                  return array;
                },
              }),
            );
          await op.finish();
          await op.closed;
        } finally {
          vi.unstubAllGlobals();
        }
        expect(sink.rows).toHaveLength(n);
        const mismatch = sink.rows.findIndex((row, at) => row[0] !== expected[at]);
        expect(
          mismatch < 0
            ? null
            : { at: mismatch, actual: sink.rows[mismatch]?.[0], expected: expected[mismatch] },
        ).toBeNull();
        for (const row of sink.rows) expect(row[1]).toBe(rows[Number(row[0])]?.[1]);
        const digits = nullable ? 4 : 3;
        expect(op.profile).toMatchObject({
          columnarRows: n,
          orderedSuffixKeys: 1,
          rankedKeys: direct ? 0 : 1,
          packedWords: direct ? 0 : 1,
          radixPasses: direct ? digits : 1,
        });
        expect(op.profile.directDigits).toBe(direct ? digits : undefined);
        if (direct) {
          // Three normalized words (four if nullable) and two full ID buffers are prepaid.
          // No extra pass allocates a third full ID buffer outside the charged pair.
          expect(fullIdBuffers).toHaveLength(2);
          for (const held of fullIdBuffers)
            expect(held - resident).toBeGreaterThanOrEqual((nullable ? 6 : 5) * n * 4);
        }
        expect(governor.usedBytes).toBe(0);
        expect(spill.bytesInUse).toBe(0);
        reach.beginHistory();
        reach.reach(state);
        if (direct) {
          reach.reach("direct stable peers");
          reach.reach(
            !nullable
              ? "direct descending"
              : nulls === "first"
                ? "direct nulls first"
                : "direct nulls last",
          );
        }
      }
    }
  }, 120_000);

for (const seed of seedsFor("next-sort-compress-direct-digits", [0x5d17, 0xc3a9]))
  it(`orders opposed int32 digits directly and declines a late suffix inversion (${String(seed)})`, async () => {
    const random = mulberry32(seed),
      shift = Math.floor(random() * 32768),
      n = 65536,
      types = [INT, INT, INT];
    for (const late of [false, true])
      for (const [direction, nulls] of [
        ["asc", "first"],
        ["desc", "first"],
        ["desc", "last"],
      ] as const) {
        // The high digit rises with d while the low digit falls, so swapping or merging the
        // two direct passes reorders keys. d = 0 is NULL. In the late history only the final
        // row breaks the trailing order, against the peer that shares its key.
        const rows: Row[] = Array.from({ length: n }, (_, id) => {
          const d = ((((id >>> 1) * 7919 + shift) % 32768) % 8193) | 0;
          const suffix = late && id === n - 1 ? -1 : id >>> 1;
          return [id, d === 0 ? null : (d - 4097) * 65536 + (8193 - d), suffix];
        });
        const d = `((((i/2)*7919+${String(shift)})%32768)%8193)`;
        const expected = (
          await pg.query<{ id: number }>(
            `SELECT i AS id FROM generate_series(0,${String(n - 1)}) g(i) ORDER BY CASE ${d} WHEN 0 THEN NULL ELSE (${d}-4097)*65536+(8193-${d}) END ${direction} NULLS ${nulls}, CASE WHEN i=${String(n - 1)} AND ${String(late)} THEN -1 ELSE i/2 END, i`,
          )
        ).rows.map((r) => r.id);
        const governor = new Governor(64 << 20),
          spill = new MemorySpillService(),
          grant = await governor.admit({
            label: "direct-digits",
            minimumBytes: sortMinimumBytes(types),
            spillable: true,
          }),
          sink = new CollectSink();
        const op = new SortOperator(
          {
            types,
            keys: [
              { column: 1, direction, nulls, collation: null },
              { column: 2, direction: "asc", nulls: "last", collation: null },
            ],
            limit: null,
            offset: 0,
            withTies: false,
          },
          { grant, spill, queryId: 1, columnar: true },
          sink,
        );
        for (const batch of batchesOf(types, rows, { batchRows: 997 }))
          if (op.push(batch) === "blocked") await op.ready();
        await op.finish();
        await op.closed;
        expect(sink.rows).toHaveLength(n);
        const mismatch = sink.rows.findIndex((row, at) => row[0] !== expected[at]);
        expect(
          mismatch < 0
            ? null
            : { at: mismatch, actual: sink.rows[mismatch]?.[0], expected: expected[mismatch] },
        ).toBeNull();
        if (late) {
          expect(op.profile.orderedSuffixKeys).toBe(0);
          expect(op.profile.directDigits).toBeUndefined();
        } else {
          const digits = op.profile.directDigits ?? 0;
          expect(digits).toBeGreaterThanOrEqual(3);
          expect(digits).toBeLessThanOrEqual(4);
          expect(op.profile).toMatchObject({ rankedKeys: 0, radixPasses: digits });
        }
        expect(governor.usedBytes).toBe(0);
        expect(spill.bytesInUse).toBe(0);
        reach.beginHistory();
        reach.reach(
          late
            ? "late suffix inversion stays packed"
            : direction === "asc"
              ? "direct opposed digits"
              : nulls === "first"
                ? "direct nullable descending nulls first"
                : "direct nullable descending nulls last",
        );
      }
  }, 120_000);

it("selects the existing key words for direct radix without copying them", async () => {
  const { SortKeyCompression } = await import("./sort-compress.js");
  const { Slice, runSliced } = await import("./slices.js");
  const { TaskClock } = await import("./pipeline.js");
  const n = 65536,
    high = Uint32Array.from({ length: n }, (_, i) => ((i * 7919) % 8193) * 65537),
    low = Uint32Array.from({ length: n }, (_, i) => (8193 - ((i * 7919) % 8193)) * 65537),
    suffix = Uint32Array.from({ length: n }, (_, i) => i);
  let live = 0;
  const compression = new SortKeyCompression({
    allocate(bytes) {
      live += bytes;
      return true;
    },
    free(bytes) {
      live -= bytes;
    },
  });
  const clock = new TaskClock(() => 0);
  clock.begin();
  const slice = new Slice(1 << 30, clock),
    job = compression.pack([high, low, suffix], [2, 1], n, slice);
  const selected = await runSliced(job, slice, () => undefined);
  expect(compression.stats.directDigits).toBe(4);
  // Direct radix reads the caller's charged words: a copy would be uncharged storage.
  expect(selected).toHaveLength(2);
  expect(selected?.[0]).toBe(high);
  expect(selected?.[1]).toBe(low);
  compression.close();
  expect(live).toBe(0);
  reach.beginHistory();
  reach.reach("direct words are not copied");
});

it("checks the shared deadline in compression and aborts before reading again on resume", async () => {
  const { SortKeyCompression } = await import("./sort-compress.js");
  const { Slice, runSliced } = await import("./slices.js");
  const { TaskClock } = await import("./pipeline.js");
  const controller = new AbortController(),
    reason = new Error("stop compression");
  let reads = 0,
    live = 0;
  const data = Uint32Array.from({ length: 32768 }, (_, i) => 32768 - i);
  const values = new Proxy(data, {
    get(target, key) {
      if (typeof key === "string" && /^\d+$/.test(key)) {
        reads++;
        if (reads === 4000) controller.abort(reason);
      }
      return Reflect.get(target, key, target) as unknown;
    },
  });
  const compression = new SortKeyCompression({
    allocate(bytes) {
      live += bytes;
      return true;
    },
    free(bytes) {
      live -= bytes;
    },
  });
  const clock = new TaskClock(() => reads * 0.001);
  clock.begin();
  const slice = new Slice(4, clock),
    job = compression.pack([values], [1], data.length, slice);
  const work = runSliced(job, slice, () => controller.signal.throwIfAborted()),
    atYield = reads;
  expect(atYield).toBeGreaterThanOrEqual(4000);
  expect(atYield).toBeLessThan(6144);
  await expect(Promise.resolve(work).finally(() => job.return(null))).rejects.toBe(reason);
  expect(reads).toBe(atYield);
  compression.close();
  expect(live).toBe(0);
});

it("declines an admitted compression step without changing its original key columns", async () => {
  const { SortKeyCompression } = await import("./sort-compress.js");
  const { Slice, runSliced } = await import("./slices.js");
  const { TaskClock } = await import("./pipeline.js");
  const values = Uint32Array.from({ length: 32768 }, (_, i) => (i * 7919 * 65537) >>> 0),
    original = values.slice();
  let live = 0,
    refused = 0;
  const compression = new SortKeyCompression({
    allocate(bytes) {
      if (bytes > 8192) {
        refused++;
        return false;
      }
      live += bytes;
      return true;
    },
    free(bytes) {
      live -= bytes;
    },
  });
  const slice = new Slice(4, new TaskClock(() => 0));
  expect(
    await runSliced(compression.pack([values], [1], values.length, slice), slice, () => undefined),
  ).toBeNull();
  expect(refused).toBeGreaterThan(0);
  expect(values).toEqual(original);
  compression.close();
  expect(live).toBe(0);
});

for (const seed of seedsFor("next-sort-compress-probes", [0x13, 0x17]))
  it(`bounds exact-tuple probing under full hash collisions (${String(seed)})`, async () => {
    const { SortKeyCompression } = await import("./sort-compress.js");
    const { Slice, runSliced } = await import("./slices.js");
    const { TaskClock } = await import("./pipeline.js");
    const n = 129 + (seed % 3),
      high = new Uint32Array(n),
      low = new Uint32Array(n),
      target = Math.imul(2166136261 ^ 0xbff00000, 16777619);
    let live = 0;
    for (let i = 0; i < n; i++) {
      high[i] = 0xbff00000 + n - i;
      low[i] = (target ^ Math.imul(2166136261 ^ (high[i] ?? 0), 16777619)) >>> 0;
    }
    const compression = new SortKeyCompression({
        allocate(bytes) {
          live += bytes;
          return true;
        },
        free(bytes) {
          live -= bytes;
        },
      }),
      slice = new Slice(4, new TaskClock(() => 0));
    expect(
      await runSliced(compression.pack([high, low], [2], n, slice), slice, () => undefined),
    ).toBeNull();
    expect(compression.stats.rankRefusals).toBe(1);
    compression.close();
    expect(live).toBe(0);
    reach.beginHistory();
    reach.reach("probe bound");
  });
