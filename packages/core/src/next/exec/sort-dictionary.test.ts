/** Local dictionary codes are not global identities; payload bytes and NULLs stay exact. */
import { PGlite } from "@electric-sql/pglite";
import { beforeAll, afterAll, expect, it } from "vitest";
import { createReach, SORT_DICTIONARY_REACH } from "../../testing/reach.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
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
  vectorOf,
  type Row,
} from "./join-fixtures.js";
import { drive, type Operator } from "./pipeline.js";
import { SortOperator, sortMinimumBytes } from "./sort.js";
import type { Batch, FlatVector } from "../vector/vector.js";
const reach = createReach("next-sort-dictionary", SORT_DICTIONARY_REACH);
let pg: PGlite;
beforeAll(async () => {
  pg = new PGlite();
  await pg.waitReady;
}, 60000);
afterAll(async () => {
  await pg.close();
  reach.assertReached();
});
for (const seed of seedsFor("next-sort-dictionary", [0x6712, 0x9813]))
  for (const desc of [false, true]) {
    it(`preserves and rebases text dictionaries exactly against PG (${String(seed)}, ${String(desc)})`, async () => {
      const random = mulberry32(seed),
        n = 2101 + Math.floor(random() * 101),
        types = [INT, DBL, TEXT, BIG];
      const ids = Array.from({ length: n }, (_, i) => i);
      for (let i = n - 1; i > 0; i--) {
        const at = Math.floor(random() * (i + 1));
        [ids[i], ids[at]] = [ids[at] ?? 0, ids[i] ?? 0];
      }
      const texts = ["", "é", "😀", "a", "aa", "prefix-é"];
      const data: Row[] = ids.map((i) => [
        i,
        i % 11 === 0 ? null : i % 7 === 0 ? NaN : (i % 19) - 9,
        i % 13 === 0 ? null : (texts[i % 6] ?? ""),
        (1n << 62n) + BigInt(i),
      ]);
      const expected = (
        await pg.query<{ id: number; v: string | null; b: string }>(
          `SELECT i AS id,CASE WHEN i%13=0 THEN NULL ELSE (ARRAY['','é','😀','a','aa','prefix-é'])[(i%6)+1] END AS v,(4611686018427387904::bigint+i)::text AS b FROM generate_series(0,${String(n - 1)}) g(i) ORDER BY CASE WHEN i%11=0 THEN NULL WHEN i%7=0 THEN 'NaN'::float8 ELSE (i%19)-9 END ${desc ? "DESC" : "ASC"} NULLS FIRST,i`,
        )
      ).rows;
      const governor = new Governor(64 << 20),
        spill = new MemorySpillService(),
        grant = await governor.admit({
          label: "dict-sort",
          minimumBytes: sortMinimumBytes(types),
          spillable: true,
        });
      const collected = new CollectSink(),
        seen = new WeakSet<FlatVector>();
      let pushes = 0;
      const sink: Operator = {
        reclassifiesTransfers: true,
        push(batch, transfer) {
          const vector = batch.columns[2];
          expect(vector?.form).toBe("dictionary");
          if (vector?.form !== "dictionary") throw Error("text dictionary flattened");
          if (pushes++) expect(seen.has(vector.dictionary)).toBe(true);
          seen.add(vector.dictionary);
          const result = collected.push(batch);
          transfer?.release();
          return result;
        },
        ready: () => collected.ready(),
        finish: () => collected.finish(),
        abort: (e) => collected.abort(e),
      };
      const op = new SortOperator(
        {
          types,
          keys: [
            { column: 1, direction: desc ? "desc" : "asc", nulls: "first", collation: null },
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
          batchesOf(types, data, { dictionary: true, int64: "int64", batchRows: 97 }),
        ),
        op,
      );
      await op.closed;
      expect(collected.rows.map((r) => ({ id: Number(r[0]), v: r[2], b: String(r[3]) }))).toEqual(
        expected,
      );
      expect(pushes).toBeGreaterThan(1);
      expect(op.profile.columnarRows).toBe(n);
      expect(governor.usedBytes).toBe(0);
      expect(spill.bytesInUse).toBe(0);
      reach.beginHistory();
      for (const state of [
        "genuine dictionaries",
        "local code rebasing",
        "stable dictionary identity",
        "NULL payload",
        "UTF8 payload",
        "wide int64 payload",
        desc ? "desc" : "asc",
      ] as const)
        reach.reach(state);
    });
  }

for (const seed of seedsFor("next-sort-dictionary-bytes", [0x33a1, 0x4872])) {
  it(`keeps exact octets across hash collisions and appended prefixes (${String(seed)})`, async () => {
    const { SortDictionary } = await import("./sort-dictionary.js");
    const { Slice, runSliced } = await import("./slices.js");
    const { TaskClock } = await import("./pipeline.js");
    const pair = seed % 2 === 0 ? [10269, 11626] : [10268, 11627];
    const entries = [pair[0], pair[1]].map((i) =>
      Uint8Array.from([255, 0, ...Array.from(String(i), (c) => c.charCodeAt(0))]),
    );
    const bytes = new Uint8Array(14);
    entries.forEach((v, i) => bytes.set(v, i * 7));
    const source: FlatVector = {
      form: "flat",
      type: TEXT,
      length: 1,
      validity: null,
      data: { layout: "varlen", bytes, offsets: Int32Array.of(0, 7, 14) },
    };
    const governor = new Governor(8 << 20),
      grant = await governor.admit({ label: "dict-bytes", minimumBytes: 2 << 20, spillable: true });
    const dictionary = new SortDictionary(TEXT, grant);
    expect(dictionary.init()).toBe(true);
    const slice = new Slice(4, new TaskClock(() => 0));
    expect(
      Array.from(
        (await runSliced(dictionary.translate(source, slice), slice, () => undefined)) ?? [],
      ),
    ).toEqual([0]);
    source.length = 2;
    expect(
      Array.from(
        (await runSliced(dictionary.translate(source, slice), slice, () => undefined)) ?? [],
      ),
    ).toEqual([0, 1]);
    const output = dictionary.vector();
    expect(output.length).toBe(2);
    if (output.data.layout !== "varlen") throw Error("wrong layout");
    expect(Array.from(output.data.bytes.subarray(0, 14))).toEqual(
      Array.from(bytes.subarray(0, 14)),
    );
    dictionary.close();
    grant.close();
    expect(governor.usedBytes).toBe(0);
    reach.beginHistory();
    for (const state of [
      "byte hash collision",
      "appended dictionary prefix",
      "raw octets",
    ] as const)
      reach.reach(state);
  });
  it(`bounds dictionary construction and releases partial state (${String(seed)})`, async () => {
    const { SortDictionary } = await import("./sort-dictionary.js");
    const { Slice, runSliced } = await import("./slices.js");
    const { TaskClock } = await import("./pipeline.js");
    const n = 32769 + (seed % 2),
      bytes = new Uint8Array(n * 5),
      offsets = new Int32Array(n + 1);
    for (let i = 0; i < n; i++) {
      const value = String(10000 + i);
      for (let j = 0; j < 5; j++) bytes[i * 5 + j] = value.charCodeAt(j);
      offsets[i + 1] = (i + 1) * 5;
    }
    const source: FlatVector = {
      form: "flat",
      type: TEXT,
      length: n,
      validity: null,
      data: { layout: "varlen", bytes, offsets },
    };
    const governor = new Governor(8 << 20),
      grant = await governor.admit({ label: "dict-bound", minimumBytes: 2 << 20, spillable: true });
    const dictionary = new SortDictionary(TEXT, grant);
    expect(dictionary.init()).toBe(true);
    const slice = new Slice(4, new TaskClock(() => 0));
    expect(await runSliced(dictionary.translate(source, slice), slice, () => undefined)).toBeNull();
    dictionary.close();
    grant.close();
    expect(governor.usedBytes).toBe(0);
    reach.beginHistory();
    reach.reach("codebook bound");
  });
}
/** A receiver that keeps transfers it is handed: the dictionary route's precondition. */
function reclassifying(sink: CollectSink): Operator {
  return {
    reclassifiesTransfers: true,
    push(batch, transfer) {
      const result = sink.push(batch);
      transfer?.release();
      return result;
    },
    ready: () => sink.ready(),
    finish: () => sink.finish(),
    abort: (e) => sink.abort(e),
  };
}

it("interns a plain stretch into the sort's dictionary instead of falling back", async () => {
  const types = [INT, DBL, TEXT],
    data: Row[] = [
      [4, 4, "four"],
      [2, 2, "two"],
      [3, 3, "three"],
      [1, 1, "one"],
      [0, 0, null],
    ];
  const encoded = batchesOf(types, data.slice(0, 3), { dictionary: true }),
    flat = batchesOf(types, data.slice(3));
  const governor = new Governor(32 << 20),
    spill = new MemorySpillService(),
    grant = await governor.admit({
      label: "mixed-dict",
      minimumBytes: sortMinimumBytes(types),
      spillable: true,
    });
  const sink = new CollectSink();
  const op = new SortOperator(
    {
      types,
      keys: [{ column: 1, direction: "asc", nulls: "last", collation: null }],
      limit: null,
      offset: 0,
      withTies: false,
    },
    { grant, spill, queryId: 1, columnar: true },
    reclassifying(sink),
  );
  await drive(new ArraySource([...encoded, ...flat]), op);
  await op.closed;
  expect(sink.rows).toEqual(data.slice().sort((a, b) => Number(a[0]) - Number(b[0])));
  expect(op.profile.columnarRows).toBe(data.length);
  expect(governor.usedBytes).toBe(0);
  expect(spill.bytesInUse).toBe(0);
  reach.beginHistory();
  reach.reach("mixed encoding interned");
});

it("keeps constant text batches after dictionary batches on the columnar route", async () => {
  // A column added with a default is constant in groups written before it (read-table.ts).
  const types = [INT, DBL, TEXT];
  const encoded = batchesOf(
    types,
    [
      [5, 5, "five"],
      [2, 2, "two"],
    ],
    { dictionary: true },
  );
  const constant = (rows: Row[], value: string | null): Batch => {
    const [ids, keys] = [0, 1].map((c) =>
      vectorOf(
        types[c] ?? INT,
        rows.map((r) => r[c] ?? null),
      ),
    );
    return {
      length: rows.length,
      selection: null,
      columns: [
        ids ?? vectorOf(INT, []),
        keys ?? vectorOf(DBL, []),
        {
          form: "constant",
          type: TEXT,
          length: rows.length,
          value: vectorOf(TEXT, [value]) as FlatVector,
        },
      ],
    };
  };
  const batches = [
    ...encoded,
    constant(
      [
        [4, 4, "two"],
        [0, 0, "two"],
      ],
      "two",
    ),
    constant(
      [
        [3, 3, null],
        [6, 6, null],
      ],
      null,
    ),
    ...batchesOf(types, [[1, 1, "flat"]]),
  ];
  const governor = new Governor(32 << 20),
    spill = new MemorySpillService(),
    grant = await governor.admit({
      label: "constant-dict",
      minimumBytes: sortMinimumBytes(types),
      spillable: true,
    });
  const sink = new CollectSink();
  const op = new SortOperator(
    {
      types,
      keys: [{ column: 1, direction: "asc", nulls: "last", collation: null }],
      limit: null,
      offset: 0,
      withTies: false,
    },
    { grant, spill, queryId: 1, columnar: true },
    reclassifying(sink),
  );
  await drive(new ArraySource(batches), op);
  await op.closed;
  expect(sink.rows).toEqual([
    [0, 0, "two"],
    [1, 1, "flat"],
    [2, 2, "two"],
    [3, 3, null],
    [4, 4, "two"],
    [5, 5, "five"],
    [6, 6, null],
  ]);
  expect(op.profile.columnarRows).toBe(7);
  expect(governor.usedBytes).toBe(0);
  expect(spill.bytesInUse).toBe(0);
  reach.beginHistory();
  reach.reach("constant batch interned");
  reach.reach("NULL payload");
});

it("interns only selected valid rows of a plain batch, at the exact codebook bound", async () => {
  const types = [INT, DBL, TEXT],
    encoder = new TextEncoder();
  // One dictionary batch whose codebook holds 32,767 entries: one short of SortDictionary's bound.
  const entries = Array.from({ length: 32767 }, (_, i) => `e${String(i).padStart(5, "0")}`);
  const first: Row[] = Array.from({ length: 8 }, (_, i) => [i, 100 - i, entries[i * 4000] ?? ""]);
  const [built] = batchesOf(types, first, { dictionary: true });
  const text = built?.columns[2];
  if (!built || text?.form !== "dictionary") throw new Error("Expected a dictionary batch");
  const codebook = vectorOf(TEXT, entries) as FlatVector;
  const index = new Map(entries.map((v, i) => [v, i]));
  const seeded: Batch = {
    ...built,
    columns: [
      ...built.columns.slice(0, 2),
      {
        ...text,
        dictionary: codebook,
        codes: Int32Array.from(first, (r) => index.get(String(r[2])) ?? 0),
      },
    ],
  };
  // A plain batch: physical rows 0..5. Rows 1 and 4 are NULL but their slots hold novel bytes;
  // row 3 is not selected and holds novel bytes. Row 5 is the one new value the bound admits.
  const physical = ["e00001", "NULL-SLOT-A", "e00002", "UNSELECTED", "NULL-SLOT-B", "brand-new"];
  const bytes = physical.map((v) => encoder.encode(v));
  const offsets = new Int32Array(physical.length + 1);
  bytes.forEach((b, i) => (offsets[i + 1] = (offsets[i] ?? 0) + b.length));
  const flatBytes = new Uint8Array(offsets[physical.length] ?? 0);
  bytes.forEach((b, i) => flatBytes.set(b, offsets[i] ?? 0));
  const validity = new Uint32Array(1);
  for (const row of [0, 2, 3, 5]) validity[0] = (validity[0] ?? 0) | (1 << row);
  const selected = [0, 1, 2, 4, 5];
  const plain: Batch = {
    length: physical.length,
    selection: { rows: Uint16Array.from(selected), count: selected.length },
    columns: [
      vectorOf(
        INT,
        physical.map((_, i) => 100 + i),
      ),
      vectorOf(
        DBL,
        physical.map((_, i) => 50 + i),
      ),
      {
        form: "flat",
        type: TEXT,
        length: physical.length,
        validity,
        data: { layout: "varlen", bytes: flatBytes, offsets },
      },
    ],
  };
  const governor = new Governor(32 << 20),
    spill = new MemorySpillService(),
    grant = await governor.admit({
      label: "bound-dict",
      minimumBytes: sortMinimumBytes(types),
      spillable: true,
    });
  const sink = new CollectSink();
  const op = new SortOperator(
    {
      types,
      keys: [{ column: 1, direction: "asc", nulls: "last", collation: null }],
      limit: null,
      offset: 0,
      withTies: false,
    },
    { grant, spill, queryId: 1, columnar: true },
    reclassifying(sink),
  );
  await drive(new ArraySource([seeded, plain]), op);
  await op.closed;
  const expected: Row[] = [
    ...selected.map((i): Row => [100 + i, 50 + i, i === 1 || i === 4 ? null : (physical[i] ?? "")]),
    ...first,
  ].sort((a, b) => Number(a[1]) - Number(b[1]));
  expect(sink.rows).toEqual(expected);
  expect(op.profile.columnarRows, "ignored bytes never reach the bounded codebook").toBe(
    first.length + selected.length,
  );
  expect(governor.usedBytes).toBe(0);
  expect(spill.bytesInUse).toBe(0);
  reach.beginHistory();
  reach.reach("selected plain rows");
  reach.reach("NULL payload");
  reach.reach("exact codebook bound");
});

// The writer can turn a column plain partway through a chunk; a later group starts a fresh
// dictionary. Every stretch of either form must keep the columnar route and PG's order.
for (const seed of seedsFor("next-sort-dictionary-mixed", [0x7a51, 0x7a52]))
  it(`mixed dictionary and plain stretches sort exactly against PG (${String(seed)})`, async () => {
    const random = mulberry32(seed),
      n = 3001 + Math.floor(random() * 997),
      types = [INT, DBL, TEXT];
    const texts = ["", "é", "😀", "a", "aa", "prefix-é"];
    const textOf = (i: number) =>
      i % 13 === 0 ? null : i % 5 === 0 ? `u${String(i)}` : (texts[i % 6] ?? "");
    const data: Row[] = Array.from({ length: n }, (_, i) => [
      i,
      i % 31 === 0 ? null : ((i * 7919) % 1009) - 500,
      textOf(i),
    ]);
    const batches = [];
    let dictionary = true,
      start = 0;
    while (start < n) {
      const rows = data.slice(start, start + 50 + Math.floor(random() * 350));
      const skip = random() < 0.3 ? 3 : undefined;
      batches.push(
        ...batchesOf(types, rows, { dictionary, batchRows: 2048, ...(skip ? { skip } : {}) }),
      );
      start += rows.length;
      // Plain stretches follow dictionary ones and vice versa (a new group's dictionary).
      if (random() < 0.4) dictionary = !dictionary;
    }
    expect(batches[0]?.columns[2]?.form).toBe("dictionary");
    const expected = (
      await pg.query<{ id: number; v: string | null }>(
        `SELECT i AS id, CASE WHEN i%13=0 THEN NULL WHEN i%5=0 THEN 'u'||i ELSE (ARRAY['','é','😀','a','aa','prefix-é'])[(i%6)+1] END AS v FROM generate_series(0,${String(n - 1)}) g(i) ORDER BY CASE WHEN i%31=0 THEN NULL ELSE ((i*7919)%1009)-500 END NULLS FIRST, i`,
      )
    ).rows;
    const governor = new Governor(64 << 20),
      spill = new MemorySpillService(),
      grant = await governor.admit({
        label: "mixed-stretch-sort",
        minimumBytes: sortMinimumBytes(types),
        spillable: true,
      });
    const sink = new CollectSink();
    const op = new SortOperator(
      {
        types,
        keys: [
          { column: 1, direction: "asc", nulls: "first", collation: null },
          { column: 0, direction: "asc", nulls: "last", collation: null },
        ],
        limit: null,
        offset: 0,
        withTies: false,
      },
      { grant, spill, queryId: 1, columnar: true },
      reclassifying(sink),
    );
    await drive(new ArraySource(batches), op);
    await op.closed;
    expect(sink.rows.map((r) => ({ id: Number(r[0]), v: r[2] }))).toEqual(expected);
    expect(op.profile.columnarRows, "every stretch stays on the columnar route").toBe(n);
    expect(governor.usedBytes).toBe(0);
    expect(spill.bytesInUse).toBe(0);
    reach.beginHistory();
    reach.reach("mixed encoding interned");
    const forms = batches.map((b) => b.columns[2]?.form);
    if (forms.some((f, i) => f === "dictionary" && forms.slice(0, i).includes("flat")))
      reach.reach("dictionary after plain stretch");
    if (batches.some((b) => b.columns[2]?.form === "flat" && b.selection !== null))
      reach.reach("selected plain rows");
    if (data.some((r) => r[2] === null)) reach.reach("NULL payload");
  });

it("a plain stretch past the codebook bound replays exactly through the general sorter", async () => {
  const types = [INT, DBL, TEXT],
    n = 40000;
  const data: Row[] = Array.from({ length: n }, (_, i) => [
    i,
    (i * 7919) % 1009,
    i < 600 ? `k${String(i % 7)}` : `distinct-${String(i)}`,
  ]);
  const batches = [
    ...batchesOf(types, data.slice(0, 600), { dictionary: true }),
    ...batchesOf(types, data.slice(600)),
  ];
  const governor = new Governor(64 << 20),
    spill = new MemorySpillService(),
    grant = await governor.admit({
      label: "mixed-bound-sort",
      minimumBytes: sortMinimumBytes(types),
      spillable: true,
    });
  const sink = new CollectSink();
  const op = new SortOperator(
    {
      types,
      keys: [
        { column: 1, direction: "asc", nulls: "last", collation: null },
        { column: 0, direction: "asc", nulls: "last", collation: null },
      ],
      limit: null,
      offset: 0,
      withTies: false,
    },
    { grant, spill, queryId: 1, columnar: true },
    reclassifying(sink),
  );
  await drive(new ArraySource(batches), op);
  await op.closed;
  expect(sink.rows).toEqual(
    data.slice().sort((a, b) => Number(a[1]) - Number(b[1]) || Number(a[0]) - Number(b[0])),
  );
  expect(op.profile.columnarRows).toBe(0);
  expect(governor.usedBytes).toBe(0);
  expect(spill.bytesInUse).toBe(0);
  reach.beginHistory();
  reach.reach("plain stretch past codebook bound");
});

for (const seed of seedsFor("next-sort-dictionary-borrow", [0x83a1, 0x84a2]))
  it(`does not publish a short-lived dictionary to a borrow-only receiver (${String(seed)})`, async () => {
    const types = [INT, DBL, TEXT],
      n = 31 + (seed % 29),
      data: Row[] = Array.from({ length: n }, (_, i) => [
        i,
        (i * 17) % 11,
        i % 7 === 0 ? null : `v${String(i % 3)}`,
      ]);
    const governor = new Governor(16 << 20),
      spill = new MemorySpillService(),
      grant = await governor.admit({
        label: "borrowed-dict",
        minimumBytes: sortMinimumBytes(types),
        spillable: true,
      }),
      collected = new CollectSink();
    const sink: Operator = {
      push(batch) {
        expect(batch.columns[2]?.form).toBe("flat");
        return collected.push(batch);
      },
      ready: () => collected.ready(),
      finish: () => collected.finish(),
      abort: (e) => collected.abort(e),
    };
    const op = new SortOperator(
      {
        types,
        keys: [
          { column: 1, direction: "asc", nulls: "last", collation: null },
          { column: 0, direction: "asc", nulls: "last", collation: null },
        ],
        limit: null,
        offset: 0,
        withTies: false,
      },
      { grant, spill, queryId: 1, columnar: true },
      sink,
    );
    await drive(new ArraySource(batchesOf(types, data, { dictionary: true })), op);
    await op.closed;
    expect(collected.rows).toEqual(
      data.slice().sort((a, b) => Number(a[1]) - Number(b[1]) || Number(a[0]) - Number(b[0])),
    );
    expect(op.profile.columnarRows).toBe(n);
    expect(governor.usedBytes).toBe(0);
    expect(spill.bytesInUse).toBe(0);
    reach.beginHistory();
    reach.reach("borrow-only receiver");
  });

// Agreed with #147 (direct radix): a direct-eligible sort keeps that route when its text payload
// switches from dictionary to flat partway through, at no higher sort-charge peak.
it("a direct-radix sort keeps its route when the text payload turns plain partway", async () => {
  const types = [INT, DBL, TEXT],
    n = 70003;
  const texts = ["", "é", "😀", "alpha", "prefix-é"];
  const data: Row[] = Array.from({ length: n }, (_, id) => [
    id,
    ((id * 7919) % n) / 7,
    id % 13 === 0 ? null : (texts[id % texts.length] ?? ""),
  ]);
  const expected = (
    await pg.query<{ id: number }>(
      `SELECT i AS id FROM generate_series(0,${String(n - 1)}) g(i) ORDER BY ((i::bigint*7919)%${String(n)})::float8/7, i`,
    )
  ).rows.map((r) => r.id);
  const half = 32768;
  const run = async (mixed: boolean) => {
    const governor = new Governor(64 << 20),
      spill = new MemorySpillService(),
      grant = await governor.admit({
        label: mixed ? "direct-mixed" : "direct-dictionary",
        minimumBytes: sortMinimumBytes(types),
        spillable: true,
      });
    const batches = [
      ...batchesOf(types, data.slice(0, half), { dictionary: true }),
      ...batchesOf(types, data.slice(half), { dictionary: !mixed }),
    ];
    expect(batches.at(-1)?.columns[2]?.form).toBe(mixed ? "flat" : "dictionary");
    const sink = new CollectSink();
    const op = new SortOperator(
      {
        types,
        keys: [
          { column: 1, direction: "asc", nulls: "last", collation: null },
          { column: 0, direction: "asc", nulls: "last", collation: null },
        ],
        limit: null,
        offset: 0,
        withTies: false,
      },
      { grant, spill, queryId: 1, columnar: true },
      reclassifying(sink),
    );
    await drive(new ArraySource(batches), op);
    await op.closed;
    expect(sink.rows.map((r) => Number(r[0]))).toEqual(expected);
    for (const row of sink.rows) expect(row[2]).toBe(data[Number(row[0])]?.[2]);
    const profile = op.profile;
    expect(profile.columnarRows, "no general fallback").toBe(n);
    expect(profile.directDigits, "the direct radix route").toBeGreaterThan(0);
    expect(governor.usedBytes).toBe(0);
    expect(spill.bytesInUse).toBe(0);
    return profile.peakHeldBytes;
  };
  const dictionaryPeak = await run(false),
    mixedPeak = await run(true);
  expect(mixedPeak, "the plain stretch does not raise the sort charge").toBeLessThanOrEqual(
    dictionaryPeak,
  );
  reach.beginHistory();
  reach.reach("direct route over mixed payload");
}, 120000);
