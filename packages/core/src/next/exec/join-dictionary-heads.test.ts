/**
 * The probe's code-indexed head cache: a text probe key arriving as dictionary vectors that share
 * one `dictionaryId` over one dictionary object across batches is looked up once per entry, and
 * later batches read `heads[codes[row]]`. Results must equal the nested-loop oracle for every join
 * kind the cache serves, across NULL rows, entries absent from the build, a dictionary switch and
 * a switch back, and a dictionary that grows (a new id over a longer prefix).
 */
import { describe, expect, it, vi } from "vitest";
import { Governor } from "../memory/governor.js";
import { MemorySpillService } from "../spill/memory-spill.js";
import type { PhysicalType } from "../types.js";
import { newDictionaryId, type Batch, type FlatVector, type Vector } from "../vector/vector.js";
import {
  CollectSink,
  INT,
  TEXT,
  canonical,
  oracleJoin,
  runJoin,
  vectorOf,
  type Row,
} from "./join-fixtures.js";
import { JoinTable } from "./join-table.js";
import { HashJoin, hashJoinMinimumBytes, type HashJoinKind, type HashJoinSpec } from "./join.js";
import { ArraySource } from "./join-fixtures.js";
import { drive } from "./pipeline.js";

const TYPES: readonly PhysicalType[] = [TEXT, INT];

function spec(kind: HashJoinKind): HashJoinSpec {
  return {
    kind,
    probeTypes: TYPES,
    buildTypes: TYPES,
    probeKeys: [0],
    buildKeys: [0],
    nullSafe: [false],
    residual: null,
    publishes: [],
  };
}

/** A deterministic pseudo-random sequence (no Math.random: failures must replay). */
function lcg(seed: number): () => number {
  let state = seed >>> 0;
  return () => {
    state = (Math.imul(state, 1_664_525) + 1_013_904_223) >>> 0;
    return state / 2 ** 32;
  };
}

interface Dictionary {
  readonly words: readonly string[];
  readonly vector: FlatVector;
  readonly id: number;
}

function dictionary(words: readonly string[], id = newDictionaryId()): Dictionary {
  return { words, vector: vectorOf(TEXT, words) as FlatVector, id };
}

/** One probe batch whose key is a dictionary vector over `dict` (code −1: a NULL row). */
function dictionaryBatch(dict: Dictionary, codes: readonly number[], payload: number): Batch {
  const n = codes.length;
  const validity = new Uint32Array(Math.ceil(n / 32));
  let nulls = false;
  for (let row = 0; row < n; row++) {
    if ((codes[row] ?? -1) >= 0)
      validity[row >>> 5] = (validity[row >>> 5] ?? 0) | (1 << (row & 31));
    else nulls = true;
  }
  const key: Vector = {
    form: "dictionary",
    type: TEXT,
    length: n,
    codes: Int32Array.from(codes, (c) => Math.max(0, c)),
    validity: nulls ? validity : null,
    dictionary: dict.vector,
    dictionaryId: dict.id,
  };
  return {
    length: n,
    columns: [
      key,
      vectorOf(
        INT,
        codes.map((_, row) => payload + row),
      ),
    ],
    selection: null,
  };
}

function rowsOfBatch(dict: Dictionary, codes: readonly number[], payload: number): Row[] {
  return codes.map((code, row) => [code < 0 ? null : (dict.words[code] ?? null), payload + row]);
}

async function probeDictionaries(
  kind: HashJoinKind,
  build: readonly Row[],
  plan: ReadonlyArray<{ dict: Dictionary; codes: readonly number[] }>,
): Promise<{ rows: Row[]; expected: Row[]; governor: Governor }> {
  const s = spec(kind);
  const minimum = hashJoinMinimumBytes(s);
  const governor = new Governor(256 << 20);
  const spill = new MemorySpillService();
  const grant = await governor.admit({ label: "join", minimumBytes: minimum, spillable: true });
  const join = new HashJoin(s, { grant, spill, queryId: 7 });
  const buildBatches: Batch[] = [];
  for (let start = 0; start < build.length; start += 2048) {
    const slice = build.slice(start, start + 2048);
    buildBatches.push({
      length: slice.length,
      columns: TYPES.map((type, c) =>
        vectorOf(
          type,
          slice.map((row) => row[c] ?? null),
        ),
      ),
      selection: null,
    });
  }
  await drive(new ArraySource(buildBatches), join.build);
  const probeRows: Row[] = [];
  const probeBatches = plan.map(({ dict, codes }, b) => {
    probeRows.push(...rowsOfBatch(dict, codes, b * 10_000));
    return dictionaryBatch(dict, codes, b * 10_000);
  });
  const sink = new CollectSink(0);
  await drive(new ArraySource(probeBatches), join.probe(sink));
  await join.closed;
  const expected = oracleJoin(
    { kind, probeKeys: [0], buildKeys: [0], nullSafe: [false], probeWidth: 2, buildWidth: 2 },
    build,
    probeRows,
  );
  return { rows: sink.rows, expected, governor };
}

const words = (prefix: string, n: number) =>
  Array.from({ length: n }, (_, i) => `${prefix}${String(i)}`);

/** Build rows over every third word of `w` (some twice), plus a NULL key. */
function buildOver(w: readonly string[]): Row[] {
  const rows: Row[] = [];
  w.forEach((word, i) => {
    if (i % 3 === 0) rows.push([word, i]);
    if (i % 9 === 0) rows.push([word, -i]);
  });
  rows.push([null, 0]);
  return rows;
}

function codesFor(next: () => number, entries: number, n: number): number[] {
  return Array.from({ length: n }, () => (next() < 0.1 ? -1 : Math.floor(next() * entries)));
}

describe("join probe code-indexed head cache", () => {
  const kinds: HashJoinKind[] = ["inner", "left", "semi", "anti"];

  it.each(kinds)(
    "%s: shared dictionary across batches, a switch and a switch back",
    async (kind) => {
      const next = lcg(0x5eed + kind.length);
      const a = dictionary(words("a", 300));
      const b = dictionary(words("a", 300).reverse());
      const plan = [
        ...Array.from({ length: 5 }, () => ({ dict: a, codes: codesFor(next, 300, 700) })),
        ...Array.from({ length: 3 }, () => ({ dict: b, codes: codesFor(next, 300, 700) })),
        ...Array.from({ length: 3 }, () => ({ dict: a, codes: codesFor(next, 300, 700) })),
      ];
      const { rows, expected, governor } = await probeDictionaries(kind, buildOver(a.words), plan);
      expect(canonical(rows)).toEqual(canonical(expected));
      expect(governor.usedBytes).toBe(0);
    },
  );

  it.each(kinds)(
    "%s: a grown dictionary (new id, longer prefix) is looked up afresh",
    async (kind) => {
      const next = lcg(0xd1c7 + kind.length);
      const small = dictionary(words("g", 50));
      const grown = dictionary(words("g", 400));
      const plan = [
        ...Array.from({ length: 3 }, () => ({ dict: small, codes: codesFor(next, 50, 512) })),
        ...Array.from({ length: 3 }, () => ({ dict: grown, codes: codesFor(next, 400, 512) })),
      ];
      const { rows, expected, governor } = await probeDictionaries(
        kind,
        buildOver(grown.words),
        plan,
      );
      expect(canonical(rows)).toEqual(canonical(expected));
      expect(governor.usedBytes).toBe(0);
    },
  );

  it("looks each entry up once while the dictionary holds, not once per batch", async () => {
    const lookups = vi.spyOn(JoinTable.prototype, "lookupJob");
    try {
      const next = lcg(42);
      const a = dictionary(words("k", 64));
      // The first batch names every entry, so every later batch is answered from the cache.
      const first = Array.from({ length: 64 }, (_, i) => i);
      const plan = [
        { dict: a, codes: first },
        ...Array.from({ length: 9 }, () => ({ dict: a, codes: codesFor(next, 64, 1024) })),
      ];
      const { rows, expected } = await probeDictionaries("inner", buildOver(a.words), plan);
      expect(canonical(rows)).toEqual(canonical(expected));
      expect(lookups.mock.calls.length).toBe(1);
    } finally {
      lookups.mockRestore();
    }
  });

  it("mark joins keep the per-batch path (they read the key scratch after the lookup)", async () => {
    const a = dictionary(words("m", 40));
    const next = lcg(7);
    const plan = Array.from({ length: 4 }, () => ({ dict: a, codes: codesFor(next, 40, 300) }));
    const { rows, expected } = await probeDictionaries("mark", buildOver(a.words), plan);
    expect(canonical(rows)).toEqual(canonical(expected));
  });

  it("flat probes are unaffected", async () => {
    const build = buildOver(words("f", 100));
    const probe: Row[] = words("f", 150).map((w, i) => [i % 11 === 0 ? null : w, i]);
    const s = spec("inner");
    const { rows } = await runJoin(s, build, probe, { batchRows: 64 });
    const expected = oracleJoin(
      {
        kind: "inner",
        probeKeys: [0],
        buildKeys: [0],
        nullSafe: [false],
        probeWidth: 2,
        buildWidth: 2,
      },
      build,
      probe,
    );
    expect(canonical(rows)).toEqual(canonical(expected));
  });
});
