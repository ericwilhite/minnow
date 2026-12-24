/** PG hash aggregation admits complete groups and stably spills only unadmitted groups. */
import { PGlite } from "@electric-sql/pglite";
import fc from "fast-check";
import { expect, it, beforeAll, afterAll } from "vitest";
import { createReach } from "../../../testing/reach.js";
import { seedsFor } from "../../../testing/seeds.js";
import type { Rel } from "../../ir/ir.js";
import { StepLoans } from "../../memory/step-loans.js";
import { ReservedGrant } from "../admission.js";
import { Governor } from "../../memory/governor.js";
import { MemorySpillService } from "../../spill/memory-spill.js";
import {
  ArraySource,
  CollectSink,
  ResolvedBlockSink,
  batchesOf,
  TEXT,
  DBL,
  type Row,
} from "../join-fixtures.js";
import { I64, col, sqlLiteral } from "../kernels/test-support.js";
import { OutputArena } from "../kernels/vectors.js";
import { YIELD_INTERVAL_MS, drive } from "../pipeline.js";
import { HybridAggregateOperator } from "./hybrid.js";
import { HashTape } from "./hash-tape.js";
import { KeyBatch, encodeKeyBatch } from "../../keys/key-encoding.js";
import { xxHash32 } from "../../hash/xxhash32.js";
import { texts, UNCHARGED } from "../kernels/test-support.js";
let pg: PGlite;
beforeAll(async () => {
  pg = new PGlite();
  await pg.waitReady;
}, 60000);
afterAll(async () => {
  await pg.close();
});
const input = [TEXT, DBL];
const rel: Extract<Rel, { op: "aggregate" }> = {
  op: "aggregate",
  id: 2,
  input: { op: "values", id: 1, output: [], rows: [] },
  output: [],
  groupBy: [0],
  groupingSets: null,
  aggregates: [
    { fn: "count_star", args: [], type: I64, filter: null, distinct: false, orderBy: [] },
    { fn: "sum", args: [col(1, DBL)], type: DBL, filter: null, distinct: false, orderBy: [] },
    { fn: "avg", args: [col(1, DBL)], type: DBL, filter: null, distinct: false, orderBy: [] },
    { fn: "var_samp", args: [col(1, DBL)], type: DBL, filter: null, distinct: false, orderBy: [] },
  ],
};
it.each(seedsFor("aggregate-hybrid-new-groups", [0xb4b5, 0xb4b6]))(
  "finishes resident groups and recursively spills the others in row order (seed %i)",
  async (seed) => {
    const reach = createReach("hybrid new groups", [
      "resident update",
      "new group spill",
      "later pass",
      "recursive repartition",
      "bounded job directory",
      "selected rows",
      "PG exact",
      "all charges returned",
      "native private helper lanes",
      "ordinary helper lanes",
      "random group domain",
    ]);
    await fc.assert(
      fc.asyncProperty(
        fc.integer({ min: 4000, max: 6000 }),
        fc.boolean(),
        fc.boolean(),
        async (groups, reverse, privateHelpers) => {
          reach.beginHistory();
          const governor = new Governor(32 << 20),
            hashMinimum = 512 << 10,
            ioMinimum = 2 << 20;
          const grant = await governor.admit({
            label: "hybrid",
            minimumBytes: hashMinimum + ioMinimum,
            spillable: true,
          });
          const native = await governor.admitGroup({
            label: "hybrid extras",
            grants: ["hash", "io"].flatMap((name) => [
              { label: `${name}/fixed`, minimumBytes: 0, spillable: false },
              { label: `${name}/growth`, minimumBytes: 0, spillable: true },
              {
                label: `${name}/progress`,
                minimumBytes: privateHelpers ? 1 << 20 : 0,
                spillable: false,
              },
            ]),
          });
          const part = (index: number) => {
            const value = native[index];
            if (!value) throw new Error("Missing hybrid native part");
            return value;
          };
          // Production helpers hold a private progress lane even when it is NOT borrowed.
          // Its held capacity is not ordinary state headroom on the next hash pass.
          const extras = [0, 3].map(
            (offset) =>
              new ReservedGrant(
                part(offset),
                part(offset + 1),
                0,
                privateHelpers
                  ? new StepLoans(part(offset + 2), 1 << 20, "private hybrid progress")
                  : null,
                false,
                () => part(offset + 2).close(),
                true,
              ),
          );
          const filler = await governor.admit({
            label: "temporarily pinned competitor",
            minimumBytes: governor.capBytes - governor.reserveBytes - governor.usedBytes,
            spillable: false,
          });
          const spill = new MemorySpillService(),
            arena = new OutputArena(grant, 2048),
            sink = new CollectSink();
          const operator = new HybridAggregateOperator(
            rel,
            { arena, input, params: { slots: [] } },
            {
              grant,
              extras,
              hashMinimum,
              ioMinimum,
              spill,
              queryId: 100,
              pendingPasses: reverse ? 1 : 64,
            },
            sink,
          );
          const keys: string[] = [],
            encoder = new KeyBatch(UNCHARGED, Infinity);
          try {
            for (let from = 0; keys.length < groups; from += 2048) {
              const candidates = Array.from({ length: 2048 }, (_, i) => `k${String(from + i)}`),
                vector = texts(candidates);
              const encoded = encodeKeyBatch(
                "equality",
                [{ vector, direction: "asc", nulls: "last" }],
                { length: 2048, selection: null },
                encoder,
              );
              if (!encoded.done) throw new Error("Fixture key encoding failed");
              for (let i = 0; i < 2048 && keys.length < groups; i++)
                if (xxHash32(encoder.key(i)) >>> 28 === 0) keys.push(candidates[i] ?? "");
            }
          } finally {
            encoder.close();
          }
          const rows: Row[] = Array.from({ length: groups * 3 }, (_, i) => [
            keys[i % groups] ?? "",
            Math.floor(i / groups) === 0
              ? 1e16
              : Math.floor(i / groups) === 1
                ? reverse
                  ? -1e16
                  : 1
                : reverse
                  ? 1
                  : -1e16,
          ]);
          try {
            await drive(
              new ArraySource(
                batchesOf(input, rows, { batchRows: 512, skip: 3, dictionary: true }),
              ),
              operator,
            );
            const sql = `SELECT k,count(*)::text n,sum(v)::text s,avg(v)::text a,var_samp(v)::text d FROM (VALUES ${rows.map((r) => `('${String(r[0])}',${sqlLiteral("float8", Number(r[1]))})`).join(",")}) t(k,v) GROUP BY k`;
            const expected = await pg.query<Record<"k" | "n" | "s" | "a" | "d", string>>(sql);
            expect(new Map(sink.rows.map((r) => [r[0], Number(r[2])]))).toEqual(
              new Map(expected.rows.map((r) => [r.k, Number(r.s)])),
            );
            expect(sink.rows).toHaveLength(expected.rows.length);
            expect(new Map(sink.rows.map((r) => [r[0], r.slice(1).map(Number)]))).toEqual(
              new Map(expected.rows.map((r) => [r.k, [r.n, r.s, r.a, r.d].map(Number)])),
            );
            // A pass holds 2,048 groups. Each of a group's three rows is written again for every
            // pass that had no room for it.
            const { spilledRows, collapsed } = operator.profile;
            if (groups <= 6000)
              expect(spilledRows).toBe(
                3 * (Math.max(0, groups - 2048) + Math.max(0, groups - 4096)),
              );
            else expect(spilledRows).toBeGreaterThan(0);
            expect(operator.profile.passes).toBeGreaterThan(0);
            if (groups === 10000) expect(operator.profile.maxLevel).toBeGreaterThanOrEqual(2);
            if (operator.profile.maxLevel >= 2) reach.reach("recursive repartition");
            // One pending pass (`reverse`) joins the partitions a later pass still leaves, and
            // these keys leave two or more of them from 4,099 groups on.
            if (groups <= 6000) expect(collapsed).toBe(reverse && groups >= 4099 ? 1 : 0);
            else if (reverse) expect(collapsed).toBeGreaterThan(0);
            if (collapsed > 0) reach.reach("bounded job directory");
            reach.reach("resident update");
            reach.reach("new group spill");
            reach.reach("later pass");
            reach.reach("selected rows");
            reach.reach("PG exact");
            reach.reach(privateHelpers ? "native private helper lanes" : "ordinary helper lanes");
            if (groups !== 10000) reach.reach("random group domain");
          } finally {
            operator.abort(new Error("cleanup"));
            await operator.closed;
            arena.close();
            expect(grant.allocated + extras.reduce((n, g) => n + g.allocated, 0)).toBe(0);
            for (const g of extras) g.close();
            grant.close();
            filler.close();
          }
          expect(governor.usedBytes).toBe(0);
          expect(spill.bytesInUse).toBe(0);
          reach.reach("all charges returned");
        },
      ),
      {
        seed,
        numRuns: 6,
        examples: [
          [10000, false, false],
          [10000, true, false],
          [10000, false, true],
          [10000, true, true],
        ],
      },
    );
    reach.assertReached();
  },
  180000,
);

/**
 * The spilled output loop yields once its slice is due (R23.4; PR #81 review, A-1): over the
 * in-memory spill service every tape read settles in a microtask, so a loop that checks no deadline
 * emits all its spilled groups in one task whatever its downstream does. The sink's first push
 * Every push of the sink spends a whole slice and queues an immediate; any task yield runs it, so
 * the next push must find it run (phase order, not timing).
 */
/**
 * Its spilled output paces itself: the slice is spent in the downstream push (`push`), or by the
 * decode of an output batch after the tape's directory already paced its page (`decode`: #84 round
 * 2 review, only this one rejects dropping the check before each push).
 */
for (const spend of ["push", "decode"] as const)
  it(`its spilled output yields a task once the slice is due (spent in the ${spend})`, async () => {
    const governor = new Governor(32 << 20),
      hashMinimum = 512 << 10,
      ioMinimum = 2 << 20;
    const grant = await governor.admit({
      label: "hybrid",
      minimumBytes: hashMinimum + ioMinimum,
      spillable: true,
    });
    const native = await governor.admitGroup({
      label: "hybrid extras",
      grants: ["hash", "io"].flatMap((name) => [
        { label: `${name}/fixed`, minimumBytes: 0, spillable: false },
        { label: `${name}/growth`, minimumBytes: 0, spillable: true },
        { label: `${name}/progress`, minimumBytes: 0, spillable: false },
      ]),
    });
    const part = (index: number) => {
      const value = native[index];
      if (!value) throw new Error("Missing hybrid native part");
      return value;
    };
    const extras = [0, 3].map(
      (offset) =>
        new ReservedGrant(
          part(offset),
          part(offset + 1),
          0,
          null,
          false,
          () => part(offset + 2).close(),
          true,
        ),
    );
    const filler = await governor.admit({
      label: "temporarily pinned competitor",
      minimumBytes: governor.capBytes - governor.reserveBytes - governor.usedBytes,
      spillable: false,
    });
    const spill = new MemorySpillService(),
      arena = new OutputArena(grant, 2048);
    const spin = () => {
      const start = performance.now();
      while (performance.now() - start <= YIELD_INTERVAL_MS);
    };
    // A slice is spent (in the push, or in decoding the batch about to be pushed) and an immediate
    // queued; the next push must find it run.
    const state = { pushes: 0, unyielded: 0, pending: null as { ran: boolean } | null };
    const spend_ = () => {
      spin();
      const marker = { ran: false };
      state.pending = marker;
      setImmediate(() => {
        marker.ran = true;
      });
    };
    /* eslint-disable-next-line @typescript-eslint/unbound-method -- restored below */
    const read = HashTape.prototype.read;
    if (spend === "decode")
      HashTape.prototype.read = async function* (this: HashTape, types) {
        for await (const batch of read.call(this, types)) {
          // The output tape carries the group key and three aggregate states.
          if (types.length === 4) spend_();
          yield batch;
        }
      };
    const sink = new ResolvedBlockSink();
    const push = sink.push.bind(sink);
    sink.push = (batch) => {
      if (state.pending !== null && !state.pending.ran) state.unyielded++;
      state.pushes++;
      if (spend === "push") spend_();
      return push(batch);
    };
    const operator = new HybridAggregateOperator(
      rel,
      { arena, input, params: { slots: [] } },
      { grant, extras, hashMinimum, ioMinimum, spill, queryId: 101, pendingPasses: 64 },
      sink,
    );
    const groups = 6000;
    const rows: Row[] = Array.from({ length: groups * 3 }, (_, i) => [`k${String(i % groups)}`, 1]);
    try {
      await drive(
        new ArraySource(batchesOf(input, rows, { batchRows: 512, dictionary: true })),
        operator,
      );
      expect(operator.profile.spilledRows, "the groups spilled").toBeGreaterThan(0);
      expect(state.pushes, "several pushes").toBeGreaterThan(1);
      expect(state.unyielded, "pushes with no task yield since the one before").toBe(0);
      expect(sink.rows).toBe(groups);
    } finally {
      HashTape.prototype.read = read;
      operator.abort(new Error("cleanup"));
      await operator.closed;
      arena.close();
      for (const g of extras) g.close();
      grant.close();
      filler.close();
    }
    expect(governor.usedBytes).toBe(0);
  }, 120000);

it("coalesces small sibling partitions without overflowing into an extra spill level", async () => {
  const governor = new Governor(32 << 20),
    hashMinimum = 4 << 20,
    ioMinimum = 2 << 20;
  const grant = await governor.admit({
    label: "hybrid-coalesce-limit",
    minimumBytes: hashMinimum + ioMinimum,
    spillable: true,
  });
  const extras = await governor.admitGroup({
    label: "extras",
    grants: [0, 1].map((i) => ({ label: String(i), minimumBytes: 0, spillable: true })),
  });
  const filler = await governor.admit({
    label: "pinned-competitor",
    minimumBytes: governor.capBytes - governor.reserveBytes - governor.usedBytes,
    spillable: false,
  });
  const spill = new MemorySpillService(),
    arena = new OutputArena(grant, 2048),
    sink = new CollectSink();
  const operator = new HybridAggregateOperator(
    rel,
    { arena, input, params: { slots: [] } },
    { grant, extras, hashMinimum, ioMinimum, spill, queryId: 102, pendingPasses: 64 },
    sink,
  );
  // 80,000 groups with 56-byte keys spread evenly across 16 partitions: pass 0 keeps ~25,000
  // groups resident and spills ~55,000 (~250 KiB per partition, ~4.5 MiB total > 4 MiB). Siblings
  // coalesce per pass (<16 passes) and stopping at 75% capacity keeps every sibling at level 1
  // (unbounded coalescing pulls >4 MiB into one pass and overflows into level 2).
  const groups = 80_000;
  const pad = "x".repeat(48);
  const rows: Row[] = Array.from({ length: groups }, (_, i) => [`k${String(i)}-${pad}`, i]);
  try {
    await drive(new ArraySource(batchesOf(input, rows, { batchRows: 512 })), operator);
    expect(sink.rows).toHaveLength(groups);
    expect(operator.profile.spilledRows).toBeGreaterThan(0);
    expect(operator.profile.maxLevel).toBe(1);
    expect(operator.profile.passes).toBeLessThan(16);
  } finally {
    operator.abort(new Error("cleanup"));
    await operator.closed;
    arena.close();
    for (const g of extras) g.close();
    grant.close();
    filler.close();
  }
  expect(governor.usedBytes).toBe(0);
  expect(spill.bytesInUse).toBe(0);
}, 60000);

it("does not coalesce a level-1 partition into a level-2 pass", async () => {
  const governor = new Governor(32 << 20),
    hashMinimum = 2 << 20,
    ioMinimum = 2 << 20;
  const grant = await governor.admit({
    label: "hybrid-coalesce-level",
    minimumBytes: hashMinimum + ioMinimum,
    spillable: true,
  });
  const extras = await governor.admitGroup({
    label: "extras",
    grants: [0, 1].map((i) => ({ label: String(i), minimumBytes: 0, spillable: true })),
  });
  const filler = await governor.admit({
    label: "pinned-competitor",
    minimumBytes: governor.capBytes - governor.reserveBytes - governor.usedBytes,
    spillable: false,
  });
  const spill = new MemorySpillService(),
    arena = new OutputArena(grant, 2048),
    sink = new CollectSink();
  const operator = new HybridAggregateOperator(
    rel,
    { arena, input, params: { slots: [] } },
    { grant, extras, hashMinimum, ioMinimum, spill, queryId: 103, pendingPasses: 64 },
    sink,
  );
  // Build keys in level-0 partition 15 (popped first -> overflows to level 2) plus a small
  // sibling in partition 0 (stays on stack at level 1). A level-2 pass must not pull the level-1
  // sibling across levels.
  const p15: string[] = [];
  const p0: string[] = [];
  const p1: string[] = [];
  const encoder = new KeyBatch(UNCHARGED, Infinity);
  try {
    for (let from = 0; p15.length < 14_000 || p0.length < 40 || p1.length < 10_000; from += 2048) {
      const candidates = Array.from(
        { length: 2048 },
        (_, i) => `k${String(from + i)}-${"z".repeat(120)}`,
      );
      const vector = texts(candidates);
      const encoded = encodeKeyBatch(
        "equality",
        [{ vector, direction: "asc", nulls: "last" }],
        { length: 2048, selection: null },
        encoder,
      );
      if (!encoded.done) throw new Error("Fixture key encoding failed");
      for (let i = 0; i < 2048; i++) {
        const part = xxHash32(encoder.key(i)) >>> 28;
        if (part === 15 && p15.length < 14_000) p15.push(candidates[i] ?? "");
        else if (part === 0 && p0.length < 40) p0.push(candidates[i] ?? "");
        else if (part === 1 && p1.length < 10_000) p1.push(candidates[i] ?? "");
      }
    }
  } finally {
    encoder.close();
  }
  // Fill pass 0 first with p1 so pass 0 freezes, then feed p0 (level 1, bottom of stack) and p15
  // (level 1, top of stack -> popped first -> overflows to level 2). When level 2 finishes, p0
  // must stay a separate level-1 pass rather than coalescing into the last level-2 pass.
  const rows: Row[] = [
    ...p1.map((k, i): Row => [k, i]),
    ...p0.map((k, i): Row => [k, i]),
    ...p15.map((k, i): Row => [k, i]),
  ];
  const levelReads: number[] = [];
  // eslint-disable-next-line @typescript-eslint/unbound-method -- restored in finally
  const origRead = HashTape.prototype.read;
  let lastPassCount = 0;
  HashTape.prototype.read = async function* (this: HashTape, types) {
    if (types.length === 2) {
      if (operator.profile.passes !== lastPassCount) {
        lastPassCount = operator.profile.passes;
        levelReads.push(1);
      } else if (levelReads.length > 0) {
        levelReads[levelReads.length - 1] = (levelReads[levelReads.length - 1] ?? 0) + 1;
      }
    }
    yield* origRead.call(this, types);
  };
  try {
    await drive(new ArraySource(batchesOf(input, rows, { batchRows: 512 })), operator);
    expect(sink.rows).toHaveLength(rows.length);
    expect(operator.profile.maxLevel).toBe(2);
    // The final pass must read ONLY the level-1 p0 run (1 tape), never merged into the prior level-2 pass.
    expect(levelReads[levelReads.length - 1]).toBe(1);
  } finally {
    HashTape.prototype.read = origRead;
    operator.abort(new Error("cleanup"));
    await operator.closed;
    arena.close();
    for (const g of extras) g.close();
    grant.close();
    filler.close();
  }
  expect(governor.usedBytes).toBe(0);
  expect(spill.bytesInUse).toBe(0);
}, 60000);
