/**
 * Law: Streaming window value functions (`LAG`, `LEAD`, `FIRST_VALUE`, `LAST_VALUE`,
 * `NTH_VALUE`) over variable-width (`TEXT`) arguments must return PostgreSQL's exact
 * string value for every row under tight memory caps and spill-pool pressure — never
 * silently returning NUL bytes (`\0...`), empty strings, or misaligned rows when
 * `host.pool` or `host.charge` refuses a gather/head/last growth.
 *
 * Authority: PostgreSQL window value-function semantics (`lag`, `lead`, `first_value`,
 * `last_value`, `nth_value` over `ORDER BY`) and `window-stream.ts` module contract
 * ("Results equal the resident evaluator's (window-frames.ts) exactly").
 */
import { describe, expect, it } from "vitest";
import { Governor } from "../memory/governor.js";
import { MemorySpillService } from "../spill/memory-spill.js";
import type { PhysicalType } from "../types.js";
import { ColumnStore } from "../exec/column-store.js";
import { ANYNUM, ArraySource, INT, NUM, TEXT, batchesOf, rowsOf } from "../exec/join-fixtures.js";
import { drive, type Operator, type PushResult } from "../exec/pipeline.js";
import { Slice } from "../exec/slices.js";
import { PageWriter, SpillFiles, SpilledRun } from "../exec/spill-pages.js";
import { Charge, Pool, SpillIo } from "../exec/spill-pool.js";
import { PartitionStream } from "../exec/window-stream.js";
import type { Batch, Vector } from "../vector/vector.js";
import { WindowOperator, windowMinimumBytes, type WindowSpec } from "../exec/window.js";

const MiB = 1 << 20;

const pad6 = (n: number): string => String(n).padStart(6, "0");

const payload = (p: number, i: number, width: number): string =>
  `${"x".repeat(width)}p${String(p)}-${pad6(i)}`;

interface CheckedRow {
  readonly p: number;
  readonly i: number;
  readonly sum: number;
  readonly lag: string | null;
  readonly lead: string | null;
  readonly first: string | null;
  readonly nth: string | null;
  readonly last: string | null;
}

async function runStreamedValueCase(options: {
  readonly partitions: number;
  readonly rowsPerPartition: number;
  readonly capBytes: number;
  readonly widthA: number;
  readonly widthB: number;
  readonly functions: WindowSpec["functions"];
  readonly check: (row: readonly unknown[], p: number, i: number, perPartition: number) => void;
}): Promise<{ streamedPartitions: number; totalRows: number }> {
  const types: PhysicalType[] = [INT, INT, INT, TEXT];
  const rows: Array<[number, number, number, string]> = [];
  for (let p = 0; p < options.partitions; p++) {
    for (let i = 0; i < options.rowsPerPartition; i++) {
      const w = (i & 1) === 0 ? options.widthA : options.widthB;
      rows.push([p, i, i + 1, payload(p, i, w)]);
    }
  }
  const spec: WindowSpec = {
    types,
    partitionBy: [0],
    orderBy: [{ column: 1, direction: "asc", nulls: "last", collation: null }],
    streamRows: 1024,
    functions: options.functions,
  };
  const minimum = windowMinimumBytes(types, spec.functions.length);
  const governor = new Governor(Math.max(options.capBytes, minimum + (2 << 20)));
  const spill = new MemorySpillService();
  const grant = await governor.admit({
    label: "window-stream-value-spill",
    minimumBytes: minimum,
    spillable: true,
  });
  let totalRows = 0;
  const seenPerPartition = new Map<number, number>();
  const sink: Operator = {
    push(batch: Batch): PushResult {
      for (const row of rowsOf(batch)) {
        const p = row[0] as number;
        const i = row[1] as number;
        const expectedIndex = seenPerPartition.get(p) ?? 0;
        if (i !== expectedIndex) {
          throw new Error(
            `Partition ${String(p)} row order mismatch: got i=${String(i)}, expected ${String(expectedIndex)}`,
          );
        }
        seenPerPartition.set(p, expectedIndex + 1);
        options.check(row, p, i, options.rowsPerPartition);
        totalRows++;
      }
      return "ready";
    },
    ready: () => Promise.resolve(),
    finish: () => undefined,
    abort: () => undefined,
  };
  const op = new WindowOperator(spec, { grant, spill, queryId: 1 }, sink);
  try {
    await drive(new ArraySource(batchesOf(types, rows, { batchRows: 512 })), op);
  } finally {
    op.abort(new Error("test complete"));
    await op.closed;
    expect(governor.usedBytes).toBe(0);
    expect(spill.bytesInUse).toBe(0);
  }
  return { streamedPartitions: op.profile.streamedPartitions, totalRows };
}

describe("streamed window value functions under tight pool/memory caps", () => {
  it.each([
    { partitions: 1, rowsPerPartition: 16_000, capMiB: 8 },
    { partitions: 1, rowsPerPartition: 16_000, capMiB: 12 },
    { partitions: 1, rowsPerPartition: 16_000, capMiB: 20 },
    { partitions: 3, rowsPerPartition: 6_000, capMiB: 16 },
    { partitions: 3, rowsPerPartition: 6_000, capMiB: 28 },
  ])(
    "preserves exact LAG(text) and frame SUM across $partitions partition(s) at $capMiB MiB cap",
    async ({ partitions, rowsPerPartition, capMiB }) => {
      const widthA = 500;
      const widthB = 700;
      const { streamedPartitions, totalRows } = await runStreamedValueCase({
        partitions,
        rowsPerPartition,
        capBytes: capMiB * MiB,
        widthA,
        widthB,
        functions: [
          { fn: "lag", arg: 3, amount: 1, frame: null, type: TEXT },
          {
            fn: "sum",
            arg: 2,
            frame: {
              unit: "rows",
              start: { kind: "preceding", offset: 3 },
              end: { kind: "current-row", offset: null },
              exclude: "no-others",
            },
            type: { kind: "int64" },
          },
        ],
        check: (row, p, i) => {
          const expectedText = payload(p, i, (i & 1) === 0 ? widthA : widthB);
          const expectedLag =
            i === 0 ? null : payload(p, i - 1, ((i - 1) & 1) === 0 ? widthA : widthB);
          let expectedSum = 0n;
          for (let k = Math.max(0, i - 3); k <= i; k++) expectedSum += BigInt(k + 1);
          if (row[3] !== expectedText) {
            throw new Error(
              `Payload mismatch at p=${String(p)} i=${String(i)}: len=${String(typeof row[3] === "string" ? row[3].length : -1)}`,
            );
          }
          if (row[4] !== expectedLag) {
            const actual = row[4];
            const preview =
              typeof actual === "string"
                ? JSON.stringify(actual.slice(0, 32)) + ` (len=${String(actual.length)})`
                : String(actual);
            throw new Error(
              `LAG(text) corruption at p=${String(p)} i=${String(i)}: got ${preview}, expected len=${String(expectedLag?.length ?? -1)}`,
            );
          }
          if (row[5] !== expectedSum) {
            throw new Error(
              `Frame SUM mismatch at p=${String(p)} i=${String(i)}: got ${String(row[5])}, expected ${String(expectedSum)}`,
            );
          }
        },
      });
      expect(streamedPartitions).toBe(partitions);
      expect(totalRows).toBe(partitions * rowsPerPartition);
    },
    120_000,
  );

  it("preserves exact LAG, LEAD, FIRST_VALUE, NTH_VALUE, LAST_VALUE over text under tight pool pressure", async () => {
    const partitions = 2;
    const rowsPerPartition = 6_000;
    const widthA = 500;
    const widthB = 700;
    const fullFrame = {
      unit: "rows" as const,
      start: { kind: "unbounded-preceding" as const, offset: null },
      end: { kind: "unbounded-following" as const, offset: null },
      exclude: "no-others" as const,
    };
    const { streamedPartitions, totalRows } = await runStreamedValueCase({
      partitions,
      rowsPerPartition,
      capBytes: 18 * MiB,
      widthA,
      widthB,
      functions: [
        { fn: "lag", arg: 3, amount: 2, frame: null, type: TEXT },
        { fn: "lead", arg: 3, amount: 2, frame: null, type: TEXT },
        { fn: "first_value", arg: 3, frame: fullFrame, type: TEXT },
        { fn: "nth_value", arg: 3, amount: 3, frame: fullFrame, type: TEXT },
        { fn: "last_value", arg: 3, frame: fullFrame, type: TEXT },
      ],
      check: (row, p, i, n) => {
        const at = (idx: number) => payload(p, idx, (idx & 1) === 0 ? widthA : widthB);
        const expected: CheckedRow = {
          p,
          i,
          sum: 0,
          lag: i >= 2 ? at(i - 2) : null,
          lead: i + 2 < n ? at(i + 2) : null,
          first: at(0),
          nth: at(2),
          last: at(n - 1),
        };
        const names = ["lag", "lead", "first", "nth", "last"] as const;
        for (let k = 0; k < names.length; k++) {
          const name = names[k];
          if (name === undefined) continue;
          const got = row[4 + k];
          const exp = expected[name];
          if (got !== exp) {
            const preview =
              typeof got === "string"
                ? JSON.stringify(got.slice(0, 32)) + ` (len=${String(got.length)})`
                : String(got);
            throw new Error(
              `${name}(text) corruption at p=${String(p)} i=${String(i)}: got ${preview}, expected len=${String(exp?.length ?? -1)}`,
            );
          }
        }
      },
    });
    expect(streamedPartitions).toBe(partitions);
    expect(totalRows).toBe(partitions * rowsPerPartition);
  }, 120_000);

  it("handles oversized single text rows (>1 MiB combined across payload + LAG + LEAD + FIRST + LAST) via empty-batch progress loan", async () => {
    const partitions = 1;
    const rowsPerPartition = 12;
    const widthA = 180_000;
    const widthB = 200_000;
    const fullFrame = {
      unit: "rows" as const,
      start: { kind: "unbounded-preceding" as const, offset: null },
      end: { kind: "unbounded-following" as const, offset: null },
      exclude: "no-others" as const,
    };
    const types: PhysicalType[] = [INT, INT, INT, TEXT];
    const functions: WindowSpec["functions"] = [
      { fn: "lag", arg: 3, amount: 1, frame: null, type: TEXT },
      { fn: "lead", arg: 3, amount: 1, frame: null, type: TEXT },
      { fn: "first_value", arg: 3, frame: fullFrame, type: TEXT },
      { fn: "nth_value", arg: 3, amount: 2, frame: fullFrame, type: TEXT },
      { fn: "last_value", arg: 3, frame: fullFrame, type: TEXT },
    ];
    const rows: Array<[number, number, number, string]> = [];
    for (let i = 0; i < rowsPerPartition; i++) {
      rows.push([0, i, i + 1, payload(0, i, (i & 1) === 0 ? widthA : widthB)]);
    }
    const spec: WindowSpec = {
      types,
      partitionBy: [0],
      orderBy: [{ column: 1, direction: "asc", nulls: "last", collation: null }],
      streamRows: 2,
      functions,
    };
    const minimum = windowMinimumBytes(types, functions.length);
    // Keep zero free headroom beyond minimumBytes (only reserve loans remain) so
    // empty-batch gather + head/last growth must exercise io.need() and repay cleanly.
    const governor = new Governor(Math.ceil(minimum / 0.85) + (4 << 20));
    const spill = new MemorySpillService();
    const grant = await governor.admit({
      label: "window-stream-oversized-value",
      minimumBytes: minimum,
      spillable: true,
    });
    const fillerBytes = Math.max(0, governor.usableCapacity() - governor.usedBytes);
    const filler =
      fillerBytes > 0
        ? await governor.admit({
            label: "pressure-filler",
            minimumBytes: fillerBytes,
            spillable: false,
          })
        : null;
    let seen = 0;
    const at = (idx: number) => payload(0, idx, (idx & 1) === 0 ? widthA : widthB);
    const sink: Operator = {
      push(batch: Batch): PushResult {
        for (const row of rowsOf(batch)) {
          const i = row[1] as number;
          expect(i).toBe(seen);
          expect(row[3]).toBe(at(i));
          expect(row[4]).toBe(i > 0 ? at(i - 1) : null);
          expect(row[5]).toBe(i + 1 < rowsPerPartition ? at(i + 1) : null);
          expect(row[6]).toBe(at(0));
          expect(row[7]).toBe(at(1));
          expect(row[8]).toBe(at(rowsPerPartition - 1));
          seen++;
        }
        return "ready";
      },
      ready: () => Promise.resolve(),
      finish: () => undefined,
      abort: () => undefined,
    };
    const op = new WindowOperator(spec, { grant, spill, queryId: 2 }, sink);
    try {
      await drive(new ArraySource(batchesOf(types, rows, { batchRows: 4 })), op);
    } finally {
      op.abort(new Error("test complete"));
      await op.closed;
      filler?.close();
      expect(governor.usedBytes).toBe(0);
      expect(spill.bytesInUse).toBe(0);
    }
    expect(op.profile.streamedPartitions).toBe(partitions);
    expect(seen).toBe(rowsPerPartition);
  }, 120_000);

  it("recovers deterministically via flush and io.need loans under a tight 256 KiB spill pool", async () => {
    const types: PhysicalType[] = [INT, TEXT];
    const rowCount = 40;
    const widthA = 14_000;
    const widthB = 18_000;
    const at = (i: number) => payload(0, i, (i & 1) === 0 ? widthA : widthB);
    const fullFrame = {
      unit: "rows" as const,
      start: { kind: "unbounded-preceding" as const, offset: null },
      end: { kind: "unbounded-following" as const, offset: null },
      exclude: "no-others" as const,
    };
    const poolBytes = 256 << 10;
    // Exact charge for ring (1024 rows) + 5-call result batch + head/last (~880 KiB) plus 256 KiB pool,
    // leaving almost zero grant slack so pool.allocate cannot overflow and must flush or borrow via io.need.
    const minimum = poolBytes + (900 << 10);
    // Reserve > 256 KiB so loans succeed, while filler pins all non-reserve headroom to 0.
    const governor = new Governor(8 << 20);
    const spill = new MemorySpillService();
    const grant = await governor.admit({
      label: "tight-pool-stream",
      minimumBytes: minimum,
      spillable: true,
    });
    const filler = await governor.admit({
      label: "tight-pool-filler",
      minimumBytes: Math.max(0, governor.usableCapacity() - governor.usedBytes),
      spillable: false,
    });
    const charge = new Charge(grant);
    const pool = new Pool(charge, poolBytes, true);
    const files = new SpillFiles(spill, 7, charge);
    const pages = new PageWriter(pool, 16 << 10);
    const io = new SpillIo(pool, files, pages, { grant, queryId: 7 }, () => undefined);
    const run = new SpilledRun(null);
    const staging = new ColumnStore(types, pool, { targetBytes: 32 << 10, varlenBytes: 4096 });
    const rows: Array<[number, string]> = Array.from({ length: rowCount }, (_, i) => [i, at(i)]);
    try {
      for (const batch of batchesOf(types, rows, { batchRows: 4 })) {
        await io.stage(
          staging,
          run,
          { run: 0, partition: 0 },
          batch.columns,
          null,
          0,
          batch.length,
        );
      }
      await io.flush(staging, run, { run: 0, partition: 0 });
      staging.close();
      // Do not pin extra slack: `minimum` already leaves < 20 KiB past the ring + result batch.
      const emitted: Array<[number, string, string | null, string | null, string, string, string]> =
        [];
      const stream = new PartitionStream(
        {
          types,
          orderBy: [{ column: 0, direction: "asc", nulls: "last", collation: null }],
          functions: [
            { fn: "lag", arg: 1, amount: 1, frame: null, type: TEXT },
            { fn: "lead", arg: 1, amount: 1, frame: null, type: TEXT },
            { fn: "first_value", arg: 1, frame: fullFrame, type: TEXT },
            { fn: "nth_value", arg: 1, amount: 2, frame: fullFrame, type: TEXT },
            { fn: "last_value", arg: 1, frame: fullFrame, type: TEXT },
          ],
        },
        {
          io,
          charge,
          pool,
          slice: new Slice(8),
          *push(columns: Vector[], count: number) {
            for (const row of rowsOf({ length: count, columns, selection: null })) {
              emitted.push(row as (typeof emitted)[number]);
            }
            yield;
          },
          resultVector() {
            throw new Error("unexpected numeric result");
          },
        },
      );
      try {
        const job = stream.run(run);
        for (;;) {
          const step = job.next();
          if (step.done) break;
          if (step.value !== undefined) await step.value;
        }
      } finally {
        stream.close();
      }
      expect(pool.loans).toBeGreaterThan(0);
      expect(emitted.length).toBe(rowCount);
      for (let i = 0; i < rowCount; i++) {
        const row = emitted[i];
        expect(row).toBeDefined();
        if (row === undefined) continue;
        expect(row[0]).toBe(i);
        expect(row[1]).toBe(at(i));
        expect(row[2]).toBe(i > 0 ? at(i - 1) : null);
        expect(row[3]).toBe(i + 1 < rowCount ? at(i + 1) : null);
        expect(row[4]).toBe(at(0));
        expect(row[5]).toBe(at(1));
        expect(row[6]).toBe(at(rowCount - 1));
      }
    } finally {
      staging.close();
      await files.release(run);
      await files.closeAll();
      pages.close();
      pool.close();
      grant.close();
      filler.close();
      expect(governor.usedBytes).toBe(0);
      expect(spill.bytesInUse).toBe(0);
    }
  }, 60_000);

  it("preserves exact LAG/LEAD fallback and lazy defaultValue strings when pool is at minimumBytes", async () => {
    const rowsPerPartition = 4_000;
    const widthA = 500;
    const widthB = 700;
    const fallbackText = `FB-${"z".repeat(1200)}`;
    const fallbackBytes = new TextEncoder().encode(fallbackText);
    const fallbackVec = {
      form: "constant" as const,
      type: TEXT,
      length: 1,
      value: {
        form: "flat" as const,
        type: TEXT,
        length: 1,
        validity: null,
        data: {
          layout: "varlen" as const,
          bytes: fallbackBytes,
          offsets: new Int32Array([0, fallbackBytes.length]),
        },
      },
    };
    const lazyText = `LZ-${"q".repeat(1500)}`;
    const lazyBytes = new TextEncoder().encode(lazyText);
    const lazyVec = {
      form: "constant" as const,
      type: TEXT,
      length: 1,
      value: {
        form: "flat" as const,
        type: TEXT,
        length: 1,
        validity: null,
        data: {
          layout: "varlen" as const,
          bytes: lazyBytes,
          offsets: new Int32Array([0, lazyBytes.length]),
        },
      },
    };
    const { streamedPartitions, totalRows } = await runStreamedValueCase({
      partitions: 1,
      rowsPerPartition,
      capBytes: 8 * MiB,
      widthA,
      widthB,
      functions: [
        { fn: "lag", arg: 3, amount: 2, fallback: fallbackVec, frame: null, type: TEXT },
        {
          fn: "lead",
          arg: 3,
          amount: 2,
          defaultValue: () => lazyVec,
          frame: null,
          type: TEXT,
        },
      ],
      check: (row, p, i, n) => {
        const at = (idx: number) => payload(p, idx, (idx & 1) === 0 ? widthA : widthB);
        expect(row[4]).toBe(i >= 2 ? at(i - 2) : fallbackText);
        expect(row[5]).toBe(i + 2 < n ? at(i + 2) : lazyText);
      },
    });
    expect(streamedPartitions).toBe(1);
    expect(totalRows).toBe(rowsPerPartition);
  }, 120_000);

  it.each([
    { defA: 150_000, defB: 150_000, extra: 350 },
    { defA: 200_000, defB: 120_000, extra: 350 },
    { defA: 250_000, defB: 10, extra: 350 },
    { defA: 10, defB: 250_000, extra: 400 },
  ])(
    "grows empty-batch progress loan across multiple lazy defaults on the same row ($defA/$defB +$extra KiB)",
    async ({ defA, defB, extra }) => {
      const types: PhysicalType[] = [INT, TEXT];
      const rowCount = 40;
      const at = (i: number) => payload(0, i, (i & 1) === 0 ? 14_000 : 18_000);
      const makeConst = (text: string): Vector => {
        const bytes = new TextEncoder().encode(text);
        return {
          form: "constant",
          type: TEXT,
          length: 1,
          value: {
            form: "flat",
            type: TEXT,
            length: 1,
            validity: null,
            data: { layout: "varlen", bytes, offsets: new Int32Array([0, bytes.length]) },
          },
        };
      };
      const aText = "A".repeat(defA);
      const bText = "B".repeat(defB);
      const poolBytes = 256 << 10;
      const minimum = poolBytes + (extra << 10);
      const governor = new Governor(8 << 20);
      const spill = new MemorySpillService();
      const grant = await governor.admit({
        label: "two-lazy-defaults",
        minimumBytes: minimum,
        spillable: true,
      });
      const filler = await governor.admit({
        label: "two-lazy-defaults-filler",
        minimumBytes: Math.max(0, governor.usableCapacity() - governor.usedBytes),
        spillable: false,
      });
      const charge = new Charge(grant);
      const pool = new Pool(charge, poolBytes, true);
      const files = new SpillFiles(spill, 8, charge);
      const pages = new PageWriter(pool, 16 << 10);
      const io = new SpillIo(pool, files, pages, { grant, queryId: 8 }, () => undefined);
      const run = new SpilledRun(null);
      const staging = new ColumnStore(types, pool, { targetBytes: 32 << 10, varlenBytes: 4096 });
      const rows: Array<[number, string]> = Array.from({ length: rowCount }, (_, i) => [i, at(i)]);
      const emitted: Array<readonly unknown[]> = [];
      try {
        for (const batch of batchesOf(types, rows, { batchRows: 4 })) {
          await io.stage(
            staging,
            run,
            { run: 0, partition: 0 },
            batch.columns,
            null,
            0,
            batch.length,
          );
        }
        await io.flush(staging, run, { run: 0, partition: 0 });
        staging.close();
        const stream = new PartitionStream(
          {
            types,
            orderBy: [{ column: 0, direction: "asc", nulls: "last", collation: null }],
            functions: [
              {
                fn: "lag",
                arg: 1,
                amount: 1,
                defaultValue: () => makeConst(aText),
                frame: null,
                type: TEXT,
              },
              {
                fn: "lag",
                arg: 1,
                amount: 2,
                defaultValue: () => makeConst(bText),
                frame: null,
                type: TEXT,
              },
            ],
          },
          {
            io,
            charge,
            pool,
            slice: new Slice(8),
            *push(columns: Vector[], count: number) {
              for (const row of rowsOf({ length: count, columns, selection: null })) {
                emitted.push(row);
              }
              yield;
            },
            resultVector() {
              throw new Error("unexpected numeric result");
            },
          },
        );
        try {
          const job = stream.run(run);
          for (;;) {
            const step = job.next();
            if (step.done) break;
            if (step.value !== undefined) await step.value;
          }
        } finally {
          stream.close();
        }
        expect(pool.loans).toBeGreaterThan(0);
        expect(emitted.length).toBe(rowCount);
        for (let i = 0; i < rowCount; i++) {
          const row = emitted[i];
          expect(row).toBeDefined();
          if (row === undefined) continue;
          expect(row[2]).toBe(i >= 1 ? at(i - 1) : aText);
          expect(row[3]).toBe(i >= 2 ? at(i - 2) : bText);
        }
      } finally {
        staging.close();
        await files.release(run);
        await files.closeAll();
        pages.close();
        pool.close();
        grant.close();
        filler.close();
        expect(governor.usedBytes).toBe(0);
        expect(spill.bytesInUse).toBe(0);
      }
    },
    60_000,
  );

  it("compares absolute pool.used + need across retries when resetEmpty retains fixed gather buffers", async () => {
    const types: PhysicalType[] = [INT, NUM, TEXT];
    const rowCount = 20;
    const at = (i: number) => payload(0, i, (i & 1) === 0 ? 60_000 : 90_000);
    const makeConst = (text: string): Vector => {
      const bytes = new TextEncoder().encode(text);
      return {
        form: "constant",
        type: TEXT,
        length: 1,
        value: {
          form: "flat",
          type: TEXT,
          length: 1,
          validity: null,
          data: { layout: "varlen", bytes, offsets: new Int32Array([0, bytes.length]) },
        },
      };
    };
    const fullFrame = {
      unit: "rows" as const,
      start: { kind: "unbounded-preceding" as const, offset: null },
      end: { kind: "unbounded-following" as const, offset: null },
      exclude: "no-others" as const,
    };
    const aText = "A".repeat(150_000);
    const bText = "B".repeat(150_000);
    const poolBytes = 256 << 10;
    const minimum = poolBytes + (1000 << 10);
    const governor = new Governor(8 << 20);
    const spill = new MemorySpillService();
    const grant = await governor.admit({
      label: "absolute-total-need",
      minimumBytes: minimum,
      spillable: true,
    });
    const filler = await governor.admit({
      label: "absolute-total-need-filler",
      minimumBytes: Math.max(0, governor.usableCapacity() - governor.usedBytes),
      spillable: false,
    });
    const charge = new Charge(grant);
    const pool = new Pool(charge, poolBytes, true);
    const files = new SpillFiles(spill, 9, charge);
    const pages = new PageWriter(pool, 16 << 10);
    const io = new SpillIo(pool, files, pages, { grant, queryId: 9 }, () => undefined);
    const run = new SpilledRun(charge);
    const staging = new ColumnStore(types, pool, { targetBytes: 32 << 10, varlenBytes: 4096 });
    const rows: Array<[number, bigint, string]> = Array.from({ length: rowCount }, (_, i) => [
      i,
      BigInt((i + 1) * 100),
      at(i),
    ]);
    const emitted: Array<readonly unknown[]> = [];
    try {
      for (const batch of batchesOf(types, rows, { batchRows: 4 })) {
        await io.stage(
          staging,
          run,
          { run: 0, partition: 0 },
          batch.columns,
          null,
          0,
          batch.length,
        );
      }
      await io.flush(staging, run, { run: 0, partition: 0 });
      staging.close();
      const stream = new PartitionStream(
        {
          types,
          orderBy: [{ column: 0, direction: "asc", nulls: "last", collation: null }],
          functions: [
            { fn: "max", arg: 1, frame: fullFrame, type: ANYNUM },
            {
              fn: "lag",
              arg: 2,
              amount: 1,
              defaultValue: () => makeConst(aText),
              frame: null,
              type: TEXT,
            },
            { fn: "sum", arg: 1, frame: fullFrame, type: ANYNUM },
            {
              fn: "lead",
              arg: 2,
              amount: 2,
              defaultValue: () => makeConst(bText),
              frame: null,
              type: TEXT,
            },
            { fn: "first_value", arg: 2, frame: fullFrame, type: TEXT },
          ],
        },
        {
          io,
          charge,
          pool,
          slice: new Slice(8),
          *push(columns: Vector[], count: number) {
            for (const row of rowsOf({ length: count, columns, selection: null })) {
              emitted.push(row);
            }
            yield;
          },
          resultVector() {
            throw new Error("unexpected numeric result");
          },
        },
      );
      try {
        const job = stream.run(run);
        for (;;) {
          const step = job.next();
          if (step.done) break;
          if (step.value !== undefined) await step.value;
        }
      } finally {
        stream.close();
      }
      expect(pool.loans).toBeGreaterThan(0);
      expect(emitted.length).toBe(rowCount);
      for (let i = 0; i < rowCount; i++) {
        const row = emitted[i];
        expect(row).toBeDefined();
        if (row === undefined) continue;
        expect(row[4]).toBe(i >= 1 ? at(i - 1) : aText);
        expect(row[6]).toBe(i + 2 < rowCount ? at(i + 2) : bText);
        expect(row[7]).toBe(at(0));
      }
    } finally {
      staging.close();
      await files.release(run);
      await files.closeAll();
      pages.close();
      pool.close();
      grant.close();
      filler.close();
      expect(governor.usedBytes).toBe(0);
      expect(spill.bytesInUse).toBe(0);
    }
  }, 60_000);
});
