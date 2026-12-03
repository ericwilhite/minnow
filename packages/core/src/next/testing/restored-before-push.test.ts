/**
 * A restored aggregate cancelled between its restored output batches fails with the reason
 * before it pushes a batch downstream, and both governors and the spill service end empty (#84
 * round 2 review).
 */
import { it, expect } from "vitest";
import type { Rel } from "../ir/ir.js";
import { Governor } from "../memory/governor.js";
import { StepLoans } from "../memory/step-loans.js";
import { MemorySpillService } from "../spill/memory-spill.js";
import { ReservedGrant } from "../exec/admission.js";
import { ColumnStore } from "../exec/column-store.js";
import { INT, TEXT, batchesOf, CollectSink } from "../exec/join-fixtures.js";
import { col } from "../exec/kernels/test-support.js";
import { OutputArena } from "../exec/kernels/vectors.js";
import { ParameterCheckpoint } from "../exec/parameter-checkpoint.js";
import { PageWriter, SpillFiles } from "../exec/spill-pages.js";
import { Charge, Pool, SpillIo } from "../exec/spill-pool.js";
import { AggregateOperator } from "../exec/agg/aggregate.js";
import { GroupCheckpoint } from "../exec/agg/checkpoint.js";
import { HashTape, TapeDirectory } from "../exec/agg/hash-tape.js";
import { RestoredAggregateOperator, restoredLoans, restoredMinimum } from "../exec/agg/restored.js";

it("cancels between restored output batches; retires phase and governor", async () => {
  const groups = 12,
    stop = new AbortController(),
    reason = new Error("restored output");
  let pushes = 0;
  const input = [INT, TEXT],
    size = 24,
    high = "z".repeat(size),
    low = "a".repeat(size);
  const prefix = Array.from({ length: groups }, (_, g) => [g, high]);
  const suffix = Array.from({ length: groups }, (_, g) => [g, g % 2 ? high : low]);
  const rel: Extract<Rel, { op: "aggregate" }> = {
    id: 2,
    op: "aggregate",
    input: { id: 1, op: "values", rows: [], output: [] },
    output: [],
    groupBy: [0],
    groupingSets: null,
    aggregates: [
      {
        fn: "min",
        args: [col(1, TEXT)],
        type: TEXT,
        filter: null,
        distinct: false,
        orderBy: [],
      },
    ],
  };
  const oldGovernor = new Governor(96 << 20);
  const oldGrant = await oldGovernor.admit({
    label: "old saved set",
    minimumBytes: 40 << 20,
    spillable: true,
  });
  const oldIo = await oldGovernor.admit({
    label: "old I/O",
    minimumBytes: 3 << 20,
    spillable: false,
  });
  const spill = new MemorySpillService(),
    files = new SpillFiles(spill, 91, {
      allocate: () => false,
      free: () => {
        throw new Error("unbuffered");
      },
    });
  const pool = new Pool(new Charge(oldIo), 3 << 20),
    pages = new PageWriter(pool);
  const io = new SpillIo(pool, files, pages, { grant: oldIo, queryId: 91 }, () => undefined);
  const directory = new TapeDirectory(io, pool),
    checkpoint = new GroupCheckpoint(directory, 1);
  const parameters = new ParameterCheckpoint(directory),
    tail = new HashTape(directory);
  const arena = new OutputArena(oldGrant, 2048),
    control = new CollectSink();
  const hash = new AggregateOperator(
    rel,
    { arena, input, params: { slots: [] } },
    oldGrant,
    control,
    { typedLayout: false },
  );
  const staging = new ColumnStore(input, pool, {
    chunkRows: 16,
    targetBytes: 65536,
  });
  let retired = false;
  const governor = new Governor(8 << 20),
    native: Array<ReturnType<typeof governor.tryAdmit>> = [],
    helpers: ReservedGrant[] = [];
  let operator: RestoredAggregateOperator | undefined, nextArena: OutputArena | undefined;
  try {
    for (const batch of batchesOf(input, prefix, { batchRows: 31 })) hash.push(batch);
    const residentBytes = oldGrant.allocated;

    expect(4 * size + (128 << 10)).toBeLessThan(governor.capBytes);
    await checkpoint.save(hash, groups, pool);
    await parameters.save([]);
    for (const batch of batchesOf(input, suffix, { batchRows: 31 })) {
      await io.stage(staging, tail, { run: 0, partition: 0 }, batch.columns, null, 0, batch.length);
      hash.push(batch);
    }
    await io.flush(staging, tail, { run: 0, partition: 0 });
    const completed = new HashTape(directory);
    const original = completed.read.bind(completed);
    let decoded = 0;
    completed.read = async function* (types) {
      for await (const batch of original(types)) {
        const started = performance.now();
        while (performance.now() - started < 8) {
          // Busy-wait: a slow decode.
        }
        decoded++;
        setImmediate(() => stop.abort(reason));
        yield batch;
      }
    };
    for (const batch of batchesOf(
      input,
      [
        [-1, "prior"],
        [-2, "prior"],
      ],
      { batchRows: 1 },
    )) {
      await io.stage(staging, completed, { run: 0, partition: 0 }, batch.columns, null, 0, 1);
      await io.flush(staging, completed, { run: 0, partition: 0 });
    }
    staging.close();
    await hash.finish();
    hash.abort(undefined);
    arena.close();
    directory.detach();
    pages.close();
    pool.close();
    oldGrant.close();
    oldIo.close();
    retired = true;
    expect(oldGovernor.usedBytes).toBe(0);
    const count = restoredLoans(rel),
      minimum = restoredMinimum(rel, input);
    const parts = await governor.admitGroup({
      label: "single-group restore",
      includesProgress: true,
      grants: [
        { label: "fixed", minimumBytes: minimum, spillable: true },
        ...Array.from({ length: count }, (_, i) => [
          { label: `h${String(i)}/fixed`, minimumBytes: 0, spillable: false },
          { label: `h${String(i)}/growth`, minimumBytes: 0, spillable: true },
          {
            label: `h${String(i)}/progress`,
            minimumBytes: 1 << 20,
            spillable: false,
          },
        ]).flat(),
      ],
    });
    native.push(...parts);
    const part = (i: number) => {
      const value = parts[i];
      if (!value) throw new Error("Missing native restore grant");
      return value;
    };
    for (let i = 0; i < count; i++) {
      const at = 1 + 3 * i;
      helpers.push(
        new ReservedGrant(
          part(at),
          part(at + 1),
          0,
          new StepLoans(part(at + 2), 1 << 20, "restore"),
          false,
          () => part(at + 2).close(),
          true,
        ),
      );
    }
    const pinned = await governor.admit({
      label: "pinned competitor",
      minimumBytes: governor.capBytes - governor.reserveBytes - governor.usedBytes,
      spillable: false,
    });
    native.push(pinned);
    nextArena = new OutputArena(part(0), 2048);
    const initialWritten = files.written;
    operator = new RestoredAggregateOperator(
      rel,
      { arena: nextArena, input, params: { slots: [] } },
      {
        grant: part(0),
        loans: helpers,
        spill,
        queryId: 91,
        signal: stop.signal,
      },
      {
        files,
        directory,
        checkpoint,
        parameters,
        suffix: tail,
        partitions: null,
        pending: [],
        output: completed,
        resident: groups,
        level: 0,
        frozen: false,
        minimum: residentBytes,
        progressBytes: 1 << 20,
        profile: {
          spilledBytes: initialWritten,
          passes: 1,
          evictions: 1,
          maxLevel: 0,
          residentRows: groups,
          spilledRows: groups,
          collapsed: 0,
        },
      },
      {
        push() {
          pushes++;
          return "ready";
        },
        abort: () => undefined,
        finish: () => undefined,
        ready: () => Promise.resolve(),
      },
    );
    await expect(operator.finish()).rejects.toBe(reason);
    console.log({ pushes, decoded });
    expect(decoded).toBe(1);
    expect(pushes).toBe(0);
  } finally {
    operator?.abort(undefined);
    await operator?.closed;
    nextArena?.close();
    if (!retired) {
      hash.abort(undefined);
      arena.close();
      staging.close();
      directory.detach();
      pages.close();
      pool.close();
      oldGrant.close();
      oldIo.close();
    }
    await files.closeAll();
    for (const helper of helpers) helper.close();
    for (const grant of native) grant?.close();
  }
  expect(governor.usedBytes).toBe(0);
  expect(oldGovernor.usedBytes).toBe(0);
  expect(spill.bytesInUse).toBe(0);
});
