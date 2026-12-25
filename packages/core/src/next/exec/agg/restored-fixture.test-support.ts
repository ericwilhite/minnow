/** Shared saved-checkpoint + bounded-restore harness for `RestoredAggregateOperator` tests. */
import { expect } from "vitest";
import type { Rel } from "../../ir/ir.js";
import { Governor } from "../../memory/governor.js";
import { StepLoans } from "../../memory/step-loans.js";
import { MemorySpillService } from "../../spill/memory-spill.js";
import { ReservedGrant } from "../admission.js";
import { ColumnStore } from "../column-store.js";
import { INT, TEXT, batchesOf, CollectSink } from "../join-fixtures.js";
import { col } from "../kernels/test-support.js";
import { OutputArena } from "../kernels/vectors.js";
import { ParameterCheckpoint } from "../parameter-checkpoint.js";
import type { Operator } from "../pipeline.js";
import { PageWriter, SpillFiles } from "../spill-pages.js";
import { Charge, Pool, SpillIo } from "../spill-pool.js";
import { AggregateOperator } from "./aggregate.js";
import { GroupCheckpoint } from "./checkpoint.js";
import { HashTape, TapeDirectory } from "./hash-tape.js";
import { RestoredAggregateOperator, restoredLoans, restoredMinimum } from "./restored.js";

export interface RestoredFixtureOptions {
  readonly groups: number;
  readonly size: number;
  readonly signal?: AbortSignal;
  readonly sink: Operator;
  readonly onSaved?: (info: { readonly residentBytes: number; readonly capBytes: number }) => void;
  readonly prepareOutput?: (ctx: {
    readonly directory: TapeDirectory;
    readonly io: SpillIo;
    readonly staging: ColumnStore;
    readonly input: readonly [typeof INT, typeof TEXT];
  }) => Promise<HashTape>;
  readonly run: (ctx: {
    readonly operator: RestoredAggregateOperator;
    readonly control: CollectSink;
    readonly initialWritten: number;
  }) => Promise<void>;
}

/**
 * Builds a saved `MIN(TEXT)` aggregate checkpoint + suffix tape under an old 96 MiB governor,
 * retires it completely, admits a fresh 8 MiB restore governor with a pinned competitor, and
 * passes the constructed `RestoredAggregateOperator` to `options.run`, asserting zero leaked
 * governor/spill bytes on exit.
 */
export async function withRestoredAggregate(options: RestoredFixtureOptions): Promise<void> {
  const { groups, size } = options;
  const input = [INT, TEXT] as const;
  const high = "z".repeat(size);
  const low = "a".repeat(size);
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
    { arena, input: [...input], params: { slots: [] } },
    oldGrant,
    control,
    { typedLayout: false },
  );
  const staging = new ColumnStore([...input], pool, { chunkRows: 16, targetBytes: 65536 });
  let retired = false;
  const governor = new Governor(8 << 20),
    native: Array<ReturnType<typeof governor.tryAdmit>> = [],
    helpers: ReservedGrant[] = [];
  let operator: RestoredAggregateOperator | undefined, nextArena: OutputArena | undefined;
  try {
    for (const batch of batchesOf([...input], prefix, { batchRows: 31 })) hash.push(batch);
    const residentBytes = oldGrant.allocated;
    options.onSaved?.({ residentBytes, capBytes: governor.capBytes });
    await checkpoint.save(hash, groups, pool);
    await parameters.save([]);
    for (const batch of batchesOf([...input], suffix, { batchRows: 31 })) {
      await io.stage(staging, tail, { run: 0, partition: 0 }, batch.columns, null, 0, batch.length);
      hash.push(batch);
    }
    await io.flush(staging, tail, { run: 0, partition: 0 });
    const output = options.prepareOutput
      ? await options.prepareOutput({ directory, io, staging, input })
      : null;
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
      minimum = restoredMinimum(rel, [...input]);
    const parts = await governor.admitGroup({
      label: "single-group restore",
      includesProgress: true,
      grants: [
        { label: "fixed", minimumBytes: minimum, spillable: true },
        ...Array.from({ length: count }, (_, i) => [
          { label: `h${String(i)}/fixed`, minimumBytes: 0, spillable: false },
          { label: `h${String(i)}/growth`, minimumBytes: 0, spillable: true },
          { label: `h${String(i)}/progress`, minimumBytes: 1 << 20, spillable: false },
        ]).flat(),
      ],
    });
    for (const grant of parts) native.push(grant);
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
      { arena: nextArena, input: [...input], params: { slots: [] } },
      {
        grant: part(0),
        loans: helpers,
        spill,
        queryId: 91,
        signal: options.signal ?? new AbortController().signal,
      },
      {
        files,
        directory,
        checkpoint,
        parameters,
        suffix: tail,
        partitions: null,
        pending: [],
        output,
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
      options.sink,
    );
    await options.run({ operator, control, initialWritten });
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
}
