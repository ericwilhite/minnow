/**
 * A published memtable's reads through the reader memo (#84 review): a one-entry memo alternating
 * between two segments reopens per read and composes no signal for it; a cancelled read, with and
 * without the memo, ends with the caller's own reason, frees its budget and leaves no listener.
 */
import { expect, it } from "vitest";
import { ReaderMemo } from "../access/reader-memo.js";
import type { ByteBudget, SpaceReader } from "../access/space.js";
import {
  MEMORY_CHUNK_ROWS,
  type MemoryReadContext,
  type MemoryReadHint,
  type MemoryReadRequest,
  type MemorySegment,
  type Snapshot,
} from "../access/snapshot.js";
import { valueAt } from "../exec/kernels/test-support.js";
import { MemoryOutputs } from "../exec/memory-output.js";
import { countingBudget } from "../storage/space-test-support.js";
import { need } from "../write/bytes.js";
import type { PhysicalType } from "../types.js";
import { countListeners } from "./abort-listeners.test-support.js";
import {
  Harness,
  autocommit,
  batch,
  column,
  INT,
  ints,
  tableInput,
  texts,
} from "../write/test-support.js";

const ROWS = 8;
const TEXT: PhysicalType = { kind: "text" };

type PointTarget = Pick<MemorySegment, "readHint" | "chunk">;

/** `(id, v)` of one row, read as the point fetch reads it. */
async function readRow(
  target: PointTarget,
  columns: readonly number[],
  position: number,
  context: MemoryReadContext,
): Promise<unknown[]> {
  const chunk = Math.floor(position / MEMORY_CHUNK_ROWS),
    row = position % MEMORY_CHUNK_ROWS;
  const request: MemoryReadRequest = {
    columns,
    chunk,
    startRow: row,
    maxRows: 1,
    targetBytes: 4096,
  };
  const hint: MemoryReadHint = await target.readHint(request, context);
  expect(hint.rowCount).toBe(1);
  const outputs = new MemoryOutputs([INT, TEXT], context.budget);
  try {
    const out = outputs.prepare(hint.outputs);
    const values: unknown[] = [];
    for (let c = 0; c < columns.length; c++) {
      const result = await target.chunk(columns[c] ?? -1, chunk, need(out[c]), row, {
        hint,
        context,
      });
      expect(result.rowCount).toBe(1);
      values.push(valueAt(result.vector, 0));
    }
    return values;
  } finally {
    outputs.close();
  }
}

const row = (id: number, prefix = "r") => [id, `${prefix}${String(id)}`];

interface Fixture {
  readonly h: Harness;
  readonly id: number;
  readonly columns: readonly number[];
  readonly insert: (from: number, count: number, prefix?: string) => Promise<void>;
}

async function fixture(): Promise<Fixture> {
  const h = new Harness("strict", "memory", ROWS);
  await h.open();
  let id = 0;
  await autocommit(h.path, async (s) => {
    id =
      (
        await s.changeCatalog({
          kind: "createTable",
          table: tableInput("t", [column("id", INT, false), column("v", TEXT)]),
        })
      ).id ?? 0;
  });
  const columns = h.path.catalog.table(id)?.columns.map((c) => c.id) ?? [];
  return {
    h,
    id,
    columns,
    insert: (from, count, prefix = "r") =>
      autocommit(h.path, (s) =>
        s
          .table(id)
          .insert(
            batch(
              ints(Array.from({ length: count }, (_, k) => from + k)),
              texts(Array.from({ length: count }, (_, k) => `${prefix}${String(from + k)}`)),
            ),
            null,
          ),
      ).then(() => undefined),
  };
}

async function memorySegments(snapshot: Snapshot, id: number): Promise<MemorySegment[]> {
  const table = await snapshot.table(id, { budget: countingBudget(Infinity) });
  return table.segments.filter((s): s is MemorySegment => s.kind === "memory");
}

function memoFor(budget: ByteBudget = countingBudget(Infinity)) {
  return new ReaderMemo(budget, new AbortController().signal);
}

it("a one-entry memo thrashes between two published segments", async () => {
  const { h, id, columns, insert } = await fixture();
  let pin: ReturnType<typeof h.path.pin> | undefined;
  const orig = AbortSignal.any.bind(AbortSignal);
  try {
    await insert(0, ROWS, "a");
    await insert(ROWS, ROWS, "b");
    pin = h.path.pin();
    await insert(2 * ROWS, 1);
    await h.path.quiesce();
    const segments = await memorySegments(pin, id);
    expect(segments).toHaveLength(2);
    const memo = memoFor(),
      budget = countingBudget(Infinity);
    const context = {
      budget,
      pages: h.space,
      signal: memo.signal,
      readers: memo,
    };
    let composites = 0;
    AbortSignal.any = (signals: AbortSignal[]) => {
      composites++;
      return orig(signals);
    };
    try {
      for (let i = 0; i < 64; i++)
        expect(await readRow(need(segments[i % 2]), columns, 0, context)).toEqual(
          row((i % 2) * ROWS, i % 2 ? "b" : "a"),
        );
      // A one-entry memo reopens on every switch: 64 entries for 64 reads (#84 review). Each
      // entry's signal is its own controller, not a composite (write/memory-read.ts); its listener
      // is on the memo signal's owned signal, made once (next/signals.ts `ownedSignal`).
      expect(memo.opens).toBe(64);
      expect(composites, "composites over 64 entries").toBeLessThanOrEqual(1);
    } finally {
      memo.close();
      expect(memo.held).toBe(0);
    }
  } finally {
    AbortSignal.any = orig;
    pin?.release();
    await h.close();
    expect(h.governor.usedBytes).toBe(0);
  }
});

it.each([true, false])("cancel a real published memtable read (memo %s)", async (memoized) => {
  const { h, id, columns, insert } = await fixture();
  let pin: ReturnType<typeof h.path.pin> | undefined;
  const a = new AbortController(),
    listeners = countListeners(a.signal),
    budget = countingBudget(Infinity),
    memo = new ReaderMemo(budget, a.signal),
    reason = new Error("read cancelled");
  try {
    await insert(0, ROWS);
    pin = h.path.pin();
    await insert(ROWS, 1);
    await h.path.quiesce();
    const [segment] = await memorySegments(pin, id);
    let inner: AbortSignal | undefined;
    let enter!: () => void;
    const reached = new Promise<void>((resolve) => (enter = resolve));
    const pages = {
      peek: () => null,
      read: async (_refs: unknown, options: { signal: AbortSignal }) => {
        const signal = options.signal;
        inner = signal;
        enter();
        await new Promise((resolve) => signal.addEventListener("abort", resolve, { once: true }));
        signal.throwIfAborted();
        throw new Error("unreachable");
      },
    } as never;
    const pending = readRow(need(segment), columns, 0, {
      budget,
      pages,
      signal: a.signal,
      ...(memoized ? { readers: memo } : {}),
    }).catch((error: unknown) => error);
    await Promise.race([
      reached,
      pending.then(() => {
        throw new Error("read missed gate");
      }),
    ]);
    a.abort(reason);
    expect(await pending).toBe(reason);
    expect(inner?.reason).toBe(reason);
    expect(listeners(), "listeners left on the caller").toBe(0);
    expect(budget.used).toBe(0);
  } finally {
    memo.close();
    pin?.release();
    await h.close();
    expect(h.governor.usedBytes).toBe(0);
  }
});

for (const memoized of [true, false])
  it(`a cancelled published memtable read ends its I/O with the caller's reason when the caller's listener stops the event (memo: ${String(memoized)})`, async () => {
    // #84 round 2 review, P1: the read forwarded the abort through an ordinary listener on the
    // caller's signal; an earlier listener there that stopped the event kept the I/O's signal live
    // and its budget held (2,623,240 B), and an I/O that then failed surfaced its own error.
    const { h, id, columns, insert } = await fixture();
    let pin: Snapshot | null = null;
    const caller = new AbortController(),
      budget = countingBudget(Infinity),
      memo = new ReaderMemo(budget, caller.signal),
      reason = new Error("read cancelled");
    try {
      await insert(0, ROWS);
      pin = h.path.pin();
      await insert(ROWS, 1);
      await h.path.quiesce();
      const [segment] = await memorySegments(pin, id);
      caller.signal.addEventListener("abort", (event) => event.stopImmediatePropagation(), {
        once: true,
      });
      let inner: AbortSignal | null = null,
        enter: () => void = () => undefined,
        unblock: () => void = () => undefined;
      const reached = new Promise<void>((resolve) => {
        enter = resolve;
      });
      const pages = {
        peek: () => null,
        read: async (_refs: unknown, options: { signal: AbortSignal }) => {
          const signal = options.signal;
          inner = signal;
          enter();
          await new Promise<void>((resolve) => {
            unblock = resolve;
            signal.addEventListener("abort", () => resolve(), { once: true });
          });
          signal.throwIfAborted();
          throw new Error("an independent I/O failure");
        },
      } as unknown as SpaceReader;
      const pending = readRow(need(segment), columns, 0, {
        budget,
        pages,
        signal: caller.signal,
        ...(memoized ? { readers: memo } : {}),
      }).catch((error: unknown) => error);
      await Promise.race([
        reached,
        pending.then(() => {
          throw new Error("the read missed its gate");
        }),
      ]);
      caller.abort(reason);
      const observed = await Promise.race([pending, turn().then(() => "pending")]);
      const io = inner as AbortSignal | null;
      const ioAborted = io?.aborted;
      unblock();
      const final = await pending;
      expect(observed, "settled before the next turn").toBe(reason);
      expect(ioAborted, "the I/O's signal ended").toBe(true);
      expect(final).toBe(reason);
      expect(io?.reason).toBe(reason);
      expect(budget.used).toBe(0);
    } finally {
      memo.close();
      pin?.release();
      await h.close();
    }
    expect(h.governor.usedBytes).toBe(0);
  });

const turn = () => new Promise<void>((resolve) => setImmediate(resolve));
