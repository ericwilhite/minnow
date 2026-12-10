/**
 * A streaming window (exec/window-stream.ts) appends each page's rows to its output chunk in one
 * call. An empty chunk can refuse that call for a later row (here a 2^62 INT8 that widens the
 * column from safe integers to int64) while the first row alone needs nothing more. The stream
 * used to make room for the first row only, which was a no-op, and retry the same bulk append
 * forever. It must now take the first row alone and go on: every value exact, or 53200 (the pool
 * holds one step's loan at a time, so the widening may be refused once its first row is out).
 *
 * Real `PartitionStream`, `Pool` and `ColumnStore`; the spill pages are one decoded page served by
 * a stub, and the pool's grant lends what a step asks for.
 */
import { expect, it } from "vitest";
import type { Grant, Loan } from "../memory/governor.js";
import type { SpillPageRef } from "../spill/contract.js";
import type { FlatVector, Vector } from "../vector/vector.js";
import { BIG, valueAt, vectorOf, type Value } from "./join-fixtures.js";
import { Slice, runSliced, type SlicedJob } from "./slices.js";
import { SpilledRun } from "./spill-pages.js";
import { Charge, Pool, type SpillIo } from "./spill-pool.js";
import { PartitionStream, type StreamHost } from "./window-stream.js";

/** One int64 chunk of the output store (2,048 rows and their validity): the pool's size. */
const POOL = 2048 * 8 + 256;

function grant(limit: number): Grant & { held: number; limit: number } {
  const ledger = {
    label: "window-stream-widen",
    held: 0,
    limit,
    allocate(bytes: number) {
      if (ledger.held + bytes > ledger.limit) return false;
      ledger.held += bytes;
      return true;
    },
    free(bytes: number) {
      ledger.held -= bytes;
    },
    borrow(bytes: number): Promise<Loan> {
      ledger.limit += bytes;
      return Promise.resolve({
        bytes,
        repay: () => {
          ledger.limit -= bytes;
        },
      });
    },
  };
  return ledger as unknown as Grant & { held: number; limit: number };
}

it("takes a page's first row alone when the rest widen the output, never retrying forever", async () => {
  const values = [1n, 2n ** 62n, 3n];
  const page = vectorOf(BIG, values, { int64: "int64" }) as FlatVector;
  // The stream's own state (ring, result batch) is roomy; only its spill pool is tight.
  const charge = new Charge(grant(64 << 20));
  const g = grant(POOL);
  const pool = new Pool(new Charge(g), POOL);
  let needs = 0;
  const makeRoom = async (bytes: number) => {
    // A stream that makes room and then takes nothing asks again with no end: stop it here.
    if (++needs > 20) throw new Error("the stream made room 20 times without progress");
    await pool.need(bytes, g, undefined, false, "window-stream-widen step");
  };
  const io = {
    readPage: () => Promise.resolve({ bytes: new Uint8Array(0), charged: 0 }),
    decode: () => Promise.resolve({ columns: [page], rows: values.length }),
    releasePage: () => undefined,
    need: makeRoom,
    needOrRefuse: makeRoom,
  } as unknown as SpillIo;
  const out: Value[] = [];
  const host: StreamHost = {
    io,
    charge,
    pool,
    slice: new Slice(Infinity),
    *push(columns: Vector[], count: number): SlicedJob<void> {
      const result = columns[1];
      if (result !== undefined) for (let i = 0; i < count; i++) out.push(valueAt(result, i));
      // The downstream takes every chunk at once; a sliced job may still yield here.
      yield;
    },
    resultVector: () => {
      throw new Error("lag has no numeric result");
    },
  };
  const stream = new PartitionStream(
    {
      types: [BIG],
      orderBy: [],
      functions: [{ fn: "lag", arg: 0, amount: 0, frame: null, type: BIG }],
    },
    host,
  );
  const run = new SpilledRun();
  run.pages.push({} as SpillPageRef);
  run.rows = values.length;
  let refused: unknown = null;
  try {
    await runSliced(stream.run(run), host.slice, () => undefined);
  } catch (error) {
    refused = error;
  } finally {
    stream.close();
  }
  // Every value exact, or the typed refusal; never a changed value, never a retry without end.
  if (refused === null) expect(out).toEqual(values);
  else expect(refused).toMatchObject({ sqlState: "53200", code: "MINNOW_MEMORY_ADMISSION" });
  expect(out).toEqual(values.slice(0, out.length));
});
