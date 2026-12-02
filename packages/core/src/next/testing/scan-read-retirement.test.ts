/**
 * A cancelled query's resources are all given back once its execution has settled
 * (`Execution.settled()`, the owner's resource fence), even when the cancel arrives while a scan
 * is suspended inside a read of recently written rows. LIVE-RUNTIME-GOVERNOR-LEAK: a cancelled
 * live re-execution's scan was streaming a 1 MiB value from a memtable when the live query
 * closed; the drive ended at once on the abort, the execution settled, and the read finished
 * after it, keeping the scan's grant (3,216,940 B, closing) and the view pin that holds the write
 * path's memory (1,192,456 B) past the owner's close: `live-runtime`'s pressure test then found
 * 4,409,396 B held. Law: once `settled()` resolves, every grant of the query is closed and the
 * governor holds what it held before the query (exec/executor.ts "Native `settled()` is a
 * separate resource fence for owner retirement").
 */
import { afterEach, expect, it, vi } from "vitest";
import { ChunkReader } from "../page/reader.js";
import { autocommit, batch, texts } from "../write/test-support.js";
import { StorageCore } from "./storage-core.js";

afterEach(() => {
  vi.restoreAllMocks();
});

/** Holds the first streamed value read after its first part until `release` (one read). */
function holdOneStream(): { reached: Promise<void>; release: () => void } {
  const original = Object.getOwnPropertyDescriptor(ChunkReader.prototype, "valueParts")?.value as (
    this: ChunkReader,
    row: number,
  ) => AsyncGenerator<Uint8Array>;
  let reach = (): void => undefined,
    release = (): void => undefined;
  const reached = new Promise<void>((resolve) => {
    reach = resolve;
  });
  const gate = new Promise<void>((resolve) => {
    release = resolve;
  });
  let held = false;
  vi.spyOn(ChunkReader.prototype, "valueParts").mockImplementation(async function* (
    this: ChunkReader,
    row: number,
  ) {
    for await (const part of original.call(this, row)) {
      yield part;
      if (!held) {
        held = true;
        reach();
        await gate;
      }
    }
  });
  return { reached, release };
}

const turns = async (count: number): Promise<void> => {
  for (let i = 0; i < count; i++) await new Promise((resolve) => setImmediate(resolve));
};

it("a query cancelled while its scan streams a recent value settles only once the read ends", async () => {
  // One row a memtable: the value's memtable is full, so the flush below publishes it.
  const core = await new StorageCore(1).open();
  try {
    await core.execute("CREATE TABLE t (v text)");
    const table = core.harness.path.catalog.tables.find((def) => def.name === "t");
    if (table === undefined) throw new Error("table t missing");
    // Written by the write API: SQL text is capped at 1 MiB. It stays in the memtable.
    await autocommit(core.harness.path, (statement) =>
      statement.table(table.id).insert(batch(texts(["x".repeat(1 << 20)])), null),
    );
    // A second row starts the next memtable, so the value's is full and flushable.
    await autocommit(core.harness.path, (statement) =>
      statement.table(table.id).insert(batch(texts(["y"])), null),
    );
    // The view is pinned before the memtable's flush publishes it: the view still reads it as
    // recent rows, now through the published group's pages, streaming the value part by part.
    const prepared = core.prepare("SELECT v FROM t");
    const snapshot = core.harness.path.pin();
    await core.harness.path.quiesce();
    const run = (queryId: number) =>
      prepared.execute({
        snapshot,
        statement: null,
        parameters: [],
        statementTime: 0n,
        governor,
        spill: core.spill,
        queryId,
        reads: { open: (pages, chunk, options) => ChunkReader.open(pages, chunk, options) },
        sequences: null,
        sequenceSession: null,
        returning: "atExecuted",
      });
    const governor = core.harness.governor;
    // Once in full first: the page cache keeps the value's pages, which are not the query's.
    const warm = run(1);
    for (let frame; (frame = await warm.results.next()) !== null;) frame.release();
    await (warm.settled?.() ?? warm.delivered);
    const before = governor.usedBytes;
    const stream = holdOneStream();
    const execution = run(2);
    const release = (): void => {
      snapshot.release();
    };
    let settled = false;
    const fence = (execution.settled?.() ?? execution.delivered)
      .catch(() => undefined)
      .then(() => {
        settled = true;
      });
    void execution.executed.catch(() => undefined);
    await stream.reached;
    execution.cancel(new Error("cancelled mid-stream"));
    await turns(16);
    expect(settled, "settled while its scan's read was still in flight").toBe(false);
    stream.release();
    await fence;
    release();
    expect(governor.usedBytes, "held once the query settled").toBe(before);
  } finally {
    await core.close();
  }
});
