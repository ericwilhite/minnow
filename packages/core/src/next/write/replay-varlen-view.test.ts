/**
 * Replay decodes a logged varlen column's values as a view of its logged blob, not a copy
 * (engine.ts `#replayRows`). That is sound only while no consumer keeps the view: the memtable's
 * chunks and the key deltas copy the values out, so replayed rows and keys do not keep the
 * preceding commit's input alive. A consumer that kept the view instead would keep logged blobs
 * of the replayed tail alive beside the copy it made.
 *
 * The check wraps the decoder. For every varlen vector replay decodes, it requires the values to
 * be a view of the input blob (so the test sees real sharing, not the request for it) and records
 * a WeakRef to the blob's backing buffer. It collects at the start of each later commit, before
 * that commit's body is decoded, and once more after open, and requires no earlier logged blob to
 * survive. The control is a blob outside the log that the test decodes the same way and holds: it
 * survives the collections, so they can see a live buffer, and goes once released. No logged blob
 * is exempt, so several blobs may share one backing buffer and the first commit is checked too.
 */
// eslint-disable-next-line no-restricted-imports -- Test-only GC access.
import { setFlagsFromString } from "node:v8";
// eslint-disable-next-line no-restricted-imports -- Test-only GC access.
import { runInNewContext } from "node:vm";
import { expect, it, vi } from "vitest";
import { decodeColumn, encodeColumn, MEMORY_CHUNK_ROWS } from "./columns.js";
import {
  Harness,
  autocommit,
  batch,
  column,
  INT,
  ints,
  rowsOf,
  tableInput,
  TEXT,
  texts,
} from "./test-support.js";

const seen = vi.hoisted(() => ({
  recording: false,
  /** One per varlen vector decoded while recording: its input's buffer, and whether it is a view. */
  blobs: [] as Array<{ ref: WeakRef<ArrayBufferLike>; viewed: boolean }>,
  /** The control: a blob outside the log, held by the test. */
  control: null as ArrayBufferLike | null,
  /** At the start of each replayed commit: blobs decoded before it, and how many survive. */
  boundaries: [] as Array<{ earlier: number; kept: number }>,
}));

vi.mock("../vector/column-codec.js", async (original) => {
  const actual = await original<typeof import("../vector/column-codec.js")>();
  return {
    ...actual,
    decodeColumnBytes: (...args: Parameters<typeof actual.decodeColumnBytes>) => {
      const result = actual.decodeColumnBytes(...args);
      if (seen.recording && result.data.layout === "varlen") {
        // The backing buffer: a blob that is a subarray of a larger buffer keeps all of it.
        const buffer = args[0].buffer;
        seen.blobs.push({ ref: new WeakRef(buffer), viewed: result.data.bytes.buffer === buffer });
      }
      return result;
    },
  };
});

// Recovery hands each committed transaction to its sink's `commit`, which decodes and replays
// that body. Its start is a boundary at which no earlier commit's blob may be kept.
vi.mock("../format/log-frame.js", async (original) => {
  const actual = await original<typeof import("../format/log-frame.js")>();
  return {
    ...actual,
    scanLogIncremental: (...args: Parameters<typeof actual.scanLogIncremental>) => {
      const [reader, slots, incarnation, sink, charge] = args;
      return actual.scanLogIncremental(
        reader,
        slots,
        incarnation,
        {
          part: (frame) => sink.part(frame),
          abandon: (parts) => sink.abandon(parts),
          commit: async (transaction, lastLsn) => {
            if (seen.recording && seen.blobs.length > 0)
              seen.boundaries.push({
                earlier: seen.blobs.length,
                kept: await survivors(),
              });
            return sink.commit(transaction, lastLsn);
          },
        },
        charge,
      );
    },
  };
});

setFlagsFromString("--expose-gc");
const gc = runInNewContext("gc") as () => void;

/** Collects; then the number of recorded (logged) blobs that survive. */
async function survivors(): Promise<number> {
  for (let i = 0; i < 6; i++) {
    // A WeakRef's target stays alive until the job that dereferenced or created it ends.
    await new Promise<void>((resolve) => setImmediate(resolve));
    gc();
  }
  return seen.blobs.filter(({ ref }) => ref.deref() !== undefined).length;
}

/** Holds the control: a text column the test encodes and decodes as replay does, sharing values. */
function holdControl(): WeakRef<ArrayBufferLike> {
  const vector = decodeColumn(encodeColumn(texts(["control"]), 0, 1), TEXT, true);
  if (vector.data.layout !== "varlen") throw new Error("A text column is varlen");
  seen.control = vector.data.bytes.buffer;
  return new WeakRef(seen.control);
}
const alive = (ref: WeakRef<ArrayBufferLike>) => ref.deref() !== undefined;

const COMMITS = 8;
const ROWS_PER_COMMIT = 257;

it("a replayed commit's logged varlen blobs go once its rows are stored", async () => {
  expect(typeof gc).toBe("function");
  // The tail fills the first memtable chunk and starts a second, so a chunk seals during replay.
  expect(COMMITS * ROWS_PER_COMMIT).toBeGreaterThan(MEMORY_CHUNK_ROWS);
  const h = new Harness("strict", "sim");
  let path = await h.open();
  let t = 0;
  await autocommit(path, async (s) => {
    t =
      (
        await s.changeCatalog({
          kind: "createTable",
          table: tableInput("w", [column("id", INT, false), column("v", TEXT), column("k", TEXT)]),
        })
      ).id ?? 0;
  });
  // An index on `k`: its key deltas are a second consumer of the decoded values.
  await autocommit(path, async (s) => {
    await s.changeCatalog({
      kind: "createIndex",
      index: {
        name: "w_k",
        tableId: t,
        columnIds: [path.catalog.table(t)?.columns[2]?.id ?? -1],
        unique: false,
        role: "secondary",
      },
    });
  });
  const expected: Array<[number, string | null, string]> = [];
  for (let commit = 0; commit < COMMITS; commit++) {
    const ids = Array.from({ length: ROWS_PER_COMMIT }, (_, k) => commit * ROWS_PER_COMMIT + k);
    // Mostly short values, NULLs, empty strings and one wide value (1,060,001 bytes of UTF-8).
    const values = ids.map((id) =>
      id === 7
        ? "é".repeat(530000) + "!"
        : id % 5 === 0
          ? null
          : id % 7 === 0
            ? ""
            : "𐀀:" + String(id),
    );
    const keys = ids.map((id) => "key " + String(id));
    ids.forEach((id, k) => expected.push([id, values[k] ?? null, keys[k] ?? ""]));
    await autocommit(path, (s) =>
      s.table(t).insert(batch(ints(ids), texts(values), texts(keys)), null),
    );
  }

  const control = holdControl();
  seen.recording = true;
  path = await h.crash();
  seen.recording = false;
  try {
    // Two text columns per logged row effect. The commit that crosses the chunk boundary logs two
    // effects (an insert is logged split at the boundary), so 9 effects in all.
    expect(seen.blobs.length).toBe(2 * (COMMITS + 1));
    expect(
      seen.blobs.every(({ viewed }) => viewed),
      "replay's varlen values are a view of their logged blob",
    ).toBe(true);
    // Every insert commit after the first started with the earlier commits' blobs recorded.
    expect(seen.boundaries.map(({ earlier }) => earlier)).toEqual(
      Array.from({ length: COMMITS - 1 }, (_, k) => 2 * (k + 1)),
    );
    expect(
      seen.boundaries.filter(({ kept }) => kept > 0),
      "an earlier commit's logged blob still reachable while a later one replays",
    ).toEqual([]);

    const kept = await survivors();
    // The control survives the collections: the test holds it.
    expect(alive(control), "the held control survives").toBe(true);
    expect(kept, "logged blobs still reachable after replay").toBe(0);
    // Released, the control goes, while the reopened path stays open.
    seen.control = null;
    expect(await survivors(), "logged blobs still reachable after replay").toBe(0);
    expect(alive(control), "the released control goes").toBe(false);

    // The rows the memtable copied out read back as written.
    const view = path.pin();
    try {
      expect(await rowsOf(view, t)).toEqual(expected);
    } finally {
      view.release();
    }
  } finally {
    seen.control = null;
    await h.close();
  }
});
