/**
 * Replay decodes a logged varlen column's values as a view of its logged blob, not a copy
 * (engine.ts `#replayRows`). That is sound only while no consumer keeps the view: the memtable's
 * chunks and the key deltas copy the values out, so once the commit is replayed nothing holds its
 * blob. A consumer that kept the view instead would keep every logged blob of the replayed tail
 * alive beside the copy it made.
 *
 * The check: replay a tail of wide-row commits, record a WeakRef to the backing buffer of each
 * blob decoded as a view, collect, and require them all collected while the reopened write path
 * (and its memtable) stays open. A control blob the test holds must stay, so a collection that
 * cannot see a live buffer fails the test rather than passing it.
 */
// eslint-disable-next-line no-restricted-imports -- Test-only GC access.
import { setFlagsFromString } from "node:v8";
// eslint-disable-next-line no-restricted-imports -- Test-only GC access.
import { runInNewContext } from "node:vm";
import { expect, it, vi } from "vitest";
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
  views: [] as Array<WeakRef<ArrayBufferLike>>,
  control: null as ArrayBufferLike | null,
}));

vi.mock("../vector/column-codec.js", async (original) => {
  const actual = await original<typeof import("../vector/column-codec.js")>();
  return {
    ...actual,
    decodeColumnBytes: (...args: Parameters<typeof actual.decodeColumnBytes>) => {
      const [bytes, , , , shareValues] = args;
      if (seen.recording && shareValues === true) {
        // The backing buffer: a blob that is a subarray of a larger buffer keeps all of it.
        seen.views.push(new WeakRef(bytes.buffer));
        seen.control ??= bytes.buffer;
      }
      return actual.decodeColumnBytes(...args);
    },
  };
});

setFlagsFromString("--expose-gc");
const gc = runInNewContext("gc") as () => void;

async function collect(): Promise<void> {
  for (let i = 0; i < 6; i++) {
    // A WeakRef's target stays alive until the job that dereferenced or created it ends.
    await new Promise<void>((resolve) => setImmediate(resolve));
    gc();
  }
}

it("a replayed commit's logged varlen blobs go once its rows are stored", async () => {
  expect(typeof gc).toBe("function");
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
  for (let from = 0; from < 64; from += 8) {
    const ids = Array.from({ length: 8 }, (_, k) => from + k);
    const values = ids.map((id) => (id % 5 === 0 ? null : String(id).repeat(4096 / 2)));
    const keys = ids.map((id) => "key " + String(id));
    ids.forEach((id, k) => expected.push([id, values[k] ?? null, keys[k] ?? ""]));
    await autocommit(path, (s) =>
      s.table(t).insert(batch(ints(ids), texts(values), texts(keys)), null),
    );
  }

  seen.recording = true;
  path = await h.crash();
  seen.recording = false;
  try {
    // The tail was replayed: both text columns of every commit were decoded as views.
    expect(seen.views.length).toBeGreaterThanOrEqual(2 * 8);
    await collect();
    const kept = seen.views.filter((ref) => ref.deref() !== undefined).length;
    // The control is the one blob still held, by the test.
    expect(seen.control).not.toBeNull();
    expect(seen.views.some((ref) => ref.deref() === seen.control)).toBe(true);
    expect(kept, "logged blobs still reachable after replay").toBe(1);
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
