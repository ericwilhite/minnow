/**
 * A read that walks a table gets the view's segment list, not a second index of every wrapper.
 * #82 round 6 review (P2): `segmentAt` built wrappers one at a time for point reads, and a full
 * scan over 2,048 stored groups went through it too, filling a map of all 2,048 wrappers per view
 * (492-500 KB a view against 465 KB for main's list). Law: the bounded-lifetime rule (a view keeps
 * the wrappers it built once, never two indexes of them) and write/view.ts `segmentAt`: past
 * `SPARSE_SEGMENTS` it builds the list, which keeps those already built.
 *
 * The scan's rows are checked exactly; every map `segmentAt` fills is watched for its size.
 */
import { afterEach, expect, it } from "vitest";
import { SPARSE_SEGMENTS, TableSnapshotImpl } from "../write/view.js";
import { oracleRows } from "./differential-adapter.js";
import { StorageCore } from "./storage-core.js";

/* eslint-disable @typescript-eslint/unbound-method -- restored after each test */
const segmentAt = TableSnapshotImpl.prototype.segmentAt;
const mapSet = Map.prototype.set;
/* eslint-enable @typescript-eslint/unbound-method */
afterEach(() => {
  TableSnapshotImpl.prototype.segmentAt = segmentAt;
  Map.prototype.set = mapSet;
});

it.each([
  ["a full scan", "SELECT v FROM t", 4096],
  ["a filtered scan", "SELECT v FROM t WHERE v % 2 = 0", 2048],
  [
    "an IN list over many groups",
    `SELECT v FROM t WHERE id IN (${Array.from({ length: 40 }, (_, i) => String(i * 100)).join(", ")})`,
    40,
  ],
] as const)("%s keeps no wrapper index the size of the directory", async (_label, sql, count) => {
  // Memtables of two rows: 4,096 rows flush to 2,048 stored groups.
  const core = await new StorageCore(2).open();
  const largest = new Map<object, number>();
  try {
    await core.execute("CREATE TABLE t(id INT PRIMARY KEY, v INT)");
    for (let start = 0; start < 4096; start += 128)
      await core.writeBatch(
        "insertBatch",
        "t",
        Array.from({ length: 128 }, (_, i) => ({ id: start + i, v: start + i })),
      );
    await core.harness.path.recycleLog();
    await core.harness.path.quiesce();
    let within = false;
    TableSnapshotImpl.prototype.segmentAt = function (this: TableSnapshotImpl, index: number) {
      within = true;
      try {
        return segmentAt.call(this, index);
      } finally {
        within = false;
      }
    };
    Map.prototype.set = function <K, V>(this: Map<K, V>, key: K, value: V) {
      const result = mapSet.call(this, key, value) as Map<K, V>;
      if (within && this !== (largest as unknown))
        mapSet.call(largest, this, Math.max(largest.get(this) ?? 0, this.size));
      return result;
    };
    const rows = oracleRows((await core.execute(sql)) as Parameters<typeof oracleRows>[0]);
    expect(rows, "the scan's rows").toHaveLength(count);
    expect(
      Math.max(0, ...largest.values()),
      "the largest index of wrappers built one at a time",
    ).toBeLessThanOrEqual(SPARSE_SEGMENTS);
  } finally {
    TableSnapshotImpl.prototype.segmentAt = segmentAt;
    Map.prototype.set = mapSet;
    await core.close();
  }
});
