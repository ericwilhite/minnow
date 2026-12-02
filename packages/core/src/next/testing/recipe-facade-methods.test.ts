/**
 * A point read's recipe hands the executor a facade over the table's segments. Every way of reading
 * it (index, `.at`, `.map`, `.values()`, spread) must yield the executor's query-funded group, and
 * reading only the selected tail must build no other wrapper. #82 round 3 review (P2): methods
 * bound to a dense copy built 129 wrappers uncharged, and the iterator returned raw storage groups.
 * Round 4 (P3): an iterator's first step built all 129 wrappers; each index is now built alone.
 * Law: the facade contract in write/view.ts `prepareRead` (array methods and iteration read each
 * index through the caller's facade, lazily).
 */
import { expect, it } from "vitest";
import type { Segment, TableReadRecipe } from "../access/snapshot.js";
import { readTable } from "../exec/read-table.js";
import type { Grant } from "../memory/governor.js";
import { PREPARE_GROUP, type PreparedGroup } from "../page/query-roots.js";
import { SnapshotImpl, TableSnapshotImpl } from "../write/view.js";
import { StorageCore } from "./storage-core.js";

const prepared = (segment: Segment | undefined) =>
  typeof (segment as PreparedGroup | undefined)?.[PREPARE_GROUP];

it.each(["at", "iterator", "map", "root"])(
  "preserves lazy, query-owned segment access via %s",
  async (op) => {
    const core = await new StorageCore(2).open();
    const { path, governor } = core.harness;
    let grant: Grant | undefined;
    let pin: SnapshotImpl | undefined;
    let recipe: TableReadRecipe | null = null;
    const proto = TableSnapshotImpl.prototype;
    /* eslint-disable @typescript-eslint/unbound-method -- restored in finally */
    const build = proto.buildSegments;
    const at = proto.segmentAt;
    /* eslint-enable @typescript-eslint/unbound-method */
    try {
      await core.execute("CREATE TABLE t(id INT PRIMARY KEY,v INT)");
      for (let first = 0; first < 256; first += 32)
        await core.writeBatch(
          "insertBatch",
          "t",
          Array.from({ length: 32 }, (_, i) => ({ id: first + i, v: i })),
        );
      await path.recycleLog();
      await path.quiesce();
      await core.writeBatch("insertBatch", "t", [{ id: 256, v: 42 }]);
      pin = path.pin();
      grant = await governor.admit({
        label: "read",
        minimumBytes: 1 << 20,
        spillable: false,
      });
      let denied = 0;
      const def = pin.catalog.tableByName("t");
      if (def === undefined) throw new Error("table t is missing");
      const table = pin.table(def.id, {
        budget: {
          allocate(bytes) {
            denied += bytes;
            return false;
          },
          free: () => undefined,
        },
      });
      const tail = table.tableView.groups.count;
      expect(tail).toBe(128);
      recipe = table.prepareRead({ budget: grant, locator: tail * 65536 });
      if (recipe === null) throw new Error("the tail key made no recipe");
      const segments = readTable(recipe.table, pin.pages, grant, () => undefined).segments;
      // Wrappers built from here on: the selected tail's exists already (the recipe's).
      let built = 0;
      const seen = new Set<Segment>();
      const tailSegment = table.segmentAt(tail);
      if (tailSegment !== undefined) seen.add(tailSegment);
      proto.segmentAt = function (this: TableSnapshotImpl, index: number) {
        const segment = at.call(this, index);
        if (segment !== undefined && !seen.has(segment)) {
          seen.add(segment);
          built++;
        }
        return segment;
      };
      proto.buildSegments = function (this: TableSnapshotImpl) {
        const list = build.call(this);
        built += list.length;
        return list;
      };
      if (op === "at") {
        expect(segments.at(-1)).toBe(segments[tail]);
        expect(built, "reading only the selected tail").toBe(0);
      } else if (op === "root") {
        const indexed = segments[0];
        if (indexed?.kind !== "group") throw new Error("segment 0 is not a group");
        await indexed.root();
        indexed.releaseRoot?.();
        const group = segments.values().next().value;
        if (group?.kind !== "group") throw new Error("the first iterated segment is not a group");
        try {
          await group.root();
        } finally {
          group.releaseRoot?.();
        }
        expect(denied, "the iterated group reads its root on the query's budget").toBe(0);
      } else {
        if (op === "iterator") {
          segments.values().next();
          expect(built, "one iterator step builds one wrapper").toBe(1);
        }
        expect(prepared(segments[0])).toBe("function");
        const first = op === "map" ? segments.map((s) => s)[0] : segments.values().next().value;
        const iterated = [...segments][0];
        expect(prepared(first)).toBe("function");
        expect(prepared(iterated)).toBe("function");
      }
    } finally {
      proto.buildSegments = build;
      proto.segmentAt = at;
      recipe?.close();
      pin?.release();
      grant?.close();
      await core.close();
      expect(governor.usedBytes).toBe(0);
    }
  },
);
