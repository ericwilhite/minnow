/** Query-scoped group roots close with the scan, without changing B3's snapshot implementation. */
import type { GroupSegment, Segment, TableSnapshot } from "../access/snapshot.js";
import type { ByteBudget, SpaceReader } from "../access/space.js";
import { PREPARE_GROUP, type PreparedGroup, type QueryRoots } from "../page/query-roots.js";
import { GroupRead } from "../page/group-read.js";

export function readTable(
  table: TableSnapshot,
  pages: SpaceReader,
  budget: ByteBudget,
  check: () => void,
  caches?: QueryRoots,
): TableSnapshot {
  let last = -1,
    cached: Segment | undefined;
  // Each segment read alone when the view builds them one at a time (`segmentAt`): a point read
  // builds only the wrapper it reads (#82 round 5 review, P2: a stored point read built every
  // wrapper through the table's list). Otherwise the table's list, as before.
  const lookup =
    table.segmentAt === undefined
      ? (index: number) => table.segments[index]
      : (index: number) => table.segmentAt?.(index);
  let length: number | undefined;
  const count = (): number => (length ??= table.segmentCount ?? table.segments.length);
  // An empty facade avoids violating Proxy invariants for a frozen snapshot array.
  // Native iteration/map read length/indices through the facade; no group-sized copy: array
  // methods are the generic `Array.prototype` ones, reading each index through this facade.
  const segments = new Proxy<readonly Segment[]>([], {
    has: (_target, key) =>
      typeof key === "string" && /^\d+$/.test(key)
        ? Number(key) < count()
        : Reflect.has(Array.prototype, key),
    get(_target, key): unknown {
      if (key === "length") return count();
      if (typeof key !== "string" || !/^\d+$/.test(key))
        return Reflect.get(Array.prototype, key) as unknown;
      const index = Number(key);
      if (index >= count()) return undefined;
      const source = lookup(index);
      if (source?.kind !== "group") return source;
      if (last === index) return cached;
      const root = new GroupRead(source.group.root, pages, budget, caches, table.tableId);
      const group: GroupSegment & PreparedGroup = {
        [PREPARE_GROUP]: (columns) => {
          check();
          return root.prepare(columns);
        },
        kind: "group",
        index: source.index,
        rowCount: source.rowCount,
        get liveRowCount() {
          return source.liveRowCount;
        },
        group: source.group,
        staged: source.staged,
        // The scan's budget pays for a bitmap read; its read bound includes those bytes.
        deletions: () => source.deletions(budget),
        root: () => {
          check();
          return root.root();
        },
        releaseRoot: () => root.release(),
        chunk: (id) => {
          check();
          return root.chunk(id);
        },
        statistics: (id) => {
          check();
          return root.chunk(id)?.statistics ?? null;
        },
        pages: (id) => {
          check();
          if (root.chunk(id) !== null) return root.summaries(id);
          const missing = table.columns.find((column) => column.id === id)?.missing;
          const nil =
            missing == null ||
            (missing.validity !== null && ((missing.validity[0] ?? 0) & 1) === 0);
          return [
            {
              firstRow: 0,
              rowCount: source.rowCount,
              nullCount: nil ? source.rowCount : 0,
              min: null,
              max: null,
              dictionarySize: null,
            },
          ];
        },
      };
      last = index;
      cached = group;
      return group;
    },
  });
  return {
    tableId: table.tableId,
    schemaVersion: table.schemaVersion,
    columns: table.columns,
    get liveRowCount() {
      return table.liveRowCount;
    },
    segments,
  };
}
