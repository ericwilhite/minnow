/**
 * Index reads without the columns only their own condition used.
 *
 *     SELECT count(*) FROM messages WHERE chat = 7
 *
 * A table's source outputs the columns its conditions and the query name. Once a condition is an
 * index's range or key, the index tests it and nothing reads its column any more. The source then
 * leaves it out; one that has none left reads no row at all, and counts the index's entries
 * (exec/index-access.ts).
 *
 * When the keys of a lookup name many rows, one scan tests them instead (`readKeys` there), and that
 * reads the column: the lookup then says so (`scanOnly`).
 */
import type { Rel } from "../ir/ir.js";
import { columnsIn, mapColumns } from "./plan.js";
import { mapInputs } from "./tree.js";

type IndexRead = Extract<Rel, { op: "keyLookup" | "indexRange" }>;

const isIndexRead = (rel: Rel): rel is IndexRead =>
  rel.op === "indexRange" || rel.op === "keyLookup";

/** Whether a scan may stand in for the lookup. Counting a list's entries is as fast as one. */
function scansInstead(rel: Extract<Rel, { op: "keyLookup" }>): boolean {
  return rel.arrayKeys !== undefined || (rel.keys.length > 1 && rel.columns.length > 0);
}

export function narrowReads(rel: Rel): Rel {
  const node = mapInputs(rel, narrowReads);
  if (node.op !== "project") return node;
  const filter = node.input.op === "filter" ? node.input : null;
  const source = filter === null ? node.input : filter.input;
  if (!isIndexRead(source) || source.emitLocator) return node;
  const read = new Set<number>();
  for (const expr of node.exprs) columnsIn(expr, read);
  if (filter !== null) columnsIn(filter.predicate, read);
  if (read.size === source.columns.length) return node;
  const kept = [...read].sort((a, b) => a - b);
  const to = new Map(kept.map((from, at) => [from, at]));
  const place = (from: number) => to.get(from) ?? from;
  const output = source.output.filter((_, at) => read.has(at));
  const narrow = { ...source, columns: source.columns.filter((_, at) => read.has(at)), output };
  if (narrow.op === "keyLookup" && scansInstead(narrow))
    narrow.scanOnly = source.columns.flatMap((id, at) => {
      const type = source.output[at]?.type;
      return read.has(at) || type === undefined ? [] : [{ id, type }];
    });
  return {
    ...node,
    exprs: node.exprs.map((expr) => mapColumns(expr, place)),
    input:
      filter === null
        ? narrow
        : { ...filter, input: narrow, output, predicate: mapColumns(filter.predicate, place) },
  };
}
