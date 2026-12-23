/**
 * Index reads without the columns only their own condition used.
 *
 *     SELECT count(*) FROM messages WHERE chat = 7
 *
 * A table's source outputs the columns its conditions and the query name. Once a condition is an
 * index's range or key, the index tests it and nothing reads its column any more. The source then
 * leaves it out; one that has none left reads no row at all, and counts the index's entries
 * (exec/index-access.ts). A lookup of an array's elements keeps them: one of many rows tests the
 * array in a scan instead (`buildArrayFallbackFilter`), and that reads the column.
 */
import type { Rel } from "../ir/ir.js";
import { columnsIn, mapColumns } from "./plan.js";
import { mapInputs } from "./tree.js";

type IndexRead = Extract<Rel, { op: "keyLookup" | "indexRange" }>;

const isIndexRead = (rel: Rel): rel is IndexRead =>
  rel.op === "indexRange" || (rel.op === "keyLookup" && rel.arrayKeys === undefined);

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
  return {
    ...node,
    exprs: node.exprs.map((expr) => mapColumns(expr, place)),
    input:
      filter === null
        ? narrow
        : { ...filter, input: narrow, output, predicate: mapColumns(filter.predicate, place) },
  };
}
