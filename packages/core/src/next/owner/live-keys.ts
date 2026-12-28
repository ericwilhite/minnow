/** Key changes as the owner sends them (access/key-changes.ts). */
import type { KeyChangeRun, KeyVector } from "../access/key-changes.js";
import type { Key, KeyChange, KeyValue, Value } from "./api.js";
import { decodeFlat } from "./result-values.js";

/** One key after another, as a query returns their values. */
function keysOf({ columns, count }: KeyChangeRun, vectors: readonly KeyVector[]): Key[] {
  const values = columns.map(({ name, type }, c) => {
    const column: Value[] = [];
    const vector = vectors[c];
    const render = type.kind === "int64" ? ("bigint" as const) : null;
    if (vector !== undefined)
      decodeFlat(
        { name, type, nullable: false, sqlType: "", render },
        vector.data,
        vector.validity,
        count,
        column,
        0,
      );
    return column as KeyValue[];
  });
  const [only] = values;
  if (values.length === 1 && only !== undefined) return only;
  return Array.from({ length: count }, (_, row) => values.flatMap((column) => column[row] ?? []));
}

/** The changes of a run, in order; `keep` says by ordinal which (all where there are none). */
export function readKeyChanges(
  run: KeyChangeRun,
  keep: (ordinal: number) => boolean = () => true,
): KeyChange[] {
  const { ordinals, table } = run;
  const to = keysOf(run, run.to);
  return keysOf(run, run.from)
    .map((from, k) => ({ table, from, to: to[k] ?? from }))
    .filter((_, k) => ordinals === null || keep(ordinals[k] ?? 0));
}
