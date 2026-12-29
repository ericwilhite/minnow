/** JSON expression placement and conservative document provenance for fixed admission. */
import type { Rel, ScalarExpr } from "../ir/ir.js";

/** Constants can feed VALUES/derived sources as well as a direct extractor argument. */
export function jsonLiteralBytes(value: unknown): number {
  const fixedText =
    value !== null &&
    typeof value === "object" &&
    "op" in value &&
    value.op === "cast" &&
    "type" in value &&
    (value.type as { kind: string }).kind === "text" &&
    "input" in value &&
    ["bool", "int32", "int64", "float32", "float64", "time", "uuid"].includes(
      (value.input as ScalarExpr).type.kind,
    )
      ? 48
      : 0;
  if (value === null || typeof value !== "object" || ArrayBuffer.isView(value)) return 0;
  if ("op" in value && value.op === "literal" && "value" in value) {
    const vector = value.value as {
      validity: Uint32Array | null;
      data: { layout: string; offsets?: Int32Array };
    };
    if (vector.validity !== null && ((vector.validity[0] ?? 0) & 1) === 0) return 0;
    return vector.data.layout === "varlen"
      ? Math.max(0, (vector.data.offsets?.[1] ?? 0) - (vector.data.offsets?.[0] ?? 0))
      : 0;
  }
  let maximum = fixedText;
  for (const child of Array.isArray(value) ? value : Object.values(value))
    maximum = Math.max(maximum, jsonLiteralBytes(child));
  return maximum;
}

/** Follow documents through relational projections before promising an input-sized workspace.
 * Bound parameters are accepted (their bound byte size enters the workspace envelope); init
 * plans and foreign expanding producers remain outside the accepted source forms. Selector keys
 * are deliberately outside this provenance check. */
export function jsonInputsBounded(
  expr: ScalarExpr,
  input: Rel,
  parameterSlots?: Set<number>,
  ctePlans?: ReadonlyMap<number, Rel>,
): boolean {
  const seenCtes = new Set<number>();
  const column = (rel: Rel, index: number): boolean => {
    switch (rel.op) {
      case "scan":
      case "keyLookup":
      case "indexRange":
        return true;
      case "cteScan": {
        const cte = ctePlans?.get(rel.slot);
        if (cte === undefined || seenCtes.has(rel.slot)) return false;
        seenCtes.add(rel.slot);
        const bounded = column(cte, index);
        seenCtes.delete(rel.slot);
        return bounded;
      }
      case "values":
        return (
          rel.chunks !== undefined ||
          rel.rows.every((row) => row[index] !== undefined && origin(row[index], rel))
        );
      case "project":
        return rel.exprs[index] !== undefined && origin(rel.exprs[index], rel.input);
      case "fetch":
        return index >= rel.input.output.length || column(rel.input, index);
      case "filter":
      case "limit":
      case "sort":
      case "distinct":
        return column(rel.input, index);
      case "window":
        return index < rel.input.output.length && column(rel.input, index);
      case "jsonRows":
        return column(rel.input, Math.min(index, rel.input.output.length - 1));
      case "join":
        return index < rel.left.output.length
          ? column(rel.left, index)
          : index < rel.left.output.length + rel.right.output.length &&
              column(rel.right, index - rel.left.output.length);
      case "setOp":
        return rel.inputs.every((child) => column(child, index));
      case "aggregate":
        return index < rel.groupBy.length
          ? rel.groupBy[index] !== undefined && column(rel.input, rel.groupBy[index])
          : ["json_agg", "jsonb_agg", "json_object_agg", "jsonb_object_agg"].includes(
              rel.aggregates[index - rel.groupBy.length]?.fn ?? "",
            );
      default:
        return false;
    }
  };
  const origin = (source: ScalarExpr, rel: Rel): boolean => {
    if (source.op === "literal") return true;
    if (source.op === "param") {
      parameterSlots?.add(source.slot);
      return true;
    }
    if (source.op === "column") return column(rel, source.index);
    if (source.op === "cast")
      return (
        // Only representation-preserving or shrinking casts stay inside the source envelope.
        (source.input.type.kind === "text" || source.input.type.kind === "json") &&
        (source.type.kind === "text" || source.type.kind === "json") &&
        origin(source.input, rel)
      );
    if (source.op === "case")
      return (
        source.branches.every((branch) => origin(branch.then, rel)) &&
        (source.otherwise === null || origin(source.otherwise, rel))
      );
    if (source.op === "call") {
      if (
        [
          "json_object",
          "json_record",
          "json_record_value",
          "json_build_object",
          "jsonb_build_object",
          "json_build_array",
          "jsonb_build_array",
          "json_array",
          "to_json",
          "to_jsonb",
        ].includes(source.fn)
      )
        return source.args.every((arg) => jsonInputsBounded(arg, rel, parameterSlots, ctePlans));
      if (
        source.fn === "json_get" ||
        source.fn === "json_get_text" ||
        source.fn === "json_query" ||
        source.fn === "json_value" ||
        source.fn === "nullif"
      )
        return source.args[0] !== undefined && origin(source.args[0], rel);
      if (source.fn === "coalesce") return source.args.every((arg) => origin(arg, rel));
    }
    return false;
  };
  if (expr.op === "call" && (expr.fn === "json_get" || expr.fn === "json_get_text"))
    return (
      expr.args[0] !== undefined &&
      origin(expr.args[0], input) &&
      expr.args.every((arg) => jsonInputsBounded(arg, input, parameterSlots, ctePlans))
    );
  if (
    expr.op === "cast" &&
    expr.type.kind === "text" &&
    expr.input.type.kind === "json" &&
    expr.input.type.binary
  )
    return (
      origin(expr.input, input) && jsonInputsBounded(expr.input, input, parameterSlots, ctePlans)
    );
  if (expr.op === "cast" && expr.type.kind === "json" && expr.input.type.kind === "text")
    return (
      origin(expr.input, input) && jsonInputsBounded(expr.input, input, parameterSlots, ctePlans)
    );
  for (const value of Object.values(expr)) {
    if (value === null || typeof value !== "object") continue;
    for (const item of Array.isArray(value) ? value : [value]) {
      if (item === null || typeof item !== "object") continue;
      if ("op" in item && !jsonInputsBounded(item as ScalarExpr, input, parameterSlots, ctePlans))
        return false;
      if (
        "then" in item &&
        (!jsonInputsBounded((item as { then: ScalarExpr }).then, input, parameterSlots, ctePlans) ||
          !jsonInputsBounded((item as { when: ScalarExpr }).when, input, parameterSlots, ctePlans))
      )
        return false;
    }
  }
  return true;
}

/** Only retaining ancestors participate in a JSON or aggregate cut. A live descendant can be
 * awaiting the cut's finish(), and must never be checkpointed from that same cut. */
export function phaseRetainingParents(root: Rel): {
  readonly supported: ReadonlySet<number>;
  readonly excepts: ReadonlyMap<number, ReadonlySet<number>>;
  readonly joins: ReadonlyMap<number, ReadonlySet<number>>;
  readonly windows: ReadonlyMap<number, ReadonlySet<number>>;
  readonly unions: ReadonlyMap<number, ReadonlySet<number>>;
} {
  const supported = new Set<number>(),
    excepts = new Map<number, ReadonlySet<number>>(),
    joins = new Map<number, ReadonlySet<number>>(),
    windows = new Map<number, ReadonlySet<number>>(),
    unions = new Map<number, ReadonlySet<number>>();
  const visit = (
    rel: Rel,
    allowed: boolean,
    ancestors: readonly number[],
    joinIds: readonly number[],
    windowIds: readonly number[],
    unionIds: readonly number[],
  ): void => {
    if (allowed) {
      supported.add(rel.id);
      excepts.set(rel.id, new Set(ancestors));
      joins.set(rel.id, new Set(joinIds));
      windows.set(rel.id, new Set(windowIds));
      unions.set(rel.id, new Set(unionIds));
    }
    if ("input" in rel)
      visit(
        rel.input,
        allowed,
        ancestors,
        joinIds,
        rel.op === "window" ? [...windowIds, rel.id] : windowIds,
        unionIds,
      );
    if ("left" in rel && "right" in rel) {
      visit(rel.left, allowed, ancestors, [...joinIds, rel.id], windowIds, unionIds);
      visit(rel.right, allowed, ancestors, [...joinIds, rel.id], windowIds, unionIds);
    }
    if ("inputs" in rel) {
      const unionAll = rel.kind === "union" && rel.all;
      for (const input of rel.inputs)
        // Hash-count set operations checkpoint as EXCEPT; UNION ALL checkpoints arm progress.
        visit(
          input,
          allowed,
          unionAll ? ancestors : [...ancestors, rel.id],
          joinIds,
          windowIds,
          unionAll ? [...unionIds, rel.id] : unionIds,
        );
    }
  };
  visit(root, true, [], [], [], []);
  return { supported, excepts, joins, windows, unions };
}
