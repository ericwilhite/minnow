/**
 * The set-returning JSON functions in FROM (next/ only): how the plan spells
 * `FROM p, jsonb_array_elements(p.doc) AS x`.
 *
 * - The source is a recursive source whose `rows` names the function, as GENERATE_SERIES is one
 *   with a `series`: the passes never look inside such a source, and its base block's select list
 *   gives the column names.
 * - The document of a function that reads only its own query's outer rows (or none) is the base
 *   block's last item, under a minted name.
 * - A document that reads the sources to its left is in the join's ON condition instead, as the
 *   argument of a `MINNOW_JSON_ROWS` call: there every pass binds, qualifies and checks its names
 *   as it does any other join condition's. Lowering takes it out again (`takeRowsDocument`). The
 *   call has no lowering of its own, so a pass that moved it elsewhere fails the statement.
 */
import type {
  CompiledQuery,
  Expression,
  JoinPlan,
  RecursiveCte,
  TableSource,
} from "../plan/model.js";
import { mint } from "./minted-names.js";

export interface JsonRowsFunction {
  readonly binary: boolean;
  readonly rows: "elements" | "members" | "keys";
  readonly text: boolean;
}

const define = (
  binary: boolean,
  rows: JsonRowsFunction["rows"],
  text = false,
): JsonRowsFunction => ({ binary, rows, text });

export const jsonRowsFunctions: ReadonlyMap<string, JsonRowsFunction> = new Map([
  ["JSON_ARRAY_ELEMENTS", define(false, "elements")],
  ["JSONB_ARRAY_ELEMENTS", define(true, "elements")],
  ["JSON_ARRAY_ELEMENTS_TEXT", define(false, "elements", true)],
  ["JSONB_ARRAY_ELEMENTS_TEXT", define(true, "elements", true)],
  ["JSON_EACH", define(false, "members")],
  ["JSONB_EACH", define(true, "members")],
  ["JSON_EACH_TEXT", define(false, "members", true)],
  ["JSONB_EACH_TEXT", define(true, "members", true)],
  ["JSON_OBJECT_KEYS", define(false, "keys")],
  ["JSONB_OBJECT_KEYS", define(true, "keys")],
]);

/** PostgreSQL's column names: the function's OUT parameters, or the alias where it has none. */
function columnNames(fn: JsonRowsFunction, alias: string): string[] {
  return fn.rows === "members" ? ["key", "value"] : fn.rows === "elements" ? ["value"] : [alias];
}

/** The source of `fn(document) [WITH ORDINALITY] alias (names)`. */
export function jsonRowsSource(
  fn: JsonRowsFunction,
  alias: string,
  names: readonly string[],
  ordinality: boolean,
  sequence: number,
  noFrom: () => TableSource,
): TableSource {
  const columns = [...columnNames(fn, alias), ...(ordinality ? ["ordinality"] : [])];
  if (names.length > columns.length)
    throw new TypeError(
      `table "${alias}" has ${String(columns.length)} columns available but ${String(names.length)} columns specified`,
    );
  const block = (): CompiledQuery => ({
    sql: "(json rows)",
    base: noFrom(),
    joins: [],
    select: columns.map((name, index) => ({
      expression: { kind: "literal", value: null },
      alias: names[index] ?? name,
    })),
    predicates: [],
    groupBy: [],
    having: [],
    orderBy: [],
  });
  return {
    table: mint("json rows", sequence),
    alias,
    recursive: {
      reference: mint("json rows", sequence, "step"),
      base: block(),
      step: block(),
      all: true,
      rows: { ...fn, ordinality },
    },
  };
}

/** Gives the source a document that reads no source beside it. */
export function setRowsDocument(source: TableSource, document: Expression): void {
  source.recursive?.base.select.push({
    expression: document,
    alias: mint("json rows", "document"),
  });
}

/** The ON condition of a join to a source whose document reads the sources to its left. */
export function rowsCondition(document: Expression, on: Expression | undefined): Expression {
  const call: Expression = { kind: "call", name: "MINNOW_JSON_ROWS", arguments: [document] };
  return on === undefined ? call : { kind: "logical", operator: "and", left: call, right: on };
}

export const isRowsCondition = (node: Expression): boolean =>
  node.kind === "call" && node.name === "MINNOW_JSON_ROWS";

/** Splits a join's ON condition into the document `rowsCondition` put there and the rest. */
export function takeRowsDocument(on: Expression | undefined): {
  readonly document?: Expression;
  readonly on?: Expression;
} {
  if (on === undefined) return {};
  if (on.kind === "call" && on.name === "MINNOW_JSON_ROWS") {
    const [document] = on.arguments;
    return document === undefined ? {} : { document };
  }
  if (on.kind !== "logical" || on.operator !== "and") return { on };
  const left = takeRowsDocument(on.left);
  const right = left.document === undefined ? takeRowsDocument(on.right) : { on: on.right };
  const document = left.document ?? right.document;
  if (document === undefined) return { on };
  const rest =
    left.on === undefined
      ? right.on
      : right.on === undefined
        ? left.on
        : { ...on, left: left.on, right: right.on };
  return rest === undefined ? { document } : { document, on: rest };
}

export type RowsRecursion = RecursiveCte & { readonly rows: NonNullable<RecursiveCte["rows"]> };

/** The recursion of a JSON-rows source, or undefined for any other source. */
export function rowsOf(source: TableSource | JoinPlan): RowsRecursion | undefined {
  const { recursive } = source;
  return recursive?.rows === undefined ? undefined : (recursive as RowsRecursion);
}

/**
 * The one column a bare reference to the source's alias means: PostgreSQL reads `x` in
 * `FROM jsonb_array_elements_text(d) AS x` as the value, not as a row of one field.
 */
export function scalarRowsColumn(source: TableSource): string | undefined {
  const rows = rowsOf(source);
  if (rows === undefined || rows.rows.rows === "members" || rows.rows.ordinality) return undefined;
  return rows.base.select[0]?.alias;
}
