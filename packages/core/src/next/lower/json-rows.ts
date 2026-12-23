/**
 * The set-returning JSON functions in FROM (engine/json-row-sources.ts): `jsonRows` over a
 * relation whose rows hold the documents.
 */
import type { RowsRecursion } from "../../engine/json-row-sources.js";
import { mint } from "../../engine/minted-names.js";
import type { PhysicalType } from "../types.js";
import { coerce, type Typed } from "./coerce.js";
import { PlanningError } from "./errors.js";
import {
  column,
  outputColumns,
  type LoweredRel,
  type PlanBuilder,
  type RelColumn,
} from "./plan.js";
import { sqlTypeName } from "./result.js";

/** Rows assumed per document. There are no statistics on the inside of a document. */
const ROWS_PER_DOCUMENT = 10;

const functionName = ({ binary, rows, text }: RowsRecursion["rows"]): string =>
  (binary ? "jsonb_" : "json_") +
  (rows === "elements" ? "array_elements" : rows === "members" ? "each" : "object_keys") +
  (text ? "_text" : "");

/** The columns the function gives each row, under the names its source has. */
export function jsonRowsColumns(source: RowsRecursion, keepEmpty: boolean): RelColumn[] {
  const { binary, rows, text, ordinality } = source.rows;
  const document: PhysicalType = { kind: "json", binary };
  const types: Array<{ type: PhysicalType; nullable: boolean }> = [];
  if (rows !== "elements") types.push({ type: { kind: "text" }, nullable: false });
  // A JSON null is SQL NULL as text.
  if (rows !== "keys") types.push({ type: text ? { kind: "text" } : document, nullable: text });
  if (ordinality) types.push({ type: { kind: "int64" }, nullable: false });
  return types.map(({ type, nullable }, index) => ({
    name: source.base.select[index]?.alias ?? "",
    type,
    nullable: nullable || keepEmpty,
    big: type.kind === "int64",
  }));
}

/** The function's argument. PostgreSQL finds no function for any type but the function's own. */
export function jsonRowsDocument(
  source: RowsRecursion,
  document: Typed,
  builder: PlanBuilder,
): Typed {
  const type: PhysicalType = { kind: "json", binary: source.rows.binary };
  const given = document.expr.type;
  if (document.pending !== undefined) return coerce(document, type, "implicit", builder.parameters);
  if (given.kind !== "json" || given.binary !== source.rows.binary)
    throw new PlanningError(
      `function ${functionName(source.rows)}(${sqlTypeName(given)}) does not exist`,
      "42883",
    );
  return document;
}

/** Each of `input`'s rows once per row its document (typed over `input`) gives. */
export function jsonRowsOver(
  source: RowsRecursion,
  input: LoweredRel,
  document: Typed,
  keepEmpty: boolean,
  builder: PlanBuilder,
): LoweredRel {
  const columns = [...input.columns, ...jsonRowsColumns(source, keepEmpty)];
  return {
    rel: {
      op: "jsonRows",
      id: builder.id(),
      input: {
        op: "project",
        id: builder.id(),
        input: input.rel,
        exprs: [...input.columns.map((col, index) => column(index, col.type)), document.expr],
        output: [
          ...outputColumns(input.columns),
          {
            name: mint("json rows", "document"),
            type: document.expr.type,
            nullable: document.nullable,
          },
        ],
      },
      rows: source.rows.rows,
      text: source.rows.text,
      ordinality: source.rows.ordinality,
      keepEmpty,
      output: outputColumns(columns),
    },
    columns,
    rows: (input.rows ?? 1) * ROWS_PER_DOCUMENT,
  };
}
