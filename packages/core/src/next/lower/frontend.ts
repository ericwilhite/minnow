import { installWindowInputs } from "./window-inputs.js";
import { identifierSource, rememberIdentifierSource } from "../../engine/identifier-sources.js";
import { bindViewSources, viewSources } from "./view-sources.js";
import { rememberRowField, rememberViewBody } from "../../engine/json-call-sources.js";
import { PlanningError } from "./errors.js";
import { catalogDrop } from "../../engine/catalog-ddl-sources.js";
import type { NativeStatement } from "./statements.js";
import { createTableAsKeyword, statementTokens } from "./snapshot-rule.js";
/**
 * The front end's passes, run over the new catalog (lower/lowerer.ts steps 1–3): what
 * `MinnowDatabase.#applyCatalogRewrites` and `createPreparedColumnarQuery` run today, with each
 * catalog fact read from access/'s `CatalogView`.
 *
 * Passes that only shape the current engine's execution are not run: key forwarding,
 * domain-literal normalization (lowering types constants by context), the timestamp-text and
 * integer-division annotations (types decide both), statement-clock substitution and WITH TIES
 * expansion (the IR has `clockSlot` and `sort.withTies`).
 */
import { expandedRowLock } from "../../engine/row-locking.js";
import type { CatalogView } from "../access/catalog.js";
import {
  bindPendingSelectShapes,
  childExpressions,
  forEachBlockExpression,
  forEachNestedBlock,
  compileQuery,
  compileStatement,
  compileWithDeclaredTypes,
  expandNaturalJoins,
  expandRowReferences,
  expandSourceColumnAliases,
  expandViewSources,
  expandRowLockCteViews,
  expressionColumns,
  extendGroupByWithKeyDependents,
  foldIdentifierCase,
  mergeJoinColumns,
  blockHasSubqueries,
  prepareColumnarShape,
} from "../../engine/query.js";
import { optimizePlan, qualifyCorrelatedReferences } from "../../engine/optimizer.js";
import type { CompiledQuery } from "../../plan/model.js";

/** The catalog facts the passes read, derived once per (catalog version) and cached. */
export interface FrontEndCatalog {
  readonly columns: ReadonlyMap<string, readonly string[]>;
  readonly keys: ReadonlyMap<string, readonly string[]>;
  readonly views: ReadonlyMap<string, string>;
}

const facts = new WeakMap<CatalogView, FrontEndCatalog>();

export function frontEndCatalog(catalog: CatalogView): FrontEndCatalog {
  let cached = facts.get(catalog);
  if (cached !== undefined) return cached;
  const columns = new Map<string, readonly string[]>();
  const keys = new Map<string, readonly string[]>();
  for (const table of [...catalog.tables, ...viewSources(catalog).tables.values()]) {
    columns.set(
      table.name,
      table.columns.map((column) => column.name),
    );
    const primary = table.indexes.find((index) => index.id === table.primaryKey);
    if (primary !== undefined)
      keys.set(
        table.name,
        primary.columnIds.map((id) => table.columns.find((column) => column.id === id)?.name ?? ""),
      );
  }
  const views = new Map(catalog.views.map((view) => [view.name, view.bodySql]));
  for (const view of catalog.views)
    if (view.outputs !== undefined)
      columns.set(
        view.name,
        view.outputs.map((column) => column.name),
      );
  for (const [name, binding] of viewSources(catalog).views) {
    views.set(name, binding.view.bodySql);
    columns.set(name, binding.view.outputs?.slice(0, binding.count).map((c) => c.name) ?? []);
  }
  cached = { columns, keys, views };
  facts.set(catalog, cached);
  return cached;
}

/** Parses one statement with declared widths (C5, R17.4). */
export function parseStatement(text: string): NativeStatement {
  installWindowInputs();
  const ctas = createTableAsParts(text);
  const parsed = compileWithDeclaredTypes(() => compileStatement(ctas?.compiled ?? text));
  if (parsed.kind === "create-table-as") {
    // PostgreSQL's lexer takes only six characters as whitespace; any other byte at or above 0x80
    // (a no-break space, U+00A0) belongs to an identifier (scan.l `ident_cont`), where the
    // shipped tokenizer splits words on any Unicode space. When the two disagree on a word the
    // statement is not the one PostgreSQL reads: refused as PostgreSQL refuses a keyword it
    // cannot find (`CREATE\u00a0TABLE`, `AS\u00a0SELECT`), never as an internal error (#87 r6
    // review). Quoted names and strings keep their characters.
    const split = statementTokens(text, Infinity).find(
      (token) => token.kind === "word" && /\s/u.test(token.text),
    );
    if (ctas === undefined || split !== undefined)
      throw new PlanningError(
        split === undefined
          ? "syntax error"
          : `syntax error at or near "${text.slice(split.start, split.end)}"`,
        "42601",
      );
    return { ...parsed, querySql: ctas.querySql, ...(ctas.noData ? { noData: true } : {}) };
  }
  const drop = catalogDrop(parsed);
  return parsed.kind === "drop-table" && drop
    ? {
        kind: drop === "type" ? "drop-type" : "drop-sequence",
        name: parsed.table,
        ...(parsed.ifExists ? { ifExists: true } : {}),
      }
    : parsed;
}

/**
 * CREATE TABLE name AS query [WITH [NO] DATA] (gram.y CreateAsStmt, `opt_with_data`), read from
 * PostgreSQL's tokens (`statementTokens`) because the shipped parser reads no trailing clause: a
 * comment or a string that spells the clause is no token of it, and a comment inside the clause
 * does not break it. `compiled` is the text without the clause's tokens (everything else, a
 * following statement included, is the shipped parser's to accept or refuse); `querySql` is the
 * query from its first token to its last, which the follow-up INSERT copies. Undefined when the
 * tokens start no CREATE TABLE AS.
 */
function createTableAsParts(
  text: string,
): { readonly compiled: string; readonly querySql: string; readonly noData: boolean } | undefined {
  const tokens = statementTokens(text, Infinity);
  const as = createTableAsKeyword(tokens);
  if (as < 0) return undefined;
  const word = (index: number): string | undefined => {
    const token = tokens[index];
    return token?.kind === "word" && token.depth === 0 ? token.text : undefined;
  };
  const last = tokens.length - 1;
  let clause = tokens.length;
  if (word(last) === "DATA" && word(last - 1) === "WITH") clause = last - 1;
  else if (word(last) === "DATA" && word(last - 1) === "NO" && word(last - 2) === "WITH")
    clause = last - 2;
  // The query needs a token of its own: `AS WITH DATA` is the shipped parser's to refuse.
  if (clause <= as + 1) clause = tokens.length;
  const first = tokens[as + 1];
  const end = tokens[clause - 1];
  if (first === undefined || end === undefined) return undefined;
  const opening = tokens[clause];
  return {
    compiled:
      opening === undefined
        ? text
        : text.slice(0, opening.start) + " " + text.slice(tokens[last]?.end ?? text.length),
    querySql: text.slice(first.start, end.end),
    noData: clause === last - 2,
  };
}

/** Text that plainly starts a query: `compileStatement` would compile it with `compileQuery`. */
const QUERY_START = /^\s*(?:\(|(?:SELECT|WITH|VALUES|TABLE)\b)/iu;

/**
 * Parses one statement; a query is compiled once (`compileStatement` compiles a SELECT and
 * keeps only its text, which would double the parse on the plan-cache miss path).
 */
export function parseAny(
  text: string,
): { readonly query: CompiledQuery } | { readonly statement: NativeStatement } {
  return QUERY_START.test(text) ? { query: parseQuery(text) } : { statement: parseStatement(text) };
}

/** Parses a SELECT with declared widths. */
export function parseQuery(text: string): CompiledQuery {
  installWindowInputs();
  return compileWithDeclaredTypes(() => compileQuery(text));
}

/**
 * Runs the catalog and shape passes over a parsed query, in the current engine's order; the
 * shape passes repeat the wildcard binding as `createPreparedColumnarQuery` does (a no-op then).
 */
export function prepareQuery(parsed: CompiledQuery, catalog: CatalogView): CompiledQuery {
  return compileWithDeclaredTypes(() => prepareTypedQuery(parsed, catalog));
}

/** Bind quoted names by their original parts before legacy string-based qualification. */
function bindQuotedIdentifiers(
  plan: CompiledQuery,
  columnsOf: (name: string) => readonly string[] | undefined,
): void {
  forEachNestedBlock(plan, (nested) => bindQuotedIdentifiers(nested, columnsOf));
  const sources = [plan.base, ...plan.joins];
  const names = (source: typeof plan.base): readonly string[] | undefined =>
    source.columnAliases ??
    source.derived?.select.map((item) => item.alias) ??
    source.union?.blocks[0]?.select.map((item) => item.alias) ??
    source.windowed?.block.select.map((item) => item.alias) ??
    columnsOf(source.table);
  const visit = (expression: import("../../plan/model.js").Expression): void => {
    const source = identifierSource(expression);
    if (expression.kind === "column" && source !== undefined) {
      const name = source.parts.at(-1) ?? "";
      const candidates =
        source.parts.length === 1
          ? sources
          : sources.filter(
              (entry) =>
                entry.alias === source.parts[0] ||
                (!source.quoted[0] && entry.alias === source.parts[0]?.toLowerCase()),
            );
      if (candidates.length === 0)
        throw new PlanningError(
          `missing FROM-clause entry for table "${source.parts[0] ?? ""}"`,
          "42P01",
        );
      const matches = candidates.flatMap((entry) => {
        const columns = names(entry);
        const ordinal = columns?.indexOf(name) ?? -1;
        return ordinal < 0 ? [] : [{ entry, ordinal }];
      });
      if (matches.length > 1)
        throw new PlanningError(`column reference "${name}" is ambiguous`, "42702");
      const match = matches[0];
      if (match !== undefined) {
        rememberRowField(expression, match.entry.alias, match.ordinal);
        expression.reference = `${match.entry.alias}.${name}`;
      } else if (candidates.every((entry) => names(entry) !== undefined))
        throw new PlanningError(`column "${name}" does not exist`, "42703");
    }
    childExpressions(expression).forEach(visit);
  };
  forEachBlockExpression(plan, visit);
}

function prepareTypedQuery(parsed: CompiledQuery, catalog: CatalogView): CompiledQuery {
  const front = frontEndCatalog(catalog);
  const columnsOf = (name: string): readonly string[] | undefined => front.columns.get(name);
  bindQuotedIdentifiers(parsed, columnsOf);
  let plan = foldIdentifierCase(parsed, front.columns);
  plan = expandRowReferences(plan, columnsOf);
  const bodies = new Map<string, CompiledQuery>();
  const viewBody = (name: string): CompiledQuery | undefined => {
    const sql = front.views.get(name);
    if (sql === undefined) return undefined;
    let body = bodies.get(name);
    if (body === undefined) {
      const projection = viewSources(catalog).views.get(name);
      const view = projection?.view ?? catalog.views.find((v) => v.name === name);
      body = foldIdentifierCase(parseQuery(sql), front.columns);
      if (view) bindViewSources(body, view, catalog);
      if (projection) {
        // Bind before projecting the historical prefix. Alias lists would make later
        // projection pruning look like a schema-width change to the shared front end.
        body = bindPendingSelectShapes(body, columnsOf);
        const wrapper = parseQuery("SELECT 1");
        const alias = "__view_source";
        wrapper.base = {
          table: "(bound view)",
          alias,
          derived: body,
        };
        wrapper.select = (projection.view.outputs ?? []).slice(0, projection.count).map((c, i) => {
          const expression = { kind: "column" as const, reference: `${alias}.${c.name}` };
          rememberIdentifierSource(expression, [alias, c.name], [true, true]);
          rememberRowField(expression, alias, i);
          return { expression, alias: c.name };
        });
        body = wrapper;
      }
      rememberViewBody(body);
      bodies.set(name, body);
    }
    return body;
  };
  if (front.views.size > 0) plan = expandViewSources(plan, viewBody);
  bindQuotedIdentifiers(plan, columnsOf);
  const rowLocking = expandedRowLock(
    parsed,
    bodies.values(),
    front.views.size === 0 ? undefined : (body) => expandRowLockCteViews(body, viewBody),
  );
  if (rowLocking !== undefined) plan.rowLocking = rowLocking;
  if (front.keys.size > 0)
    plan = extendGroupByWithKeyDependents(plan, (name) => front.keys.get(name), columnsOf);
  plan = bindPendingSelectShapes(plan, columnsOf);
  plan = expandRowReferences(plan, columnsOf);
  plan = mergeJoinColumns(plan, columnsOf);
  plan = expandSourceColumnAliases(plan, columnsOf);
  plan = expandNaturalJoins(plan, columnsOf);
  if (blockHasSubqueries(plan))
    plan = optimizePlan(qualifyCorrelatedReferences(plan, front.columns), { resolvedNames: true });
  checkHavingNames(plan, columnsOf);
  return prepareColumnarShape(plan, columnsOf);
}

/**
 * A HAVING condition's names resolve as PostgreSQL resolves them, before the grouping check
 * would call them ungrouped (42803): a qualifier no source has is 42P01 (missing FROM-clause
 * entry), a column no source has 42703, an unqualified name two sources have 42702 (unless a
 * USING join merged it). Output aliases are not in scope there, as in PostgreSQL. Checked only where every source is a catalog table, so its columns are
 * known; nested blocks are not checked here (their names may be correlated).
 */
function checkHavingNames(
  plan: CompiledQuery,
  columnsOf: (name: string) => readonly string[] | undefined,
): void {
  if (plan.having.length === 0) return;
  const sources = [plan.base, ...plan.joins];
  const known = sources.map((source) =>
    source.derived === undefined &&
    source.union === undefined &&
    source.recursive === undefined &&
    source.windowed === undefined &&
    source.columnAliases === undefined
      ? columnsOf(source.table)
      : undefined,
  );
  if (known.some((columns) => columns === undefined)) return;
  const merged = new Set(plan.joins.flatMap((join) => join.using ?? []));
  for (const predicate of plan.having)
    for (const reference of [predicate.left, predicate.right].flatMap(expressionColumns)) {
      const dot = reference.indexOf(".");
      if (dot === -1) {
        const owners = known.filter((columns) => columns?.includes(reference) === true).length;
        if (owners === 0) throw new TypeError(`column "${reference}" does not exist`);
        if (owners > 1 && !merged.has(reference))
          throw new TypeError(`column reference "${reference}" is ambiguous`);
        continue;
      }
      const qualifier = reference.slice(0, dot);
      const index = sources.findIndex((source) => (source.alias || source.table) === qualifier);
      if (index === -1) throw new TypeError(`missing FROM-clause entry for table "${qualifier}"`);
      if (known[index]?.includes(reference.slice(dot + 1)) !== true)
        throw new TypeError(`column ${reference} does not exist`);
    }
}
