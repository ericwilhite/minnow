/** Native JSON provenance stays outside published plan DTOs and result binding ids. */
interface RowField {
  readonly qualifier: string;
  readonly ordinal: number;
}
interface Provenance {
  readonly call?: string;
  readonly name?: string;
  readonly field?: RowField;
  readonly row?: string;
  readonly rewrite?: RewriteForm;
  readonly view?: true;
  readonly plus?: true;
  readonly merged?: Merged;
  readonly window?: number;
  readonly namedWindow?: number;
  readonly windowSyntax?: string;
}
/**
 * A JOIN … USING / NATURAL merged column's read (mergeJoinColumns): its join's two sides in
 * PostgreSQL's order, left then right, and the one the join keeps (`buildMergedJoinVar`).
 */
export interface Merged {
  readonly sides: readonly object[];
  readonly kept: number;
  /** An inner join, which keeps either side: the one that needed no coercion first. */
  readonly inner?: true;
}
/**
 * The PostgreSQL form the front end rewrote a node from, for next/'s lowering (numbers, not
 * names: they ship in the 0.x bundle, whose size is capped; next/lower/expressions.ts names them):
 * - 1, truth: the boolean of IS [NOT] TRUE|FALSE (written as IS [NOT] DISTINCT FROM it);
 * - 2, array: the list of `= ANY` / `<> ALL` over an ARRAY constructor (written as IN / NOT IN);
 * - 3, negated: a condition the negation pass replaced by its complement (`NOT (x = y)` as
 *   `x <> y`; engine/optimizer.ts `negated`), and its left operand;
 * - 4, subplan: a CASE the decorrelation wraps a correlated scalar subquery's value in
 *   (engine/optimizer.ts, "correlated scalar result"). PostgreSQL plans a SubPlan there, typed as
 *   the subquery's column, never a CASE;
 * - 6, varchar: a CAST target written as `varchar` or `character varying` without a length;
 * - 7, right: a RIGHT JOIN's join, which the parser mirrors as a LEFT one (its sides swapped);
 * - 8, grouping projection: a grouping set's select item and all candidate keys, still to be
 *   matched after the native binder can resolve its joined Vars.
 * - 9, distinct prefix: the original DISTINCT ON keys and sort targets for native validation.
 * - 10, native distinct: partition targets of DISTINCT ON, or an empty list for SELECT DISTINCT.
 * - 11, window sort targets: match DISTINCT's ORDER BY before the window wrapper hides the scope.
 * A side table, never a property: the AST's own keys (its query identity, 0.x's plans) stay
 * unchanged.
 */
export type RewriteForm = 1 | 2 | 3 | 4 | 6 | 7 | 8 | 9 | 10 | 11;
const sources = new WeakMap<object, Provenance>();
let present = false;
const get = (value: object): Provenance | undefined => (present ? sources.get(value) : undefined);
export { get as expressionProvenance };
function remember(value: object, data: Provenance): void {
  present = true;
  // Clones share immutable provenance; a later rename never mutates the cached source plan.
  sources.set(value, { ...sources.get(value), ...data });
}
export function jsonCallSource(value: object): string | undefined {
  return get(value)?.call;
}
export function rememberJsonCall(value: object, name: string): void {
  remember(value, { call: name });
}
export function rowOutputName(value: object): string | undefined {
  return get(value)?.name;
}
export function rememberRowOutputName(value: object, name: string): void {
  remember(value, { name });
}
export function rowFieldSource(value: object): RowField | undefined {
  return get(value)?.field;
}
export function rememberRowField(value: object, qualifier: string, ordinal: number): void {
  remember(value, { field: { qualifier, ordinal } });
}
export function rowObjectSource(value: object): string | undefined {
  return get(value)?.row;
}
export function rememberRowObject(value: object, qualifier: string): void {
  remember(value, { row: qualifier });
}
export function rewriteSource(value: object): RewriteForm | undefined {
  return get(value)?.rewrite;
}
export function rememberRewrite(form: RewriteForm, ...values: object[]): void {
  for (const value of values) remember(value, { rewrite: form });
}
export function mergedSides(value: object): Merged | undefined {
  return get(value)?.merged;
}
export function rememberMerged(value: object, merged: Merged): void {
  remember(value, { merged });
}
/** PostgreSQL assigns a definition slot before analysing its partition and sort expressions. */
export function rememberWindowTarget(value: object, window: number): void {
  remember(value, { window });
}
export function rememberNamedWindow(value: object, namedWindow: number): void {
  remember(value, { namedWindow });
}
export function rememberWindowSyntax(value: object, windowSyntax: string): void {
  remember(value, { windowSyntax });
}
/** A view's body as next/ expands it: its whole row has the view's named composite type. */
export function rememberViewBody(value: object): void {
  remember(value, { view: true });
}
export function isViewBody(value: object): boolean {
  return get(value)?.view === true;
}
/** An operand written after a unary `+`, which the parser drops (PostgreSQL's numeric_uplus). */
export function rememberUnaryPlus(value: object): void {
  remember(value, { plus: true });
}
export function unaryPlusSource(value: object): boolean {
  return get(value)?.plus === true;
}
/** Clone hooks preserve call identity, record labels and exact field bindings together. */
export function copyJsonCall(source: object, target: object): void {
  const data = get(source);
  if (data !== undefined) sources.set(target, data);
}
