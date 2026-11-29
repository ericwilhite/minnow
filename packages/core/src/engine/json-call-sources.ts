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
  readonly scope?: RewriteForm;
}
/**
 * The PostgreSQL form the front end rewrote a node from, for next/'s lowering (numbers, not
 * names: they ship in the 0.x bundle, whose size is capped; next/lower/expressions.ts names them):
 * - 1, truth: the boolean of IS [NOT] TRUE|FALSE (written as IS [NOT] DISTINCT FROM it);
 * - 2, array: the list of `= ANY` / `<> ALL` over an ARRAY constructor (written as IN / NOT IN);
 * - 3, negated: a condition the negation pass replaced by its complement (`NOT (x = y)` as
 *   `x <> y`; engine/optimizer.ts `negated`), and its left operand;
 * - 4, outer: a value of an enclosing query that a rewrite moved into the block reading it (a
 *   decorrelated subquery's probe block, a FROM-less subquery's expression): a constant there;
 * - 5, variable: a derived table's or CTE's column definition a rewrite put in place of the
 *   column: a variable of the block reading it, even when the definition is constant.
 * 4 and 5 are a node's scope (`scopeSource`), kept apart from its form (1-3), so neither
 * replaces the other; engine/optimizer.ts `substitute` sets the scope, its precedence there.
 * A side table, never a property: the AST's own keys (its query identity, 0.x's plans) stay
 * unchanged.
 */
export type RewriteForm = 1 | 2 | 3 | 4 | 5;
const sources = new WeakMap<object, Provenance>();
let present = false;
const get = (value: object): Provenance | undefined => (present ? sources.get(value) : undefined);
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
export function scopeSource(value: object): RewriteForm | undefined {
  return get(value)?.scope;
}
export function rememberRewrite(form: RewriteForm, ...values: object[]): void {
  for (const value of values) remember(value, form > 3 ? { scope: form } : { rewrite: form });
}
/** Clone hooks preserve call identity, record labels and exact field bindings together. */
export function copyJsonCall(source: object, target: object): void {
  const data = get(source);
  if (data !== undefined) sources.set(target, data);
}
