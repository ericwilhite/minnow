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
}
/**
 * The PostgreSQL form the front end rewrote a node from, for next/'s lowering (numbers, not
 * names: they ship in the 0.x bundle, whose size is capped; next/lower/expressions.ts names them):
 * - 1, truth: the boolean of IS [NOT] TRUE|FALSE (written as IS [NOT] DISTINCT FROM it);
 * - 2, array: the list of `= ANY` / `<> ALL` over an ARRAY constructor (written as IN / NOT IN);
 * - 3, negated: a condition the negation pass replaced by its complement (`NOT (x = y)` as
 *   `x <> y`; engine/optimizer.ts `negated`), and its left operand;
 * - 4, groupingMin: synthetic `MIN(...)` wrapper emitted by `expandGroupingSets`;
 * - 5, groupingNullif: synthetic `NULLIF(e, e)` placeholder emitted by `expandGroupingSets`;
 * - 6, coalescedOr: IN list coalesced from same-column OR equalities (`coalesceOrEqualityLists`);
 * - 7, guardedPredicate: synthetic `CASE WHEN guard THEN pred ELSE FALSE END` (`guardPredicatesWith`);
 * - 8, coalescedOrMixed: like 6, with mixed `col = val` / `val = col` operand orientation.
 * A side table, never a property: the AST's own keys (its query identity, 0.x's plans) stay
 * unchanged.
 */
export type RewriteForm = 1 | 2 | 3 | 4 | 5 | 6 | 7 | 8;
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
/** `value` was a call and is now the field `ordinal` of `qualifier`, which holds what it gave. */
export function replaceJsonCallByField(value: object, qualifier: string, ordinal: number): void {
  present = true;
  sources.set(value, { field: { qualifier, ordinal } });
}
export function rewriteSource(value: object): RewriteForm | undefined {
  return get(value)?.rewrite;
}
export function rememberRewrite(form: RewriteForm, ...values: object[]): void {
  for (const value of values) remember(value, { rewrite: form });
}
/** Clone hooks preserve call identity, record labels and exact field bindings together. */
export function copyJsonCall(source: object, target: object): void {
  const data = get(source);
  if (data !== undefined) sources.set(target, data);
}
