/** Exact SQL identifier boundaries for typed lowering, outside the published plan DTO. */
interface IdentifierSource {
  readonly parts: readonly string[];
  readonly quoted: readonly boolean[];
}
/**
 * Quoted references' exact parts, or `ONE_NAME` for a dotted name the engine built as one name, such
 * as an output labelled `"t.b"` (next/): one map, so a plan clone copies both with one lookup per
 * node. An unmarked dotted reference, the parser's `t.b`, is two names, so it costs no write.
 * `ONE_NAME` is an entry of the same shape, never returned: a boolean among the objects made V8
 * deoptimize every fresh closure `identifierSource` is inlined into, such as the front end's visitor
 * for each query.
 */
const ONE_NAME: IdentifierSource = { parts: [], quoted: [] };
const sources = new WeakMap<object, IdentifierSource>();
export function rememberIdentifierSource(
  value: object,
  parts: readonly string[],
  quoted: readonly boolean[],
): void {
  sources.set(value, { parts, quoted });
}
export function identifierSource(value: object): IdentifierSource | undefined {
  const source = sources.get(value);
  return source === ONE_NAME ? undefined : source;
}
/** A reference the engine built to a name that holds a dot, such as a label `"t.b"` (next/). */
export function rememberOneName(value: object): void {
  sources.set(value, ONE_NAME);
}
/**
 * Whether a column reference was written as two or more names (next/): `t.b` or `"t"."b"` is,
 * `"t.b"` is one name, and so is a name the engine marked with `rememberOneName`.
 */
export function writtenQualified(expression: { readonly reference: string }): boolean {
  if (!expression.reference.includes(".")) return false;
  const source = sources.get(expression);
  return source === undefined || source.parts.length > 1;
}
export function copyIdentifierSource(source: object, target: object): void {
  const value = sources.get(source);
  if (value !== undefined) sources.set(target, value);
}
