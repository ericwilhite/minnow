/** The parts of a name as it was written, beside the plan node. */
interface IdentifierSource {
  readonly parts: readonly string[];
  readonly quoted: readonly boolean[];
}
const sources = new WeakMap<object, IdentifierSource>();

/**
 * A FROM entry's name as the front end keeps it. A reference is `entry.column` and is read at its
 * first dot, so a dot in the entry's own name is another character: messages and EXPLAIN show it
 * as it looks. A column's name keeps its dots.
 */
export function entryName(name: string): string {
  return name.includes(".") ? name.replaceAll(".", "\u2024") : name;
}
export function rememberIdentifierSource(
  value: object,
  parts: readonly string[],
  quoted: readonly boolean[],
): void {
  sources.set(value, { parts, quoted });
}
export function identifierSource(value: object): IdentifierSource | undefined {
  return sources.get(value);
}
/**
 * A column reference as its entry and its column, or as its column alone. One the engine wrote
 * itself has no recorded parts, and is `entry.column`: an entry's name holds no dot.
 */
export function referenceParts(column: { readonly reference: string }): readonly string[] {
  const source = sources.get(column);
  if (source !== undefined) return source.parts;
  const { reference } = column,
    dot = reference.indexOf(".");
  return dot === -1 ? [reference] : [reference.slice(0, dot), reference.slice(dot + 1)];
}
/** Whether a column reference is the bare name of the FROM entry `alias`, which reads as its row. */
export function namesEntry(column: { readonly reference: string }, alias: string): boolean {
  const parts = referenceParts(column);
  return parts.length === 1 && entryName(parts[0] ?? "") === alias;
}
export function copyIdentifierSource(source: object, target: object): void {
  const value = sources.get(source);
  if (value !== undefined) sources.set(target, value);
}
