/** Exact SQL identifier boundaries for typed lowering, outside the published plan DTO. */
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
export function copyIdentifierSource(source: object, target: object): void {
  const value = sources.get(source);
  if (value !== undefined) sources.set(target, value);
}
