/**
 * A LIKE or SIMILAR TO pattern written with escape character `escape`, rewritten to use a backslash
 * (PostgreSQL's do_like_escape). An empty escape turns escaping off. Null when `escape` has more
 * than one character, which PostgreSQL refuses with 22025.
 */
export function likeEscape(pattern: string, escape: string): string | null {
  const [mark, ...more] = escape;
  if (more.length > 0) return null;
  if (mark === "\\") return pattern;
  let out = "";
  let escaped = false;
  for (const character of pattern) {
    if (character === mark && !escaped) {
      out += "\\";
      escaped = true;
    } else {
      out += character === "\\" && !escaped ? "\\\\" : character;
      escaped = false;
    }
  }
  return out;
}
