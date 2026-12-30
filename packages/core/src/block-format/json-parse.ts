/**
 * `JSON.parse` that is correct on engines with V8's escaped-key bug.
 *
 * V8 (Chrome 151–155 and Node 24 at least) can return the wrong name for an object key whose
 * JSON text holds an escape: after one object with keys `{"a", "\\"}` has been parsed,
 * `JSON.parse('{"a":1,"\\"":2}')` names the second key `\` instead of `"`. The parser reuses the
 * hidden-class transition an earlier object left and compares the escaped key against it without
 * decoding the escape. In a fuzz of objects with escaped keys about one parse in a hundred came
 * back renamed. Values are never affected, and every wrong key seen contains a backslash, the
 * character the misread comparison matched.
 *
 * So the native result is kept whenever it cannot be wrong: the text has no escape in any key, or
 * no key in the result contains a backslash. Otherwise `parseWithPlainKeys` parses it again.
 * Valid JSON only: the native parse runs first and reports any error.
 */
export function parseJson(text: string): unknown {
  const value: unknown = JSON.parse(text);
  if (!text.includes("\\") || !hasEscapedKey(text) || !hasBackslashKey(value)) return value;
  return parseWithPlainKeys(text);
}

const BACKSLASH = 0x5c;
const QUOTE = 0x22;

/** Whether some object key's JSON text in valid `text` holds an escape. */
function hasEscapedKey(text: string): boolean {
  let at = text.indexOf("\\");
  while (at !== -1) {
    // A backslash only occurs inside a string: walk to that string's closing quote.
    let index = at;
    for (;;) {
      const code = text.charCodeAt(index);
      if (code === BACKSLASH) index += 2;
      else if (code === QUOTE) break;
      else index += 1;
    }
    // A key's closing quote is followed by a colon, with only whitespace between.
    let next = index + 1;
    for (;;) {
      const code = text.charCodeAt(next);
      if (code !== 0x20 && code !== 0x0a && code !== 0x0d && code !== 0x09) break;
      next += 1;
    }
    if (text.charCodeAt(next) === 0x3a) return true;
    at = text.indexOf("\\", index + 1);
  }
  return false;
}

/** Whether some object key anywhere in a parsed value contains a backslash. */
function hasBackslashKey(root: unknown): boolean {
  const pending: unknown[] = [root];
  while (pending.length > 0) {
    const value = pending.pop();
    if (typeof value !== "object" || value === null) continue;
    if (Array.isArray(value)) {
      for (const entry of value)
        if (typeof entry === "object" && entry !== null) pending.push(entry);
      continue;
    }
    const record = value as Record<string, unknown>;
    for (const key of Object.keys(record)) {
      if (key.includes("\\")) return true;
      const entry = record[key];
      if (typeof entry === "object" && entry !== null) pending.push(entry);
    }
  }
  return false;
}

/**
 * `JSON.parse` of valid `text` without an escape in any key: each key is parsed as `k` and a
 * number, one per name, and takes its name back afterwards. A key is decoded as a string value,
 * which V8 never misreads. The semantics are JSON.parse's own: the stand-ins keep the last of two
 * equal keys in the first one's position, and `Object.fromEntries` defines own `__proto__` keys
 * and puts integer keys first.
 */
export function parseWithPlainKeys(text: string): unknown {
  const names: string[] = [];
  const standIns = new Map<string, string>();
  let plain = "";
  let copied = 0;
  let open = -1;
  // Every quote outside an escape opens or closes a string, and only a key has a colon after it.
  for (const { 0: token, 1: colon, index } of text.matchAll(/\\.|"\s*(:?)/gu)) {
    if (token.startsWith("\\")) continue;
    if (open === -1) {
      open = index;
      continue;
    }
    if (colon === ":") {
      const name = JSON.parse(text.slice(open, index + 1)) as string;
      let standIn = standIns.get(name);
      if (standIn === undefined) {
        standIn = `"k${String(names.length)}"`;
        standIns.set(name, standIn);
        names.push(name);
      }
      plain += text.slice(copied, open) + standIn;
      copied = index + 1;
    }
    open = -1;
  }
  const root: Record<string, unknown> = { value: JSON.parse(plain + text.slice(copied)) };
  // Iterative: a document may nest deeper than the call stack.
  const pending = [root];
  for (let holder = pending.pop(); holder !== undefined; holder = pending.pop())
    for (const key of Object.keys(holder)) {
      let value = holder[key];
      if (typeof value !== "object" || value === null) continue;
      if (!Array.isArray(value))
        holder[key] = value = Object.fromEntries(
          Object.entries(value).map(([standIn, member]) => [
            names[Number(standIn.slice(1))] ?? "",
            member as unknown,
          ]),
        );
      pending.push(value as Record<string, unknown>);
    }
  return root.value;
}
