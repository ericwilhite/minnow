/** One statement of a script, with where it sits in the original text. */
export interface ScriptStatement {
  sql: string;
  /** Offset of the statement's first character in the script, for pointing at errors. */
  from: number;
  /** Offset just past its last character, before the semicolon. */
  to: number;
}

/**
 * Splits a script at its top-level semicolons. The console runs one statement per call, as the
 * engine requires, so a script is cut here first — carefully, because a semicolon is not always
 * a boundary:
 *
 * - inside a string (`'a;b'`), a quoted identifier (`"a;b"`), or a comment (`-- ;`, `/* ; *\/`);
 * - inside a trigger body, where `BEGIN … END` holds statements of its own, each ending in one.
 *
 * `BEGIN` opens a block only when it is not the first word of a statement; first, it is the
 * transaction statement. `CASE … END` is tracked too, so the `END` that closes a CASE inside a
 * trigger body is not mistaken for the body's end. Empty statements — a trailing semicolon, two in
 * a row — are dropped.
 */
export function splitStatements(script: string): ScriptStatement[] {
  const statements: ScriptStatement[] = [];
  const blocks: Array<"begin" | "case"> = [];
  let start = 0;
  let index = 0;
  let statementHasWord = false;
  let prevToken = "";

  const push = (end: number): void => {
    const raw = script.slice(start, end);
    const leading = raw.length - raw.trimStart().length;
    const sql = raw.trim();
    if (sql.length > 0)
      statements.push({ sql, from: start + leading, to: start + leading + sql.length });
    start = end + 1;
    statementHasWord = false;
    prevToken = "";
  };

  while (index < script.length) {
    const char = script[index] ?? "";
    const next = script[index + 1] ?? "";

    if (char === "-" && next === "-") {
      const eol = script.indexOf("\n", index);
      index = eol < 0 ? script.length : eol + 1;
      continue;
    }
    if (char === "/" && next === "*") {
      let depth = 1;
      index += 2;
      while (index < script.length && depth > 0) {
        if (script[index] === "/" && script[index + 1] === "*") {
          depth += 1;
          index += 2;
        } else if (script[index] === "*" && script[index + 1] === "/") {
          depth -= 1;
          index += 2;
        } else {
          index += 1;
        }
      }
      continue;
    }
    if ((char === "E" || char === "e") && next === "'") {
      index = skipEscapedString(script, index + 1);
      statementHasWord = true;
      prevToken = "";
      continue;
    }
    if (char === "$") {
      const tagEnd = dollarQuoteTagEnd(script, index);
      if (tagEnd !== null) {
        const tag = script.slice(index, tagEnd);
        const close = script.indexOf(tag, tagEnd);
        index = close < 0 ? script.length : close + tag.length;
        statementHasWord = true;
        prevToken = "";
        continue;
      }
    }
    if (char === "'" || char === '"') {
      index = skipQuoted(script, index, char);
      statementHasWord = true;
      prevToken = "";
      continue;
    }
    if (/[A-Za-z_]/.test(char)) {
      let end = index + 1;
      while (end < script.length && /[A-Za-z0-9_$]/.test(script[end] ?? "")) end += 1;
      const word = script.slice(index, end).toUpperCase();
      const isMemberOrAlias = prevToken === "." || prevToken === "AS";
      if (!isMemberOrAlias) {
        if (word === "CASE") blocks.push("case");
        else if (word === "BEGIN" && statementHasWord) blocks.push("begin");
        else if (word === "END") blocks.pop();
      }
      statementHasWord = true;
      prevToken = word;
      index = end;
      continue;
    }
    if (char === ";" && blocks.length === 0) {
      push(index);
      index += 1;
      continue;
    }
    if (!/\s/.test(char)) {
      statementHasWord = true;
      prevToken = char;
    }
    index += 1;
  }
  push(script.length);
  return statements;
}

/** Past the closing quote, honouring the doubled-quote escape; an unterminated quote runs to the end. */
function skipQuoted(text: string, open: number, quote: string): number {
  let index = open + 1;
  while (index < text.length) {
    if (text[index] === quote) {
      if (text[index + 1] === quote) {
        index += 2;
        continue;
      }
      return index + 1;
    }
    index += 1;
  }
  return text.length;
}

/** Past the closing quote of a PostgreSQL `E'...'` string literal, honouring backslash and `''` escapes. */
function skipEscapedString(text: string, open: number): number {
  let index = open + 1;
  while (index < text.length) {
    const ch = text[index];
    if (ch === "\\") {
      index += 2;
      continue;
    }
    if (ch === "'") {
      if (text[index + 1] === "'") {
        index += 2;
        continue;
      }
      return index + 1;
    }
    index += 1;
  }
  return text.length;
}

/** End offset (exclusive) of a PostgreSQL dollar-quote delimiter (`$$` or `$tag$`), or null. */
function dollarQuoteTagEnd(text: string, start: number): number | null {
  if (text[start] !== "$") return null;
  const next = text[start + 1] ?? "";
  if (next === "$") return start + 2;
  if (!/[A-Za-z_]/.test(next)) return null;
  let index = start + 2;
  while (index < text.length && /[A-Za-z0-9_]/.test(text[index] ?? "")) index += 1;
  return text[index] === "$" ? index + 1 : null;
}

/**
 * The statement without a trailing semicolon or whitespace, so a clause can be appended to it.
 * A trailing line comment is kept and the appendix goes on its own line, where the comment
 * cannot swallow it.
 */
export function withAppendedClause(sql: string, clause: string): string {
  const trimmed = sql.replace(/[\s;]+$/u, "");
  return `${trimmed}\n${clause}`;
}
