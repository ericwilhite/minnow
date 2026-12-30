/** One statement of a script, with where it sits in the original text. */
export interface ScriptStatement {
  sql: string;
  /** Offset of the statement's first character in the script, for pointing at errors. */
  from: number;
  /** Offset just past its last character, before the semicolon. */
  to: number;
}

type SqlToken =
  | { readonly kind: "word"; readonly upper: string; readonly start: number; readonly end: number }
  | { readonly kind: "punct"; readonly text: string; readonly start: number; readonly end: number }
  | {
      readonly kind: "literal" | "quoted" | "number" | "param";
      readonly start: number;
      readonly end: number;
    };

type TopLevelToken =
  SqlToken | { readonly kind: "group"; readonly start: number; readonly end: number };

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
 * Shared lexical scanner: skips whitespace and line/nested-block comments, then returns the next
 * SQL token (word, quoted identifier, string/dollar-quoted literal, number, positional parameter,
 * or punctuation character).
 */
function nextSqlToken(text: string, startIndex: number): SqlToken | null {
  let index = startIndex;
  while (index < text.length) {
    const char = text[index] ?? "";
    const next = text[index + 1] ?? "";

    if (/\s/.test(char)) {
      index += 1;
      continue;
    }
    if (char === "-" && next === "-") {
      const eol = text.indexOf("\n", index);
      index = eol < 0 ? text.length : eol + 1;
      continue;
    }
    if (char === "/" && next === "*") {
      let depth = 1;
      index += 2;
      while (index < text.length && depth > 0) {
        if (text[index] === "/" && text[index + 1] === "*") {
          depth += 1;
          index += 2;
        } else if (text[index] === "*" && text[index + 1] === "/") {
          depth -= 1;
          index += 2;
        } else {
          index += 1;
        }
      }
      continue;
    }
    if ((char === "E" || char === "e") && next === "'") {
      return { kind: "literal", start: index, end: skipEscapedString(text, index + 1) };
    }
    if (char === "$") {
      const tagEnd = dollarQuoteTagEnd(text, index);
      if (tagEnd !== null) {
        const tag = text.slice(index, tagEnd);
        const close = text.indexOf(tag, tagEnd);
        return { kind: "literal", start: index, end: close < 0 ? text.length : close + tag.length };
      }
      if (/[0-9]/.test(next)) {
        let end = index + 2;
        while (end < text.length && /[0-9]/.test(text[end] ?? "")) end += 1;
        return { kind: "param", start: index, end };
      }
    }
    if (char === "'") {
      return { kind: "literal", start: index, end: skipQuoted(text, index, "'") };
    }
    if (char === '"') {
      return { kind: "quoted", start: index, end: skipQuoted(text, index, '"') };
    }
    if (/[0-9]/.test(char)) {
      let end = index + 1;
      while (end < text.length && /[0-9]/.test(text[end] ?? "")) end += 1;
      return { kind: "number", start: index, end };
    }
    if (/[A-Za-z_]/.test(char)) {
      let end = index + 1;
      while (end < text.length && /[A-Za-z0-9_$]/.test(text[end] ?? "")) end += 1;
      return { kind: "word", upper: text.slice(index, end).toUpperCase(), start: index, end };
    }
    return { kind: "punct", text: char, start: index, end: index + 1 };
  }
  return null;
}

/**
 * Splits a script at its top-level semicolons. The console runs one statement per call, as the
 * engine requires, so a script is cut here first — carefully, because a semicolon is not always
 * a boundary:
 *
 * - inside a string (`'a;b'`), a quoted identifier (`"a;b"`), or a comment (`-- ;`, `/* ; *\/`);
 * - inside a trigger body, where `BEGIN … END` holds statements of its own, each ending in one.
 *
 * `BEGIN` opens a block only inside a `CREATE` statement (a trigger body). First in a statement it
 * is the transaction statement, and anywhere else a column of that name. `CASE … END` is tracked too, so the `END` that closes a CASE inside a
 * trigger body is not mistaken for the body's end. Empty statements — a trailing semicolon, two in
 * a row — are dropped.
 */
export function splitStatements(script: string): ScriptStatement[] {
  const statements: ScriptStatement[] = [];
  const blocks: Array<"begin" | "case"> = [];
  let start = 0;
  let index = 0;
  let statementHasWord = false;
  let firstWord = "";
  let prevToken = "";

  const push = (end: number): void => {
    if (statementHasWord) {
      const raw = script.slice(start, end);
      const leading = raw.length - raw.trimStart().length;
      const sql = raw.trim();
      if (sql.length > 0) {
        statements.push({ sql, from: start + leading, to: start + leading + sql.length });
      }
    }
    start = end + 1;
    statementHasWord = false;
    firstWord = "";
    prevToken = "";
  };

  for (;;) {
    const token = nextSqlToken(script, index);
    if (token === null) break;
    index = token.end;

    if (token.kind === "punct" && token.text === ";" && blocks.length === 0) {
      push(token.start);
      continue;
    }

    if (token.kind === "word") {
      const isMemberOrAlias = prevToken === "." || prevToken === "AS";
      if (!isMemberOrAlias) {
        if (token.upper === "CASE") blocks.push("case");
        else if (token.upper === "BEGIN" && firstWord === "CREATE") blocks.push("begin");
        else if (token.upper === "END") blocks.pop();
      }
      if (!statementHasWord) firstWord = token.upper;
      statementHasWord = true;
      prevToken = token.upper;
    } else if (token.kind === "punct") {
      statementHasWord = true;
      prevToken = token.text;
    } else {
      statementHasWord = true;
      prevToken = "";
    }
  }
  push(script.length);
  return statements;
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

/** Scans top-level SQL tokens, collapsing parenthesized sub-expressions into single `group` tokens. */
function topLevelTokens(sql: string): TopLevelToken[] {
  const tokens: TopLevelToken[] = [];
  let index = 0;
  let depth = 0;
  let groupStart = -1;

  for (;;) {
    const token = nextSqlToken(sql, index);
    if (token === null) break;
    index = token.end;

    if (token.kind === "punct" && token.text === "(") {
      if (depth === 0) groupStart = token.start;
      depth += 1;
      continue;
    }
    if (token.kind === "punct" && token.text === ")") {
      if (depth > 0) {
        depth -= 1;
        if (depth === 0) {
          tokens.push({ kind: "group", start: groupStart, end: token.end });
          groupStart = -1;
        }
      }
      continue;
    }
    if (depth === 0) {
      tokens.push(token);
    }
  }
  return tokens;
}

/** Keywords that expect an identifier, expression, or sub-clause rather than ending a clause. */
const NON_CLAUSE_PREDECESSORS = new Set([
  "SELECT",
  "DISTINCT",
  "FROM",
  "JOIN",
  "INNER",
  "LEFT",
  "RIGHT",
  "FULL",
  "CROSS",
  "NATURAL",
  "OUTER",
  "LATERAL",
  "ON",
  "USING",
  "WHERE",
  "GROUP",
  "HAVING",
  "ORDER",
  "BY",
  "AS",
  "AND",
  "OR",
  "NOT",
  "IS",
  "IN",
  "BETWEEN",
  "LIKE",
  "ILIKE",
  "SIMILAR",
  "TO",
  "CASE",
  "WHEN",
  "THEN",
  "ELSE",
  "CAST",
  "SET",
  "VALUES",
  "INTO",
  "TABLE",
  "VIEW",
  "INDEX",
  "WITH",
  "UNION",
  "INTERSECT",
  "EXCEPT",
  "OVER",
  "PARTITION",
  "FILTER",
  "WITHIN",
  "WINDOW",
  "RECURSIVE",
  "RETURNING",
  "UPDATE",
  "DELETE",
  "INSERT",
  "MERGE",
  "OF",
  "ANY",
  "SOME",
  "EXISTS",
  "COLLATE",
  "AT",
  "ESCAPE",
  "OVERLAPS",
  "SYMMETRIC",
  "ASYMMETRIC",
]);

/** Tokens that cannot appear inside an unparenthesized trailing LIMIT / OFFSET / FETCH count expression. */
const CLAUSE_STOP_WORDS = new Set([
  "SELECT",
  "FROM",
  "WHERE",
  "GROUP",
  "HAVING",
  "ORDER",
  "BY",
  "UNION",
  "INTERSECT",
  "EXCEPT",
  "LIMIT",
  "OFFSET",
  "FETCH",
  "FOR",
  "VALUES",
  "INTO",
  "RETURNING",
  "JOIN",
  "INNER",
  "LEFT",
  "RIGHT",
  "FULL",
  "CROSS",
  "NATURAL",
  "ON",
  "USING",
  "SET",
  "AS",
  "ASC",
  "DESC",
  "NULLS",
  "WINDOW",
  "WITH",
  "UPDATE",
  "DELETE",
  "INSERT",
  "MERGE",
  "AND",
  "OR",
]);

function isWord(token: TopLevelToken | undefined, upper: string): boolean {
  return token?.kind === "word" && token.upper === upper;
}

function isPunct(token: TopLevelToken | undefined, text: string): boolean {
  return token?.kind === "punct" && token.text === text;
}

function isIdent(token: TopLevelToken | undefined): boolean {
  return token !== undefined && (token.kind === "word" || token.kind === "quoted");
}

function canPrecedeClause(prev: TopLevelToken | undefined): boolean {
  if (prev === undefined) return false;
  // A closing bracket ends an operand (`ARRAY[1, 2]`, `tags[1]`); other punctuation expects one.
  if (prev.kind === "punct") return prev.text === "]";
  if (prev.kind === "word") return !NON_CLAUSE_PREDECESSORS.has(prev.upper);
  return true;
}

/**
 * Whether the keyword at `index` starts a clause whatever word precedes it: a count follows it
 * directly, which no identifier of that name allows. Many words that usually expect an operand
 * (`AT`, `VIEW`, `FILTER`) are also valid column names: `ORDER BY at LIMIT 5`.
 */
function hasDirectCount(tokens: readonly TopLevelToken[], index: number): boolean {
  const count = tokens[index + 1];
  if (count?.kind !== "number" && count?.kind !== "param") return false;
  const prev = tokens[index - 1];
  return prev !== undefined && prev.kind !== "punct";
}

function isClauseBoundaryInExpr(token: TopLevelToken): boolean {
  if (token.kind === "punct") return token.text === "," || token.text === ";";
  return token.kind === "word" && CLAUSE_STOP_WORDS.has(token.upper);
}

function matchTrailingOfTables(tokens: readonly TopLevelToken[], end: number): number | null {
  let p = end;
  for (;;) {
    if (!isIdent(tokens[p - 1])) return null;
    p -= 1;
    if (p >= 2 && isPunct(tokens[p - 1], ".") && isIdent(tokens[p - 2])) {
      p -= 2;
    }
    if (p >= 1 && isPunct(tokens[p - 1], ",")) {
      p -= 1;
      continue;
    }
    if (p >= 1 && isWord(tokens[p - 1], "OF")) {
      return p - 1;
    }
    return null;
  }
}

function matchTrailingForClause(tokens: readonly TopLevelToken[], end: number): number | null {
  let p = end;
  if (p >= 1 && isWord(tokens[p - 1], "NOWAIT")) {
    p -= 1;
  } else if (p >= 2 && isWord(tokens[p - 2], "SKIP") && isWord(tokens[p - 1], "LOCKED")) {
    p -= 2;
  }
  const ofStart = matchTrailingOfTables(tokens, p);
  if (ofStart !== null) p = ofStart;

  let forIdx: number | null = null;
  if (
    p >= 4 &&
    isWord(tokens[p - 4], "FOR") &&
    isWord(tokens[p - 3], "NO") &&
    isWord(tokens[p - 2], "KEY") &&
    isWord(tokens[p - 1], "UPDATE")
  ) {
    forIdx = p - 4;
  } else if (
    p >= 3 &&
    isWord(tokens[p - 3], "FOR") &&
    isWord(tokens[p - 2], "KEY") &&
    isWord(tokens[p - 1], "SHARE")
  ) {
    forIdx = p - 3;
  } else if (
    p >= 2 &&
    isWord(tokens[p - 2], "FOR") &&
    (isWord(tokens[p - 1], "UPDATE") || isWord(tokens[p - 1], "SHARE"))
  ) {
    forIdx = p - 2;
  }
  if (forIdx === null) return null;
  // `FOR UPDATE` at the end is only ever the locking clause, unless `for` names a column
  // (`t.for`, `AS for`): any other word before it ends the clause before it.
  const prev = tokens[forIdx - 1];
  if (prev?.kind === "word" ? prev.upper === "AS" : !canPrecedeClause(prev)) return null;
  return forIdx;
}

function matchTrailingFetchClause(tokens: readonly TopLevelToken[], end: number): number | null {
  let p = end;
  if (p >= 1 && isWord(tokens[p - 1], "ONLY")) {
    p -= 1;
  } else if (p >= 2 && isWord(tokens[p - 2], "WITH") && isWord(tokens[p - 1], "TIES")) {
    p -= 2;
  } else {
    return null;
  }
  if (p < 1 || (!isWord(tokens[p - 1], "ROW") && !isWord(tokens[p - 1], "ROWS"))) {
    return null;
  }
  p -= 1;
  for (let i = p - 1; i >= 1; i -= 1) {
    const token = tokens[i];
    if (token === undefined) break;
    if (
      (isWord(token, "FIRST") || isWord(token, "NEXT")) &&
      isWord(tokens[i - 1], "FETCH") &&
      (canPrecedeClause(tokens[i - 2]) || tokens[i - 2]?.kind === "word")
    ) {
      return i - 1;
    }
    if (isClauseBoundaryInExpr(token)) return null;
  }
  return null;
}

function matchTrailingKeywordExprClause(
  tokens: readonly TopLevelToken[],
  end: number,
  keyword: "LIMIT" | "OFFSET",
  allowAll: boolean,
): number | null {
  let p = end;
  if (
    keyword === "OFFSET" &&
    p >= 1 &&
    (isWord(tokens[p - 1], "ROW") || isWord(tokens[p - 1], "ROWS"))
  ) {
    p -= 1;
  }
  if (p < 2) return null;
  const lastExpr = tokens[p - 1];
  if (lastExpr === undefined) return null;
  if (
    allowAll &&
    isWord(lastExpr, "ALL") &&
    isWord(tokens[p - 2], keyword) &&
    (canPrecedeClause(tokens[p - 3]) || tokens[p - 3]?.kind === "word")
  ) {
    return p - 2;
  }
  if (isClauseBoundaryInExpr(lastExpr)) return null;
  for (let i = p - 2; i >= 1; i -= 1) {
    const token = tokens[i];
    if (token === undefined) break;
    if (isWord(token, keyword)) {
      return canPrecedeClause(tokens[i - 1]) || hasDirectCount(tokens, i) ? i : null;
    }
    if (isClauseBoundaryInExpr(token)) return null;
  }
  return null;
}

interface TrailingClauses {
  readonly hasLimit: boolean;
  /** Earliest character offset of a trailing top-level OFFSET or FOR locking clause. */
  readonly insertBefore: number | null;
}

function parseTrailingClauses(trimmedSql: string): TrailingClauses {
  const tokens = topLevelTokens(trimmedSql);
  let end = tokens.length;
  let hasLimit = false;
  let insertBefore: number | null = null;

  while (end > 0) {
    const forIdx = matchTrailingForClause(tokens, end);
    if (forIdx === null) break;
    insertBefore = tokens[forIdx]?.start ?? insertBefore;
    end = forIdx;
  }

  while (end > 0) {
    const fetchIdx = matchTrailingFetchClause(tokens, end);
    if (fetchIdx !== null) {
      hasLimit = true;
      end = fetchIdx;
      continue;
    }
    const limitIdx = matchTrailingKeywordExprClause(tokens, end, "LIMIT", true);
    if (limitIdx !== null) {
      hasLimit = true;
      end = limitIdx;
      continue;
    }
    const offsetIdx = matchTrailingKeywordExprClause(tokens, end, "OFFSET", false);
    if (offsetIdx !== null) {
      insertBefore = tokens[offsetIdx]?.start ?? insertBefore;
      end = offsetIdx;
      continue;
    }
    break;
  }

  return { hasLimit, insertBefore };
}

/** True when a query already bounds its outermost result with a top-level `LIMIT` or `FETCH`. */
export function hasTopLevelLimit(sql: string): boolean {
  const trimmed = sql.replace(/[\s;]+$/u, "");
  return parseTrailingClauses(trimmed).hasLimit;
}

/**
 * Adds a row cap (`LIMIT N`) in a syntactically valid position for PostgreSQL/Minnow queries:
 * before any trailing top-level `OFFSET` or row-locking `FOR UPDATE`/`FOR SHARE`/`FOR KEY SHARE`/
 * `FOR NO KEY UPDATE` clause, or appended on its own line otherwise.
 */
export function withRowLimit(sql: string, limit: number): string {
  const trimmed = sql.replace(/[\s;]+$/u, "");
  const { insertBefore } = parseTrailingClauses(trimmed);
  if (insertBefore !== null) {
    return `${trimmed.slice(0, insertBefore)}LIMIT ${String(limit)} ${trimmed.slice(insertBefore)}`;
  }
  return withAppendedClause(trimmed, `LIMIT ${String(limit)}`);
}
