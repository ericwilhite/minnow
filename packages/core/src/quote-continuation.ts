/**
 * Where the quote that continues a string constant ending just before `index` is, or -1. Two
 * constants separated only by whitespace with at least one newline are one (scan.l
 * `quotecontinue`: `{whitespace_with_newline}{quote}`): spaces, tabs, vertical tabs, form feeds,
 * newlines and `--` comments, a comment ended by a newline.
 */
export function quoteContinuation(sql: string, index: number): number {
  let newline = false;
  for (;;) {
    const code = sql.charCodeAt(index);
    if (code === 10 || code === 13) {
      newline = true;
      index += 1;
    } else if (code === 32 || code === 9 || code === 11 || code === 12) index += 1;
    else if (code === 45 && sql.charCodeAt(index + 1) === 45) {
      // A comment runs to the end of its line, and only a newline may end it here.
      index += 2;
      while (index < sql.length && sql.charCodeAt(index) !== 10 && sql.charCodeAt(index) !== 13)
        index += 1;
      if (index >= sql.length) return -1;
    } else return newline && code === 39 ? index : -1;
  }
}
