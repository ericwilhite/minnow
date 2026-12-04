/**
 * Names the engine makes are made in one place, `minted-names.ts`, and under next/ no SQL text
 * can spell them (#109 r2 ruling): no other source file in the shared front end or next/ writes an
 * engine name's spelling, or a NUL, itself.
 */
import { readdirSync, readFileSync, statSync } from "node:fs";
import { join, relative } from "node:path";
import { describe, expect, it } from "vitest";
import { displayNames, isMinted, mint, qualifiedOutput } from "../../engine/minted-names.js";
import { compileQuery, compileWithDeclaredTypes } from "../../engine/query.js";

const SRC = join(import.meta.dirname, "..", "..");

function sources(dir: string): string[] {
  return readdirSync(dir).flatMap((entry) => {
    const path = join(dir, entry);
    if (statSync(path).isDirectory()) return entry === "testing" ? [] : sources(path);
    return path.endsWith(".ts") && !path.endsWith(".test.ts") && !path.endsWith(".d.ts")
      ? [path]
      : [];
  });
}

/** The old spellings of engine-made names, as a string or template literal opens them. */
const OLD_SPELLINGS =
  /["'`](?:\((?:dual|distinct|ordered|bound view|merge source|locator|mark|bm25|exists row|subquery catalog|full row|series stop|series step)\)|\((?:window|order|recursive|derived|union|group|argument|aggregate|old|passthrough|returning parameter|full marker|full column|full result|json table|window column|window visible|order visible) ?\$\{|\((?:window|order) \d+\)|__catalog_cte|__view_source|corr_\$\{|\$\{\w+\}_\$\{String\()/u;

/**
 * NUL in these sources that is not a name: cache keys joined with NUL, the parameterizer's token
 * placeholder, the tokenizer's refusal, and the domain-default value marker (a value, not a name).
 */
const NUL_ALLOWED = ['parts.join("\\u0000")', 'text: "\\u0000quoted"', '"\\u0000minnow-domain:"'];

describe("engine-made names", () => {
  const front = [
    join(SRC, "engine", "query.ts"),
    join(SRC, "engine", "optimizer.ts"),
    join(SRC, "engine", "row-locking.ts"),
    ...sources(join(SRC, "next", "lower")),
  ];
  const files = [...front, ...sources(join(SRC, "next")).filter((f) => !front.includes(f))];
  const lines = (list: readonly string[], bad: (line: string) => boolean) =>
    list.flatMap((file) =>
      readFileSync(file, "utf8")
        .split("\n")
        .flatMap((line, index) =>
          bad(line) ? [`${relative(SRC, file)}:${String(index + 1)}: ${line.trim()}`] : [],
        ),
    );

  it("are spelled only in minted-names.ts", () => {
    // A block's `sql` text label (\`#queryExpression("(merge source)")\`) describes; it names nothing.
    const label = /(#queryExpression|#selectBlock|#setTerm|#unionMember|\bsql:)\s*\(?\s*"\(/u;
    expect(lines(files, (line) => OLD_SPELLINGS.test(line) && !label.test(line))).toEqual([]);
  });

  it("are never joined from parts with an underscore outside PostgreSQL's own default names", () => {
    // #109 r4 sweep: a template that joins a name and a suffix (`${base}_${n}`, `corr_${n}`)
    // made a name SQL text could spell. The only joins left are names PostgreSQL itself makes
    // in the user's namespace (constraint, key and sequence names, the RI trigger sort name),
    // the FK support index (#111 mints it), and benchmark data.
    // Each template is matched whole against the exact list: a suffix such as `_key` or a second
    // template on the line must not let another join through (#109 r4 gate). It reads each line
    // on its own, so it does not see a join written with `+`, `.join` or another separator, a
    // template split over lines, one nested in another template's `${}`, or one after a stray
    // backtick on its line (in a string, regex or comment); and an allowed template's text passes
    // wherever it appears (#109 r5 gate). The guard for F7 is the NUL unit test below; this check
    // is a tripwire for the plain form.
    const joined = /(?:\$\{[^}]+\}_|_\$\{)/u;
    const postgres = new Set([
      '`${table}_${names.join("_")}_fkey`',
      '`${table}_${names.join("_")}_key`',
      "`${table}_check_${String(checks.length + 1)}`",
      "`${table}_${name}_check`",
      "`${table}_${name}_fkey`",
      "`${table}_${name}_key`",
      "`${input.name}_pkey`",
      "`${clip(table, a)}_${clip(column, b)}_${suffix}`",
      '`RI_ConstraintTrigger_${kind.startsWith("child") ? "c" : "a"}_${String(id).padStart(16, "0")}`',
      "`${input.name}_${input_.name}_fkey_idx`",
      "`d${String(k)}_${String(v)}`",
    ]);
    expect(
      lines(files, (line) =>
        (line.match(/`[^`]*(?:`|$)/gu) ?? []).some(
          (template) => joined.test(template) && !postgres.has(template),
        ),
      ),
    ).toEqual([]);
  });

  it("are made by mint alone: no NUL-prefixed literal in the front end", () => {
    const prefixed = /["'`](?:\\u0000|\\0|\\x00)/u;
    expect(
      lines(front, (line) => prefixed.test(line) && !NUL_ALLOWED.some((a) => line.includes(a))),
    ).toEqual([]);
  });

  it("are never told apart by a block's SQL label", () => {
    expect(lines(files, (line) => /(?<!typeof \S+)\.sql\s*[!=]==?\s*["'`]/u.test(line))).toEqual(
      [],
    );
  });

  it("cannot be spelled in next/'s SQL, and keep the 0.x spellings", () => {
    const native = compileWithDeclaredTypes(() => mint("window column", 0));
    expect(native).toContain("\u0000");
    expect(isMinted(native)).toBe(true);
    expect(mint("window column", 0)).toBe("(window column 0)");
    expect(mint("dual")).toBe("(dual)");
    expect(displayNames(`column "${native}" does not exist`)).toBe(
      'column "(window column 0)" does not exist',
    );
    expect(() => compileWithDeclaredTypes(() => compileQuery(`SELECT 1 AS "${native}"`))).toThrow(
      "Unsupported SQL character: U+0000",
    );
    expect(compileQuery(`SELECT 1 AS "a\u0000b"`).select[0]?.alias).toBe("a\u0000b");
  });

  it("number a repeated output so SQL cannot spell it, and keep 0.x's c_2", () => {
    // #109 r4 gate: the property draws only c_2 and c_3, so `c2` or `c-2` would pass it.
    const aliases = (sql: string) => compileQuery(sql).select.map((item) => item.alias);
    const sql = "SELECT 1 AS c, 2 AS c, 3 AS c";
    const native = compileWithDeclaredTypes(() => aliases(sql));
    expect(native[0]).toBe("c");
    expect(new Set(native).size).toBe(3);
    for (const alias of native.slice(1)) expect(alias).toContain("\u0000");
    expect(aliases(sql)).toEqual(["c", "c_2", "c_3"]);
    // A wildcard key never takes a numbered twin's form, whatever the alias (`FROM t "2", t y`).
    expect(compileWithDeclaredTypes(() => qualifiedOutput("2", "c"))).not.toBe(native[1]);
  });
});
