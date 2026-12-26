/**
 * Law (PostgreSQL 18, sql-syntax-lexical 4.1.2.2 "String Constants with C-Style Escapes" and
 * 4.1.2.3 "String Constants with Unicode Escapes"; scan.l, parser.c str_udeescape): in `E'…'`,
 * octal and hex escapes make bytes (octal keeps the low 8 bits) and the literal's bytes must be
 * UTF-8 with no zero byte (22021); `\uXXXX` and `\UXXXXXXXX` make code points, a UTF-16 surrogate
 * pair making one; a code point of 0, past U+10FFFF or an unpaired surrogate is 42601, and a short
 * `\u`/`\U` is 22025. In `U&'…'` [UESCAPE 'c'], `cXXXX` and `c+XXXXXX` make code points with the
 * same rules, every error 42601. A parameter holding a zero byte is 22021 whatever its type.
 * NUL_STRING_ESCAPE_ACCEPTED, ESCAPE_STRING_BYTES_AS_CODE_POINTS (`E'\303\251'` was `Ã©`),
 * ESCAPE_STRING_LONG_UNICODE_UNSUPPORTED and ESCAPE_STRING_BAD_UNICODE_ACCEPTED.
 *
 * Each history builds one literal from drawn pieces (plain text, simple escapes, byte escapes
 * forming valid or invalid UTF-8 or a zero byte, Unicode escapes, pairs, lone surrogates, bad code
 * points, short escapes) and uses it in one context: a SELECT, an INSERT, a literal or expression
 * DEFAULT, a CHECK, a generated column or a view body. A literal may be split into quoted parts
 * (scan.l `quotecontinue`, ADJACENT_LITERAL_CONTINUATION): parts joined by whitespace holding a
 * newline are one constant, read in the first part's state, also through a byte run or a U&
 * escape; without a newline, or across a block comment, they are two constants and a syntax
 * error. A plain '…' literal takes these splits too. The last four are stored as written and
 * parsed again when used. Or it binds a parameter that may hold a zero byte. Each statement is
 * compared with PGlite: the rows, or the SQLSTATE (and the message for 22021, which names the
 * offending bytes).
 */
import { PGlite } from "@electric-sql/pglite";
import fc from "fast-check";
import { expect, it } from "vitest";
import { createReach, NEXT_ESCAPE_STRING_REACH } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import { publicOwner } from "./public-owner.test.fixture.js";

type Reached = (typeof NEXT_ESCAPE_STRING_REACH)[number];

/** A piece of a literal: its spelling, the state it credits, and the error it makes, if any. */
interface Piece {
  readonly sql: string;
  readonly state: Reached | null;
  readonly fault: Reached | null;
}
const ok = (sql: string, state: Reached | null = null): Piece => ({ sql, state, fault: null });
const bad = (sql: string, fault: Reached): Piece => ({ sql, state: null, fault });

const octal = (byte: number) => `\\${byte.toString(8).padStart(3, "0")}`;
const hex = (byte: number) => `\\x${byte.toString(16).padStart(2, "0")}`;
const utf8 = (code: number) => [...new TextEncoder().encode(String.fromCodePoint(code))];
const hex4 = (code: number) => code.toString(16).padStart(4, "0");
const hex6 = (code: number) => code.toString(16).padStart(6, "0");
const hex8 = (code: number) => code.toString(16).padStart(8, "0");

/** Plain text, one quote doubled, and characters past ASCII. */
const PLAIN = ["a", "Zq", " ", "é", "😀", "''", "✓", "x y", "0"];
const CODE_POINTS = [0x41, 0xe9, 0x7f, 0x20ac, 0xffff];
const ASTRAL = [0x1f600, 0x10ffff, 0x10000];
/**
 * Bytes that are not UTF-8, one kind for each row of PostgreSQL's pg_utf8_islegal (and its
 * length by lead byte). Each kind is drawn alike, however many spellings it has, and has its own
 * reach state, so a validator missing any one row is seen.
 */
const INVALID_BYTES: ReadonlyArray<readonly [Reached, ReadonlyArray<readonly number[]>]> = [
  [
    "a truncated or broken UTF-8 sequence in byte escapes, refused 22021",
    [[0x80], [0xc3], [0xe2, 0x82], [0xe2, 0x82, 0x28], [0xf0, 0x9f, 0x98, 0x28]],
  ],
  [
    "an overlong two-byte form (C0, C1) in byte escapes, refused 22021",
    [
      [0xc0, 0x80],
      [0xc1, 0xbf],
    ],
  ],
  [
    "an overlong three-byte form (E0 80-9F) in byte escapes, refused 22021",
    [
      [0xe0, 0x9f, 0xbf],
      [0xe0, 0x80, 0x80],
    ],
  ],
  [
    "a surrogate's UTF-8 form (ED A0-BF) in byte escapes, refused 22021",
    [
      [0xed, 0xa0, 0x80],
      [0xed, 0xbf, 0xbf],
    ],
  ],
  [
    "an overlong four-byte form (F0 80-8F) in byte escapes, refused 22021",
    [
      [0xf0, 0x8f, 0xbf, 0xbf],
      [0xf0, 0x80, 0x80, 0x80],
    ],
  ],
  [
    "UTF-8 past U+10FFFF (F4 90-BF) in byte escapes, refused 22021",
    [
      [0xf4, 0x90, 0x80, 0x80],
      [0xf4, 0xbf, 0xbf, 0xbf],
    ],
  ],
  [
    "a lead byte past F4 in byte escapes, refused 22021",
    [[0xf5, 0x80, 0x80, 0x80], [0xff], [0xf8, 0x88, 0x80, 0x80, 0x80]],
  ],
];
/** Code points at the edges of each UTF-8 length and of pg_utf8_islegal's rows. */
const BYTE_CODE_POINTS = [
  0x41, 0x80, 0xe9, 0x7ff, 0x800, 0x20ac, 0xd7ff, 0xe000, 0x10000, 0x1f600, 0x10ffff,
];

/**
 * What may join two quoted parts (scan.l `quotecontinue`): whitespace with at least one newline,
 * `--` comments among it, each ended by a line feed or a carriage return (scan.l `newline`).
 * Without a newline, or with a block comment, they stay two constants.
 */
const CONTINUES = [
  "\n",
  "\r\n",
  "\r",
  " \t\n  ",
  "\f\n\v",
  "\v\n",
  " -- c\n",
  " -- c\r",
  "\n-- c\n",
  "\n\n",
];
const SEPARATES = [" ", "\t", "\v", "\f", " /* c */\n", "\n/* c */ "];
/** A quote ending one part and opening the next, continued or not. */
function gap(continued: Reached): fc.Arbitrary<Piece> {
  return fc.oneof(
    { weight: 3, arbitrary: fc.constantFrom(...CONTINUES).map((g) => ok(`'${g}'`, continued)) },
    {
      weight: 1,
      arbitrary: fc
        .constantFrom(...SEPARATES)
        .map((g) =>
          bad(
            `'${g}'`,
            g.includes("/*")
              ? "two strings separated by a block comment, refused 42601"
              : "two strings without a newline between them, refused 42601",
          ),
        ),
    },
  );
}

const ePiece: fc.Arbitrary<Piece> = fc.oneof(
  { weight: 4, arbitrary: fc.constantFrom(...PLAIN).map((text) => ok(text)) },
  { weight: 2, arbitrary: gap("an E string continued across a newline, accepted") },
  {
    weight: 1,
    // The bytes of one character split by a continuation: the literal is checked as a whole.
    arbitrary: fc
      .tuple(fc.constantFrom(0xe9, 0x20ac, 0x1f600), fc.nat(), fc.constantFrom(...CONTINUES))
      .map(([code, at, g]) => {
        const bytes = utf8(code).map(octal);
        const cut = 1 + (at % (bytes.length - 1));
        return ok(
          `${bytes.slice(0, cut).join("")}'${g}'${bytes.slice(cut).join("")}`,
          "a character's bytes split by a continuation, accepted",
        );
      }),
  },
  {
    weight: 2,
    arbitrary: fc
      .constantFrom("\\n", "\\t", "\\v", "\\b", "\\f", "\\r", "\\'", "\\\\", "\\q", "\\8", "\\xg")
      .map((text) => ok(text)),
  },
  {
    weight: 3,
    arbitrary: fc
      .tuple(fc.constantFrom(...BYTE_CODE_POINTS), fc.boolean())
      .map(([code, useOctal]) =>
        useOctal
          ? ok(utf8(code).map(octal).join(""), "octal bytes forming UTF-8, accepted")
          : ok(utf8(code).map(hex).join(""), "hex bytes forming UTF-8, accepted"),
      ),
  },
  {
    weight: 5,
    arbitrary: fc
      .tuple(
        fc.oneof(
          ...INVALID_BYTES.map(([fault, spellings]) =>
            fc.constantFrom(...spellings).map((bytes) => [bytes, fault] as const),
          ),
        ),
        fc.boolean(),
      )
      .map(([[bytes, fault], useOctal]) => bad(bytes.map(useOctal ? octal : hex).join(""), fault)),
  },
  {
    weight: 1,
    arbitrary: fc
      .constantFrom("\\0", "\\00", "\\000", "\\x0", "\\x00", "\\400")
      .map((text) => bad(text, "a zero byte escape, refused 22021")),
  },
  {
    weight: 1,
    arbitrary: fc
      .constantFrom("\\501", "\\541", "\\472", "\\777")
      .map((text) =>
        text === "\\777"
          ? bad(text, "a lead byte past F4 in byte escapes, refused 22021")
          : ok(text, "an octal escape past \\377, low byte kept"),
      ),
  },
  {
    weight: 3,
    arbitrary: fc.oneof(
      fc
        .constantFrom(...CODE_POINTS)
        .map((code) => ok(`\\u${hex4(code)}`, "a \\u escape, accepted")),
      fc
        .constantFrom(...CODE_POINTS, ...ASTRAL)
        .map((code) => ok(`\\U${hex8(code)}`, "a \\U escape, accepted")),
    ),
  },
  {
    weight: 1,
    arbitrary: fc
      .constantFrom("\\uD83D\\uDE00", "\\uD83D\\U0000DE00", "\\U0000D83D\\uDE00", "\\udbff\\udfff")
      .map((text) => ok(text, "a surrogate pair, accepted")),
  },
  {
    weight: 1,
    arbitrary: fc
      .constantFrom("\\uD83D", "\\uDE00", "\\uD83Dx", "\\uD800\\u0041", "\\U0000DC00", "\\uD83D\\n")
      .map((text) => bad(text, "a lone surrogate, refused 42601")),
  },
  {
    weight: 1,
    arbitrary: fc
      .constantFrom("\\u0000", "\\U00000000", "\\U00110000", "\\UFFFFFFFF")
      .map((text) => bad(text, "a zero or out-of-range code point, refused 42601")),
  },
  {
    weight: 1,
    // A short escape ends at a character no hex digit can start.
    arbitrary: fc
      .constantFrom("\\u", "\\u0", "\\u00e", "\\U0001F60", "\\Ug", "\\U")
      .map((text) => bad(`${text}~`, "a short \\u or \\U escape, refused 22025")),
  },
);

/** A U& piece for escape character `e`. */
function uPiece(e: string): fc.Arbitrary<Piece> {
  const escaped = (text: string) => text.replaceAll(e, e + e);
  return fc.oneof(
    { weight: 4, arbitrary: fc.constantFrom(...PLAIN, "\\").map((text) => ok(escaped(text))) },
    { weight: 2, arbitrary: gap("a U& string continued across a newline, accepted") },
    {
      weight: 1,
      // A continued part is read with the first part's escape character: an escape may span it.
      arbitrary: fc
        .tuple(
          fc.constantFrom(...CODE_POINTS),
          fc.integer({ min: 0, max: 3 }),
          fc.constantFrom(...CONTINUES),
        )
        .map(([code, cut, g]) => {
          const digits = hex4(code);
          return ok(
            `${e}${digits.slice(0, cut)}'${g}'${digits.slice(cut)}`,
            "a U& escape split by a continuation, accepted",
          );
        }),
    },
    { weight: 1, arbitrary: fc.constant(ok(e + e)) },
    {
      weight: 4,
      arbitrary: fc.oneof(
        fc
          .constantFrom(...CODE_POINTS)
          .map((code) => ok(`${e}${hex4(code)}`, "a U& escape, accepted")),
        fc
          .constantFrom(...CODE_POINTS, ...ASTRAL)
          .map((code) => ok(`${e}+${hex6(code)}`, "a U& escape, accepted")),
        fc
          .constantFrom(`${e}D83D${e}DE00`, `${e}+00D83D${e}DE00`)
          .map((text) => ok(text, "a U& escape, accepted")),
      ),
    },
    {
      weight: 2,
      arbitrary: fc
        .constantFrom(
          `${e}D83D`,
          `${e}DE00`,
          `${e}D83Dx`,
          `${e}D83D${e}${e}`,
          `${e}0000`,
          `${e}+110000`,
          `${e}12~`,
          `${e}+12~`,
          `${e}~`,
        )
        .map((text) => bad(text, "a malformed U& escape, refused 42601")),
    },
  );
}

const VALID_UESCAPE = ["!", "#", "*", "~", "\\", "%"];
const INVALID_UESCAPE = ["a", "+", " ", "!!", "''", "F"];

/** A plain '…' piece: no escapes, so a backslash is itself. */
const plainPiece: fc.Arbitrary<Piece> = fc.oneof(
  { weight: 4, arbitrary: fc.constantFrom(...PLAIN, "\\", "\\n").map((text) => ok(text)) },
  { weight: 3, arbitrary: gap("a plain string continued across a newline, accepted") },
);

/** A literal: '…', E'…' or U&'…' [UESCAPE], from one to five pieces. */
const literal = fc.oneof(
  {
    weight: 1,
    arbitrary: fc.array(plainPiece, { minLength: 1, maxLength: 5 }).map((pieces) => ({
      sql: `'${pieces.map((p) => p.sql).join("")}'`,
      pieces,
      form: "plain" as const,
    })),
  },
  {
    weight: 3,
    arbitrary: fc.array(ePiece, { minLength: 1, maxLength: 5 }).map((pieces) => ({
      sql: `E'${pieces.map((p) => p.sql).join("")}'`,
      pieces,
      form: "E" as const,
    })),
  },
  {
    weight: 2,
    arbitrary: fc
      .oneof(
        { weight: 2, arbitrary: fc.constant({ escape: "\\", clause: "", refused: false }) },
        {
          weight: 3,
          arbitrary: fc
            .tuple(fc.constantFrom(...VALID_UESCAPE), fc.constantFrom("", ...CONTINUES))
            .map(([escape, g]) => ({
              escape,
              clause: g ? ` UESCAPE ''${g}'${escape}'` : ` UESCAPE '${escape}'`,
              refused: false,
            })),
        },
        {
          weight: 1,
          // An invalid escape character: the body is spelled with `\`, refused before decoding.
          arbitrary: fc
            .constantFrom(...INVALID_UESCAPE)
            .map((escape) => ({ escape: "\\", clause: ` UESCAPE '${escape}'`, refused: true })),
        },
      )
      .chain(({ escape, clause, refused }) =>
        fc.array(uPiece(escape), { minLength: 1, maxLength: 5 }).map((pieces) => ({
          sql: `U&'${pieces.map((p) => p.sql).join("")}'${clause}`,
          pieces: refused
            ? [bad("", "an invalid UESCAPE character, refused 42601")]
            : clause.startsWith(" UESCAPE ''")
              ? [...pieces, ok("", "a continued UESCAPE operand, accepted")]
              : pieces,
          form: clause === "" ? ("U&" as const) : ("UESCAPE" as const),
        })),
      ),
  },
);

/** A statement both Minnow and PostgreSQL run, or one Minnow runs where PostgreSQL runs `pg`, in order. */
type Step = string | { readonly next: string; readonly pg: readonly string[] };
/** Where a history uses its literal `l`: the statements, the cleanup, then the reach state. */
const CONTEXTS: Record<
  string,
  {
    readonly run: (l: string) => Step[];
    readonly drop: readonly string[];
    readonly state: Reached | null;
  }
> = {
  select: { run: (l) => [`SELECT ${l} AS v`], drop: [], state: null },
  insert: {
    run: (l) => [
      "CREATE TABLE s (k integer, v text)",
      `INSERT INTO s VALUES (1, ${l})`,
      "SELECT v FROM s",
    ],
    drop: ["DROP TABLE IF EXISTS s"],
    state: "in an INSERT",
  },
  "literal default": {
    run: (l) => [
      `CREATE TABLE d (k integer, v text DEFAULT ${l})`,
      "INSERT INTO d (k) VALUES (1)",
      "SELECT v FROM d",
    ],
    drop: ["DROP TABLE IF EXISTS d"],
    state: "in a literal DEFAULT",
  },
  "expression default": {
    run: (l) => [
      `CREATE TABLE d (k integer, v text DEFAULT (${l} || '.'))`,
      "INSERT INTO d (k) VALUES (1)",
      "SELECT v FROM d",
    ],
    drop: ["DROP TABLE IF EXISTS d"],
    state: "in an expression DEFAULT",
  },
  check: {
    run: (l) => [
      `CREATE TABLE c (k integer, v text CHECK (v <> ${l}))`,
      "INSERT INTO c VALUES (1, 'plain')",
      `INSERT INTO c VALUES (2, ${l})`,
      "SELECT k FROM c ORDER BY 1",
    ],
    drop: ["DROP TABLE IF EXISTS c"],
    state: "in a CHECK",
  },
  generated: {
    run: (l) => [
      `CREATE TABLE g (k integer, v text GENERATED ALWAYS AS (${l}) STORED)`,
      "INSERT INTO g (k) VALUES (1)",
      "SELECT v FROM g",
    ],
    drop: ["DROP TABLE IF EXISTS g"],
    state: "in a generated column",
  },
  view: {
    run: (l) => [`CREATE VIEW w AS SELECT ${l} AS v`, "SELECT v FROM w"],
    drop: ["DROP VIEW IF EXISTS w"],
    state: "in a view body",
  },
  // The literal ends the body's statement, whose text Minnow saves and compiles again, as PL/pgSQL
  // compiles its function's body: the saved text must hold the whole constant, UESCAPE clause too.
  trigger: {
    run: (l) => [
      "CREATE TABLE src (k integer)",
      "CREATE TABLE dst (k integer PRIMARY KEY, v text)",
      "INSERT INTO dst VALUES (1, 'old')",
      {
        next: `CREATE TRIGGER tr AFTER INSERT ON src BEGIN UPDATE dst SET v = ${l}; END`,
        pg: [
          `CREATE OR REPLACE FUNCTION tr() RETURNS trigger LANGUAGE plpgsql AS $body$BEGIN UPDATE dst SET v = ${l}; RETURN NULL; END$body$`,
          "CREATE TRIGGER tr AFTER INSERT ON src FOR EACH ROW EXECUTE FUNCTION tr()",
        ],
      },
      "INSERT INTO src VALUES (1)",
      "SELECT v FROM dst",
    ],
    drop: ["DROP TABLE IF EXISTS src", "DROP TABLE IF EXISTS dst"],
    state: "in a trigger body",
  },
};

// A fresh owner per seed, and a fresh PGlite per seed and every 250 histories: one PGlite answers
// 54001 after a few thousand statements (about 550 histories here), and one seed's failure (a
// mutant's, while shrinking) must not fail the next seed.
let pg: PGlite;
let db: MinnowDatabaseClient;

/** The rows, or the SQLSTATE; for 22021 the message too, which spells the offending bytes. */
const failure = (code: string, message: string) => (code === "22021" ? `${code} ${message}` : code);
const rows = (values: ReadonlyArray<readonly unknown[]>) => `ok ${JSON.stringify(values)}`;

async function postgres(sql: string, params: unknown[] = []): Promise<string> {
  try {
    return rows((await pg.query<unknown[]>(sql, params, { rowMode: "array" })).rows);
  } catch (error) {
    const { code, message } = error as { code?: string; message?: string };
    return failure(String(code), String(message));
  }
}
async function next(sql: string, params: readonly string[] = []): Promise<string> {
  try {
    return rows((await db.execute(sql, params)).tuples());
  } catch (error) {
    const { sqlState, message } = error as { sqlState?: string; message?: string };
    return failure(String(sqlState), String(message));
  }
}

/** A parameter's text, which may hold a zero byte, and the type it is read as. */
const NUL_TEXTS = ["a\u0000b", "\u0000", "1\u0000"];
const parameter = fc.oneof(
  fc.record({
    value: fc.constantFrom(...NUL_TEXTS, "plain", "é😀", "12"),
    type: fc.constantFrom("text", "integer", "varchar"),
  }),
  // Keep DATE as another non-text target for the zero-byte check.
  fc.record({ value: fc.constantFrom(...NUL_TEXTS), type: fc.constant("date") }),
);

const history = fc.oneof(
  {
    weight: 6,
    arbitrary: fc.record({
      literal,
      context: fc.constantFrom(...Object.keys(CONTEXTS).filter((name) => name !== "trigger")),
    }),
  },
  {
    // PL/pgSQL compiles the body at CREATE FUNCTION (check_function_bodies), so a faulty constant
    // is refused there, as Minnow refuses it at CREATE TRIGGER; the INSERT then fires nothing.
    weight: 1,
    arbitrary: fc.record({
      literal,
      context: fc.constant("trigger"),
    }),
  },
  { weight: 1, arbitrary: fc.record({ parameter }) },
);

for (const seed of seedsFor("next-escape-strings", [0xe5c1, 0xe5c2]))
  it(`decodes escape strings and parameters as PostgreSQL (seed ${String(seed)})`, async () => {
    const reach = createReach("next escape strings", NEXT_ESCAPE_STRING_REACH, { minimum: 3 });
    pg = new PGlite();
    let histories = 0;
    const owner = await publicOwner();
    db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
    await fc.assert(
      fc.asyncProperty(history, async (drawn) => {
        reach.beginHistory();
        if (++histories % 250 === 0) {
          await pg.close();
          pg = new PGlite();
        }
        if ("parameter" in drawn) {
          const { value, type } = drawn.parameter;
          const sql = `SELECT $1::${type} AS v`;
          const expected = await postgres(sql, [value]);
          expect({ sql, value, answer: await next(sql, [value]) }).toEqual({
            sql,
            value,
            answer: expected,
          });
          if (value.includes("\u0000") && expected.startsWith("22021"))
            reach.reach("a zero byte in a parameter, refused 22021");
          return;
        }
        const { literal: lit, context } = drawn;
        const use = CONTEXTS[context];
        if (use === undefined) throw new Error(`unknown context ${context}`);
        let accepted = true;
        let firstFailure: string | null = null;
        try {
          for (const step of use.run(lit.sql)) {
            const sql = typeof step === "string" ? step : step.next;
            let expected = "";
            for (const each of typeof step === "string" ? [step] : step.pg) {
              expected = await postgres(each);
              // No U& escape makes bytes, so none is 22021. PostgreSQL places the cursor of a
              // malformed one by its offset in the decoded text. Where a continuation split an
              // escape before it, that can cut a character of the source in two, and the cut is
              // what it reports; over ASCII text it reports the escape.
              if ((lit.form === "U&" || lit.form === "UESCAPE") && expected.startsWith("22021"))
                expected = await postgres(each.replaceAll(/[^\p{ASCII}]/gu, "a"));
              if (!expected.startsWith("ok")) break;
            }
            expect({ literal: lit.sql, sql, answer: await next(sql) }).toEqual({
              literal: lit.sql,
              sql,
              answer: expected,
            });
            if (!expected.startsWith("ok") && expected !== "23514") {
              accepted = false;
              firstFailure ??= expected.slice(0, 5);
            }
          }
        } finally {
          for (const drop of use.drop) {
            const expected = await postgres(drop);
            expect(await next(drop), drop).toBe(expected);
            expect(expected, drop).toBe(rows([]));
          }
        }
        const faults = new Set(lit.pieces.flatMap((p) => (p.fault === null ? [] : [p.fault])));
        if (accepted) {
          for (const piece of lit.pieces) if (piece.state !== null) reach.reach(piece.state);
          if (lit.form === "UESCAPE") reach.reach("a U& string with UESCAPE, accepted");
          if (lit.form === "UESCAPE" && context === "trigger")
            reach.reach("a U& string with UESCAPE ending a trigger body, accepted");
          if (
            lit.form !== "plain" &&
            lit.pieces.some((p) => p.sql !== "''" && PLAIN.includes(p.sql)) &&
            lit.pieces.some((p) => p.state !== null && p.sql !== "" && !p.sql.startsWith("'"))
          )
            reach.reach("escapes mixed with plain text, accepted");
          if (use.state !== null) reach.reach(use.state);
        } else if (faults.size === 1) {
          const [fault] = faults;
          if (fault?.endsWith(firstFailure ?? "")) reach.reach(fault);
        }
      }),
      { seed, numRuns: 700 },
    );
    await pg.close();
    await owner.close();
    reach.assertReached();
  }, 600_000);

/**
 * Outside a literal scan.l has no rule for these characters, so its `other` rule hands them to a
 * grammar with no such token: 42601. A literal that ends early leaves its backslashes there.
 */
it("refuses a character no token starts with, as PostgreSQL does", async () => {
  const pg = await PGlite.create();
  const owner = await publicOwner();
  const client = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
  try {
    await pg.exec("CREATE TABLE t (id integer)");
    await client.execute("CREATE TABLE t (id integer)");
    for (const character of ["\\", "{", "}", "\u0001", "\u001f", "\u007f"])
      for (const before of [
        "SELECT ",
        "SELECT 1 ",
        "SELECT 'a\\' ",
        "SELECT id FROM t WHERE id = ",
      ]) {
        const sql = `${before}${character}1`;
        const state = (run: Promise<unknown>) =>
          run.then(
            () => "accepted",
            (error: unknown) => {
              const { sqlState, code } = error as { sqlState?: string; code?: string };
              return sqlState ?? code;
            },
          );
        expect({ sql, state: await state(client.query(sql)) }).toEqual({
          sql,
          state: await state(pg.query(sql)),
        });
      }
  } finally {
    await pg.close();
    await owner.close();
  }
}, 60_000);
