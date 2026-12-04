/**
 * PostgreSQL-flavored SQL surface tests. The differential harness diffs these forms against
 * SQLite and PGlite where the oracles agree; this file pins the semantics that need a focused
 * example of their own — including the ones no oracle can judge, like a statement's single
 * reading of the clock — and the errors that mark the boundary of what the engine accepts.
 *
 * `run` executes through both executors and asserts they agree, so no feature can be correct in
 * one and wrong in the other.
 */
import { describe, expect, it, vi } from "vitest";
import { MemoryBlockStore } from "../storage/index.js";
import { MAX_TRANSACTION_SAVEPOINTS, MinnowDatabase, type DatabaseRow } from "./database.js";
import { bindPlanParameters, compileQuery, executeQuery, executeRowQuery } from "./query.js";
import { allSegmentRecords, allTransactionRecords } from "./storage-test-helpers.js";

const tables = new Map<string, DatabaseRow[]>([
  [
    "rows",
    [
      { id: 1, region: "west", amount: 10, label: "  alpha  " },
      { id: 2, region: "west", amount: 6, label: "xxbravoxx" },
      { id: 3, region: "east", amount: 3, label: "charlie" },
      { id: 4, region: null, amount: 8, label: "delta" },
    ],
  ],
  ["dims", [{ region: "west", tag: "W" }]],
]);

function run(sql: string): DatabaseRow[] {
  const plan = compileQuery(sql);
  const vectorized = executeQuery(plan, tables);
  const byRow = executeRowQuery(plan, tables);
  expect(vectorized.rows).toEqual(byRow.rows);
  return vectorized.rows;
}

function value(sql: string): unknown {
  return run(sql)[0]?.v;
}

async function payloadStats(store: MemoryBlockStore) {
  const stats = await store.getStorageStats();
  return {
    physicalBytes: stats.physicalBytes,
    liveBlockCount: stats.liveBlockCount,
    obsoleteBlockCount: stats.obsoleteBlockCount,
    liveBlockBytes: stats.liveBlockBytes,
    obsoleteBlockBytes: stats.obsoleteBlockBytes,
  };
}

describe("character strings", () => {
  it("measures length in characters, octets, and the PostgreSQL spellings", () => {
    expect(value("SELECT CHAR_LENGTH('héllo') AS v")).toBe(5);
    expect(value("SELECT CHARACTER_LENGTH('héllo') AS v")).toBe(5);
    expect(value("SELECT LENGTH('héllo') AS v")).toBe(5);
    // OCTET_LENGTH counts the UTF-8 encoding, where é is two bytes.
    expect(value("SELECT OCTET_LENGTH('héllo') AS v")).toBe(6);
  });

  it("takes substrings by a position window", () => {
    expect(value("SELECT SUBSTRING('abcdef' FROM 2 FOR 3) AS v")).toBe("bcd");
    expect(value("SELECT SUBSTRING('abcdef' FROM 3) AS v")).toBe("cdef");
    expect(value("SELECT SUBSTRING('abcdef', 2, 3) AS v")).toBe("bcd");
    // The window is intersected with the string: a start before 1 shortens the result rather
    // than shifting it, and a window entirely off the string is empty.
    expect(value("SELECT SUBSTRING('abcdef' FROM 0 FOR 3) AS v")).toBe("ab");
    expect(value("SELECT SUBSTRING('abcdef' FROM -2 FOR 3) AS v")).toBe("");
    expect(value("SELECT SUBSTR('abcdef', 10) AS v")).toBe("");
    expect(() => run("SELECT SUBSTR('abcdef', 1, -1) AS v")).toThrow("non-negative integer");
  });

  it("trims with a side, a trim string, and the default space", () => {
    expect(value("SELECT TRIM(label) AS v FROM rows WHERE id = 1")).toBe("alpha");
    expect(value("SELECT TRIM(BOTH FROM label) AS v FROM rows WHERE id = 1")).toBe("alpha");
    expect(value("SELECT TRIM(BOTH 'x' FROM label) AS v FROM rows WHERE id = 2")).toBe("bravo");
    expect(value("SELECT TRIM(LEADING 'x' FROM label) AS v FROM rows WHERE id = 2")).toBe(
      "bravoxx",
    );
    expect(value("SELECT TRIM(TRAILING 'x' FROM label) AS v FROM rows WHERE id = 2")).toBe(
      "xxbravo",
    );
    // Minnow deliberately removes a multi-character trim as a repeated string, not a character set.
    expect(value("SELECT TRIM(LEADING 'ab' FROM 'ababcab') AS v")).toBe("cab");
    expect(value("SELECT TRIM(BOTH 'ab' FROM 'abXab') AS v")).toBe("X");
    expect(value("SELECT LTRIM('xxa', 'x') AS v")).toBe("a");
    expect(() => compileQuery("SELECT TRIM(LEADING 'x') AS v")).toThrow("TRIM LEADING requires");
  });

  it("finds positions and pads to width", () => {
    expect(value("SELECT POSITION('cd' IN 'abcdef') AS v")).toBe(3);
    expect(value("SELECT POSITION('zz' IN 'abcdef') AS v")).toBe(0);
    expect(value("SELECT POSITION('' IN 'abc') AS v")).toBe(1);
    expect(value("SELECT LPAD('ab', 5, '-') AS v")).toBe("---ab");
    expect(value("SELECT RPAD('ab', 5, '-') AS v")).toBe("ab---");
    expect(value("SELECT LPAD('ab', 7, 'xy') AS v")).toBe("xyxyxab");
    // A width below the value's length truncates, and an empty fill cannot pad.
    expect(value("SELECT LPAD('abcdef', 3) AS v")).toBe("abc");
    expect(value("SELECT RPAD('ab', 5, '') AS v")).toBe("ab");
  });

  it("overlays a replacement at a position", () => {
    expect(value("SELECT OVERLAY('abcdef' PLACING 'ZZ' FROM 2) AS v")).toBe("aZZdef");
    expect(value("SELECT OVERLAY('abcdef' PLACING 'ZZ' FROM 2 FOR 4) AS v")).toBe("aZZf");
    expect(value("SELECT OVERLAY('abcdef' PLACING '' FROM 2 FOR 2) AS v")).toBe("adef");
    expect(() => compileQuery("SELECT OVERLAY('abc' PLACING 'z') AS v")).toThrow("Expected FROM");
  });

  it("propagates NULL through every string function", () => {
    for (const call of [
      "CHAR_LENGTH(region)",
      "OCTET_LENGTH(region)",
      "SUBSTRING(region FROM 1 FOR 1)",
      "TRIM(BOTH 'x' FROM region)",
      "LPAD(region, 4, '-')",
      "OVERLAY(region PLACING 'z' FROM 1)",
      "POSITION('a' IN region)",
    ]) {
      expect(value(`SELECT ${call} AS v FROM rows WHERE id = 4`)).toBeNull();
    }
  });
});

describe("basic query specification", () => {
  it("selects one source's columns with a qualified wildcard", () => {
    expect(run("SELECT r.* FROM rows r WHERE id = 3")).toEqual([
      { id: 3, region: "east", amount: 3, label: "charlie" },
    ]);
    // With several sources the outputs keep their bare names unless two sources contribute the
    // same one, the same naming a bare * uses.
    expect(
      run("SELECT d.*, r.id FROM rows r JOIN dims d ON d.region = r.region WHERE r.id = 1"),
    ).toEqual([{ region: "west", tag: "W", id: 1 }]);
    expect(run("SELECT s.* FROM (SELECT id, amount FROM rows WHERE id = 1) s")).toEqual([
      { id: 1, amount: 10 },
    ]);
    expect(() => run("SELECT x.* FROM rows r")).toThrow("Unknown table for x.*");
    // A quoted alias qualifies a wildcard the same way builders like Kysely emit it.
    expect(run('SELECT "r".* FROM rows r WHERE id = 3')).toEqual([
      { id: 3, region: "east", amount: 3, label: "charlie" },
    ]);
    expect(run('SELECT "rows".* FROM rows WHERE id = 3')).toEqual([
      { id: 3, region: "east", amount: 3, label: "charlie" },
    ]);
  });

  it("renames a table's columns positionally", () => {
    expect(run("SELECT y.a AS a, y.c AS c FROM rows AS y(a, b, c, d) WHERE a = 3")).toEqual([
      { a: 3, c: 3 },
    ]);
    expect(run("SELECT * FROM rows AS y(a, b, c, d) WHERE a = 3")).toEqual([
      { a: 3, b: "east", c: 3, d: "charlie" },
    ]);
    expect(() => executeRowQuery(compileQuery("SELECT a FROM rows AS y(a, b)"), tables)).toThrow(
      "must match the table's column count",
    );
  });

  it("accepts the ALL set quantifier on aggregates", () => {
    expect(value("SELECT SUM(ALL amount) AS v FROM rows")).toBe(27);
    expect(value("SELECT COUNT(ALL region) AS v FROM rows")).toBe(3);
    expect(value("SELECT COUNT(DISTINCT region) AS v FROM rows")).toBe(2);
  });
});

describe("query expressions", () => {
  it("nests set operations inside derived tables and CTEs", () => {
    expect(
      run("SELECT s.id FROM (SELECT id FROM rows UNION SELECT 99 AS id) s ORDER BY id"),
    ).toEqual([{ id: 1 }, { id: 2 }, { id: 3 }, { id: 4 }, { id: 99 }]);
    expect(
      run("WITH s AS (SELECT id FROM rows EXCEPT SELECT 1 AS id) SELECT id FROM s ORDER BY id"),
    ).toEqual([{ id: 2 }, { id: 3 }, { id: 4 }]);
    expect(run("SELECT s.id FROM ((SELECT id FROM rows) INTERSECT (SELECT 3 AS id)) s")).toEqual([
      { id: 3 },
    ]);
  });
});

describe("comments", () => {
  it("skips simple and bracketed comments without changing the statement", () => {
    const plain = run("SELECT id FROM rows WHERE id = 1");
    expect(run("SELECT id FROM rows WHERE id = 1 -- trailing")).toEqual(plain);
    expect(run("SELECT id FROM rows\n-- a whole line\nWHERE id = 1")).toEqual(plain);
    expect(run("SELECT /* inline */ id FROM rows WHERE id = 1")).toEqual(plain);
    // Markers inside a literal are data, not comments.
    expect(value("SELECT '-- /* not a comment' AS v")).toBe("-- /* not a comment");
    expect(() => compileQuery("SELECT id FROM rows /* open")).toThrow("Unterminated comment");
  });
});

describe("comma joins", () => {
  it("reads a comma between table references as a cross join", () => {
    expect(run("SELECT COUNT(*) AS v FROM rows, dims")).toEqual([{ v: 4 }]);
    expect(
      run("SELECT r.id AS id FROM rows r, dims d WHERE d.region = r.region ORDER BY id"),
    ).toEqual([{ id: 1 }, { id: 2 }]);
    expect(run("SELECT COUNT(*) AS v FROM rows a, rows b, dims d")).toEqual([{ v: 16 }]);
  });

  it("keeps multi-way equality graphs correct across a disconnected written order", () => {
    expect(
      run(
        "SELECT a.id AS id FROM rows d, rows b, rows e, rows a, rows c " +
          "WHERE a.id = b.id AND b.id = c.id AND c.id = d.id AND d.id = e.id " +
          "AND e.region = 'east'",
      ),
    ).toEqual([{ id: 3 }]);
  });
});

describe("named-column and natural joins", () => {
  it("joins on the named columns with USING", () => {
    expect(
      run("SELECT r.id AS id, d.tag AS tag FROM rows r JOIN dims d USING (region) ORDER BY id"),
    ).toEqual([
      { id: 1, tag: "W" },
      { id: 2, tag: "W" },
    ]);
    // USING keeps working as an outer join's condition, and names several columns at once.
    expect(
      run("SELECT r.id AS id FROM rows r LEFT JOIN dims d USING (region) ORDER BY id"),
    ).toEqual([{ id: 1 }, { id: 2 }, { id: 3 }, { id: 4 }]);
    expect(() => compileQuery("SELECT id FROM rows r JOIN dims d USING (nope)")).not.toThrow();
  });

  it("joins on every shared column with NATURAL", () => {
    // rows and dims share only `region`.
    expect(run("SELECT r.id AS id FROM rows r NATURAL JOIN dims d ORDER BY id")).toEqual([
      { id: 1 },
      { id: 2 },
    ]);
    expect(run("SELECT COUNT(*) AS v FROM rows r NATURAL LEFT JOIN dims d")).toEqual([{ v: 4 }]);
    expect(() =>
      compileQuery("SELECT id FROM rows r NATURAL JOIN dims d ON r.id = d.region"),
    ).toThrow("takes no ON or USING");
    expect(() => compileQuery("SELECT id FROM rows r NATURAL RIGHT JOIN dims d")).toThrow(
      "NATURAL RIGHT JOIN is not supported",
    );
  });
});

describe("FETCH FIRST ... WITH TIES", () => {
  it("keeps the rows tying with the last one", () => {
    // amounts are 3, 6, 8, 10 — no ties, so WITH TIES and ONLY agree.
    expect(run("SELECT id, amount FROM rows ORDER BY amount FETCH FIRST 2 ROWS ONLY")).toEqual(
      run("SELECT id, amount FROM rows ORDER BY amount FETCH FIRST 2 ROWS WITH TIES"),
    );
    // Ordering by region ties every western row with the first.
    expect(
      run(
        "SELECT id FROM rows WHERE region IS NOT NULL ORDER BY region DESC FETCH FIRST 1 ROWS WITH TIES",
      ),
    ).toEqual([{ id: 1 }, { id: 2 }]);
    // The tie window starts after OFFSET, like the limit it extends.
    expect(
      run("SELECT id FROM rows ORDER BY id OFFSET 1 ROWS FETCH FIRST 1 ROWS WITH TIES"),
    ).toEqual([{ id: 2 }]);
    expect(() => compileQuery("SELECT id FROM rows FETCH FIRST 1 ROWS WITH TIES")).not.toThrow();
  });
});

describe("WITH in subqueries", () => {
  it("scopes a nested WITH to the query expression that declares it", () => {
    expect(
      run(
        "SELECT s.n AS n FROM (WITH inner_cte AS (SELECT id FROM rows) SELECT id AS n FROM inner_cte) s ORDER BY n",
      ),
    ).toEqual([{ n: 1 }, { n: 2 }, { n: 3 }, { n: 4 }]);
    // An outer CTE stays visible inside the nested WITH...
    expect(
      run(
        "WITH outer_cte AS (SELECT id FROM rows WHERE id < 3) SELECT s.n AS n FROM (WITH inner_cte AS (SELECT id FROM outer_cte) SELECT id AS n FROM inner_cte) s ORDER BY n",
      ),
    ).toEqual([{ n: 1 }, { n: 2 }]);
    // ...but the inner name does not leak back out.
    expect(() =>
      run("SELECT s.n AS n FROM (WITH c AS (SELECT id FROM rows) SELECT id AS n FROM c) s, c"),
    ).toThrow("Unknown table: c");
  });
});

describe("datetime functions", () => {
  it("reads the clock once per statement", () => {
    expect(
      value("SELECT CASE WHEN CURRENT_TIMESTAMP = CURRENT_TIMESTAMP THEN 1 ELSE 0 END AS v"),
    ).toBe(1);
    // Every row of one statement sees the same instant, so no row can disagree with another.
    expect(run("SELECT DISTINCT CURRENT_DATE AS v FROM rows").length).toBe(1);
    // Each execution is its own statement and reads the clock again, so these compare one
    // execution's value rather than diffing two.
    const once = (sql: string): unknown => executeQuery(compileQuery(sql), tables).rows[0]?.v;
    const date = once("SELECT CURRENT_DATE AS v");
    expect(date).toMatch(/^\d{4}-\d{2}-\d{2}$/);
    expect(once("SELECT CURRENT_TIMESTAMP AS v")).toBeInstanceOf(Date);
    expect(once("SELECT LOCALTIMESTAMP AS v")).toBeInstanceOf(Date);
    expect(
      executeRowQuery(compileQuery("SELECT CURRENT_TIMESTAMP AS v"), tables).rows[0]?.v,
    ).toBeInstanceOf(Date);
    // LOCALTIME and explicit TIME values share the canonical public text representation.
    expect(once("SELECT LOCALTIME AS v")).toMatch(/^\d{2}:\d{2}:\d{2}$/);
    expect(once("SELECT CURRENT_TIME AS v")).toMatch(/^\d{2}:\d{2}:\d{2}$/);
    expect(() => compileQuery("SELECT CURRENT_DATE(3) AS v")).toThrow("Expected )");
  });

  it("never memoizes a result that depends on the clock", async () => {
    const database = new MinnowDatabase(new MemoryBlockStore());
    await database.createTable({
      name: "t",
      uniqueKey: "id",
      columns: [{ name: "id", type: "number" }],
    });
    await database.insertBatch("t", [{ id: 1 }]);
    const first = await database.query("SELECT CURRENT_TIMESTAMP AS v FROM t");
    await new Promise((resolve) => setTimeout(resolve, 2));
    const second = await database.query("SELECT CURRENT_TIMESTAMP AS v FROM t");
    const at = (result: { rows: DatabaseRow[] }): number =>
      (result.rows[0]?.v as Date | undefined)?.getTime() ?? 0;
    expect(at(second)).toBeGreaterThan(at(first));
  });
});

describe("window frames and functions", () => {
  it("reads a value at a position in the frame", () => {
    expect(run("SELECT id, NTH_VALUE(amount, 2) OVER (ORDER BY id) AS v FROM rows")).toEqual([
      { id: 1, v: null },
      { id: 2, v: 6 },
      { id: 3, v: 6 },
      { id: 4, v: 6 },
    ]);
    // A position past the frame is NULL rather than an error.
    expect(
      run("SELECT id, NTH_VALUE(amount, 9) OVER (ORDER BY id) AS v FROM rows").every(
        (row) => row.v === null,
      ),
    ).toBe(true);
    expect(() =>
      compileQuery("SELECT NTH_VALUE(amount, 0) OVER (ORDER BY id) AS v FROM rows"),
    ).toThrow("positive integer position");
  });

  it("counts peer groups in a GROUPS frame", () => {
    // PostgreSQL's default puts the peer groups east (id 3), west (ids 1 and 2), then NULL
    // (id 4); the frame spans the current group plus the one before it.
    expect(
      run(
        "SELECT id, COUNT(*) OVER (ORDER BY region GROUPS BETWEEN 1 PRECEDING AND CURRENT ROW) AS v FROM rows ORDER BY id",
      ),
    ).toEqual([
      { id: 1, v: 3 },
      { id: 2, v: 3 },
      { id: 3, v: 1 },
      { id: 4, v: 3 },
    ]);
    expect(() =>
      compileQuery("SELECT SUM(amount) OVER (GROUPS UNBOUNDED PRECEDING) AS v FROM rows"),
    ).toThrow("GROUPS frames require ORDER BY");
  });

  it("removes the current row, its group, or its ties from a frame", () => {
    const whole = "RANGE BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING";
    // Two rows share region 'west', so the exclusions differ there.
    expect(
      run(
        `SELECT id, COUNT(*) OVER (ORDER BY region ${whole} EXCLUDE CURRENT ROW) AS v FROM rows ORDER BY id`,
      ),
    ).toEqual([
      { id: 1, v: 3 },
      { id: 2, v: 3 },
      { id: 3, v: 3 },
      { id: 4, v: 3 },
    ]);
    expect(
      run(
        `SELECT id, COUNT(*) OVER (ORDER BY region ${whole} EXCLUDE GROUP) AS v FROM rows ORDER BY id`,
      ),
    ).toEqual([
      { id: 1, v: 2 },
      { id: 2, v: 2 },
      { id: 3, v: 3 },
      { id: 4, v: 3 },
    ]);
    // EXCLUDE TIES drops the peers but keeps the row itself.
    expect(
      run(
        `SELECT id, COUNT(*) OVER (ORDER BY region ${whole} EXCLUDE TIES) AS v FROM rows ORDER BY id`,
      ),
    ).toEqual([
      { id: 1, v: 3 },
      { id: 2, v: 3 },
      { id: 3, v: 4 },
      { id: 4, v: 4 },
    ]);
  });

  it("names a window once and reuses it", () => {
    expect(
      run(
        "SELECT id, SUM(amount) OVER w AS s, COUNT(*) OVER w AS c FROM rows WINDOW w AS (ORDER BY id)",
      ),
    ).toEqual([
      { id: 1, s: 10, c: 1 },
      { id: 2, s: 16, c: 2 },
      { id: 3, s: 19, c: 3 },
      { id: 4, s: 27, c: 4 },
    ]);
    // A named window carries its partitioning and framing exactly as if written inline.
    expect(
      run(
        "SELECT id, ROW_NUMBER() OVER w AS v FROM rows WINDOW w AS (PARTITION BY region ORDER BY id)",
      ),
    ).toEqual(run("SELECT id, ROW_NUMBER() OVER (PARTITION BY region ORDER BY id) AS v FROM rows"));
    expect(() =>
      compileQuery("SELECT SUM(amount) OVER q AS v FROM rows WINDOW w AS (ORDER BY id)"),
    ).toThrow("Unknown window name: q");
    expect(() =>
      compileQuery(
        "SELECT SUM(amount) OVER w AS v FROM rows WINDOW w AS (ORDER BY id), w AS (ORDER BY id)",
      ),
    ).toThrow("Duplicate window name: w");
  });
});

describe("set functions beyond the five accumulators", () => {
  it("computes variance and standard deviation from sums", () => {
    // amounts are 10, 6, 3, 8: mean 6.75, squared deviations 10.5625 + 0.5625 + 14.0625 + 1.5625.
    expect(value("SELECT ROUND(VAR_POP(amount), 6) AS v FROM rows")).toBeCloseTo(6.6875, 6);
    expect(value("SELECT ROUND(VAR_SAMP(amount), 6) AS v FROM rows")).toBeCloseTo(8.916667, 5);
    expect(value("SELECT ROUND(STDDEV_POP(amount), 6) AS v FROM rows")).toBeCloseTo(2.58602, 4);
    // Bare VARIANCE and STDDEV are the sample forms, as in PostgreSQL.
    expect(value("SELECT VARIANCE(amount) AS v FROM rows")).toBe(
      value("SELECT VAR_SAMP(amount) AS v FROM rows"),
    );
    expect(value("SELECT STDDEV(amount) AS v FROM rows")).toBe(
      value("SELECT STDDEV_SAMP(amount) AS v FROM rows"),
    );
    // A sample statistic needs two rows; one row divides by zero, which reads as NULL.
    expect(value("SELECT VAR_SAMP(amount) AS v FROM rows WHERE id = 1")).toBeNull();
    expect(value("SELECT VAR_POP(amount) AS v FROM rows WHERE id = 99")).toBeNull();
  });

  it("picks any value of a group and folds booleans", () => {
    // ANY_VALUE returns one row's value per group; which one is implementation-dependent.
    const picked = run("SELECT region, ANY_VALUE(amount) AS v FROM rows GROUP BY region");
    expect(picked.length).toBe(3);
    for (const row of picked) {
      const members = run(
        row.region === null
          ? "SELECT amount FROM rows WHERE region IS NULL"
          : `SELECT amount FROM rows WHERE region = '${String(row.region)}'`,
      ).map((member) => member.amount);
      expect(members).toContain(row.v);
    }
    expect(value("SELECT EVERY(amount > 1) AS v FROM rows")).toBe(true);
    expect(value("SELECT EVERY(amount > 5) AS v FROM rows")).toBe(false);
    expect(value("SELECT BOOL_OR(amount > 9) AS v FROM rows")).toBe(true);
    expect(value("SELECT BOOL_AND(amount > 9) AS v FROM rows")).toBe(false);
  });
});

describe("GROUPING", () => {
  it("marks the columns a grouping set aggregated away", () => {
    expect(
      run(
        "SELECT region, GROUPING(region) AS g, SUM(amount) AS s FROM rows WHERE region IS NOT NULL GROUP BY ROLLUP(region)",
      ),
    ).toEqual([
      { region: "west", g: 0, s: 16 },
      { region: "east", g: 0, s: 3 },
      { region: null, g: 1, s: 19 },
    ]);
    // Several arguments read as a bitmask, most significant first.
    const sets = run(
      "SELECT GROUPING(region, amount) AS g FROM rows GROUP BY GROUPING SETS ((region, amount), (region), ())",
    );
    expect(new Set(sets.map((row) => row.g))).toEqual(new Set([0, 1, 3]));
    expect(() => compileQuery("SELECT GROUPING(region) AS g FROM rows GROUP BY region")).toThrow(
      "GROUPING requires GROUP BY ROLLUP",
    );
    expect(() =>
      compileQuery("SELECT GROUPING(amount) AS g FROM rows GROUP BY ROLLUP(region)"),
    ).toThrow("must appear in the GROUP BY");
  });
});

describe("row constructors", () => {
  it("compares rows field by field and lexicographically", () => {
    expect(run("SELECT id FROM rows WHERE (id, region) = (1, 'west')")).toEqual([{ id: 1 }]);
    // Inequality is the disjunction of the field inequalities, so a NULL field cannot make the
    // row equal: row 4 differs on id whatever its region is.
    expect(run("SELECT id FROM rows WHERE (region, id) <> ('west', 1) ORDER BY id")).toEqual([
      { id: 2 },
      { id: 3 },
      { id: 4 },
    ]);
    // Lexicographic: the second field only decides when the first ties.
    expect(run("SELECT id FROM rows WHERE (amount, id) > (6, 1) ORDER BY id")).toEqual([
      { id: 1 },
      { id: 2 },
      { id: 4 },
    ]);
    expect(run("SELECT id FROM rows WHERE (amount, id) >= (6, 2) ORDER BY id")).toEqual([
      { id: 1 },
      { id: 2 },
      { id: 4 },
    ]);
    expect(run("SELECT id FROM rows WHERE (amount, id) < (6, 2) ORDER BY id")).toEqual([{ id: 3 }]);
  });

  it("supports IN over rows and the row null predicates", () => {
    expect(
      run("SELECT id FROM rows WHERE (id, region) IN ((1, 'west'), (3, 'east')) ORDER BY id"),
    ).toEqual([{ id: 1 }, { id: 3 }]);
    // Row 4 is kept: its id already differs, so the row is unequal whatever its NULL region is.
    expect(run("SELECT id FROM rows WHERE (id, region) NOT IN ((1, 'west')) ORDER BY id")).toEqual([
      { id: 2 },
      { id: 3 },
      { id: 4 },
    ]);
    // A row IS NULL only when every field is null, and IS NOT NULL only when none is.
    expect(run("SELECT id FROM rows WHERE (region, region) IS NULL")).toEqual([{ id: 4 }]);
    expect(run("SELECT id FROM rows WHERE (id, region) IS NULL")).toEqual([]);
    expect(run("SELECT id FROM rows WHERE (id, region) IS NOT NULL ORDER BY id")).toEqual([
      { id: 1 },
      { id: 2 },
      { id: 3 },
    ]);
  });

  it("rejects row comparisons PostgreSQL gives no meaning", () => {
    expect(() => compileQuery("SELECT id FROM rows WHERE (id, region) = (1, 'west', 2)")).toThrow(
      "same number of fields",
    );
    expect(() => compileQuery("SELECT id FROM rows WHERE (id, region) = 1")).toThrow(
      "a row on both sides",
    );
    expect(() => compileQuery("SELECT (1, 2) AS v")).toThrow("only allowed in a comparison");
    expect(() =>
      compileQuery("SELECT id FROM rows WHERE (id, (region, id)) = (1, (2, 3))"),
    ).toThrow("cannot nest");
  });
});

describe("sequences", () => {
  it("reserves durable monotone values and tracks CURRVAL per database session", async () => {
    const store = new MemoryBlockStore();
    const database = new MinnowDatabase(store);
    await expect(database.execute("CREATE SEQUENCE order_ids")).resolves.toEqual({
      kind: "create-sequence",
      name: "order_ids",
    });
    await expect(database.query("SELECT CURRVAL('order_ids') AS n")).rejects.toThrow(
      "CURRVAL is not defined yet",
    );
    expect((await database.query("SELECT NEXTVAL('order_ids') AS n")).rows).toEqual([{ n: 1 }]);
    expect(
      (await database.query("SELECT NEXTVAL('order_ids') AS n, CURRVAL('order_ids') AS c")).rows,
    ).toEqual([{ n: 2, c: 2 }]);
    expect((await database.listTables()).map(({ name }) => name)).not.toContain("order_ids");

    const reopened = new MinnowDatabase(store);
    expect((await reopened.query("SELECT NEXTVAL('order_ids') AS n")).rows).toEqual([{ n: 3 }]);
    await reopened.close();
    await database.close();
  });
});

describe("statement transactions", () => {
  async function counted(): Promise<MinnowDatabase> {
    const database = new MinnowDatabase(new MemoryBlockStore());
    await database.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, n INTEGER NOT NULL)");
    await database.execute("INSERT INTO t (id, n) VALUES (1, 10)");
    return database;
  }
  const rows = async (database: MinnowDatabase): Promise<DatabaseRow[]> =>
    (await database.query("SELECT id, n FROM t ORDER BY id")).rows;

  it("publishes everything between BEGIN and COMMIT at once", async () => {
    const database = await counted();
    await database.execute("BEGIN");
    await database.execute("INSERT INTO t (id, n) VALUES (2, 20)");
    await database.execute("UPDATE t SET n = 99 WHERE id = 1");
    // Read-your-writes: inside the transaction the statements see each other.
    expect(await rows(database)).toEqual([
      { id: 1, n: 99 },
      { id: 2, n: 20 },
    ]);
    const committed = await database.execute("COMMIT");
    expect(committed).toMatchObject({ kind: "transaction", action: "commit" });
    expect(await rows(database)).toEqual([
      { id: 1, n: 99 },
      { id: 2, n: 20 },
    ]);
  });

  it("discards everything on ROLLBACK", async () => {
    const database = await counted();
    await database.execute("START TRANSACTION");
    await database.execute("INSERT INTO t (id, n) VALUES (3, 30)");
    await database.execute("DELETE FROM t WHERE id = 1");
    expect(await rows(database)).toEqual([{ id: 3, n: 30 }]);
    await database.execute("ROLLBACK");
    expect(await rows(database)).toEqual([{ id: 1, n: 10 }]);
  });

  it("rewinds nested savepoints, staged artifacts, and uniqueness deltas", async () => {
    const store = new MemoryBlockStore();
    const database = new MinnowDatabase(store);
    await database.execute(
      "CREATE TABLE t (id INTEGER PRIMARY KEY, n INTEGER NOT NULL, email TEXT UNIQUE)",
    );
    await database.execute("INSERT INTO t VALUES (1, 10, 'one@example.test')");
    const baselineStats = await payloadStats(store);
    const baselineSegments = await allSegmentRecords(store);

    await database.execute("BEGIN");
    await database.execute("SAVEPOINT outer_mark");
    await database.execute("INSERT INTO t VALUES (2, 20, 'reused@example.test')");
    await database.execute("SAVEPOINT inner_mark");
    await database.execute("UPDATE t SET n = 99 WHERE id = 1");
    expect(await rows(database)).toEqual([
      { id: 1, n: 99 },
      { id: 2, n: 20 },
    ]);

    await database.execute("ROLLBACK TO SAVEPOINT outer_mark");
    expect(await rows(database)).toEqual([{ id: 1, n: 10 }]);
    expect(await payloadStats(store)).toEqual(baselineStats);
    expect(await allSegmentRecords(store)).toEqual(baselineSegments);
    await expect(database.execute("RELEASE inner_mark")).rejects.toThrow(
      "Savepoint does not exist",
    );

    // The unique-membership addition made after the marker was rewound too.
    await database.execute("INSERT INTO t VALUES (3, 30, 'reused@example.test')");
    await database.execute("RELEASE SAVEPOINT outer_mark");
    await expect(database.execute("ROLLBACK TO outer_mark")).rejects.toThrow(
      "Savepoint does not exist",
    );
    await database.execute("COMMIT");
    expect(await rows(database)).toEqual([
      { id: 1, n: 10 },
      { id: 3, n: 30 },
    ]);
  });

  it("bounds retained savepoints and reuses capacity after release and rollback", async () => {
    const database = await counted();
    await database.execute("BEGIN");
    for (let index = 0; index < MAX_TRANSACTION_SAVEPOINTS; index += 1) {
      await database.execute(`SAVEPOINT mark_${String(index)}`);
    }
    await expect(database.execute("SAVEPOINT refused")).rejects.toThrow(
      `more than ${String(MAX_TRANSACTION_SAVEPOINTS)} savepoints`,
    );

    // RELEASE removes the named marker and everything nested inside it, so the refused request
    // neither allocated a checkpoint nor consumed capacity.
    await database.execute(`RELEASE SAVEPOINT mark_${String(MAX_TRANSACTION_SAVEPOINTS - 2)}`);
    await database.execute("SAVEPOINT replacement_one");
    await database.execute("SAVEPOINT replacement_two");
    await expect(database.execute("SAVEPOINT refused_again")).rejects.toThrow(
      `more than ${String(MAX_TRANSACTION_SAVEPOINTS)} savepoints`,
    );

    // ROLLBACK TO keeps its named marker but releases every later checkpoint.
    await database.execute("ROLLBACK TO SAVEPOINT replacement_one");
    await database.execute("SAVEPOINT replacement_after_rollback");
    await database.execute("ROLLBACK");
  });

  it("rolls back a transaction left open, rather than holding the scope forever", async () => {
    vi.useFakeTimers({ toFake: ["setInterval", "clearInterval"] });
    let time = Date.parse("2026-01-01T00:00:00Z");
    const store = new MemoryBlockStore();
    const database = new MinnowDatabase(store, {
      transactionIdleTimeoutMs: 5,
      now: () => new Date(time),
      autoCompact: false,
    });
    try {
      await database.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, n INTEGER NOT NULL)");
      await database.execute("BEGIN");
      await database.execute("INSERT INTO t (id, n) VALUES (1, 10)");
      // Just below the bound it remains usable; that statement resets idle activity.
      time += 4;
      await vi.advanceTimersByTimeAsync(4);
      expect((await database.query("SELECT COUNT(*) AS n FROM t")).rows).toEqual([{ n: 1 }]);
      // At the idle bound, expiry must roll back before another statement can run.
      time += 5;
      await vi.advanceTimersByTimeAsync(5);
      await expect(database.query("SELECT COUNT(*) AS n FROM t")).rejects.toThrow(/expired/);
      await database.execute("ROLLBACK");
      expect((await database.query("SELECT COUNT(*) AS n FROM t")).rows).toEqual([{ n: 0 }]);
      // And the next BEGIN is allowed, because the abandoned one is no longer open.
      await database.execute("BEGIN");
      await database.execute("ROLLBACK");
    } finally {
      try {
        await database.close();
      } finally {
        vi.useRealTimers();
      }
    }
  });

  it("rolls back an open transaction and releases resident state when the database closes", async () => {
    const store = new MemoryBlockStore();
    const database = new MinnowDatabase(store);
    await database.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, n INTEGER NOT NULL)");
    await database.execute("INSERT INTO t (id, n) VALUES (0, 5)");
    await database.query("SELECT * FROM t");
    expect(database.bufferPoolStats().usedBytes).toBeGreaterThan(0);
    await database.execute("BEGIN");
    await database.execute("INSERT INTO t (id, n) VALUES (1, 10)");
    const closing = database.close();
    expect(database.close()).toBe(closing);
    await closing;
    expect(database.bufferPoolStats()).toMatchObject({ usedBytes: 0, entries: 0 });

    const reopened = new MinnowDatabase(store);
    expect((await reopened.query("SELECT COUNT(*) AS n FROM t")).rows).toEqual([{ n: 1 }]);
    expect((await allTransactionRecords(store)).every((record) => record.status !== "active")).toBe(
      true,
    );
    await reopened.close();
  });

  it("stays open while its statements are slow, however long they take", async () => {
    vi.useFakeTimers({ toFake: ["setInterval", "clearInterval"] });
    let time = Date.parse("2026-01-01T00:00:00Z");
    /** Holds a real statement inside its read until the test releases it. */
    class SlowStore extends MemoryBlockStore {
      beforeRead: (() => Promise<void>) | null = null;
      override async getBlocks(ids: readonly string[]): ReturnType<MemoryBlockStore["getBlocks"]> {
        const wait = this.beforeRead;
        this.beforeRead = null;
        if (wait) await wait();
        return super.getBlocks(ids);
      }
    }
    const store = new SlowStore();
    const database = new MinnowDatabase(store, {
      transactionIdleTimeoutMs: 5,
      now: () => new Date(time),
      bufferPoolBytes: 0,
      autoCompact: false,
    });
    let release: () => void = () => undefined;
    let running: Promise<unknown> | undefined;
    try {
      await database.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, n INTEGER NOT NULL)");
      await database.execute("INSERT INTO t (id, n) VALUES (1, 1)");
      await database.execute("BEGIN");
      // Every statement here runs longer than the whole idle bound. Idle means nothing running,
      // not time passing, so the scope has to survive all of them.
      for (let index = 0; index < 5; index += 1) {
        let enter!: () => void;
        const entered = new Promise<void>((resolve) => {
          enter = resolve;
        });
        const held = new Promise<void>((resolve) => {
          release = resolve;
        });
        store.beforeRead = () => {
          enter();
          return held;
        };
        running = database.execute(`UPDATE t SET n = ${String(index)} WHERE id = 1`);
        // Also observe a premature failure/completion, so a missing gate never hangs the body.
        await Promise.race([
          entered,
          running.then(() => {
            throw new Error("Statement missed its read gate");
          }),
        ]);
        time += 100;
        await vi.advanceTimersByTimeAsync(100); // Twenty production idle sweeps while busy.
        release();
        await running;
        time += 4;
        await vi.advanceTimersByTimeAsync(4); // A genuine but not-yet-expired idle gap.
      }
      await expect(database.execute("COMMIT")).resolves.toMatchObject({ action: "commit" });
      expect((await database.query("SELECT n FROM t")).rows).toEqual([{ n: 4 }]);
    } finally {
      release();
      try {
        await running?.catch(() => undefined);
        await database.close();
      } finally {
        vi.useRealTimers();
      }
    }
  });

  it("refuses what it cannot take back, and the spellings it has no meaning for", async () => {
    const database = await counted();
    await expect(database.execute("COMMIT")).rejects.toThrow("COMMIT without an open transaction");
    await expect(database.execute("ROLLBACK")).rejects.toThrow(
      "ROLLBACK without an open transaction",
    );
    await database.execute("BEGIN");
    await expect(database.execute("BEGIN")).rejects.toThrow("A transaction is already open");
    // The catalog commits outside the scope, so a rollback could not take a DDL statement back.
    await expect(database.execute("CREATE TABLE other (a INTEGER)")).rejects.toThrow(
      "CREATE TABLE is not allowed inside a transaction",
    );
    await database.execute("ROLLBACK");
    // PostgreSQL's optional transaction noise parses; an isolation level does not, since there is one.
    await database.execute("BEGIN WORK");
    await database.execute("COMMIT TRANSACTION");
    await expect(
      database.execute("SET TRANSACTION ISOLATION LEVEL SERIALIZABLE"),
    ).rejects.toThrow();
  });
});

describe("MERGE", () => {
  async function stocked(): Promise<MinnowDatabase> {
    const database = new MinnowDatabase(new MemoryBlockStore());
    await database.execute(
      "CREATE TABLE stock (sku INTEGER PRIMARY KEY, qty INTEGER NOT NULL, note TEXT)",
    );
    await database.execute("CREATE TABLE delivery (sku INTEGER PRIMARY KEY, qty INTEGER NOT NULL)");
    await database.execute("INSERT INTO stock (sku, qty, note) VALUES (1, 10, 'a'), (2, 5, 'b')");
    await database.execute("INSERT INTO delivery (sku, qty) VALUES (1, 3), (3, 7)");
    return database;
  }

  it("updates what matched and inserts what did not", async () => {
    const database = await stocked();
    const result = await database.execute(
      `MERGE INTO stock s USING delivery d ON s.sku = d.sku
       WHEN MATCHED THEN UPDATE SET qty = s.qty + d.qty
       WHEN NOT MATCHED THEN INSERT (sku, qty, note) VALUES (d.sku, d.qty, 'new')`,
    );
    expect(result).toMatchObject({ kind: "merge", table: "stock", rowCount: 2 });
    expect((await database.query("SELECT * FROM stock ORDER BY sku")).rows).toEqual([
      { sku: 1, qty: 13, note: "a" },
      { sku: 2, qty: 5, note: "b" },
      { sku: 3, qty: 7, note: "new" },
    ]);
  });

  it("keeps omitted MERGE insert columns omitted so their defaults run", async () => {
    const database = new MinnowDatabase(new MemoryBlockStore());
    await database.execute(
      "CREATE TABLE merge_target (id INTEGER PRIMARY KEY, label TEXT DEFAULT lower('GENERATED') NOT NULL, note TEXT DEFAULT 'kept')",
    );
    await database.execute("CREATE TABLE merge_source (id INTEGER PRIMARY KEY)");
    await database.execute("INSERT INTO merge_source VALUES (1)");
    await database.execute(
      `MERGE INTO merge_target t USING merge_source s ON t.id = s.id
       WHEN NOT MATCHED THEN INSERT (id) VALUES (s.id)`,
    );
    expect((await database.query("SELECT * FROM merge_target")).rows).toEqual([
      { id: 1, label: "generated", note: "kept" },
    ]);
  });

  it("tries the branches in order, with their own conditions", async () => {
    const database = await stocked();
    await database.execute(
      `MERGE INTO stock s USING delivery d ON s.sku = d.sku
       WHEN MATCHED AND s.qty >= 10 THEN DELETE
       WHEN MATCHED THEN UPDATE SET note = 'kept'
       WHEN NOT MATCHED AND d.qty > 5 THEN INSERT (sku, qty, note) VALUES (d.sku, d.qty, 'big')`,
    );
    // sku 1 matched and had qty 10, so the first branch claimed it; sku 3 was not matched and
    // its quantity passed the branch condition; sku 2 was in neither source row.
    expect((await database.query("SELECT * FROM stock ORDER BY sku")).rows).toEqual([
      { sku: 2, qty: 5, note: "b" },
      { sku: 3, qty: 7, note: "big" },
    ]);
  });

  it("takes a query as its source", async () => {
    const database = await stocked();
    await database.execute(
      `MERGE INTO stock s USING (SELECT sku, qty * 2 AS doubled FROM delivery WHERE qty > 5) d
       ON s.sku = d.sku
       WHEN NOT MATCHED THEN INSERT (sku, qty, note) VALUES (d.sku, d.doubled, 'sub')`,
    );
    expect((await database.query("SELECT * FROM stock WHERE sku = 3")).rows).toEqual([
      { sku: 3, qty: 14, note: "sub" },
    ]);
  });

  it("fires the triggers the equivalent statements would", async () => {
    const database = await stocked();
    await database.execute("CREATE TABLE audit (action TEXT, sku INTEGER)");
    await database.execute(
      "CREATE TRIGGER stock_ins AFTER INSERT ON stock BEGIN INSERT INTO audit (action, sku) VALUES ('ins', NEW.sku); END",
    );
    await database.execute(
      "CREATE TRIGGER stock_upd AFTER UPDATE ON stock BEGIN INSERT INTO audit (action, sku) VALUES ('upd', NEW.sku); END",
    );
    await database.execute(
      `MERGE INTO stock s USING delivery d ON s.sku = d.sku
       WHEN MATCHED THEN UPDATE SET qty = 1
       WHEN NOT MATCHED THEN INSERT (sku, qty, note) VALUES (d.sku, d.qty, 'new')`,
    );
    expect(
      (await database.query("SELECT action, sku FROM audit ORDER BY action, sku")).rows,
    ).toEqual([
      { action: "ins", sku: 3 },
      { action: "upd", sku: 1 },
    ]);
  });

  it("refuses two source rows for one target row", async () => {
    const database = await stocked();
    // PostgreSQL raises a cardinality violation here. Applying the last one silently would
    // make the result depend on the order the source happened to produce.
    await expect(
      database.execute(
        `MERGE INTO stock s USING (SELECT 1 AS sku, 5 AS qty UNION ALL SELECT 1 AS sku, 7 AS qty) d
         ON s.sku = d.sku WHEN MATCHED THEN UPDATE SET qty = d.qty`,
      ),
    ).rejects.toThrow("matched stock row 1 from more than one source row");
    // And nothing was written: the statement is one scope.
    expect((await database.query("SELECT qty FROM stock WHERE sku = 1")).rows).toEqual([
      { qty: 10 },
    ]);
  });

  it("says what it cannot address", async () => {
    const database = await stocked();
    // The unique key is how the keyed write paths address rows, so the match has to name it.
    await expect(
      database.execute(
        "MERGE INTO stock s USING delivery d ON s.qty = d.qty WHEN MATCHED THEN DELETE",
      ),
    ).rejects.toThrow("MERGE ON must equate s.sku with a source value");
    await expect(
      database.execute("MERGE INTO stock s USING delivery d ON s.sku = d.sku"),
    ).rejects.toThrow("MERGE needs at least one WHEN clause");
    await expect(
      database.execute(
        "MERGE INTO stock s USING delivery d ON s.sku = d.sku WHEN NOT MATCHED BY SOURCE THEN DELETE",
      ),
    ).rejects.toThrow("MATCHED BY SOURCE and BY TARGET are not supported");
  });
});

describe("views", () => {
  async function seeded(): Promise<MinnowDatabase> {
    const database = new MinnowDatabase(new MemoryBlockStore());
    await database.execute(
      "CREATE TABLE orders (id INTEGER PRIMARY KEY, region TEXT NOT NULL, total INTEGER NOT NULL)",
    );
    await database.execute(
      "INSERT INTO orders (id, region, total) VALUES (1, 'west', 10), (2, 'east', 5), (3, 'west', 20)",
    );
    return database;
  }

  it("answers by name, and reads through to the tables behind it", async () => {
    const database = await seeded();
    await database.execute(
      "CREATE VIEW big AS SELECT id, region, total FROM orders WHERE total >= 10",
    );
    expect((await database.query("SELECT * FROM big ORDER BY id")).rows).toEqual([
      { id: 1, region: "west", total: 10 },
      { id: 3, region: "west", total: 20 },
    ]);
    // A view is a source like any other: aliased, grouped, joined, counted.
    expect(
      (await database.query("SELECT b.region AS r, SUM(b.total) AS s FROM big b GROUP BY b.region"))
        .rows,
    ).toEqual([{ r: "west", s: 30 }]);
    expect(
      (
        await database.query(
          "SELECT o.id AS id FROM orders o JOIN big b ON b.id = o.id ORDER BY id",
        )
      ).rows,
    ).toEqual([{ id: 1 }, { id: 3 }]);
    // It reflects the table underneath rather than a copy taken at definition time.
    await database.execute("INSERT INTO orders (id, region, total) VALUES (4, 'east', 40)");
    expect((await database.query("SELECT COUNT(*) AS n FROM big")).rows).toEqual([{ n: 3 }]);
    // And the catalog lists it with the columns a reader can select.
    const listed = (await database.listTables()).find((table) => table.name === "big");
    expect(listed?.columns.map((column) => column.name)).toEqual(["id", "region", "total"]);
  });

  it("stacks on another view and can be replaced", async () => {
    const database = await seeded();
    await database.execute(
      "CREATE VIEW big AS SELECT id, region, total FROM orders WHERE total >= 10",
    );
    await database.execute(
      "CREATE VIEW west_big AS SELECT id, total FROM big WHERE region = 'west'",
    );
    expect((await database.query("SELECT * FROM west_big ORDER BY id")).rows).toEqual([
      { id: 1, total: 10 },
      { id: 3, total: 20 },
    ]);
    await expect(database.execute("CREATE VIEW big AS SELECT id FROM orders")).rejects.toThrow(
      "View already exists: big",
    );
    await database.execute(
      "CREATE OR REPLACE VIEW big AS SELECT id, region, total FROM orders WHERE total >= 20",
    );
    // The stacked view follows the redefinition, because it stores the query rather than a plan.
    expect((await database.query("SELECT * FROM west_big")).rows).toEqual([{ id: 3, total: 20 }]);
  });

  it("is not a table, and says so", async () => {
    const database = await seeded();
    await database.execute(
      "CREATE VIEW big AS SELECT id, region, total FROM orders WHERE total >= 10",
    );
    await expect(database.execute("INSERT INTO big (id) VALUES (9)")).rejects.toThrow(
      "big is a view, not a table",
    );
    await expect(database.execute("DELETE FROM big WHERE id = 1")).rejects.toThrow(
      "big is a view, not a table",
    );
    await expect(database.execute("DROP TABLE big")).rejects.toThrow(
      "big is a view; use DROP VIEW",
    );
    await expect(database.execute("DROP VIEW orders")).rejects.toThrow("Not a view: orders");
    // A body that cannot be typed fails where it is written.
    await expect(database.execute("CREATE VIEW bad AS SELECT nope FROM orders")).rejects.toThrow(
      "Ambiguous or missing column: nope",
    );
  });

  it("refuses to drop a table a view reads", async () => {
    const database = await seeded();
    await database.execute("CREATE VIEW big AS SELECT id, total FROM orders WHERE total >= 10");
    // A view left pointing at a table that is gone would fail on its next read, which is the
    // same reason a trigger writing to the table blocks the drop.
    await expect(database.execute("DROP TABLE orders")).rejects.toThrow(
      "Cannot drop orders: view big reads it",
    );
    await database.execute("DROP VIEW big");
    await expect(database.execute("DROP TABLE orders")).resolves.toMatchObject({ dropped: true });
  });

  it("rejects a cycle between views before changing the catalog", async () => {
    const database = await seeded();
    await database.execute("CREATE VIEW a AS SELECT id, total FROM orders");
    await database.execute("CREATE VIEW b AS SELECT id, total FROM a");
    await expect(
      database.execute("CREATE OR REPLACE VIEW a AS SELECT id, total FROM b"),
    ).rejects.toThrow("View dependency cycle");
    expect((await database.query("SELECT COUNT(*) AS n FROM a")).rows).toEqual([{ n: 3 }]);
    expect((await database.query("SELECT COUNT(*) AS n FROM b")).rows).toEqual([{ n: 3 }]);
  });

  it("drops, freeing the name", async () => {
    const database = await seeded();
    await database.execute("CREATE VIEW big AS SELECT id, total FROM orders WHERE total >= 10");
    await expect(database.execute("DROP VIEW big")).resolves.toEqual({
      kind: "drop-view",
      view: "big",
      dropped: true,
    });
    await expect(database.query("SELECT * FROM big")).rejects.toThrow("Unknown table: big");
    await expect(database.execute("DROP VIEW big")).rejects.toThrow("View not found: big");
    await expect(database.execute("DROP VIEW IF EXISTS big")).resolves.toMatchObject({
      dropped: false,
    });
    // The name is free for a table now.
    await database.execute("CREATE TABLE big (a INTEGER)");
    expect((await database.query("SELECT COUNT(*) AS n FROM big")).rows).toEqual([{ n: 0 }]);
  });
});

describe("catalog-dependent rewrites", () => {
  /** A store that counts how often the read path asks for the whole catalog. */
  class CountingStore extends MemoryBlockStore {
    listings = 0;
    override async listTables(): ReturnType<MemoryBlockStore["listTables"]> {
      this.listings += 1;
      return super.listTables();
    }
  }

  it("does not read the catalog per query", async () => {
    // Resolving a view name is the one thing a read cannot do from the statement alone, and it
    // used to cost a full catalog listing on every query — which made an unrelated point lookup
    // slower as the schema grew. The view set is cached against the catalog epoch instead.
    const store = new CountingStore();
    const database = new MinnowDatabase(store);
    for (let index = 0; index < 8; index += 1) {
      await database.execute(
        `CREATE TABLE t${String(index)} (id INTEGER PRIMARY KEY, n INTEGER NOT NULL)`,
      );
    }
    await database.execute("INSERT INTO t0 (id, n) VALUES (1, 1)");
    await database.query("SELECT n FROM t0 WHERE id = 1", { memoize: false });
    const before = store.listings;
    for (let index = 0; index < 20; index += 1) {
      await database.query("SELECT n FROM t0 WHERE id = 1", { memoize: false });
    }
    expect(store.listings - before).toBe(0);
    // A catalog change invalidates the cache, so a view created now is still found.
    await database.execute("CREATE VIEW v AS SELECT n FROM t0");
    expect((await database.query("SELECT n FROM v")).rows).toEqual([{ n: 1 }]);
  });

  it("resolves views wherever a read runs, including inside a write scope", async () => {
    const database = new MinnowDatabase(new MemoryBlockStore());
    await database.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, n INTEGER NOT NULL)");
    await database.execute("INSERT INTO t (id, n) VALUES (1, 10), (2, 20)");
    await database.execute("CREATE VIEW v AS SELECT id, n FROM t WHERE n >= 20");
    await database.write(async (session) => {
      expect((await session.query("SELECT id FROM v")).rows).toEqual([{ id: 2 }]);
      // And it sees what the scope has staged, like any other read in one.
      await session.insertBatch("t", { columns: { id: [3], n: [30] } });
      expect((await session.query("SELECT COUNT(*) AS n FROM v")).rows).toEqual([{ n: 2 }]);
    });
    await database.execute("BEGIN");
    expect((await database.query("SELECT COUNT(*) AS n FROM v")).rows).toEqual([{ n: 2 }]);
    await database.execute("ROLLBACK");
  });

  it("renames the columns of a view through an alias list", async () => {
    const database = new MinnowDatabase(new MemoryBlockStore());
    await database.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, n INTEGER NOT NULL)");
    await database.execute("INSERT INTO t (id, n) VALUES (1, 10)");
    await database.execute("CREATE VIEW v AS SELECT id, n FROM t");
    // The view is a derived source by the time the alias list applies, so the rename has to wrap
    // it rather than look its columns up by name.
    expect((await database.query("SELECT x.a AS a, x.b AS b FROM v AS x(a, b)")).rows).toEqual([
      { a: 1, b: 10 },
    ]);
  });
});

describe("SQL/JSON", () => {
  const documents = new Map<string, DatabaseRow[]>([
    [
      "docs",
      [
        {
          id: 1,
          doc: JSON.stringify({
            name: "ada",
            tags: ["x", "y"],
            meta: { score: 9 },
            flag: true,
            none: null,
          }),
          plain: "not json",
        },
      ],
    ],
  ]);
  const json = (sql: string): unknown => {
    const plan = compileQuery(sql);
    const vectorized = executeQuery(plan, documents);
    expect(vectorized.rows).toEqual(executeRowQuery(plan, documents).rows);
    return vectorized.rows[0]?.v;
  };

  it("reads scalars along a path", () => {
    expect(json("SELECT JSON_VALUE(doc, '$.name') AS v FROM docs")).toBe("ada");
    expect(json("SELECT JSON_VALUE(doc, '$.meta.score') AS v FROM docs")).toBe("9");
    expect(json("SELECT JSON_VALUE(doc, '$.tags[1]') AS v FROM docs")).toBe("y");
    expect(json("SELECT JSON_VALUE(doc, '$[\"name\"]') AS v FROM docs")).toBe("ada");
    // A path that selects nothing, a JSON null, or a whole object has no scalar value.
    expect(json("SELECT JSON_VALUE(doc, '$.missing') AS v FROM docs")).toBeNull();
    expect(json("SELECT JSON_VALUE(doc, '$.none') AS v FROM docs")).toBeNull();
    expect(json("SELECT JSON_VALUE(doc, '$.meta') AS v FROM docs")).toBeNull();
    // A document that is not JSON selects nothing rather than failing the statement.
    expect(json("SELECT JSON_VALUE(plain, '$.a') AS v FROM docs")).toBeNull();
    // Values arrive as text, so a numeric use casts, matching PostgreSQL's RETURNING behavior.
    expect(json("SELECT CAST(JSON_VALUE(doc, '$.meta.score') AS INTEGER) + 1 AS v FROM docs")).toBe(
      10,
    );
  });

  it("returns JSON text for objects and arrays and tests existence", () => {
    expect(json("SELECT JSON_QUERY(doc, '$.meta') AS v FROM docs")).toBe('{"score":9}');
    expect(json("SELECT JSON_QUERY(doc, '$.tags') AS v FROM docs")).toBe('["x","y"]');
    expect(json("SELECT JSON_QUERY(doc, '$.nope') AS v FROM docs")).toBeNull();
    expect(json("SELECT JSON_EXISTS(doc, '$.meta.score') AS v FROM docs")).toBe(true);
    expect(json("SELECT JSON_EXISTS(doc, '$.nope') AS v FROM docs")).toBe(false);
    expect(json("SELECT JSON_EXISTS(doc, '$.tags[5]') AS v FROM docs")).toBe(false);
  });

  it("accesses members and elements with PostgreSQL's -> and ->>", () => {
    // -> returns a JSON value, so a selected string keeps its quotes.
    expect(json("SELECT doc -> 'name' AS v FROM docs")).toBe('"ada"');
    expect(json("SELECT doc -> 'meta' AS v FROM docs")).toBe('{"score":9}');
    expect(json("SELECT doc -> 'meta' -> 'score' AS v FROM docs")).toBe("9");
    expect(json("SELECT doc -> 'tags' -> 1 AS v FROM docs")).toBe('"y"');
    // ->> returns text: strings unquoted, other scalars as their JSON rendering, and
    // objects and arrays serialized.
    expect(json("SELECT doc ->> 'name' AS v FROM docs")).toBe("ada");
    expect(json("SELECT doc ->> 'meta' AS v FROM docs")).toBe('{"score":9}');
    expect(json("SELECT doc -> 'tags' ->> 0 AS v FROM docs")).toBe("x");
    expect(json("SELECT doc ->> 'flag' AS v FROM docs")).toBe("true");
    // Negative element positions count from the end; out of range selects nothing.
    expect(json("SELECT doc -> 'tags' ->> -1 AS v FROM docs")).toBe("y");
    expect(json("SELECT doc -> 'tags' ->> -3 AS v FROM docs")).toBeNull();
    expect(json("SELECT doc -> 'tags' -> 5 AS v FROM docs")).toBeNull();
    // A selected JSON null stays a JSON value under -> and becomes SQL NULL under ->>.
    expect(json("SELECT doc -> 'none' AS v FROM docs")).toBe("null");
    expect(json("SELECT doc ->> 'none' AS v FROM docs")).toBeNull();
    expect(json("SELECT doc ->> 'nope' AS v FROM docs")).toBeNull();
    // The json type's shape rules: a key of the wrong kind for the document selects nothing,
    // and a scalar never reads as a one-element array the way jsonb has it.
    expect(json("SELECT doc -> 'meta' -> 0 AS v FROM docs")).toBeNull();
    expect(json("SELECT doc -> 'tags' ->> 'x' AS v FROM docs")).toBeNull();
    expect(json("SELECT doc -> 'name' -> 0 AS v FROM docs")).toBeNull();
    // A text key is always a member name, even when it spells an element position.
    expect(json("SELECT doc -> 'tags' ->> '0' AS v FROM docs")).toBeNull();
    // NULL on either side answers NULL.
    expect(json("SELECT NULL -> 'a' AS v")).toBeNull();
    expect(json("SELECT doc -> NULL AS v FROM docs")).toBeNull();
    // The arrows share ||'s left-to-right level, so the arrow's document is the whole
    // concatenation on its left — which is not JSON — exactly as PostgreSQL parses it.
    expect(json("SELECT doc ->> 'name' || '!' AS v FROM docs")).toBe("ada!");
    expect(() => json("SELECT 'k: ' || doc ->> 'name' AS v FROM docs")).toThrow(
      "->> requires a JSON document",
    );
    // Usable anywhere an expression is, including predicates.
    expect(
      executeQuery(compileQuery("SELECT id FROM docs WHERE doc ->> 'name' = 'ada'"), documents)
        .rows,
    ).toEqual([{ id: 1 }]);
    // Keys are expressions: parameters and columns work.
    const bound = bindPlanParameters(compileQuery("SELECT doc ->> $1 AS v FROM docs"), ["name"]);
    expect(executeQuery(bound, documents).rows).toEqual([{ v: "ada" }]);
    // PostgreSQL's operators only exist on values parsed as json, so unlike the SQL/JSON
    // functions a document that is not JSON is an error rather than an empty selection.
    expect(() => json("SELECT plain -> 'a' AS v FROM docs")).toThrow("-> requires a JSON document");
    expect(() => json("SELECT id -> 'a' AS v FROM docs")).toThrow("requires a string argument");
    expect(() => json("SELECT doc -> 1.5 AS v FROM docs")).toThrow("array positions are integers");
    expect(() => json("SELECT doc -> TRUE AS v FROM docs")).toThrow(
      "keys are member names or array positions",
    );
    // The internal call the arrows compile to is not a callable function.
    expect(() => compileQuery("SELECT MINNOW_JSON_GET('{}', 'a') AS v")).toThrow(
      "Unsupported function",
    );
    expect(() => compileQuery("SELECT MINNOW_JSON_GET_TEXT('{}', 'a') AS v")).toThrow(
      "Unsupported function",
    );
  });

  it("tests a value's JSON shape", () => {
    const ids = (sql: string): DatabaseRow[] => executeQuery(compileQuery(sql), documents).rows;
    expect(ids("SELECT id FROM docs WHERE doc IS JSON")).toEqual([{ id: 1 }]);
    expect(ids("SELECT id FROM docs WHERE plain IS JSON")).toEqual([]);
    expect(ids("SELECT id FROM docs WHERE plain IS NOT JSON")).toEqual([{ id: 1 }]);
    expect(ids("SELECT id FROM docs WHERE doc IS JSON OBJECT")).toEqual([{ id: 1 }]);
    expect(ids("SELECT id FROM docs WHERE doc IS JSON ARRAY")).toEqual([]);
    expect(ids("SELECT id FROM docs WHERE JSON_QUERY(doc, '$.tags') IS JSON ARRAY")).toEqual([
      { id: 1 },
    ]);
  });

  it("constructs objects and arrays", () => {
    expect(json("SELECT JSON_OBJECT('a' VALUE 1, 'b' VALUE 'two') AS v")).toBe('{"a":1,"b":"two"}');
    expect(json("SELECT JSON_OBJECT(KEY 'a' VALUE 1) AS v")).toBe('{"a":1}');
    expect(json("SELECT JSON_OBJECT('a', 1) AS v")).toBe('{"a":1}');
    // With no null-handling clause, SQL's default is NULL ON NULL for both constructors.
    expect(json("SELECT JSON_OBJECT('a', 1, 'b', NULL) AS v")).toBe('{"a":1,"b":null}');
    // WITHOUT UNIQUE KEYS is the default, so the JSON text retains duplicate names. Keys are
    // scalar expressions converted to text; special JavaScript property names stay ordinary.
    expect(json("SELECT JSON_OBJECT('a', 1, 'a', 2) AS v")).toBe('{"a":1,"a":2}');
    expect(json("SELECT JSON_OBJECT(7, 'seven', '__proto__', TRUE) AS v")).toBe(
      '{"7":"seven","__proto__":true}',
    );
    expect(() => run("SELECT JSON_OBJECT(NULL, 1) AS v")).toThrow("keys cannot be NULL");
    expect(json("SELECT JSON_ARRAY(1, 'two', TRUE, NULL) AS v")).toBe('[1,"two",true,null]');
    expect(json("SELECT JSON_ARRAY() AS v")).toBe("[]");
    expect(json("SELECT JSON_OBJECT('n' VALUE JSON_VALUE(doc, '$.name')) AS v FROM docs")).toBe(
      '{"n":"ada"}',
    );
  });

  it("embeds nested JSON values without stringifying them again", () => {
    expect(
      json(
        "SELECT JSON_OBJECT('id' VALUE 1, 'detail' VALUE " +
          "JSON_OBJECT('name' VALUE 'Acme')) AS v",
      ),
    ).toBe('{"id":1,"detail":{"name":"Acme"}}');
    expect(
      json(
        "SELECT JSON_OBJECT('outer' VALUE JSON_OBJECT('middle' VALUE " +
          "JSON_ARRAY(JSON_OBJECT('leaf' VALUE 1)))) AS v",
      ),
    ).toBe('{"outer":{"middle":[{"leaf":1}]}}');
    expect(json("SELECT JSON_OBJECT('tags' VALUE JSON_QUERY(doc, '$.tags')) AS v FROM docs")).toBe(
      '{"tags":["x","y"]}',
    );
    expect(json("SELECT JSON_OBJECT('raw' VALUE '{\"name\":\"Acme\"}') AS v")).toBe(
      '{"raw":"{\\"name\\":\\"Acme\\"}"}',
    );
    expect(
      json("SELECT JSON_OBJECT('detail' VALUE JSON_OBJECT('a' VALUE 1, 'a' VALUE 2)) AS v"),
    ).toBe('{"detail":{"a":1,"a":2}}');
    expect(json("SELECT JSON_OBJECT(JSON_OBJECT('a' VALUE 1) VALUE 2) AS v")).toBe(
      '{"{\\"a\\":1}":2}',
    );
  });

  it("aggregates values into JSON arrays with PostgreSQL null semantics", () => {
    expect(value("SELECT JSON_ARRAYAGG(region) AS v FROM rows")).toBe(
      '["west","west","east",null]',
    );
    expect(value("SELECT JSON_ARRAYAGG(DISTINCT region) AS v FROM rows")).toBe(
      '["west","east",null]',
    );
    expect(value("SELECT JSON_ARRAYAGG(region ORDER BY amount) AS v FROM rows")).toBe(
      '["east","west",null,"west"]',
    );
    expect(value("SELECT JSON_ARRAYAGG(region) AS v FROM rows WHERE amount < 0")).toBeNull();
    expect(
      run(
        "SELECT region, JSON_ARRAYAGG(amount) AS amounts FROM rows GROUP BY region ORDER BY region",
      ),
    ).toEqual([
      { region: "east", amounts: "[3]" },
      { region: "west", amounts: "[10,6]" },
      { region: null, amounts: "[8]" },
    ]);
    expect(
      value(
        "SELECT JSON_ARRAYAGG(JSON_OBJECT('amount' VALUE amount)) AS v " +
          "FROM rows WHERE region = 'west'",
      ),
    ).toBe('[{"amount":10},{"amount":6}]');
  });

  it("rejects remaining JSON_ARRAYAGG extensions that are not implemented", () => {
    expect(() => compileQuery("SELECT JSON_ARRAYAGG(*) FROM rows")).toThrow(
      "requires a scalar value expression",
    );
    expect(() =>
      compileQuery("SELECT JSON_ARRAYAGG(region) FILTER (WHERE amount > 5) FROM rows"),
    ).toThrow("filter rows in WHERE");
    expect(() => compileQuery("SELECT JSON_ARRAYAGG(region) OVER () FROM rows")).toThrow(
      "window use is not supported",
    );
  });

  it("aggregates strings with PostgreSQL STRING_AGG semantics", () => {
    expect(value("SELECT STRING_AGG(region, ',') AS v FROM rows")).toBe("west,west,east");
    expect(value("SELECT STRING_AGG(DISTINCT region, '|') AS v FROM rows")).toBe("west|east");
    expect(value("SELECT STRING_AGG(label, ',' ORDER BY amount DESC) AS v FROM rows")).toBe(
      "  alpha  ,delta,xxbravoxx,charlie",
    );
    expect(value("SELECT STRING_AGG(region, ',') AS v FROM rows WHERE amount < 0")).toBeNull();
    expect(
      run(
        "SELECT region, STRING_AGG(label, '/') AS labels FROM rows GROUP BY region ORDER BY region",
      ),
    ).toEqual([
      { region: "east", labels: "charlie" },
      { region: "west", labels: "  alpha  /xxbravoxx" },
      { region: null, labels: "delta" },
    ]);
  });

  it("rejects paths and arities it cannot answer", () => {
    // A constant path is checked once at compile time rather than per row.
    expect(() => compileQuery("SELECT JSON_VALUE(doc, 'meta') AS v FROM docs")).toThrow(
      "paths start at $",
    );
    expect(() => compileQuery("SELECT JSON_VALUE(doc, '$.a[') AS v FROM docs")).toThrow(
      "unclosed subscript",
    );
    // The multi-value forms need a row-producing operator this engine does not have.
    expect(() => compileQuery("SELECT JSON_QUERY(doc, '$.tags[*]') AS v FROM docs")).toThrow(
      "array indexes and member names",
    );
    expect(() => compileQuery("SELECT JSON_VALUE(doc) AS v FROM docs")).toThrow(
      "requires a JSON document and a path",
    );
    expect(() => compileQuery("SELECT IS_JSON(doc) AS v FROM docs")).toThrow(
      "Use the IS JSON predicate",
    );
  });
});

describe("schema statements", () => {
  async function fresh(): Promise<MinnowDatabase> {
    return new MinnowDatabase(new MemoryBlockStore());
  }

  it("declares keys, defaults, and IF NOT EXISTS", async () => {
    const database = await fresh();
    await database.execute(
      "CREATE TABLE t (id INTEGER PRIMARY KEY, name TEXT NOT NULL, tier TEXT DEFAULT 'basic', made TIMESTAMP DEFAULT CURRENT_TIMESTAMP)",
    );
    await database.execute("INSERT INTO t (id, name) VALUES (1, 'ada')");
    const rows = await database.query("SELECT id, name, tier, made IS NOT NULL AS stamped FROM t");
    expect(rows.rows).toEqual([{ id: 1, name: "ada", tier: "basic", stamped: true }]);
    // The table-level spelling of the same single-column key.
    await database.execute("CREATE TABLE u (a INTEGER, b TEXT, PRIMARY KEY (a))");
    await expect(
      database.execute("INSERT INTO u (a, b) VALUES (1, 'x'), (1, 'y')"),
    ).rejects.toThrow();
    // A second CREATE TABLE fails, and IF NOT EXISTS makes it a no-op instead.
    await expect(database.execute("CREATE TABLE t (id INTEGER)")).rejects.toThrow("already exists");
    await expect(database.execute("CREATE TABLE IF NOT EXISTS t (id INTEGER)")).resolves.toEqual({
      kind: "create-table",
      table: "t",
    });
  });

  it("rejects values an SQL integer domain cannot represent exactly", async () => {
    const database = await fresh();
    await database.execute(
      "CREATE TABLE exact_ids (id BIGINT PRIMARY KEY, qty INTEGER NOT NULL, ratio REAL NOT NULL)",
    );
    await database.execute("INSERT INTO exact_ids VALUES (9007199254740991, 2, 1.5)");
    await expect(
      database.insertBatch("exact_ids", [{ id: Number.MAX_SAFE_INTEGER + 1, qty: 2, ratio: 1.5 }]),
    ).rejects.toThrow("id[0] must be a safe integer");
    await expect(
      database.insertBatch("exact_ids", [{ id: 2, qty: 1.25, ratio: 1.5 }]),
    ).rejects.toThrow("qty[0] must be a safe integer");
    // An integer literal beyond 2^53 is not an error: PostgreSQL types it exactly (int8 or
    // NUMERIC), so it stays a tagged exact-NUMERIC constant rather than a rounded Float64.
    const exact = await database.query("SELECT 9007199254740993 AS rounded");
    expect(exact.rows).toEqual([{ rounded: "9007199254740993" }]);
    // Writing that constant follows PostgreSQL's assignment casts, except that an integer
    // column refuses a value Float64 cannot hold instead of silently rounding it. A float
    // column takes the correctly rounded cast, exactly as PostgreSQL's float8 does.
    await expect(
      database.execute("INSERT INTO exact_ids VALUES (9007199254740993, 2, 1.5)"),
    ).rejects.toThrow("id must be a safe integer");
    await database.execute("INSERT INTO exact_ids VALUES (2, 3, 1.000000000000000000000000 / 3)");
    expect((await database.query("SELECT ratio FROM exact_ids WHERE id = 2")).rows).toEqual([
      { ratio: 0.3333333333333333 },
    ]);
    await expect(database.query("SELECT CAST('9007199254740993' AS BIGINT)")).rejects.toThrow(
      "Integer cast is outside the exact safe range",
    );
    expect((await database.introspect()).tables[0]?.columns).toMatchObject([
      { name: "id", type: "number", integer: true },
      { name: "qty", type: "number", integer: true },
      { name: "ratio", type: "number" },
    ]);
    await database.execute("CREATE TABLE copied_ids AS SELECT id FROM exact_ids");
    await database.execute("CREATE VIEW visible_ids AS SELECT id FROM exact_ids");
    const records = await database.listTables();
    expect(records.find(({ name }) => name === "copied_ids")?.columns[0]?.integer).toBe(true);
    expect(records.find(({ name }) => name === "visible_ids")?.columns[0]?.integer).toBe(true);
    await expect(
      database.insertBatch("copied_ids", [{ id: Number.MAX_SAFE_INTEGER + 1 }]),
    ).rejects.toThrow("id[0] must be a safe integer");
  });

  it("preserves exact NUMERIC values through storage, arithmetic, and aggregates", async () => {
    const database = await fresh();
    await database.execute("CREATE TABLE money (id INTEGER PRIMARY KEY, amount DECIMAL(30, 10))");
    await database.execute("INSERT INTO money VALUES (1, 0.1), (2, 0.2)");
    expect(
      (await database.query("SELECT SUM(amount) AS total, AVG(amount) AS mean FROM money")).rows,
    ).toEqual([{ total: "0.3000000000", mean: "0.1500000000" }]);
    expect(
      (
        await database.query(
          "SELECT amount + CAST(0.2 AS NUMERIC) AS total FROM money WHERE id = 1",
        )
      ).rows,
    ).toEqual([{ total: "0.3" }]);
    const shiftedRange =
      "SELECT id FROM money WHERE amount + CAST(? AS NUMERIC) BETWEEN ? AND ? ORDER BY id";
    expect(
      (await database.query(shiftedRange, { params: [0.1, 0.2, 0.2], memoize: false })).rows,
    ).toEqual([{ id: 1 }]);
    expect(
      (await database.query(shiftedRange, { params: [0.1, 0.3, 0.3], memoize: false })).rows,
    ).toEqual([{ id: 2 }]);
    expect(
      (
        await database.query(
          "SELECT total FROM (SELECT amount + CAST(0.2 AS NUMERIC) AS total FROM money) d ORDER BY total DESC",
        )
      ).rows,
    ).toEqual([{ total: "0.4" }, { total: "0.3" }]);
    expect(
      (
        await database.query(
          "SELECT id, SUM(amount) OVER (ORDER BY id) AS running FROM money ORDER BY id",
        )
      ).rows,
    ).toEqual([
      { id: 1, running: "0.1000000000" },
      { id: 2, running: "0.3000000000" },
    ]);
    await database.execute("CREATE INDEX money_amount_idx ON money (amount)");
    expect(
      (await database.query("SELECT amount FROM money WHERE amount > 0.15 ORDER BY amount")).rows,
    ).toEqual([{ amount: "0.2000000000" }]);
    await database.execute("CREATE TABLE copied_money AS SELECT amount FROM money");
    await database.execute("INSERT INTO copied_money VALUES (0.4)");
    expect((await database.query("SELECT SUM(amount) AS total FROM copied_money")).rows).toEqual([
      { total: "0.7000000000" },
    ]);
    expect(
      (await database.listTables()).find(({ name }) => name === "copied_money")?.columns[0]
        ?.sqlDomain,
    ).toMatchObject({ kind: "numeric" });
    await database.execute("CREATE VIEW money_view AS SELECT amount FROM money");
    expect((await database.query("SELECT SUM(amount) AS total FROM money_view")).rows).toEqual([
      { total: "0.3000000000" },
    ]);
    await expect(
      database.execute("INSERT INTO money VALUES (3, '100000000000000000000.00')"),
    ).rejects.toThrow("NUMERIC(30, 10) overflow");
  });

  it("renders NUMERIC results at the column's declared scale", async () => {
    const database = await fresh();
    await database.execute(
      "CREATE TABLE scaled (id INTEGER PRIMARY KEY, price NUMERIC(10, 2), loose NUMERIC)",
    );
    await database.execute("INSERT INTO scaled VALUES (1, '1.50', '1.50'), (2, 7, 7)");
    // A declared scale renders PostgreSQL-style: exactly that many fractional digits. The
    // physical encoding stays canonical (trailing zeros stripped), so the scale is restored
    // by padding at the result boundary — '1.50' round-trips and integers gain the scale.
    expect((await database.query("SELECT price FROM scaled ORDER BY id")).rows).toEqual([
      { price: "1.50" },
      { price: "7.00" },
    ]);
    // Aggregates and CAST targets carry the declared scale, like PostgreSQL's display scale.
    expect(
      (
        await database.query(
          "SELECT MIN(price) AS low, CAST(2 AS NUMERIC(6, 3)) AS wide FROM scaled",
        )
      ).rows,
    ).toEqual([{ low: "1.50", wide: "2.000" }]);
    // Bare NUMERIC declares no scale, so values canonicalize — a documented difference from
    // PostgreSQL, which preserves each inserted value's own scale.
    expect((await database.query("SELECT loose FROM scaled ORDER BY id")).rows).toEqual([
      { loose: "1.5" },
      { loose: "7" },
    ]);
    // Derived arithmetic carries PostgreSQL's display scale: a product sums the operand scales
    // (the integer constant contributes none), so the doubled price still shows two places.
    expect(
      (await database.query("SELECT price * 2 AS doubled FROM scaled WHERE id = 1")).rows,
    ).toEqual([{ doubled: "3.00" }]);
  });

  it("keeps ordinary TEXT distinct from internal SQL-domain encodings", async () => {
    const database = await fresh();
    const numericTwo = "\0minnow-domain:numeric:2";
    const numericTen = "\0minnow-domain:numeric:10";
    const invalidInterval = "\0minnow-domain:interval:not-json";
    await database.execute("CREATE TABLE tagged_text (id INTEGER PRIMARY KEY, value TEXT)");
    await database.insertBatch("tagged_text", [
      { id: 1, value: numericTwo },
      { id: 2, value: numericTen },
      { id: 3, value: invalidInterval },
    ]);

    expect(await database.readTable("tagged_text")).toEqual([
      { id: 1, value: numericTwo },
      { id: 2, value: numericTen },
      { id: 3, value: invalidInterval },
    ]);
    expect((await database.query("SELECT value FROM tagged_text ORDER BY id")).rows).toEqual([
      { value: numericTwo },
      { value: numericTen },
      { value: invalidInterval },
    ]);
    // TEXT ordering stays lexical; the same bytes must not acquire NUMERIC ordering semantics.
    expect(
      (await database.query("SELECT id FROM tagged_text WHERE id < 3 ORDER BY value")).rows,
    ).toEqual([{ id: 2 }, { id: 1 }]);
    expect(
      (await database.query("SELECT id FROM tagged_text WHERE value = ?", { params: [numericTwo] }))
        .rows,
    ).toEqual([{ id: 1 }]);
    expect((await database.query("SELECT ? AS value", { params: [invalidInterval] })).rows).toEqual(
      [{ value: invalidInterval }],
    );
    expect(
      (
        await database.query("SELECT ? || ? AS value", {
          params: ["\0minnow-", "domain:numeric:2"],
        })
      ).rows,
    ).toEqual([{ value: numericTwo }]);
  });

  it("queries stored JSONB values through SQL/JSON functions", async () => {
    const database = await fresh();
    await database.execute("CREATE TABLE native_docs (id INTEGER PRIMARY KEY, document JSONB)");
    await database.execute(
      `INSERT INTO native_docs VALUES (1, '{"meta":{"score":9},"name":"Ada"}')`,
    );
    expect(
      (
        await database.query(
          "SELECT JSON_VALUE(document, '$.name') AS name, " +
            "CAST(JSON_VALUE(document, '$.meta.score') AS INTEGER) AS score " +
            "FROM native_docs",
        )
      ).rows,
    ).toEqual([{ name: "Ada", score: 9 }]);
    expect(
      (await database.query("SELECT document IS JSON AS valid FROM native_docs")).rows,
    ).toEqual([{ valid: true }]);
  });

  it("adds a column to an existing table", async () => {
    const database = await fresh();
    await database.execute("CREATE TABLE t (id INTEGER PRIMARY KEY)");
    await database.execute("INSERT INTO t (id) VALUES (1)");
    await database.execute("ALTER TABLE t ADD COLUMN score INTEGER");
    // Rows written before the column exists read it as NULL.
    expect((await database.query("SELECT id, score FROM t")).rows).toEqual([
      { id: 1, score: null },
    ]);
    await database.execute("INSERT INTO t (id, score) VALUES (2, 7)");
    expect((await database.query("SELECT score FROM t WHERE id = 2")).rows).toEqual([{ score: 7 }]);
    await expect(database.execute("ALTER TABLE t ADD COLUMN score TEXT")).rejects.toThrow(
      "Column already exists",
    );
    // Existing rows have no value for a new column, so it cannot be NOT NULL.
    await expect(
      database.execute("ALTER TABLE t ADD COLUMN flag BOOLEAN NOT NULL"),
    ).rejects.toThrow("adds a nullable column");
  });

  it("drops an independent column without rewriting surviving rows", async () => {
    const database = await fresh();
    await database.execute(
      "CREATE TABLE receipts (id INTEGER PRIMARY KEY, total INTEGER NOT NULL, note TEXT)",
    );
    await database.execute("INSERT INTO receipts VALUES (1, 25, 'cash')");
    await expect(
      database.execute("ALTER TABLE receipts DROP COLUMN note RESTRICT"),
    ).resolves.toEqual({ kind: "drop-column", table: "receipts", column: "note", dropped: true });
    expect((await database.query("SELECT id, total FROM receipts")).rows).toEqual([
      { id: 1, total: 25 },
    ]);
    await expect(database.query("SELECT note FROM receipts")).rejects.toThrow(
      "Ambiguous or missing column: note",
    );
    await expect(
      database.execute("ALTER TABLE receipts DROP COLUMN IF EXISTS note"),
    ).resolves.toMatchObject({ kind: "drop-column", dropped: false });
    await expect(
      database.execute("ALTER TABLE receipts DROP COLUMN total CASCADE"),
    ).rejects.toThrow("DROP COLUMN CASCADE is not supported");
  });

  it("refuses to drop a column while any catalog object still depends on it", async () => {
    const database = await fresh();
    await database.execute(
      "CREATE TABLE guarded (id INTEGER PRIMARY KEY, qty INTEGER CHECK (qty > 0), note TEXT)",
    );
    await database.execute("CREATE VIEW guarded_notes AS SELECT note FROM guarded");
    await expect(database.execute("ALTER TABLE guarded DROP COLUMN id")).rejects.toThrow(
      "The unique key cannot be dropped",
    );
    await expect(database.execute("ALTER TABLE guarded DROP COLUMN qty")).rejects.toThrow(
      "CHECK guarded_qty_check still uses this column",
    );
    await expect(database.execute("ALTER TABLE guarded DROP COLUMN note")).rejects.toThrow(
      "view guarded_notes reads it",
    );
    await database.execute("DROP VIEW guarded_notes");
    await database.execute("CREATE TABLE audit (message TEXT)");
    await database.execute(
      "CREATE TRIGGER copy_guarded AFTER INSERT ON guarded BEGIN INSERT INTO audit (message) VALUES (NEW.note); END",
    );
    await expect(database.execute("ALTER TABLE guarded DROP COLUMN note")).rejects.toThrow(
      "trigger copy_guarded references it",
    );
    await database.execute("CREATE TABLE one_column (only_value TEXT)");
    await expect(database.execute("ALTER TABLE one_column DROP COLUMN only_value")).rejects.toThrow(
      "last column cannot be dropped",
    );
  });

  it("removes a dropped column's persisted full-text data", async () => {
    const store = new MemoryBlockStore();
    const database = new MinnowDatabase(store);
    await database.execute("CREATE TABLE articles (title TEXT, body TEXT)");
    await database.execute("INSERT INTO articles VALUES ('alpha', 'kept')");
    await database.buildFtsIndex("articles", "title");
    const table = await store.getTableByName("articles");
    const title = table?.columns.find(({ name }) => name === "title");
    expect(table?.ftsColumns?.[title?.id ?? ""]?.state).toBe("ready");
    await database.execute("ALTER TABLE articles DROP COLUMN title");
    expect(
      await store.readFtsCandidates(
        table?.id ?? "",
        title?.id ?? "",
        [{ term: "alpha", prefix: false }],
        Number.MAX_SAFE_INTEGER,
      ),
    ).toMatchObject({ rowIdsByTerm: [[]], deltaChunkCount: 0, coversVersion: -1 });
  });

  it("creates a table from a query", async () => {
    const database = await fresh();
    await database.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, region TEXT NOT NULL)");
    await database.execute("INSERT INTO t (id, region) VALUES (1, 'west'), (2, 'east')");
    await database.execute("CREATE TABLE copy AS SELECT id, region FROM t WHERE id = 1");
    expect((await database.query("SELECT * FROM copy")).rows).toEqual([{ id: 1, region: "west" }]);
    await expect(database.execute("CREATE TABLE copy AS SELECT id FROM t")).rejects.toThrow(
      "already exists",
    );
  });

  it("enforces CHECK constraints on every write path", async () => {
    const database = await fresh();
    await database.execute(
      "CREATE TABLE items (id INTEGER PRIMARY KEY, qty INTEGER NOT NULL CHECK (qty > 0), note TEXT, CONSTRAINT short_note CHECK (LENGTH(note) < 5))",
    );
    await database.execute("INSERT INTO items (id, qty, note) VALUES (1, 5, 'abc')");
    // A column constraint and a named table constraint both refuse the row.
    await expect(
      database.execute("INSERT INTO items (id, qty, note) VALUES (2, 0, 'abc')"),
    ).rejects.toThrow("CHECK items_qty_check failed for row 0 of items");
    await expect(
      database.execute("INSERT INTO items (id, qty, note) VALUES (3, 5, 'toolong')"),
    ).rejects.toThrow("CHECK short_note failed");
    // Three-valued logic: an unknown passes, which is why NULL satisfies LENGTH(note) < 5.
    await database.execute("INSERT INTO items (id, qty, note) VALUES (4, 5, NULL)");
    expect((await database.query("SELECT id FROM items ORDER BY id")).rows).toEqual([
      { id: 1 },
      { id: 4 },
    ]);
    // An update is checked against the post-image, so an untouched column still counts.
    await expect(database.execute("UPDATE items SET qty = -1 WHERE id = 1")).rejects.toThrow(
      "CHECK items_qty_check failed",
    );
    await database.execute("UPDATE items SET qty = 9 WHERE id = 1");
    // And so is the update half of an upsert, which runs inside a write scope.
    await expect(
      database.execute(
        "INSERT INTO items (id, qty, note) VALUES (1, -7, 'x') ON CONFLICT (id) DO UPDATE SET qty = EXCLUDED.qty",
      ),
    ).rejects.toThrow("CHECK items_qty_check failed");
    expect((await database.query("SELECT qty FROM items WHERE id = 1")).rows).toEqual([{ qty: 9 }]);
  });

  it("refuses a constraint it could never evaluate", async () => {
    const database = await fresh();
    await expect(database.execute("CREATE TABLE c (a INTEGER CHECK (b > 0))")).rejects.toThrow(
      "refers to a column this table has no: b",
    );
    await expect(database.execute("CREATE TABLE c (a INTEGER CHECK (SUM(a) > 0))")).rejects.toThrow(
      "takes a row condition, not an aggregate",
    );
    // A reference to a table that is not there is refused where it is written.
    await expect(
      database.execute("CREATE TABLE c (a INTEGER, b INTEGER REFERENCES other(id))"),
    ).rejects.toThrow("references a table that does not exist: other");
  });

  it("enforces foreign keys on both sides", async () => {
    const database = await fresh();
    await database.execute("CREATE TABLE customers (id INTEGER PRIMARY KEY, name TEXT NOT NULL)");
    await database.execute(
      "CREATE TABLE orders (id INTEGER PRIMARY KEY, customer INTEGER NOT NULL REFERENCES customers(id), total INTEGER NOT NULL)",
    );
    await database.execute(
      "CREATE TABLE notes (id INTEGER PRIMARY KEY, customer INTEGER REFERENCES customers(id) ON DELETE SET NULL, body TEXT NOT NULL)",
    );
    await database.execute(
      "CREATE TABLE logs (id INTEGER PRIMARY KEY, customer INTEGER NOT NULL REFERENCES customers(id) ON DELETE CASCADE)",
    );
    await database.execute("INSERT INTO customers (id, name) VALUES (1, 'ada'), (2, 'grace')");

    // Child side: a value must name a row that exists, on insert and on update alike.
    await database.execute("INSERT INTO orders (id, customer, total) VALUES (10, 1, 5)");
    await expect(
      database.execute("INSERT INTO orders (id, customer, total) VALUES (11, 99, 5)"),
    ).rejects.toThrow("has no customers row with id 99");
    await expect(database.execute("UPDATE orders SET customer = 98 WHERE id = 10")).rejects.toThrow(
      "has no customers row with id 98",
    );
    // A NULL reference names no parent, matching PostgreSQL's satisfied result.
    await database.execute("INSERT INTO notes (id, customer, body) VALUES (20, NULL, 'none')");

    // Parent side: the default refuses while a child still points at the row.
    await expect(database.execute("DELETE FROM customers WHERE id = 1")).rejects.toThrow(
      "still has 1 orders row(s) referencing customers",
    );
    // With the referencing order gone, the other two actions run: SET NULL clears, CASCADE deletes.
    await database.execute("INSERT INTO notes (id, customer, body) VALUES (21, 1, 'about ada')");
    await database.execute("INSERT INTO logs (id, customer) VALUES (30, 1)");
    await database.execute("DELETE FROM orders WHERE id = 10");
    await database.execute("DELETE FROM customers WHERE id = 1");
    expect((await database.query("SELECT id, customer FROM notes ORDER BY id")).rows).toEqual([
      { id: 20, customer: null },
      { id: 21, customer: null },
    ]);
    expect((await database.query("SELECT COUNT(*) AS n FROM logs")).rows).toEqual([{ n: 0 }]);
    // And the table cannot be dropped while something references it.
    // Whichever key the catalog reports first, the drop names it and refuses.
    await expect(database.execute("DROP TABLE customers")).rejects.toThrow(
      /Cannot drop customers: foreign key \w+ on \w+ references it/,
    );
  });

  it("refuses references it could not keep", async () => {
    const database = await fresh();
    await database.execute("CREATE TABLE customers (id INTEGER PRIMARY KEY, name TEXT NOT NULL)");
    // The reference has to be to the parent's unique key: that is the only column the engine can
    // probe for existence and the only one its keyed writes address rows by.
    await expect(
      database.execute("CREATE TABLE c (a INTEGER REFERENCES customers(name))"),
    ).rejects.toThrow("must reference customers's primary key (id)");
    await expect(
      database.execute("CREATE TABLE c (a TEXT REFERENCES customers(id))"),
    ).rejects.toThrow("compares string with number");
    await expect(
      database.execute(
        "CREATE TABLE c (a INTEGER NOT NULL REFERENCES customers(id) ON DELETE SET NULL)",
      ),
    ).rejects.toThrow("cannot SET NULL a NOT NULL column");
    // A reference always follows its parent's rekey, so only ON UPDATE CASCADE states it;
    // any other ON UPDATE action is refused rather than silently ignored.
    await expect(
      database.execute("CREATE TABLE c (a INTEGER REFERENCES customers(id) ON UPDATE RESTRICT)"),
    ).rejects.toThrow("a rekey always moves its references");
    await expect(
      database.execute("CREATE TABLE c (a INTEGER REFERENCES customers(id) ON UPDATE NO ACTION)"),
    ).rejects.toThrow("a rekey always moves its references");
    await expect(
      database.execute("CREATE TABLE c (a INTEGER REFERENCES customers(id) ON UPDATE SET NULL)"),
    ).rejects.toThrow("a rekey always moves its references");
    await expect(
      database.execute(
        "CREATE TABLE c (a INTEGER REFERENCES customers(id) NOT ENFORCED ON DELETE CASCADE)",
      ),
    ).rejects.toThrow("NOT ENFORCED foreign key cannot declare an ON DELETE action");
  });

  it("checks a foreign key against the parent's key index, not its rows", async () => {
    // The child-side probe asks the parent's persistent unique-key lookup, so its cost does not
    // grow with the parent. Counting block reads is what makes that observable: a probe that
    // scans the parent has to read the parent's blocks, and this insert reads none.
    class CountingStore extends MemoryBlockStore {
      blockReads = 0;

      override async getBlock(id: string): Promise<Uint8Array | undefined> {
        this.blockReads += 1;
        return super.getBlock(id);
      }

      override async getBlocks(ids: readonly string[]): Promise<Array<Uint8Array | undefined>> {
        this.blockReads += ids.length;
        return super.getBlocks(ids);
      }
    }
    const store = new CountingStore();
    const database = new MinnowDatabase(store, { rowsPerBlock: 8, compression: "raw" });
    await database.execute("CREATE TABLE customers (id INTEGER PRIMARY KEY, name TEXT NOT NULL)");
    await database.execute(
      "CREATE TABLE orders (id INTEGER PRIMARY KEY, customer INTEGER NOT NULL REFERENCES customers(id))",
    );
    await database.insertBatch("customers", {
      columns: {
        id: Array.from({ length: 200 }, (_, index) => index + 1),
        name: Array.from({ length: 200 }, (_, index) => `c${String(index + 1)}`),
      },
    });

    store.blockReads = 0;
    await database.execute("INSERT INTO orders (id, customer) VALUES (1, 137)");
    expect(store.blockReads).toBe(0);

    // The rejection still names the missing parent, and still costs no parent scan to find.
    store.blockReads = 0;
    await expect(
      database.execute("INSERT INTO orders (id, customer) VALUES (2, 999)"),
    ).rejects.toThrow("has no customers row with id 999");

    // Read-your-writes inside a scope is unchanged: a parent staged in the same scope satisfies
    // the reference, and one the scope deleted stops satisfying it.
    await database.write(async (tx) => {
      await tx.insertBatch("customers", { columns: { id: [201], name: ["fresh"] } });
      await tx.insertBatch("orders", { columns: { id: [3], customer: [201] } });
    });
    expect((await database.query("SELECT COUNT(*) AS n FROM orders")).rows).toEqual([{ n: 2 }]);
    await expect(
      database.write(async (tx) => {
        await tx.deleteBatch("customers", { keys: [201] });
        await tx.insertBatch("orders", { columns: { id: [4], customer: [201] } });
      }),
    ).rejects.toThrow(/FOREIGN KEY/);
    expect(
      (await database.query("SELECT COUNT(*) AS n FROM customers WHERE id = 201")).rows,
    ).toEqual([{ n: 1 }]);
  });

  it("keeps a cascade atomic with the delete that caused it", async () => {
    const database = await fresh();
    await database.execute("CREATE TABLE parent (id INTEGER PRIMARY KEY, n INTEGER NOT NULL)");
    await database.execute(
      "CREATE TABLE child (id INTEGER PRIMARY KEY, p INTEGER NOT NULL REFERENCES parent(id) ON DELETE CASCADE, note TEXT NOT NULL CHECK (LENGTH(note) < 4))",
    );
    await database.execute("INSERT INTO parent (id, n) VALUES (1, 1)");
    await database.execute("INSERT INTO child (id, p, note) VALUES (10, 1, 'ok')");
    await database.execute("DELETE FROM parent WHERE id = 1");
    expect((await database.query("SELECT COUNT(*) AS n FROM child")).rows).toEqual([{ n: 0 }]);
    expect((await database.query("SELECT COUNT(*) AS n FROM parent")).rows).toEqual([{ n: 0 }]);
  });
});

describe("numeric literals", () => {
  it("reads non-decimal integers and digit separators", () => {
    expect(value("SELECT 0x1F AS v")).toBe(31);
    expect(value("SELECT 0X1f AS v")).toBe(31);
    expect(value("SELECT 0o17 AS v")).toBe(15);
    expect(value("SELECT 0b1011 AS v")).toBe(11);
    expect(value("SELECT 1_000_000 AS v")).toBe(1_000_000);
    expect(value("SELECT 1_0.5_5 AS v")).toBe(10.55);
    expect(value("SELECT 0xFF_FF AS v")).toBe(65_535);
    // 0.x keeps refusing a trailing point after digit separators (next/ reads `1_000.` as
    // PostgreSQL does, 1000).
    for (const bad of ["0xZZ", "1__0", "1_", "0b2", "0o8", "1_000."]) {
      expect(() => compileQuery(`SELECT ${bad} AS v`)).toThrow();
    }
  });

  it("reads unary plus as the identity", () => {
    expect(value("SELECT +5 AS v")).toBe(5);
    expect(value("SELECT 3 - +1 AS v")).toBe(2);
    expect(value("SELECT +amount AS v FROM rows WHERE id = 3")).toBe(3);
  });
});

describe("uncorrelated subqueries over logical domains", () => {
  // T694: an uncorrelated scalar or IN subquery executes separately and is substituted into the
  // outer plan as literals. Those literals are internal values — a NUMERIC keeps its domain tag,
  // protected text keeps its wrapper — and must be marked as such: an unmarked literal was
  // re-protected as user text, which leaked the internal "\u0000minnow-domain:" encoding into
  // results and made every equality and IN membership against a domain column match nothing.
  async function domainDatabase(): Promise<MinnowDatabase> {
    const db = new MinnowDatabase(new MemoryBlockStore());
    await db.execute("CREATE TABLE n (id INTEGER PRIMARY KEY, amount NUMERIC(10,2))");
    await db.execute("INSERT INTO n (id, amount) VALUES (1, '1.25'), (2, '9.75')");
    return db;
  }

  it("returns external values and domain metadata from scalar subqueries", async () => {
    const db = await domainDatabase();
    const scalar = await db.query("SELECT (SELECT amount FROM n WHERE id = 1) AS amount");
    expect(scalar.rows).toEqual([{ amount: "1.25" }]);
    expect(scalar.columnDomains).toEqual([{ kind: "numeric", precision: 10, scale: 2 }]);

    await db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, name TEXT)");
    await db.execute("INSERT INTO t (id, name) VALUES (1, 'n')");
    const json = await db.query("SELECT (SELECT JSON_OBJECT('name' VALUE name) FROM t) AS doc");
    expect(json.rows).toEqual([{ doc: '{"name":"n"}' }]);
    expect(json.columnDomains).toEqual([{ kind: "json" }]);
    const aggregated = await db.query(
      "SELECT COALESCE((SELECT JSON_ARRAYAGG(JSON_OBJECT('name' VALUE name)) FROM t), JSON_ARRAY()) AS docs",
    );
    expect(aggregated.rows).toEqual([{ docs: '[{"name":"n"}]' }]);
    await db.close();
  });

  it("matches domain columns against scalar and IN subquery results", async () => {
    const db = await domainDatabase();
    const equal = await db.query(
      "SELECT id FROM n WHERE amount = (SELECT amount FROM n WHERE id = 1)",
    );
    expect(equal.rows).toEqual([{ id: 1 }]);
    const membership = await db.query(
      "SELECT id FROM n WHERE amount IN (SELECT amount FROM n WHERE id = 1)",
    );
    expect(membership.rows).toEqual([{ id: 1 }]);
    const ordered = await db.query(
      "SELECT id FROM n WHERE amount > (SELECT amount FROM n WHERE id = 1)",
    );
    expect(ordered.rows).toEqual([{ id: 2 }]);

    await db.execute("CREATE TABLE w (id INTEGER PRIMARY KEY, tag UUID)");
    await db.execute("INSERT INTO w (id, tag) VALUES (1, 'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11')");
    const uuid = await db.query("SELECT id FROM w WHERE tag = (SELECT tag FROM w WHERE id = 1)");
    expect(uuid.rows).toEqual([{ id: 1 }]);
    await db.close();
  });

  it("casts domain column values to numbers through their external text", async () => {
    // T703: the number and boolean cast targets read the internal tagged string directly, so
    // CAST(numeric_column AS DOUBLE PRECISION) — the documented route back to arithmetic —
    // failed on the tag and leaked the internal encoding into its error message.
    const db = await domainDatabase();
    const casts = await db.query(
      "SELECT CAST(amount AS DOUBLE PRECISION) AS dp, CAST(amount AS INTEGER) AS whole " +
        "FROM n WHERE id = 1",
    );
    expect(casts.rows).toEqual([{ dp: 1.25, whole: 1 }]);
    // The boolean refusal reads the external decimal text, not the internal tag.
    await expect(
      db.query("SELECT CAST(amount AS BOOLEAN) AS v FROM n WHERE id = 1"),
    ).rejects.toThrow(/Cannot cast this string to a boolean: 1\.25/);
    const rounded = await db.query(
      "SELECT ROUND(CAST(amount AS DOUBLE PRECISION), 1) AS v FROM n WHERE id = 1",
    );
    expect(rounded.rows).toEqual([{ v: 1.3 }]);
    await db.close();
  });

  it("round-trips ordinary text that uses the internal namespace", async () => {
    const db = await domainDatabase();
    await db.execute("CREATE TABLE s (id INTEGER PRIMARY KEY, note TEXT)");
    const tricky = "\u0000minnow-domain:numeric:looks-internal";
    await db.execute("INSERT INTO s (id, note) VALUES (1, $1)", [tricky]);
    const roundTrip = await db.query("SELECT (SELECT note FROM s) AS note");
    expect(roundTrip.rows).toEqual([{ note: tricky }]);
    const matched = await db.query("SELECT id FROM s WHERE note = (SELECT note FROM s)");
    expect(matched.rows).toEqual([{ id: 1 }]);
    await db.close();
  });
});
