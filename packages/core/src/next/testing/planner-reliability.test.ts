/**
 * Workstream D regression & performance tests:
 * - Reliability: bool_and/bool_or/every NULL semantics, FULL OUTER JOIN pushdown,
 *   ungrouped aggregate/HAVING/window pushdown, volatile/sequence pushdown & join RHS ON,
 *   calendar equality bounds (2-digit years, INTERVAL, nonexistent columns, DATE/TIMESTAMP indexes),
 *   quoted identifier provenance, and CTE O(2^k) / parenthesis-free deep expression DoS guards.
 * - Performance: post-view/wildcard derived-table optimization, non-unique IN / equality index
 *   keyLookup, transitive & LEFT JOIN constant propagation, single-pass namedPlaceholders & fast
 *   lexer, lowerParameterized direct literal classification, and zero-alloc columnsIn.
 */
import { describe, expect, it } from "vitest";
import {
  compileQuery,
  compileWithDeclaredTypes,
  executeRowQuery,
  parsedNamedPlaceholders,
} from "../../engine/query.js";
import { SqlCompileError } from "../../engine/errors.js";
import { optimizePlan } from "../../engine/optimizer.js";
import type { DatabaseRow } from "../../engine/batch-types.js";
import type { Rel, ScalarExpr } from "../ir/ir.js";
import { columnsIn, PlanBuilder } from "../lower/plan.js";
import { lowerFrom } from "../lower/from.js";
import { lowerBlock } from "../lower/query.js";
import { parameterize } from "../lower/parameterize.js";
import { copyPlan } from "../exec/create.js";
import { MinnowDatabase } from "../owner/entries/index.js";
import { MemoryBackend } from "../owner/entries/storage/memory.js";
import { LoweredDatabase } from "./lowering-harness.js";
import { oracleRows } from "./differential-adapter.js";
import { StorageCore } from "./storage-core.js";

function collectRels(root: Rel, predicate: (rel: Rel) => boolean): Rel[] {
  const out: Rel[] = [];
  const visit = (rel: Rel): void => {
    if (predicate(rel)) out.push(rel);
    switch (rel.op) {
      case "filter":
      case "project":
      case "fetch":
      case "aggregate":
      case "window":
      case "sort":
      case "limit":
      case "distinct":
      case "fts":
      case "modify":
        visit(rel.input);
        return;
      case "join":
        visit(rel.left);
        visit(rel.right);
        return;
      case "setOp":
        for (const child of rel.inputs) visit(child);
        return;
      case "recursive":
        visit(rel.base);
        visit(rel.step);
        return;
      case "apply":
        visit(rel.outer);
        visit(rel.inner);
        return;
      case "scan":
      case "keyLookup":
      case "indexRange":
      case "input":
      case "values":
      case "series":
      case "workTableScan":
      case "cteScan":
        return;
    }
  };
  visit(root);
  return out;
}

describe("Reliability 1: bool_and / bool_or / every NULL semantics", () => {
  it("matches PostgreSQL on empty, all-NULL, mixed, and GROUP BY inputs in next/", () => {
    const db = new LoweredDatabase();
    db.execute("CREATE TABLE flags (grp integer, val boolean)");
    // Empty table -> NULL, NULL, NULL
    expect(
      db.execute("SELECT bool_and(val) AS ba, bool_or(val) AS bo, every(val) AS ev FROM flags"),
    ).toEqual([{ ba: null, bo: null, ev: null }]);

    db.execute(
      "INSERT INTO flags VALUES " +
        "(1, true), (1, NULL), " +
        "(2, false), (2, NULL), " +
        "(3, NULL), (3, NULL), " +
        "(4, true), (4, false), (4, NULL)",
    );

    expect(
      db.execute(
        "SELECT grp, bool_and(val) AS ba, bool_or(val) AS bo, every(val) AS ev " +
          "FROM flags GROUP BY grp ORDER BY grp",
      ),
    ).toEqual([
      { grp: 1, ba: true, bo: true, ev: true },
      { grp: 2, ba: false, bo: false, ev: false },
      { grp: 3, ba: null, bo: null, ev: null },
      { grp: 4, ba: false, bo: true, ev: false },
    ]);

    expect(
      db.execute(
        "SELECT bool_and(val) AS ba, bool_or(val) AS bo, every(val) AS ev FROM flags WHERE grp = 3",
      ),
    ).toEqual([{ ba: null, bo: null, ev: null }]);
    expect(
      db.execute(
        "SELECT bool_and(val) AS ba, bool_or(val) AS bo, every(val) AS ev FROM flags WHERE grp = 1",
      ),
    ).toEqual([{ ba: true, bo: true, ev: true }]);
  });

  it("matches PostgreSQL in 0.x executeRowQuery as well", () => {
    const tables = new Map<string, DatabaseRow[]>([
      [
        "flags",
        [
          { grp: 1, val: true },
          { grp: 1, val: null },
          { grp: 2, val: false },
          { grp: 2, val: null },
          { grp: 3, val: null },
          { grp: 4, val: true },
          { grp: 4, val: false },
          { grp: 4, val: null },
        ],
      ],
      ["empty", []],
    ]);
    const emptyPlan = compileQuery(
      "SELECT bool_and(val) AS ba, bool_or(val) AS bo, every(val) AS ev FROM empty",
    );
    expect(executeRowQuery(emptyPlan, tables).rows).toEqual([{ ba: null, bo: null, ev: null }]);

    const groupedPlan = compileQuery(
      "SELECT grp, bool_and(val) AS ba, bool_or(val) AS bo, every(val) AS ev " +
        "FROM flags GROUP BY grp ORDER BY grp",
    );
    expect(executeRowQuery(groupedPlan, tables).rows).toEqual([
      { grp: 1, ba: true, bo: true, ev: true },
      { grp: 2, ba: false, bo: false, ev: false },
      { grp: 3, ba: null, bo: null, ev: null },
      { grp: 4, ba: false, bo: true, ev: false },
    ]);
  });
});

describe("Reliability 2: FULL OUTER JOIN predicate pushdown safety", () => {
  it("never pushes outer WHERE predicates into derived sources at or before a FULL JOIN", () => {
    const db = new LoweredDatabase();
    db.execute("CREATE TABLE a (id integer PRIMARY KEY, v text)");
    db.execute("CREATE TABLE b (id integer PRIMARY KEY, v text)");
    db.execute("CREATE TABLE c (id integer PRIMARY KEY, v text)");
    db.execute("INSERT INTO a VALUES (1, 'a1'), (2, 'a2')");
    db.execute("INSERT INTO b VALUES (2, 'b2'), (3, 'b3')");
    db.execute("INSERT INTO c VALUES (2, 'c2'), (3, 'c3')");

    // Only (NULL, 3) has l.id IS NULL; pushing l.id IS NULL into `l` would falsely drop (2,'a2')
    // and turn matched (2, 2) into spurious (NULL, 2)!
    expect(
      db.execute(
        "SELECT l.id AS lid, r.id AS rid FROM (SELECT id FROM a) l " +
          "FULL OUTER JOIN (SELECT id FROM b) r ON l.id = r.id WHERE l.id IS NULL ORDER BY rid",
      ),
    ).toEqual([{ lid: null, rid: 3 }]);

    expect(
      db.execute(
        "SELECT l.id AS lid, r.id AS rid FROM (SELECT id FROM a) l " +
          "FULL OUTER JOIN (SELECT id FROM b) r ON l.id = r.id WHERE l.id = 1",
      ),
    ).toEqual([{ lid: 1, rid: null }]);

    // Inner join BEFORE FULL JOIN must also not receive pushed predicates.
    expect(
      db.execute(
        "SELECT l.id AS lid, m.id AS mid, r.id AS rid " +
          "FROM (SELECT id FROM a) l " +
          "INNER JOIN (SELECT id FROM c) m ON l.id = m.id " +
          "FULL OUTER JOIN (SELECT id FROM b) r ON l.id = r.id " +
          "WHERE m.id IS NULL ORDER BY rid",
      ),
    ).toEqual([{ lid: null, mid: null, rid: 3 }]);
  });
});

describe("Reliability 3: ungrouped aggregate, HAVING, and window pushdown safety", () => {
  it("never pushes predicates into ungrouped aggregates, HAVING, or windows", () => {
    const db = new LoweredDatabase();
    db.execute("CREATE TABLE t (id integer PRIMARY KEY, grp integer, v integer)");
    db.execute("INSERT INTO t VALUES (1, 10, 5), (2, 10, 15), (3, 20, 25)");

    // Ungrouped aggregate: must return 0 rows, NOT (1, 0)!
    expect(
      db.execute("SELECT * FROM (SELECT 1 AS k, count(*) AS c FROM t) s WHERE s.k = 2"),
    ).toEqual([]);

    // Zero-column false predicate over ungrouped aggregate: must return 0 rows, NOT (0)!
    expect(db.execute("SELECT * FROM (SELECT count(*) AS c FROM t) s WHERE 1 = 2")).toEqual([]);

    // Ungrouped HAVING: must return 0 rows.
    expect(
      db.execute(
        "SELECT * FROM (SELECT count(*) AS c FROM t HAVING count(*) > 0) s WHERE s.c = 99",
      ),
    ).toEqual([]);

    // Window function in derived subquery: rn must be computed over all 3 rows before filtering.
    expect(
      db.execute(
        "SELECT id, rn FROM (SELECT id, row_number() OVER (ORDER BY id) AS rn FROM t) s " +
          "WHERE s.id > 1 ORDER BY id",
      ),
    ).toEqual([
      { id: 2, rn: 2 },
      { id: 3, rn: 3 },
    ]);
  });

  it("preserves PostgreSQL 22012 on constant-error predicates over grouped/DISTINCT derived tables", async () => {
    const core = new StorageCore();
    await core.open();
    try {
      await core.execute("CREATE TABLE a (id integer PRIMARY KEY, k integer)");
      await core.execute("INSERT INTO a VALUES (1, 1), (2, 2)");

      for (const sql of [
        "SELECT * FROM (SELECT k, count(*) AS c FROM a GROUP BY k HAVING count(*) > 100000) s WHERE 1 / 0 = 1",
        "SELECT * FROM (SELECT k, count(*) AS c FROM a GROUP BY k HAVING count(*) > 100000) s WHERE s.k = 1 AND 1 / 0 = 1",
        "SELECT * FROM (SELECT DISTINCT k FROM a WHERE id > 100000) s WHERE 1 / 0 = 1",
      ]) {
        await expect(core.execute(sql), sql).rejects.toMatchObject({ sqlState: "22012" });
      }
    } finally {
      await core.close();
    }
  });
});

describe("Reliability 4: volatile & sequence functions not cloned or pushed", () => {
  it("does not clone nextval() / random() into derived WHERE or push into outer join RHS", () => {
    const db = new LoweredDatabase();
    db.execute("CREATE SEQUENCE seq");
    db.execute("CREATE TABLE t (id integer PRIMARY KEY)");
    db.execute("INSERT INTO t VALUES (1), (2), (3)");

    // nextval in derived select list must be evaluated once per row, not duplicated in WHERE.
    const seqRows = db.execute(
      "SELECT id, n FROM (SELECT id, nextval('seq') AS n FROM t) s WHERE s.n > 0 ORDER BY id",
    );
    expect(seqRows).toEqual([
      { id: 1, n: 1 },
      { id: 2, n: 2 },
      { id: 3, n: 3 },
    ]);

    // random() in derived select list must match the returned value against the filter.
    for (let trial = 0; trial < 5; trial += 1) {
      const randRows = db.execute(
        "SELECT id, r FROM (SELECT id, random() AS r FROM t) s WHERE s.r >= 0.5",
      );
      for (const row of randRows) {
        expect(Number(row.r)).toBeGreaterThanOrEqual(0.5);
      }
    }

    // Join RHS ON with volatile / zero-source nextval must NOT evaluate when LHS is empty.
    db.execute("CREATE SEQUENCE join_seq");
    db.execute("CREATE TABLE empty_l (id integer PRIMARY KEY)");
    expect(
      db.execute(
        "SELECT l.id, r.id AS rid FROM empty_l l " +
          "LEFT JOIN t r ON l.id = r.id AND nextval('join_seq') > 0",
      ),
    ).toEqual([]);
    expect(db.execute("SELECT nextval('join_seq') AS v")).toEqual([{ v: 1 }]);

    expect(
      db.execute(
        "SELECT l.id, r.id AS rid FROM empty_l l " +
          "LEFT JOIN t r ON l.id = r.id AND r.id = nextval('join_seq')",
      ),
    ).toEqual([]);
    expect(db.execute("SELECT nextval('join_seq') AS v")).toEqual([{ v: 2 }]);
  });
});

describe("Reliability 5: calendar equality rewrites", () => {
  it("handles 2-digit years, INTERVAL columns, nonexistent columns, and DATE/TIMESTAMP indexes", async () => {
    const db = new LoweredDatabase();
    db.execute(
      "CREATE TABLE events (" +
        "id integer PRIMARY KEY, " +
        "d date NOT NULL, " +
        "ts timestamp NOT NULL, " +
        "iv interval NOT NULL)",
    );
    db.execute("CREATE INDEX events_d_idx ON events (d)");
    db.execute("CREATE INDEX events_ts_idx ON events (ts)");

    // INTERVAL column must NOT be rewritten into a Date/Timestamp range (must stay scan + extract).
    const ivPlan = db.lower("SELECT id FROM events WHERE EXTRACT(YEAR FROM iv) = 2 ORDER BY id");
    expect(ivPlan.kind).toBe("query");
    if (ivPlan.kind === "query") {
      expect(collectRels(ivPlan.plan.root, (r) => r.op === "indexRange")).toHaveLength(0);
      expect(JSON.stringify(ivPlan.plan.root)).toContain('"fn":"extract"');
    }

    // Nonexistent column must throw 42703 even with a non-integer year literal.
    expect(() => db.lower("SELECT id FROM events WHERE EXTRACT(YEAR FROM nope) = 2025.5")).toThrow(
      /nope/i,
    );

    // DATE and TIMESTAMP indexes are used via typed indexRange!
    const datePlan = db.lower("SELECT id FROM events WHERE EXTRACT(YEAR FROM d) = 2025");
    expect(datePlan.kind).toBe("query");
    if (datePlan.kind === "query") {
      expect(collectRels(datePlan.plan.root, (r) => r.op === "indexRange").length).toBeGreaterThan(
        0,
      );
    }

    const tsPlan = db.lower(
      "SELECT id FROM events WHERE DATE_TRUNC('month', ts) = TIMESTAMP '2025-06-01 00:00:00'",
    );
    expect(tsPlan.kind).toBe("query");
    if (tsPlan.kind === "query") {
      expect(collectRels(tsPlan.plan.root, (r) => r.op === "indexRange").length).toBeGreaterThan(0);
    }

    // End-to-end execution of 2-digit years, INTERVAL, DATE index, and TIMESTAMP index on StorageCore.
    const core = await new StorageCore().open();
    const queryRows = async (sql: string) => {
      const result = await core.execute(sql);
      if (!("batches" in result)) throw new Error(`Expected rows for ${sql}`);
      return oracleRows(result);
    };
    try {
      await core.execute(
        "CREATE TABLE events (" +
          "id integer PRIMARY KEY, " +
          "d date NOT NULL, " +
          "ts timestamp NOT NULL, " +
          "iv interval NOT NULL)",
      );
      await core.execute("CREATE INDEX events_d_idx ON events (d)");
      await core.execute("CREATE INDEX events_ts_idx ON events (ts)");
      await core.execute(
        "INSERT INTO events VALUES " +
          "(1, DATE '0050-06-15', TIMESTAMP '0050-06-15 12:00:00', INTERVAL '2 years'), " +
          "(2, DATE '1950-06-15', TIMESTAMP '1950-06-15 12:00:00', INTERVAL '5 years'), " +
          "(3, DATE '2025-06-15', TIMESTAMP '2025-06-15 12:30:00', INTERVAL '2 years 3 months')",
      );

      // 2-digit year 50 must match 0050, NOT 1950!
      expect(await queryRows("SELECT id FROM events WHERE EXTRACT(YEAR FROM d) = 50")).toEqual([
        { id: 1 },
      ]);
      expect(await queryRows("SELECT id FROM events WHERE EXTRACT(YEAR FROM ts) = 50")).toEqual([
        { id: 1 },
      ]);

      // INTERVAL column returns exact matching rows without crashing or miscompiling!
      expect(
        await queryRows("SELECT id FROM events WHERE EXTRACT(YEAR FROM iv) = 2 ORDER BY id"),
      ).toEqual([{ id: 1 }, { id: 3 }]);

      // Indexed DATE and TIMESTAMP range queries return exact rows!
      expect(await queryRows("SELECT id FROM events WHERE EXTRACT(YEAR FROM d) = 2025")).toEqual([
        { id: 3 },
      ]);
      expect(
        await queryRows(
          "SELECT id FROM events WHERE DATE_TRUNC('month', ts) = TIMESTAMP '2025-06-01 00:00:00'",
        ),
      ).toEqual([{ id: 3 }]);
    } finally {
      await core.close();
    }
  });

  it("fixes 0.x Date.UTC 2-digit year mapping in optimizer.ts", () => {
    const plan = optimizePlan(
      compileQuery("SELECT id FROM events WHERE EXTRACT(YEAR FROM at) = 50"),
    );
    expect(plan.predicates[0]?.operator).toBe(">=");
    expect(plan.predicates[1]?.operator).toBe("<");
    const start = plan.predicates[0]?.right;
    const end = plan.predicates[1]?.right;
    expect(
      start?.kind === "literal" && start.value instanceof Date && start.value.getUTCFullYear(),
    ).toBe(50);
    expect(end?.kind === "literal" && end.value instanceof Date && end.value.getUTCFullYear()).toBe(
      51,
    );
  });
});

describe("Reliability 6: quoted identifier provenance in optimizer rewrites", () => {
  it("preserves quoted identifiers through OR->IN coalescing and join constant propagation", () => {
    const db = new LoweredDatabase();
    db.execute('CREATE TABLE q1 ("X" integer PRIMARY KEY, "a.b" integer)');
    db.execute('CREATE TABLE q2 ("a.b" integer PRIMARY KEY, label text)');
    db.execute("INSERT INTO q1 VALUES (1, 10), (2, 20), (3, 30)");
    db.execute("INSERT INTO q2 VALUES (1, 'one'), (2, 'two'), (10, 'ten')");

    expect(db.execute('SELECT "X", "a.b" FROM q1 WHERE "X" = 1 OR "X" = 2 ORDER BY "X"')).toEqual([
      { X: 1, "a.b": 10 },
      { X: 2, "a.b": 20 },
    ]);

    expect(
      db.execute('SELECT "X", "a.b" FROM q1 WHERE "a.b" = 10 OR "a.b" = 30 ORDER BY "X"'),
    ).toEqual([
      { X: 1, "a.b": 10 },
      { X: 3, "a.b": 30 },
    ]);

    expect(
      db.execute(
        'SELECT l."X", r.label FROM q1 l INNER JOIN q2 r ON l."X" = r."a.b" WHERE l."X" = 1',
      ),
    ).toEqual([{ X: 1, label: "one" }]);

    // Quoted "a.b" and qualified a.b must NOT be conflated by sameColumnOrEqualities.
    db.execute('CREATE TABLE a (b integer, "a.b" integer)');
    db.execute("INSERT INTO a VALUES (1, 99), (99, 2), (5, 5)");
    expect(db.execute('SELECT b, "a.b" FROM a WHERE "a.b" = 2 OR a.b = 1 ORDER BY b')).toEqual([
      { b: 1, "a.b": 99 },
      { b: 99, "a.b": 2 },
    ]);
  });
});

describe("Reliability 7: CTE O(2^k) AST DoS & parenthesis-free deep expression stack overflow", () => {
  it("rejects exponential CTE self-join blowup with SqlCompileError", () => {
    const defs = ["c0 AS (SELECT 1 AS x)"];
    for (let i = 1; i <= 20; i += 1) {
      const prev = `c${String(i - 1)}`;
      defs.push(`c${String(i)} AS (SELECT a.x FROM ${prev} a JOIN ${prev} b ON a.x = b.x)`);
    }
    const sql = `WITH ${defs.join(", ")} SELECT * FROM c20`;
    expect(() => compileQuery(sql)).toThrow(SqlCompileError);
  });

  it("rejects parenthesis-free deep recursive NOT, unary +/-, and CASE with SqlCompileError", () => {
    expect(() => compileQuery(`SELECT ${"NOT ".repeat(200)}true`)).toThrow(SqlCompileError);
    expect(() => compileQuery(`SELECT ${"+ ".repeat(200)}1`)).toThrow(SqlCompileError);
    expect(() => compileQuery(`SELECT ${"- ".repeat(200)}1`)).toThrow(SqlCompileError);
    expect(() =>
      compileQuery(`SELECT ${"CASE WHEN true THEN ".repeat(160)}1${" END".repeat(160)}`),
    ).toThrow(SqlCompileError);
  });
});

describe("Performance 1: post-view & wildcard derived-table optimization", () => {
  it("pushes point-lookup predicates and prunes unused columns through views and SELECT * derived tables", () => {
    const db = new LoweredDatabase();
    db.execute("CREATE TABLE items (id integer PRIMARY KEY, name text, bio text, payload text)");
    db.execute(
      "INSERT INTO items VALUES " +
        "(1, 'a', 'long-bio-1', 'huge-1'), " +
        "(2, 'b', 'long-bio-2', 'huge-2'), " +
        "(3, 'c', 'long-bio-3', 'huge-3')",
    );
    db.execute("CREATE VIEW items_v AS SELECT id, name, bio, payload FROM items");

    const viewPlan = db.lower("SELECT name FROM items_v WHERE id = 2");
    expect(viewPlan.kind).toBe("query");
    if (viewPlan.kind === "query") {
      const lookups = collectRels(viewPlan.plan.root, (r) => r.op === "keyLookup");
      expect(lookups).toHaveLength(1);
      const lookup = lookups[0];
      expect(lookup?.op).toBe("keyLookup");
      if (lookup?.op === "keyLookup") {
        // Must prune bio and payload — at most id & name are read!
        expect(lookup.columns.length).toBeLessThanOrEqual(2);
      }
    }
    expect(db.execute("SELECT name FROM items_v WHERE id = 2")).toEqual([{ name: "b" }]);

    // Wildcard derived table: SELECT * expanded, then predicate pushed + unused columns pruned!
    const wildPlan = db.lower("SELECT name FROM (SELECT * FROM items) s WHERE s.id = 2");
    expect(wildPlan.kind).toBe("query");
    if (wildPlan.kind === "query") {
      const lookups = collectRels(wildPlan.plan.root, (r) => r.op === "keyLookup");
      expect(lookups).toHaveLength(1);
      const lookup = lookups[0];
      if (lookup?.op === "keyLookup") {
        expect(lookup.columns.length).toBeLessThanOrEqual(2);
      }
    }
    expect(db.execute("SELECT name FROM (SELECT * FROM items) s WHERE s.id = 2")).toEqual([
      { name: "b" },
    ]);
  });
});

describe("Performance 2: non-unique IN, composite IN, and ENUM equality index keyLookup", () => {
  it("uses keyLookup for non-unique IN, composite leading-= + IN, and ENUM equality indexes", () => {
    const db = new LoweredDatabase();
    db.execute("CREATE TYPE mood AS ENUM ('sad', 'ok', 'happy')");
    db.execute(
      "CREATE TABLE orders (" +
        "id integer PRIMARY KEY, " +
        "tenant integer NOT NULL, " +
        "code text NOT NULL, " +
        "category integer NOT NULL, " +
        "state mood NOT NULL)",
    );
    db.execute("CREATE INDEX orders_cat_idx ON orders (category)");
    db.execute("CREATE INDEX orders_tenant_code_idx ON orders (tenant, code)");
    db.execute("CREATE UNIQUE INDEX orders_uniq_tc ON orders (tenant, id)");
    db.execute("CREATE INDEX orders_state_idx ON orders (state)");
    db.execute(
      "INSERT INTO orders VALUES " +
        "(1, 10, 'a', 100, 'happy'), " +
        "(2, 10, 'b', 200, 'sad'), " +
        "(3, 20, 'a', 300, 'ok'), " +
        "(4, 10, 'c', 100, 'happy')",
    );

    const catPlan = db.lower("SELECT id FROM orders WHERE category IN (100, 300) ORDER BY id");
    expect(catPlan.kind).toBe("query");
    if (catPlan.kind === "query") {
      expect(collectRels(catPlan.plan.root, (r) => r.op === "keyLookup").length).toBeGreaterThan(0);
    }
    expect(db.execute("SELECT id FROM orders WHERE category IN (100, 300) ORDER BY id")).toEqual([
      { id: 1 },
      { id: 3 },
      { id: 4 },
    ]);

    const compPlan = db.lower(
      "SELECT id FROM orders WHERE tenant = 10 AND code IN ('a', 'c') ORDER BY id",
    );
    expect(compPlan.kind).toBe("query");
    if (compPlan.kind === "query") {
      expect(collectRels(compPlan.plan.root, (r) => r.op === "keyLookup").length).toBeGreaterThan(
        0,
      );
    }
    expect(
      db.execute("SELECT id FROM orders WHERE tenant = 10 AND code IN ('a', 'c') ORDER BY id"),
    ).toEqual([{ id: 1 }, { id: 4 }]);

    const uniqCompPlan = db.lower(
      "SELECT id FROM orders WHERE tenant = 10 AND id IN (1, 4) ORDER BY id",
    );
    expect(uniqCompPlan.kind).toBe("query");
    if (uniqCompPlan.kind === "query") {
      expect(
        collectRels(uniqCompPlan.plan.root, (r) => r.op === "keyLookup").length,
      ).toBeGreaterThan(0);
    }
    expect(
      db.execute("SELECT id FROM orders WHERE tenant = 10 AND id IN (1, 4) ORDER BY id"),
    ).toEqual([{ id: 1 }, { id: 4 }]);

    const enumPlan = db.lower("SELECT id FROM orders WHERE state = 'happy' ORDER BY id");
    expect(enumPlan.kind).toBe("query");
    if (enumPlan.kind === "query") {
      expect(collectRels(enumPlan.plan.root, (r) => r.op === "keyLookup").length).toBeGreaterThan(
        0,
      );
    }
    expect(db.execute("SELECT id FROM orders WHERE state = 'happy' ORDER BY id")).toEqual([
      { id: 1 },
      { id: 4 },
    ]);
  });
});

describe("Performance 3: transitive & LEFT JOIN constant propagation", () => {
  it("propagates constants transitively across joins with extra ON predicates and into LEFT JOIN RHS", () => {
    const db = new LoweredDatabase();
    db.execute("CREATE TABLE a (id integer PRIMARY KEY, label text)");
    db.execute(
      "CREATE TABLE b (id integer PRIMARY KEY, a_id integer NOT NULL, ok boolean NOT NULL)",
    );
    db.execute("CREATE TABLE c (a_id integer PRIMARY KEY, note text)");
    db.execute("CREATE INDEX b_a_idx ON b (a_id)");
    db.execute("INSERT INTO a VALUES (1, 'a1'), (2, 'a2'), (3, 'a3')");
    db.execute("INSERT INTO b VALUES (10, 1, true), (20, 2, true), (21, 2, false)");
    db.execute("INSERT INTO c VALUES (1, 'c1'), (2, 'c2')");

    // Transitive through b (which has an extra ON predicate `b.ok = true`) into c!
    const transitiveSql =
      "SELECT a.label, c.note FROM a " +
      "JOIN b ON a.id = b.a_id AND b.ok = true " +
      "JOIN c ON b.a_id = c.a_id " +
      "WHERE a.id = 2";
    const tPlan = db.lower(transitiveSql);
    expect(tPlan.kind).toBe("query");
    if (tPlan.kind === "query") {
      // Both `a` and `c` should use keyLookup (PK) thanks to transitive propagation!
      const lookups = collectRels(tPlan.plan.root, (r) => r.op === "keyLookup");
      expect(lookups.length).toBeGreaterThanOrEqual(2);
    }
    expect(db.execute(transitiveSql)).toEqual([{ label: "a2", note: "c2" }]);

    // LEFT JOIN RHS propagation: a.id = 3 pushes c.a_id = 3 into c (keyLookup!),
    // while still preserving the null-extended row (3, NULL) because c has no row 3!
    const leftSql = "SELECT a.id, c.note FROM a LEFT JOIN c ON a.id = c.a_id WHERE a.id = 3";
    const lPlan = db.lower(leftSql);
    expect(lPlan.kind).toBe("query");
    if (lPlan.kind === "query") {
      const lookups = collectRels(lPlan.plan.root, (r) => r.op === "keyLookup");
      expect(lookups.length).toBe(2);
    }
    expect(db.execute(leftSql)).toEqual([{ id: 3, note: null }]);
    expect(
      db.execute("SELECT a.id, c.note FROM a LEFT JOIN c ON a.id = c.a_id WHERE a.id = 2"),
    ).toEqual([{ id: 2, note: "c2" }]);
  });
});

describe("Performance 4-6: single-pass placeholders, lowerParameterized, columnsIn", () => {
  it("captures namedPlaceholders on parsed plans in a single pass", () => {
    const plan = compileWithDeclaredTypes(() =>
      compileQuery("SELECT $2 AS b, $1 AS a, 'it''s $99' AS s, $tag$hello $88$tag$ AS d"),
    );
    const named = parsedNamedPlaceholders(plan);
    expect(named).toBeInstanceOf(Set);
    expect([...(named ?? [])].sort((a, b) => a - b)).toEqual([0, 1]);

    const positional = compileWithDeclaredTypes(() => compileQuery("SELECT ? AS a, ? AS b"));
    expect(parsedNamedPlaceholders(positional)).toBeNull();
  });

  it("classifies lifted literals directly in lowerParameterized including signed minima and strings", () => {
    const db = new LoweredDatabase();
    db.execute("CREATE TABLE kv (id integer PRIMARY KEY, big bigint, name text)");
    db.execute("INSERT INTO kv VALUES (-2147483648, -9223372036854775808, 'it''s ok')");

    for (const sql of [
      "SELECT name FROM kv WHERE id = -2147483648",
      "SELECT name FROM kv WHERE big = -9223372036854775808",
      "SELECT id FROM kv WHERE name = 'it''s ok'",
    ]) {
      const p = parameterize(sql);
      expect(p).not.toBeNull();
      if (p !== null) {
        const res = db.lowerer.lowerParameterized(p, db.context());
        expect(res.kind).toBe("parameterized");
      }
    }
  });

  it("computes columnsIn without cloning expressions", () => {
    const intType = { kind: "int32" as const, bits: 32 as const };
    const expr: ScalarExpr = {
      op: "case",
      branches: [
        {
          when: {
            op: "compare",
            cmp: "=",
            left: { op: "column", index: 3, type: intType },
            right: { op: "column", index: 7, type: intType },
            collation: null,
            type: { kind: "bool" },
          },
          then: { op: "column", index: 1, type: intType },
        },
      ],
      otherwise: { op: "column", index: 9, type: intType },
      type: intType,
    };
    expect([...columnsIn(expr)].sort((a, b) => a - b)).toEqual([1, 3, 7, 9]);
  });
});

describe("Council regressions (B2, B3, B4)", () => {
  it("B2: ILIKE with lowercase ASCII ESCAPE treats escape case-sensitively like PostgreSQL", async () => {
    const core = new StorageCore();
    await core.open();
    try {
      await core.execute("CREATE TABLE t (id integer PRIMARY KEY, s text)");
      await core.execute("INSERT INTO t VALUES (1, 'axb'), (2, 'ab'), (3, 'AXB'), (4, 'a_b')");
      const q = async (sql: string) => {
        const res = await core.execute(sql);
        const rows = "batches" in res ? res : "returning" in res ? res.returning : undefined;
        if (!rows) throw new Error("expected query or returning rows");
        return oracleRows(rows);
      };
      expect(await q("SELECT id FROM t WHERE s ILIKE 'aXb' ESCAPE 'x' ORDER BY id")).toEqual([
        { id: 1 },
        { id: 3 },
      ]);
      expect(await q("SELECT id FROM t WHERE s ILIKE 'aX_b' ESCAPE 'x' ORDER BY id")).toEqual([]);
      expect(await q("SELECT id FROM t WHERE s ILIKE 'ax_b' ESCAPE 'x' ORDER BY id")).toEqual([
        { id: 4 },
      ]);
    } finally {
      await core.close();
    }
  });

  it("B3: flat left-associative OR / + / || chains past 512 terms parse and execute", async () => {
    const core = new StorageCore();
    await core.open();
    try {
      await core.execute("CREATE TABLE t (id integer PRIMARY KEY)");
      await core.execute("INSERT INTO t VALUES (1), (600)");
      const orClause = Array.from({ length: 600 }, (_, i) => `id = ${String(i + 1)}`).join(" OR ");
      const r1 = await core.execute(`SELECT count(*) AS c FROM t WHERE ${orClause}`);
      if (!("batches" in r1)) throw new Error("expected query");
      expect(oracleRows(r1)).toEqual([{ c: 2 }]);

      const plusChain = Array.from({ length: 600 }, () => "1").join(" + ");
      const r2 = await core.execute(`SELECT ${plusChain} AS s`);
      if (!("batches" in r2)) throw new Error("expected query");
      expect(oracleRows(r2)).toEqual([{ s: 600 }]);

      const concatChain = Array.from({ length: 600 }, () => "'a'").join(" || ");
      const r3 = await core.execute(`SELECT length(${concatChain}) AS n`);
      if (!("batches" in r3)) throw new Error("expected query");
      expect(oracleRows(r3)).toEqual([{ n: 600 }]);
    } finally {
      await core.close();
    }
  });

  it("B4: bool_and / bool_or / every evaluate volatile arguments once per row (no spurious NULLs)", async () => {
    const core = new StorageCore();
    await core.open();
    try {
      const q = async (sql: string, params?: Parameters<StorageCore["execute"]>[1]) => {
        const res = await core.execute(sql, params);
        if (!("batches" in res)) throw new Error("expected query");
        return oracleRows(res);
      };
      expect(
        await q(
          "SELECT count(*) FILTER (WHERE ba IS NULL) AS nulls_and, " +
            "count(*) FILTER (WHERE ev IS NULL) AS nulls_every, " +
            "count(*) FILTER (WHERE bo IS NULL) AS nulls_or " +
            "FROM (SELECT g, bool_and(random() > 0.5) AS ba, every(random() > 0.5) AS ev, bool_or(random() > 0.5) AS bo " +
            "FROM generate_series(1, 500) g GROUP BY g) s",
        ),
      ).toEqual([{ nulls_and: 0, nulls_every: 0, nulls_or: 0 }]);

      // Untyped NULL, parameter, FILTER, DISTINCT, default output names, and 42883 on non-bool.
      expect(await q("SELECT bool_and(NULL), every(true), bool_or($1)", [false])).toEqual([
        { bool_and: null, every: true, bool_or: false },
      ]);
      expect(
        await q(
          "SELECT bool_and(DISTINCT v) AS da, bool_and(v) FILTER (WHERE id > 1) AS fa " +
            "FROM (VALUES (1, false), (2, true), (3, true)) AS t(id, v)",
        ),
      ).toEqual([{ da: false, fa: true }]);
      await expect(core.execute("SELECT bool_and(1)")).rejects.toMatchObject({
        sqlState: "42883",
      });
    } finally {
      await core.close();
    }
  });

  it("Round 2 Blocker 1: NATURAL JOIN and USING over derived tables / CTEs never prune join keys", async () => {
    const core = new StorageCore();
    await core.open();
    try {
      await core.execute("CREATE TABLE a (id integer PRIMARY KEY, k integer)");
      await core.execute("CREATE TABLE o (id integer PRIMARY KEY, k integer, q integer)");
      await core.execute("INSERT INTO a VALUES (1, 1), (2, 2)");
      await core.execute("INSERT INTO o VALUES (1, 1, 10), (2, 9, 20)");
      const q = async (sql: string) => {
        const res = await core.execute(sql);
        const rows = "batches" in res ? res : "returning" in res ? res.returning : undefined;
        if (!rows) throw new Error("expected query or returning rows");
        return oracleRows(rows);
      };

      expect(
        await q(
          "SELECT count(*) AS c FROM (SELECT id, k FROM a) s NATURAL JOIN (SELECT id, k, q FROM o) t",
        ),
      ).toEqual([{ c: 1 }]);
      expect(
        await q(
          "SELECT count(*) AS c FROM (SELECT k, id FROM a) s NATURAL JOIN (SELECT id, k, q FROM o) t",
        ),
      ).toEqual([{ c: 1 }]);
      expect(
        await q(
          "SELECT 1 AS one FROM (SELECT id, k FROM a) s NATURAL JOIN (SELECT id, k, q FROM o) t",
        ),
      ).toEqual([{ one: 1 }]);
      expect(
        await q(
          "SELECT sum(1) AS s FROM (SELECT id, k FROM a) s NATURAL JOIN (SELECT id, k, q FROM o) t",
        ),
      ).toEqual([{ s: 1 }]);
      expect(
        await q(
          "SELECT EXISTS (SELECT 1 FROM (SELECT k, id FROM a WHERE id = 2) s NATURAL JOIN (SELECT id, k, q FROM o) t) AS e",
        ),
      ).toEqual([{ e: false }]);
      expect(await q("SELECT (SELECT count(*) FROM a NATURAL JOIN o) AS c")).toEqual([{ c: 1 }]);
      expect(
        await q(
          "WITH s AS (SELECT k, id FROM a), t AS (SELECT id, k, q FROM o) SELECT count(*) AS c FROM s NATURAL JOIN t",
        ),
      ).toEqual([{ c: 1 }]);
      expect(
        await q("SELECT count(*) AS c FROM a NATURAL JOIN (SELECT id, k, q FROM o) t"),
      ).toEqual([{ c: 1 }]);
      expect(
        await q(
          "SELECT count(*) AS c FROM (SELECT id, k FROM a) s JOIN (SELECT id, k, q FROM o) t USING (id, k)",
        ),
      ).toEqual([{ c: 1 }]);
    } finally {
      await core.close();
    }
  });

  it("Round 3 Blocker: NATURAL JOIN in DML VALUES, RETURNING, and CREATE TABLE AS VALUES subqueries", async () => {
    const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
    try {
      await db.execute("CREATE TABLE a (id integer PRIMARY KEY, k integer)");
      await db.execute("CREATE TABLE o (id integer PRIMARY KEY, k integer, q integer)");
      await db.execute("CREATE TABLE n (id integer PRIMARY KEY, v integer)");
      await db.execute("CREATE TABLE b (id integer PRIMARY KEY, flag boolean)");
      await db.execute("INSERT INTO a VALUES (1, 1), (2, 2)");
      await db.execute("INSERT INTO o VALUES (1, 1, 10), (2, 9, 20)");
      const q = async (sql: string) => (await db.execute(sql)).rows();

      // INSERT ... VALUES with scalar NATURAL JOIN subquery (+ RETURNING)
      expect(
        await q("INSERT INTO n VALUES (1, (SELECT count(*) FROM a NATURAL JOIN o)) RETURNING v"),
      ).toEqual([{ v: 1 }]);
      expect(await q("SELECT v FROM n WHERE id = 1")).toEqual([{ v: 1 }]);

      // INSERT ... RETURNING with NATURAL JOIN (inner, LEFT, FULL)
      expect(
        await q(
          "INSERT INTO n VALUES (2, 7) RETURNING (SELECT count(*) FROM a NATURAL JOIN o) AS c",
        ),
      ).toEqual([{ c: 1 }]);
      expect(
        await q(
          "INSERT INTO n VALUES (3, 8) RETURNING (SELECT count(*) FROM a NATURAL LEFT JOIN o) AS c",
        ),
      ).toEqual([{ c: 2 }]);
      expect(
        await q(
          "INSERT INTO n VALUES (4, 9) RETURNING (SELECT count(*) FROM a NATURAL FULL JOIN o) AS c",
        ),
      ).toEqual([{ c: 3 }]);

      // UPDATE ... RETURNING with NATURAL JOIN
      expect(
        await q(
          "UPDATE n SET v = 3 WHERE id = 1 RETURNING (SELECT count(*) FROM a NATURAL JOIN o) AS c",
        ),
      ).toEqual([{ c: 1 }]);

      // INSERT ... VALUES and DELETE ... RETURNING with EXISTS (NATURAL JOIN)
      await db.execute(
        "INSERT INTO b VALUES (1, EXISTS (SELECT 1 FROM a NATURAL JOIN o WHERE a.id = 2))",
      );
      expect(await q("SELECT flag FROM b WHERE id = 1")).toEqual([{ flag: false }]);
      expect(
        await q(
          "DELETE FROM b WHERE id = 1 RETURNING EXISTS (SELECT 1 FROM a NATURAL JOIN o WHERE a.id = 2) AS e",
        ),
      ).toEqual([{ e: false }]);

      // CREATE TABLE AS VALUES with derived NATURAL JOIN subquery
      await db.execute(
        "CREATE TABLE ct AS VALUES ((SELECT count(*) FROM (SELECT k, id FROM a) s NATURAL JOIN (SELECT id, k, q FROM o) t))",
      );
      expect(await q("SELECT * FROM ct")).toEqual([{ column1: 1n }]);

      // Correlated RETURNING subquery still refuses as unsupported correlatedSubquery (not 42P01)
      await expect(
        db.execute(
          "INSERT INTO n VALUES (99, 1) RETURNING (SELECT count(*) FROM a WHERE a.id = n.id)",
        ),
      ).rejects.toThrow(/correlated subquery/i);
    } finally {
      await db.close();
    }

    // Defensive invariant: an unprepared NATURAL JOIN reaching lowerFrom fails loudly (XX000).
    const ldb = new LoweredDatabase();
    ldb.execute("CREATE TABLE a (id integer PRIMARY KEY, k integer)");
    ldb.execute("CREATE TABLE o (id integer PRIMARY KEY, k integer)");
    const raw = compileWithDeclaredTypes(() =>
      compileQuery("SELECT count(*) FROM a NATURAL JOIN o"),
    );
    const builder = new PlanBuilder(
      ldb.catalog.view,
      {
        parameters: {
          slot: () => 0,
          fix: () => ({ kind: "int32" }),
          type: () => null,
          declared: () => null,
          has: () => false,
        } as never,
        catalog: ldb.catalog.view,
        clock: () => 0,
        volatile: false,
        sequences: false,
      },
      undefined as never,
      undefined as never,
    );
    expect(() => lowerFrom(raw.base, raw.joins, builder, { lowerBlock })).toThrow(
      /unresolved NATURAL join/i,
    );
  });

  it("Round 4 Blockers 1-3: correlated EXISTS NATURAL JOIN, MERGE subqueries, and aliased inner table scoping", async () => {
    const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
    try {
      await db.execute("CREATE TABLE a (id integer PRIMARY KEY, k integer)");
      await db.execute("CREATE TABLE o (id integer PRIMARY KEY, k integer, q integer)");
      await db.execute("CREATE TABLE n (id integer PRIMARY KEY, v integer)");
      await db.execute("INSERT INTO a VALUES (1, 1), (2, 2)");
      await db.execute("INSERT INTO o VALUES (1, 1, 10), (2, 9, 20)");
      await db.execute("INSERT INTO n VALUES (1, 100), (2, 200)");
      await db.execute("CREATE VIEW v_a AS SELECT id, k FROM a");
      const q = async (sql: string) => (await db.execute(sql)).rows();

      // Blocker 1: correlated EXISTS / NOT EXISTS / CREATE VIEW over NATURAL [LEFT|FULL] JOIN
      expect(
        await q(
          "SELECT n.id FROM n WHERE EXISTS (SELECT 1 FROM a NATURAL JOIN o WHERE a.id = n.id) ORDER BY n.id",
        ),
      ).toEqual([{ id: 1 }]);
      expect(
        await q(
          "SELECT n.id FROM n WHERE NOT EXISTS (SELECT 1 FROM a NATURAL JOIN o WHERE a.id = n.id) ORDER BY n.id",
        ),
      ).toEqual([{ id: 2 }]);
      expect(
        await q(
          "SELECT n.id FROM n WHERE EXISTS (SELECT 1 FROM a NATURAL LEFT JOIN o WHERE a.id = n.id) ORDER BY n.id",
        ),
      ).toEqual([{ id: 1 }, { id: 2 }]);
      expect(
        await q(
          "SELECT n.id FROM n WHERE EXISTS (SELECT 1 FROM a NATURAL FULL JOIN o WHERE id = n.id) ORDER BY n.id",
        ),
      ).toEqual([{ id: 1 }, { id: 2 }]);
      await db.execute(
        "CREATE VIEW v_nat AS SELECT n.id FROM n WHERE EXISTS (SELECT 1 FROM a NATURAL JOIN o WHERE a.id = n.id)",
      );
      expect(await q("SELECT id FROM v_nat ORDER BY id")).toEqual([{ id: 1 }]);

      // Blocker 2: MERGE action subqueries (NATURAL JOIN, view, SELECT * derived, WHEN condition, UPDATE SET)
      await db.execute(
        "MERGE INTO n USING (SELECT 9 AS id) s ON n.id = s.id " +
          "WHEN NOT MATCHED THEN INSERT VALUES (s.id, (SELECT count(*) FROM a NATURAL JOIN o))",
      );
      expect(await q("SELECT v FROM n WHERE id = 9")).toEqual([{ v: 1 }]);

      await db.execute(
        "MERGE INTO n USING (SELECT 1 AS id) s ON n.id = s.id " +
          "WHEN MATCHED AND (SELECT count(*) FROM a NATURAL JOIN o) = 1 " +
          "THEN UPDATE SET v = (SELECT count(*) FROM (SELECT * FROM a) t NATURAL JOIN o)",
      );
      expect(await q("SELECT v FROM n WHERE id = 1")).toEqual([{ v: 1 }]);

      await db.execute(
        "MERGE INTO n USING (SELECT 10 AS id) s ON n.id = s.id " +
          "WHEN NOT MATCHED THEN INSERT VALUES (s.id, (SELECT count(*) FROM v_a))",
      );
      expect(await q("SELECT v FROM n WHERE id = 10")).toEqual([{ v: 2 }]);

      await db.execute(
        "MERGE INTO n USING (SELECT 11 AS id) s ON n.id = s.id " +
          "WHEN NOT MATCHED THEN INSERT VALUES (s.id, (SELECT count(*) FROM (SELECT * FROM a) x))",
      );
      expect(await q("SELECT v FROM n WHERE id = 11")).toEqual([{ v: 2 }]);

      // Blocker 3: aliased inner table (`a a2` / `n n2`) must NOT capture outer table name `a` / `n`
      await expect(
        db.execute(
          "INSERT INTO a VALUES (5, 5) RETURNING (SELECT count(*) FROM a a2 WHERE a2.id = a.id) AS c",
        ),
      ).rejects.toThrow(/correlated subquery/i);
      await expect(
        db.execute(
          "UPDATE a SET k = 9 WHERE id = 1 RETURNING (SELECT count(*) FROM a a2 WHERE a2.id = a.id) AS c",
        ),
      ).rejects.toThrow(/correlated subquery/i);
      await expect(
        db.execute(
          "DELETE FROM a WHERE id = 2 RETURNING (SELECT count(*) FROM a a2 WHERE a2.id = a.id) AS c",
        ),
      ).rejects.toThrow(/correlated subquery/i);
      await expect(
        db.execute("INSERT INTO n VALUES (5, (SELECT count(*) FROM n n2 WHERE n2.v = n.v))"),
      ).rejects.toMatchObject({ sqlState: "42P01" });
      await expect(
        db.execute(
          "INSERT INTO n VALUES (6, 1) RETURNING (SELECT count(*) FROM a WHERE EXISTS (SELECT 1 FROM o WHERE o.id = n.id))",
        ),
      ).rejects.toThrow(/correlated subquery/i);
    } finally {
      await db.close();
    }
  });
});

describe("Workstream 2 regressions: combineDerivedLimit, UUID constantExprKey, PlanCopier & CTE token", () => {
  it("combineDerivedLimit never truncates views/derived tables under aggregates, DISTINCT, or windows", async () => {
    const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
    try {
      await db.execute("CREATE TABLE nums (id integer PRIMARY KEY, x integer)");
      await db.execute("INSERT INTO nums VALUES (1, 10), (2, 10), (3, 20), (4, 30)");
      await db.execute("CREATE VIEW nums_v AS SELECT id, x FROM nums");
      const q = async (sql: string) => (await db.execute(sql)).rows();

      // Ungrouped COUNT(*) and SUM(x) over a view with outer LIMIT 1 must compute over all 4 rows.
      expect(await q("SELECT count(*) AS c FROM nums_v LIMIT 1")).toEqual([{ c: 4 }]);
      expect(await q("SELECT sum(x) AS s FROM nums_v LIMIT 1")).toEqual([{ s: 70 }]);
      expect(await q("SELECT count(*) AS c FROM (SELECT id, x FROM nums) s LIMIT 1")).toEqual([
        { c: 4 },
      ]);
      expect(await q("SELECT sum(x) AS s FROM (SELECT id, x FROM nums) s LIMIT 1")).toEqual([
        { s: 70 },
      ]);

      // DISTINCT and DISTINCT * over a view with outer LIMIT 2 must deduplicate before limiting.
      const distinctX = await q("SELECT DISTINCT x FROM nums_v LIMIT 2");
      expect(distinctX).toHaveLength(2);
      expect(new Set(distinctX.map((r) => r.x)).size).toBe(2);

      const distinctStar = await q("SELECT DISTINCT * FROM (SELECT x FROM nums) s LIMIT 2");
      expect(distinctStar).toHaveLength(2);
      expect(new Set(distinctStar.map((r) => r.x)).size).toBe(2);

      // Window functions over a view with outer LIMIT 1 must see the full view partition.
      expect(await q("SELECT sum(x) OVER () AS total FROM nums_v LIMIT 1")).toEqual([
        { total: 70 },
      ]);
      expect(await q("SELECT count(*) OVER () AS cnt FROM nums_v LIMIT 1")).toEqual([{ cnt: 4 }]);
      expect(await q("SELECT sum(x) OVER () AS total FROM (SELECT x FROM nums) s LIMIT 1")).toEqual(
        [{ total: 70 }],
      );
    } finally {
      await db.close();
    }
  });

  it("constantExprKey distinguishes fixed16 UUID literals and handles large varlen literals", async () => {
    const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
    try {
      await db.execute("CREATE TABLE ua (id uuid PRIMARY KEY, tag text)");
      await db.execute("CREATE TABLE ub (id uuid PRIMARY KEY, note text)");
      const u1 = "11111111-1111-4111-8111-111111111111";
      const u2 = "22222222-2222-4222-8222-222222222222";
      await db.execute(`INSERT INTO ua VALUES ('${u1}', 'a1'), ('${u2}', 'a2')`);
      await db.execute(`INSERT INTO ub VALUES ('${u1}', 'b1'), ('${u2}', 'b2')`);
      const q = async (sql: string) => (await db.execute(sql)).rows();

      // Contradictory distinct UUID predicates across a join MUST NOT be deduplicated away!
      expect(
        await q(
          `SELECT a.tag, b.note FROM ua a JOIN ub b ON a.id = b.id ` +
            `WHERE a.id = '${u1}'::uuid AND b.id = '${u2}'::uuid`,
        ),
      ).toEqual([]);

      // Matching UUID predicate still propagates and matches.
      expect(
        await q(
          `SELECT a.tag, b.note FROM ua a JOIN ub b ON a.id = b.id WHERE a.id = '${u1}'::uuid`,
        ),
      ).toEqual([{ tag: "a1", note: "b1" }]);

      // Large (>128 B) varlen literals also stay distinct across join keys.
      await db.execute("CREATE TABLE la (k text PRIMARY KEY, v integer)");
      await db.execute("CREATE TABLE lb (k text PRIMARY KEY, v integer)");
      const big1 = "a".repeat(200) + "1";
      const big2 = "a".repeat(200) + "2";
      await db.execute(`INSERT INTO la VALUES ('${big1}', 1), ('${big2}', 2)`);
      await db.execute(`INSERT INTO lb VALUES ('${big1}', 10), ('${big2}', 20)`);
      expect(
        await q(
          `SELECT a.v AS av, b.v AS bv FROM la a JOIN lb b ON a.k = b.k ` +
            `WHERE a.k = '${big1}' AND b.k = '${big2}'`,
        ),
      ).toEqual([]);
    } finally {
      await db.close();
    }
  });

  it("PlanCopier refuses functions and CTE clone budget reports the CTE token position", () => {
    expect(() => copyPlan((() => undefined) as never)).toThrow(TypeError);
    expect(() => copyPlan({ root: { fn: () => undefined } } as never)).toThrow(TypeError);
    expect(() => copyPlan({ items: [() => undefined] } as never)).toThrow(TypeError);

    const defs = ["c0 AS (SELECT 1 AS x)"];
    for (let i = 1; i <= 20; i += 1) {
      const prev = `c${String(i - 1)}`;
      defs.push(`c${String(i)} AS (SELECT a.x FROM ${prev} a JOIN ${prev} b ON a.x = b.x)`);
    }
    const sql = `WITH ${defs.join(", ")} SELECT * FROM c20`;
    try {
      compileQuery(sql);
      expect.unreachable("expected SqlCompileError");
    } catch (error) {
      expect(error).toBeInstanceOf(SqlCompileError);
      if (error instanceof SqlCompileError) {
        expect(error.offset).toBeGreaterThan(0);
        expect(error.length).toBeGreaterThan(0);
      }
    }
  });

  it("refuses BOOL_AND/BOOL_OR window use cleanly with 0A000 and handles quoted columns in nested DML subqueries", async () => {
    const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
    try {
      await db.execute('CREATE TABLE qt (id integer PRIMARY KEY, "a.b" integer, flag boolean)');
      await db.execute("INSERT INTO qt VALUES (1, 42, true), (2, 7, false)");
      await db.execute("CREATE TABLE dst (id integer PRIMARY KEY, v integer)");
      const q = async (sql: string) => (await db.execute(sql)).rows();

      await expect(db.execute("SELECT bool_and(flag) OVER () FROM qt")).rejects.toMatchObject({
        sqlState: "0A000",
      });
      await expect(db.execute("SELECT bool_or(flag) OVER () FROM qt")).rejects.toMatchObject({
        sqlState: "0A000",
      });

      expect(
        await q('INSERT INTO dst VALUES (1, (SELECT "a.b" FROM qt WHERE id = 1)) RETURNING v'),
      ).toEqual([{ v: 42 }]);
    } finally {
      await db.close();
    }
  });
});
