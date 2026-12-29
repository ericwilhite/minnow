/**
 * Pages over joins that repeat or drop the rows of their outer side (lower/page-first.ts), against
 * PostgreSQL (PGlite).
 *
 * Such a page reads the joined rows of only its first outer rows. The law is PostgreSQL's rows
 * where ORDER BY names every row apart. Where it does not, a page is right when its sort keys are
 * PostgreSQL's, position by position, and each of its rows is one of the unlimited query's, once.
 *
 * Pages over inner joins are tried on some of the outer rows first. The generator reaches each way
 * that ends: the page is whole, it is not, and there were no more outer rows.
 */
import { PGlite } from "@electric-sql/pglite";
import fc from "fast-check";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import {
  createReach,
  PAGE_JOINS_REACH,
  PAGE_REFUSED_SCANS_REACH,
  PAGE_SUBQUERIES_REACH,
} from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import { observeIndexReads } from "../exec/index-access.js";
import type { PhysicalPlan, Rel } from "../ir/ir.js";
import { Governor } from "../memory/governor.js";
import { oracleRows } from "./differential-adapter.js";
import { checkPlan } from "./ir-check.js";
import { mapInputs } from "../lower/tree.js";
import { StorageCore } from "./storage-core.js";

type State = (typeof PAGE_JOINS_REACH)[number];
type Rows = ReadonlyArray<Record<string, unknown>>;

const CHATS = 600;
const MESSAGES = 9_000;
const TIGHT_CAP = 48 * 1024 * 1024;

// A chat has 0 to 29 messages. `mi` has indexes on the join keys, `m` has none.
const messages = (name: string) => [
  `CREATE TABLE ${name}(id INT PRIMARY KEY, chat INT, usr INT NOT NULL, tag TEXT, at INT NOT NULL, n INT, body TEXT NOT NULL)`,
  `INSERT INTO ${name} SELECT i,
     CASE WHEN i % 31 = 0 THEN NULL ELSE 1 + (i * 7 + i / 600) % 640 * (i % 2 + 1) / 2 END,
     1 + i * 11 % 90, 'tag ' || i * 13 % 700, i * 17 % 400,
     CASE WHEN i % 6 = 0 THEN NULL ELSE i % 25 END, 'message ' || i
   FROM generate_series(1, ${String(MESSAGES)}) AS x(i)`,
];
const SETUP = [
  "CREATE TABLE c(id INT PRIMARY KEY, title TEXT NOT NULL, updated INT NOT NULL, grp INT, tag TEXT NOT NULL)",
  `INSERT INTO c SELECT i, 'chat ' || i, i * 7919 % 211, CASE WHEN i % 8 = 0 THEN NULL ELSE i % 5 END, 'tag ' || i
   FROM generate_series(1, ${String(CHATS)}) AS x(i)`,
  "CREATE INDEX c_updated ON c(updated)",
  // Unique only as a whole: rows still tie on its first column.
  "CREATE UNIQUE INDEX c_updated_id ON c(updated, id)",
  "CREATE TABLE u(id INT PRIMARY KEY, name TEXT NOT NULL, kind INT NOT NULL)",
  // Messages name users 61 to 90, who are not here.
  "INSERT INTO u SELECT i, 'user ' || i % 20, i % 4 FROM generate_series(1, 60) AS x(i)",
  ...messages("m"),
  ...messages("mi"),
  "CREATE INDEX mi_chat_at ON mi(chat, at)",
  "CREATE INDEX mi_tag ON mi(tag)",
  "CREATE INDEX mi_at ON mi(at)",
];

/** Three pages, each tried on its first messages, beside a subquery of its own. */
const PAGES = ["m.id", "m.id DESC", "m.at, m.id"].map(
  (order) =>
    `(SELECT m.id, c.title FROM mi AS m JOIN c ON c.id = m.chat ORDER BY ${order} LIMIT 20)`,
);
const SEVERAL = `SELECT id, title, (SELECT max(kind) FROM u) AS k
  FROM (${PAGES.join(" UNION ALL ")}) AS q ORDER BY id, title`;

let pg: PGlite;
/** The same rows in memory, and written out. */
let inMemory: StorageCore;
let stored: StorageCore;
beforeAll(async () => {
  pg = new PGlite();
  await pg.waitReady;
  inMemory = await new StorageCore().open();
  stored = await new StorageCore().open();
  for (const statement of SETUP) {
    await pg.exec(statement);
    await inMemory.execute(statement);
    await stored.execute(statement);
  }
  await stored.harness.path.recycleLog();
  inMemory.useStoredStatistics();
  stored.useStoredStatistics();
  await pg.exec("CREATE INDEX m_chat ON m(chat); CREATE INDEX m_tag ON m(tag); ANALYZE");
}, 120_000);
afterAll(async () => {
  await inMemory.close();
  await stored.close();
  await pg.close();
});

const text = (rows: Rows): string[] =>
  rows.map((row) =>
    JSON.stringify(
      Object.values(row).map((value) => (typeof value === "bigint" ? Number(value) : value)),
    ),
  );
type Parameter = number | null;
async function postgres(sql: string, params: readonly Parameter[] = []): Promise<Rows> {
  return (await pg.query<Record<string, unknown>>(sql, [...params])).rows;
}

const operators = (rel: Rel): Rel[] => [
  rel,
  ...Object.values(rel).flatMap((child: unknown) =>
    typeof child === "object" && child !== null && "op" in child ? operators(child as Rel) : [],
  ),
];

/** How the page of `plan` was computed in the last statement. */
function outcomeOf(core: StorageCore, plan: PhysicalPlan): State | null {
  if (plan.pageAttempts === undefined) return null;
  // The page itself: below the projection that names the attempt.
  const page = operators(plan.root).find(
    (rel) => rel.op === "project" && rel.attempt !== undefined,
  );
  if (page?.op !== "project") throw new Error("no page names the attempt");
  const { id } = page.input;
  const ran = core.lastProfile?.operators.some(
    ({ relId, batchesOut }) => relId === id && batchesOut > 0,
  );
  return ran === true ? "tried and too few" : "tried and kept";
}

/** `from` with aliases c, m and u; `ids` name a row of it. */
interface Shape {
  readonly state: State;
  readonly from: string;
  readonly ids: string;
  readonly columns: string;
  /** Whether its outer rows are chats: an order by them can cut it. */
  readonly outer: "c" | "m";
}
const shapes = (table: string): readonly Shape[] => [
  {
    state: "several matches",
    from: `c LEFT JOIN ${table} AS m ON m.chat = c.id`,
    ids: "c.id, m.id",
    columns: "c.title, m.body",
    outer: "c",
  },
  {
    state: "a residual condition",
    from: `c LEFT JOIN ${table} AS m ON m.chat = c.id AND m.at > c.updated`,
    ids: "c.id, m.id",
    columns: "c.title, m.body",
    outer: "c",
  },
  {
    state: "a lateral limit",
    from: `c LEFT JOIN LATERAL (SELECT * FROM ${table} AS l WHERE l.chat = c.id ORDER BY l.at DESC, l.id LIMIT 3) AS m ON true`,
    ids: "c.id, m.id",
    columns: "c.title, m.body",
    outer: "c",
  },
  {
    state: "a lateral limit that drops",
    from: `c CROSS JOIN LATERAL (SELECT * FROM ${table} AS l WHERE l.chat = c.id ORDER BY l.at DESC, l.id LIMIT 1) AS m`,
    ids: "c.id, m.id",
    columns: "c.title, m.body",
    outer: "c",
  },
  {
    state: "an inner join",
    from: `${table} AS m JOIN c ON c.id = m.chat`,
    ids: "m.id, c.id",
    columns: "c.title, m.body",
    outer: "m",
  },
  {
    state: "an inner join",
    from: `c JOIN ${table} AS m ON m.tag = c.tag`,
    ids: "c.id, m.id",
    columns: "c.title, m.body",
    outer: "c",
  },
  {
    state: "two inner joins",
    from: `${table} AS m JOIN c ON c.id = m.chat JOIN u ON u.id = m.usr`,
    ids: "m.id, c.id, u.id",
    columns: "c.title, u.name, m.body",
    outer: "m",
  },
  {
    state: "two inner joins",
    from: `${table} AS m JOIN c ON c.id = m.chat LEFT JOIN u ON u.id = m.usr`,
    ids: "m.id, c.id, u.id",
    columns: "c.title, u.name, m.body",
    outer: "m",
  },
  {
    // The filter keeps the page above the first join: a chat is several of the second's outer rows.
    state: "a filter between two joins",
    from: `(SELECT c.*, l.id AS mid FROM c LEFT JOIN ${table} AS l ON l.chat = c.id WHERE coalesce(l.n, 1) > 0) AS c LEFT JOIN ${table} AS m ON m.id = c.mid`,
    ids: "c.id, m.id",
    columns: "c.title, m.body",
    outer: "c",
  },
];

const ORDERS = {
  c: [
    "c.id",
    "c.id DESC",
    "c.updated DESC",
    "c.updated DESC, m.at DESC",
    "c.grp, c.title",
    "c.id, m.at DESC",
  ],
  m: [
    "m.id",
    "m.id DESC",
    "m.at DESC",
    "m.at, c.title DESC",
    "m.n DESC NULLS LAST, m.id",
    "m.id, c.title",
  ],
} as const;

const drawn = fc.record({
  shape: fc.nat({ max: shapes("m").length - 1 }),
  indexed: fc.boolean(),
  order: fc.nat({ max: ORDERS.c.length - 1 }),
  /** Sort by the table that is not the outer one. */
  other: fc.constantFrom(false, false, false, false, true),
  ordered: fc.constantFrom(true, true, true, true, true, false),
  total: fc.boolean(),
  ties: fc.constantFrom(false, false, false, true),
  where: fc.constantFrom(
    "",
    "",
    "",
    "c.grp = 2",
    "m.n > 20",
    "m.n + c.updated < 60",
    "c.id > 590",
    "c.title = 'chat 77'",
    "(m.n IS NULL OR c.grp = 1)",
  ),
  limit: fc.constantFrom(1, 3, 10, 25, 25, 60, 300),
  offset: fc.constantFrom(null, null, 0, 7, 40, 500),
  bound: fc.constantFrom("no", "no", "both", "both", "null"),
  tight: fc.constantFrom(false, false, true),
});

describe("pages over joins", () => {
  it.each(
    seedsFor("next-page-joins", [0xa1d1, 0xa1d2]).flatMap((seed) => [
      { seed, written: false },
      { seed, written: true },
    ]),
  )(
    "agree with PostgreSQL (seed $seed, stored rows: $written)",
    { timeout: 240_000 },
    async ({ seed, written: isStored }) => {
      const core = isStored ? stored : inMemory;
      const reach = createReach<State>("page joins", PAGE_JOINS_REACH);
      await fc.assert(
        fc.asyncProperty(drawn, async (page) => {
          reach.beginHistory();
          const shape = shapes(page.indexed ? "mi" : "m")[page.shape];
          if (shape === undefined) throw new Error("no such shape");
          const side = page.other ? (shape.outer === "c" ? "m" : "c") : shape.outer;
          const written = page.ordered ? (ORDERS[side][page.order] ?? "c.id") : null;
          const order = written === null ? [] : [written, ...(page.total ? [shape.ids] : [])];
          const keys = order.join(", ").replace(/ (DESC|ASC|NULLS LAST)/gu, "");
          const names =
            keys === "" ? [] : keys.split(", ").map((key, k) => `${key} AS k${String(k)}`);
          const ids = shape.ids.split(", ").map((id, k) => `${id} AS i${String(k)}`);
          const all = `SELECT ${[...names, ...ids, shape.columns].join(", ")} FROM ${shape.from}${page.where === "" ? "" : ` WHERE ${page.where}`}`;
          const by = order.length === 0 ? "" : ` ORDER BY ${order.join(", ")}`;
          const limit = page.bound === "null" ? null : page.limit;
          const params =
            page.bound === "no" ? [] : [limit, ...(page.offset === null ? [] : [page.offset])];
          const count = page.bound === "no" ? String(page.limit) : "$1";
          const skip =
            page.offset === null
              ? ""
              : ` OFFSET ${page.bound === "no" ? String(page.offset) : "$2"}`;
          // PostgreSQL refuses a NULL count of WITH TIES.
          const ties = page.ties && order.length > 0 && page.bound !== "null";
          const sql = `${all}${by}${ties ? `${skip} FETCH FIRST ${count} ROWS WITH TIES` : ` LIMIT ${count}${skip}`}`;
          const label = `${sql} ${JSON.stringify(params)}`;

          const governor = page.tight ? new Governor(TIGHT_CAP) : undefined;
          const { plan } = core.prepare(sql);
          checkPlan(plan, core.harness.path.catalog);
          const result = await core.execute(sql, params, undefined, governor);
          if (!("batches" in result)) throw new Error("no rows");
          const rows = oracleRows(result);
          if (governor !== undefined) expect(governor.usedBytes, label).toBe(0);
          const expected = await postgres(sql, params);
          if (page.total && order.length > 0) expect(text(rows), label).toEqual(text(expected));
          else {
            const keysOf = (from: Rows) =>
              from.map((row) => names.map((_, k) => row[`k${String(k)}`]));
            expect(rows.length, label).toBe(expected.length);
            expect(keysOf(rows), label).toEqual(keysOf(expected));
            const every = new Set(text(await postgres(all)));
            const own = text(rows);
            expect(new Set(own).size, label).toBe(own.length);
            for (const row of own) expect(every.has(row), `${label}: ${row}`).toBe(true);
          }

          reach.reach(shape.state);
          if (page.where.includes("m.n + c.") || page.where.includes(" OR "))
            reach.reach("a filter over both sides");
          if (page.where.startsWith("c.") && shape.outer === "m")
            reach.reach("a joined table's filter");
          if (page.ordered) {
            if (page.other) reach.reach("ordered by the other side");
            else if (/, m\.at|, c\.title DESC/u.test(written ?? ""))
              reach.reach("ordered by the joined side last");
            if (!page.total && rows.length > 0) reach.reach("ties of the outer rows");
          } else reach.reach("limit without order");
          if (ties) reach.reach("with ties");
          if (page.bound === "both") reach.reach("bounds as parameters");
          if (page.bound === "null") reach.reach("a limit of null");
          if ((page.offset ?? 0) > 0 && rows.length > 0) reach.reach("offset");
          if (limit !== null && rows.length > 0 && rows.length < limit)
            reach.reach("fewer rows than the page");
          if (page.tight) reach.reach("a small cap");
          const outcome = outcomeOf(core, plan);
          if (outcome !== null && rows.length > 0) {
            reach.reach(outcome);
            if (outcome === "tried and kept" && limit !== null && rows.length < limit)
              reach.reach("tried and every outer row read");
          } else if (
            outcome === null &&
            operators(plan.root).some((rel) => rel.op === "join" && rel.keySlots !== undefined)
          )
            reach.reach("the outer rows were cut");
        }),
        { seed, numRuns: 260 },
      );
      reach.assertReached();
    },
  );

  // One page after another, where more outer rows tie than a page has: no row twice. PostgreSQL
  // promises this only for an order that names every row. It holds here up to 4,096 rows: the page
  // of a larger LIMIT + OFFSET joins every row, and has the rows that tie in another order.
  it.each(["mi", "m"])("follow on each other over %s", async (table) => {
    const of = (offset: number) =>
      `SELECT c.id, m.id AS mid FROM c LEFT JOIN ${table} AS m ON m.chat = c.id
       ORDER BY c.grp LIMIT 60 OFFSET ${String(offset)}`;
    const seen: string[] = [];
    for (let offset = 0; offset + 60 <= 4096; offset += 60) {
      const result = await stored.execute(of(offset));
      if (!("batches" in result)) throw new Error("no rows");
      seen.push(...text(oracleRows(result)));
    }
    expect(seen).toHaveLength(68 * 60);
    expect(new Set(seen).size).toBe(seen.length);
    const all = new Set(
      text(await postgres("SELECT c.id, m.id AS mid FROM c LEFT JOIN m ON m.chat = c.id")),
    );
    expect(seen.filter((row) => !all.has(row))).toEqual([]);
  });

  // The sort key is a computed column of the first join's joined side: no column of a table.
  it("sort by a joined side below a filter", async () => {
    const sql = `SELECT i.k, (SELECT max(u.id) FROM u WHERE i.k = 21 AND u.kind = o.g) AS most
      FROM (SELECT grp % 4 AS g FROM c) AS o LEFT JOIN (SELECT id AS n, id + 1 AS k FROM u) AS i ON true
      WHERE i.n = 20 ORDER BY 1, 2 LIMIT 200`;
    const result = await stored.execute(sql);
    if (!("batches" in result)) throw new Error("no rows");
    expect(text(oracleRows(result))).toEqual(text(await postgres(sql)));
  });

  it("are tried one by one in a statement of several", async () => {
    const { plan } = stored.prepare(SEVERAL);
    expect(plan.pageAttempts).toHaveLength(3);
    const result = await stored.execute(SEVERAL);
    if (!("batches" in result)) throw new Error("no rows");
    expect(text(oracleRows(result))).toEqual(text(await postgres(SEVERAL)));
  });
});

/** Conditions with a subquery on a message `o`. */
const CONDITIONS = [
  "EXISTS (SELECT 1 FROM mi AS l WHERE l.chat = o.chat AND l.at > o.at)",
  "NOT EXISTS (SELECT 1 FROM u WHERE u.id = o.usr AND u.kind > o.n)",
  "o.usr IN (SELECT u.id FROM u WHERE u.kind < 3)",
  "(SELECT count(*) FROM mi AS l WHERE l.tag = o.tag AND l.id < o.id) < 9",
  "(SELECT max(l.at) FROM mi AS l WHERE l.chat = o.chat) > o.at + 20",
  "(SELECT c.updated FROM c WHERE c.id = o.chat) > 60",
  "(SELECT count(*) FROM mi AS l WHERE l.chat = o.chat AND l.at <= o.at) > 1",
  "EXISTS (SELECT 1 FROM mi AS l WHERE l.tag = o.tag AND l.n > 2)",
  // 18 messages, or fewer.
  "o.id IN (SELECT c.id * 90 FROM c WHERE c.grp = 2)",
];
const VALUES = [
  "(SELECT l.body FROM mi AS l WHERE l.chat = o.chat ORDER BY l.id DESC LIMIT 1)",
  "(SELECT count(*) FROM mi AS l WHERE l.chat = o.chat AND l.id <> o.id)",
  "(SELECT c.title FROM c WHERE c.id = o.chat)",
];

describe("pages whose rows several subqueries choose", () => {
  it.each(seedsFor("next-page-subqueries", [0xa2d1, 0xa2d2]))(
    "agree with PostgreSQL (seed %i)",
    { timeout: 240_000 },
    async (seed) => {
      const reach = createReach<(typeof PAGE_SUBQUERIES_REACH)[number]>(
        "page subqueries",
        PAGE_SUBQUERIES_REACH,
      );
      const pages = fc.record({
        conditions: fc.shuffledSubarray(CONDITIONS, { minLength: 2, maxLength: 5 }),
        values: fc.shuffledSubarray(VALUES, { maxLength: 2 }),
        order: fc.constantFrom("o.id", "o.id DESC", "o.at, o.id", "o.at DESC, o.id DESC"),
        limit: fc.constantFrom(1, 5, 5, 30),
        offset: fc.constantFrom(0, 0, 0, 12),
      });
      await fc.assert(
        fc.asyncProperty(pages, async ({ conditions, values, order, limit, offset }) => {
          reach.beginHistory();
          const sql = `SELECT ${["o.id", ...values.map((value, k) => `${value} AS v${String(k)}`)].join(", ")} FROM mi AS o
            WHERE ${conditions.join(" AND ")} ORDER BY ${order} LIMIT ${String(limit)} OFFSET ${String(offset)}`;
          const { plan } = stored.prepare(sql);
          checkPlan(plan, stored.harness.path.catalog);
          const result = await stored.execute(sql);
          if (!("batches" in result)) throw new Error("no rows");
          const rows = oracleRows(result);
          expect(text(rows), sql).toEqual(text(await postgres(sql)));

          const filters = (["two", "three", "four", "five"] as const)[conditions.length - 2];
          if (filters !== undefined) reach.reach(`${filters} that filter`);
          if (values.length > 0)
            reach.reach(values.length === 1 ? "one in the SELECT list" : "two in the SELECT list");
          if (offset > 0 && rows.length > 0) reach.reach("offset");
          if (rows.length > 0 && rows.length < limit) reach.reach("fewer rows than the page");
          if (plan.pageAttempts !== undefined && plan.ctePlans !== undefined)
            reach.reach("tried beside shared rows");
          const outcome = outcomeOf(stored, plan);
          if (outcome === "tried and kept" || outcome === "tried and too few") reach.reach(outcome);
        }),
        { seed, numRuns: 60 },
      );
      reach.assertReached();
    },
  );
});

/**
 * Runs `sql` in `mebibytes`. `refused` counts the scans in place of many lookups that found no
 * memory in the attempts of `plan`. With `refuse`, none of those finds any. `byKey` counts the rows
 * that lookups read, but for those of small batches.
 */
async function withMemory(sql: string, plan: PhysicalPlan, mebibytes: number, refuse = false) {
  const governor = new Governor(mebibytes * 1024 * 1024);
  const tried = new Set(
    (plan.pageAttempts ?? []).flatMap((attempt) => operators(attempt.plan)).map(({ id }) => id),
  );
  let refused = 0;
  const admit = governor.tryAdmit.bind(governor);
  vi.spyOn(governor, "tryAdmit").mockImplementation((options) => {
    const [, id] = /\/keyLookup-filter#(\d+)$/.exec(options.label) ?? [];
    const scan = id !== undefined && tried.has(Number(id));
    const grant = scan && refuse ? null : admit(options);
    if (scan && grant === null) refused += 1;
    return grant;
  });
  let byKey = 0;
  observeIndexReads({ take: (rows) => ((byKey += rows), rows), read: () => undefined });
  try {
    const result = await stored.execute(sql, [], undefined, governor);
    if (!("batches" in result)) throw new Error("no rows");
    return { rows: text(oracleRows(result)), steps: governor.activity, refused, byKey };
  } finally {
    observeIndexReads(null);
  }
}

/**
 * An attempt at a page runs beside its statement, in the memory that one leaves. A lookup of many
 * keys is a scan if there is memory for it. Without, an attempt may look up a small part of the
 * table, a 16th, and ends where there is more: one by one, those rows would cost more than the page.
 */
describe("pages whose attempts find no memory for a scan", () => {
  it.each(seedsFor("next-page-refused-scans", [0xa2e1, 0xa2e2]))(
    "agree with PostgreSQL and look up a small part of the table (seed %i)",
    { timeout: 240_000 },
    async (seed) => {
      const reach = createReach<(typeof PAGE_REFUSED_SCANS_REACH)[number]>(
        "page attempts without scans",
        PAGE_REFUSED_SCANS_REACH,
      );
      const pages = fc.record({
        conditions: fc.shuffledSubarray([1, 3, 6, 7], { minLength: 2, maxLength: 3 }),
        values: fc.shuffledSubarray([0, 1], { minLength: 1 }),
        order: fc.constantFrom("o.id", "o.id DESC", "o.at, o.id"),
        limit: fc.constantFrom(5, 10, 20, 50, 120, 400),
      });
      await fc.assert(
        fc.asyncProperty(pages, async ({ conditions, values, order, limit }) => {
          reach.beginHistory();
          const sql = `SELECT ${["o.id", ...values.map((k) => `${String(VALUES[k])} AS v${String(k)}`)].join(", ")} FROM mi AS o
            WHERE ${conditions.map((k) => CONDITIONS[k]).join(" AND ")} ORDER BY ${order} LIMIT ${String(limit)}`;
          const { plan } = stored.prepare(sql);
          const usual = await withMemory(sql, plan, 256);
          const { rows, refused, byKey } = await withMemory(sql, plan, 256, true);
          expect(rows, sql).toEqual(text(await postgres(sql)));
          expect(byKey, sql).toBeLessThanOrEqual(usual.byKey + (refused * MESSAGES) / 16);
          const outcome = outcomeOf(stored, plan);
          if (refused === 0) reach.reach("no scan");
          else if (outcome === "tried and kept") reach.reach("a small part looked up");
          else if (outcome === "tried and too few") reach.reach("ended");
        }),
        { seed, numRuns: 40 },
      );
      reach.assertReached();
    },
  );

  // A list of keys that is too long for the cap leaves a lookup without any: it reads every row.
  it("do not look up the whole table without keys", async () => {
    const sql = `SELECT o.id FROM mi AS o
      WHERE (SELECT count(*) FROM mi AS l WHERE l.id = o.id AND l.at <= o.at) > 0
        AND (SELECT max(l.at) FROM mi AS l WHERE l.id = o.id AND l.n IS NOT NULL) >= 0 ORDER BY o.id LIMIT 1500`;
    const { plan } = stored.prepare(sql);
    const { rows, refused, byKey } = await withMemory(sql, plan, 64, true);
    expect(rows).toEqual(text(await postgres(sql)));
    expect(refused).toBeGreaterThan(0);
    expect(byKey).toBeLessThanOrEqual(MESSAGES / 16);
  });

  // Between 66 and 86 MiB the statement leaves its attempt no memory for a scan.
  it("take about as many steps at every cap", async () => {
    const sql = `SELECT o.id, ${String(VALUES[0])} AS v FROM mi AS o
      WHERE ${[3, 6].map((k) => CONDITIONS[k]).join(" AND ")} ORDER BY o.id LIMIT 200`;
    const { plan } = stored.prepare(sql);
    const usual = await withMemory(sql, plan, 128);
    let ended = 0;
    for (let cap = 66; cap <= 90; cap += 4) {
      const { rows, steps, refused } = await withMemory(sql, plan, cap);
      expect(rows).toEqual(usual.rows);
      expect(steps, `${String(cap)} MiB`).toBeLessThanOrEqual(3 * usual.steps);
      ended += refused;
    }
    expect(ended).toBeGreaterThan(0);
  });
});

describe("the work of a page over joins", () => {
  /** The most rows an operator gave for `sql`. */
  async function most(sql: string, governor?: Governor): Promise<number> {
    await stored.execute(sql, [], undefined, governor);
    return Math.max(...(stored.lastProfile?.operators.map(({ rowsOut }) => rowsOut) ?? [Infinity]));
  }

  it.each([
    [
      "every message of a chat",
      "SELECT c.id, m.body FROM c LEFT JOIN mi AS m ON m.chat = c.id ORDER BY c.updated DESC LIMIT 20",
    ],
    [
      "its latest messages",
      "SELECT c.id, x.body FROM c LEFT JOIN LATERAL (SELECT body FROM mi WHERE mi.chat = c.id ORDER BY at DESC LIMIT 3) AS x ON true ORDER BY c.updated DESC, c.id LIMIT 20",
    ],
  ])("reads the page's rows only: %s", async (_, sql) => {
    // All 600 chats; every message would be 9,000.
    expect(await most(sql)).toBeLessThanOrEqual(CHATS);
  });

  // The keys of a page are a few kilobytes. A statement that fills its cap is given no more memory,
  // and without them each of its columns reads every message.
  it("hands the keys of a page to its subqueries when no memory is left", async () => {
    const sql = `SELECT c.id, (SELECT max(mi.at) FROM mi WHERE mi.chat = c.id AND mi.n <= c.updated) AS at
      FROM c ORDER BY c.updated DESC, c.id LIMIT 20`;
    const governor = new Governor(TIGHT_CAP);
    vi.spyOn(governor, "tryAdmit").mockReturnValue(null);
    expect(await most(sql, governor)).toBeLessThanOrEqual(CHATS);
  });

  // The conditions after it and the column read the rows of a condition, so the page's own plan
  // computes those for every message. The plan of its first messages looks them up by key.
  it.each([
    [[7]],
    [[1, 7]],
    [[1, 3]],
    [[1, 6]],
    [[3, 6]],
    [[3, 7]],
    [[6, 7]],
    [[1, 3, 6]],
    [[1, 6, 7]],
  ])("looks up the rows of conditions %j for the first messages", async (conditions) => {
    for (const columns of [["o.id"], ["o.id", String(VALUES[0])]]) {
      const sql = `SELECT ${columns.join(", ")} FROM mi AS o
          WHERE ${conditions.map((k) => CONDITIONS[k]).join(" AND ")} ORDER BY o.id LIMIT 1`;
      const { plan } = stored.prepare(sql);
      const attempts = plan.pageAttempts ?? [];
      expect(attempts, sql).toHaveLength(1);
      await stored.execute(sql);
      expect(outcomeOf(stored, plan), sql).toBe("tried and kept");
      // The first messages themselves are one scan.
      expect(messageScans(plan, attempts[0]?.plan), sql).toBe(1);
      expect(messageScans(plan, plan.root), sql).toBe(0);
      // Every key of the page is tested where messages are read, before any are joined.
      for (const rel of [plan.root, ...attempts.map((attempt) => attempt.plan)].flatMap(operators))
        if (rel.op === "filter" && JSON.stringify(rel.predicate).includes('"array_any"')) {
          let below = rel.input;
          while (below.op === "project") below = below.input;
          expect(["scan", "indexRange", "keyLookup"], sql).toContain(below.op);
        }
    }
  });

  // Each condition reads the rows of those before it: copies for all of them double with each.
  it("plans no copy for each of many conditions", () => {
    const sizes = [6, 9, 12].map((n) => {
      const conditions = Array.from(
        { length: n },
        (_, k) =>
          `(SELECT count(*) FROM mi AS l WHERE l.chat = o.chat AND l.at <= o.at + ${String(k)}) > 1`,
      );
      const { plan } = stored.prepare(
        `SELECT o.id, ${String(VALUES[0])} FROM mi AS o WHERE ${conditions.join(" AND ")} ORDER BY o.id LIMIT 5`,
      );
      return [plan.root, ...(plan.pageAttempts ?? []).map((attempt) => attempt.plan)].flatMap(
        operators,
      ).length;
    });
    const [six = 0, nine = 0, twelve = 0] = sizes;
    expect(twelve - nine).toBeLessThanOrEqual((nine - six) * 1.5);
  });

  // Every operator has buffers, so copies that fit a large cap leave a small one no room to run in.
  it("copies the rows of conditions within the memory cap", () => {
    const operatorsOf = (conditions: number, mebibytes: number): number => {
      const sql = `SELECT o.id, ${String(VALUES[0])} FROM mi AS o WHERE ${Array.from(
        { length: conditions },
        (_, k) =>
          `(SELECT count(*) FROM mi AS l WHERE l.chat = o.chat AND l.at <= o.at + ${String(k)}) > 1`,
      ).join(" AND ")} ORDER BY o.id LIMIT 5`;
      const lowered = stored.lowerer.lower(sql, {
        ...stored.context(),
        capBytes: mebibytes * 1024 * 1024,
      });
      if (lowered.kind !== "query") throw new Error(sql);
      const { root, pageAttempts = [] } = lowered.plan;
      return Math.max(
        ...[root, ...pageAttempts.map((attempt) => attempt.plan)].map(
          (plan) => operators(plan).length,
        ),
      );
    };
    for (const conditions of [2, 3, 4, 5]) {
      const caps = [16, 64, 128, 256, 1024];
      const sizes = caps.map((cap) => operatorsOf(conditions, cap));
      const [least = 0] = sizes;
      // A larger cap never copies less. What is copied stays below an operator for each MiB and
      // below 256, beside the filters by key that a page adds.
      expect(sizes).toEqual([...sizes].sort((a, b) => a - b));
      for (const [at, cap] of caps.entries())
        expect(
          (sizes[at] ?? 0) - least,
          `${String(conditions)} at ${String(cap)}`,
        ).toBeLessThanOrEqual(1.25 * Math.min(cap, 256));
    }
    expect(operatorsOf(3, 128)).toBeGreaterThan(operatorsOf(3, 64));
  });

  /** The scans of all messages below `rel`, without the page's own plan if `rel` tries another. */
  function messageScans(plan: PhysicalPlan, rel: Rel | undefined): number {
    if (rel === undefined || (rel.op === "project" && rel.attempt !== undefined)) return 0;
    if (rel.op === "scan")
      return stored.harness.path.catalog.table(rel.tableId)?.name === "mi" &&
        !JSON.stringify(rel.filter).includes('"array_any"')
        ? 1
        : 0;
    if (rel.op === "cteScan")
      return messageScans(plan, plan.ctePlans?.find(({ slot }) => slot === rel.slot)?.plan);
    let scans = 0;
    mapInputs(rel, (input) => {
      scans += messageScans(plan, input);
      return input;
    });
    return scans;
  }

  // A key slot that the page's own plan does not know makes the lookup read every message.
  it("reads the messages of each page by key in a statement of several", async () => {
    // Large enough that a scan is no cheaper than the page's keys.
    for (const statement of [
      "CREATE TABLE large(id INT PRIMARY KEY, chat INT NOT NULL, body TEXT NOT NULL)",
      `INSERT INTO large SELECT i, i % 6000, 'message ' || i FROM generate_series(1, 60000) AS x(i)`,
      "CREATE INDEX large_chat ON large(chat)",
    ])
      await stored.execute(statement);
    await stored.harness.path.recycleLog();
    stored.useStoredStatistics();
    const pages = ["c.id", "c.id DESC", "c.updated, c.id"].map(
      (order) =>
        `(SELECT c.id, m.body FROM c JOIN large AS m ON m.chat = c.id ORDER BY ${order}, m.id LIMIT 5)`,
    );
    const sql = pages.join(" UNION ALL ");
    expect(stored.prepare(sql).plan.pageAttempts).toHaveLength(3);
    let scans = 0;
    observeIndexReads({ take: (rows) => rows, read: () => undefined, scanned: () => (scans += 1) });
    try {
      await stored.execute(sql);
    } finally {
      observeIndexReads(null);
    }
    expect(scans).toBe(0);
  });

  it("does not run the page's own plan when the first outer rows give the page", async () => {
    const sql =
      "SELECT m.id, c.title FROM mi AS m JOIN c ON c.id = m.chat ORDER BY m.id DESC LIMIT 20";
    const { plan } = stored.prepare(sql);
    await stored.execute(sql);
    expect(outcomeOf(stored, plan)).toBe("tried and kept");
  });

  // The total may overflow, but only for a chat, which the page's own plan totals too.
  it("tries the first outer rows below a condition on a float total of a subquery", async () => {
    const sql = `SELECT c.id, c.title FROM c
      WHERE (SELECT sum(mi.n::float8) FROM mi WHERE mi.chat = c.id) > 100 ORDER BY c.id LIMIT 5`;
    const { plan } = stored.prepare(sql);
    const result = await stored.execute(sql);
    if (!("batches" in result)) throw new Error("no rows");
    expect(text(oracleRows(result))).toEqual(text(await postgres(sql)));
    expect(outcomeOf(stored, plan)).toBe("tried and kept");
  });
});
