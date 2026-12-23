/**
 * The first rows of each key, read from the ends of an index (lower/key-ends.ts).
 *
 * Two laws, on generated tables and queries. PostgreSQL's rows, where the order names every row
 * apart. And the rows of the same statement reading whole keys, where it does not: which of the
 * rows that tie comes first is the same either way, so `LIMIT 1 OFFSET 1` never repeats the row of
 * `LIMIT 1`.
 */
import { PGlite } from "@electric-sql/pglite";
import fc from "fast-check";
import { afterAll, afterEach, beforeAll, describe, expect, it } from "vitest";
import { createReach, KEY_ENDS_REACH } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import { observeIndexReads } from "../exec/index-access.js";
import type { KeyEnds, Rel } from "../ir/ir.js";
import { Governor } from "../memory/governor.js";
import { oracleRows } from "./differential-adapter.js";
import { StorageCore } from "./storage-core.js";

type State = (typeof KEY_ENDS_REACH)[number];
type Rows = ReadonlyArray<Record<string, unknown>>;

let pg: PGlite;
let core: StorageCore;
beforeAll(async () => {
  pg = new PGlite();
  await pg.waitReady;
  await pg.exec("SET TIME ZONE 'UTC'");
}, 60_000);
afterEach(async () => {
  observeIndexReads(null);
  await core.close();
});
afterAll(async () => {
  await pg.close();
});

async function both(sql: string): Promise<void> {
  await pg.exec(sql);
  await core.execute(sql);
}

/** `sql`'s rows, and the ends its lookups read: none when they are to read whole keys. */
async function read(
  sql: string,
  ends: boolean,
  governor?: Governor,
): Promise<{ rows: Rows; used: readonly KeyEnds[] }> {
  const used: KeyEnds[] = [];
  observeIndexReads({
    take: (rows) => rows,
    read: () => undefined,
    ends: (of) => {
      if (ends) used.push(of);
      return ends;
    },
  });
  try {
    const result = await core.execute(sql, [], undefined, governor);
    if (!("batches" in result)) throw new Error("Expected rows");
    return { rows: oracleRows(result), used };
  } finally {
    observeIndexReads(null);
  }
}
const text = (rows: Rows) =>
  rows.map((row) =>
    Object.values(row).map((v) => (v === null ? null : String(v as number | string))),
  );

const PARENTS = 400;
/** Below what any device gives, and enough for the widest of these statements. */
const TIGHT_CAP = 48 * 1024 * 1024;

/** Few values of `at`, `v` and `s` within one key, so that the wanted rows end among ties. */
async function load(rows: number, seed: number, stored: boolean): Promise<void> {
  await pg.exec("DROP TABLE IF EXISTS c; DROP TABLE IF EXISTS p");
  await both(
    "CREATE TABLE p (id INT PRIMARY KEY, k TEXT NOT NULL, rank INT NOT NULL, big BIGINT NOT NULL)",
  );
  await both(
    `INSERT INTO p SELECT i, 'k' || i % 7, i * 37 % 401, i * 9007199254740 FROM generate_series(1, ${String(PARENTS)}) AS x(i)`,
  );
  await both(
    "CREATE TABLE c (id INT PRIMARY KEY, a INT NOT NULL, k TEXT NOT NULL, big BIGINT NOT NULL, at TIMESTAMPTZ NOT NULL, v INT NOT NULL, s TEXT NOT NULL, n INT)",
  );
  const row = (from: number, to: number) =>
    `INSERT INTO c SELECT i, (i * ${String(7 + (seed % 5))} + i / 90) % ${String(PARENTS)} + 1, 'k' || i % 9,
       (i % 70) * 9007199254740, TIMESTAMPTZ '2024-01-01 00:00+00' + (i * 31 % 12) * INTERVAL '1 hour',
       i * 13 % 11 - 5, repeat(chr(97 + i * 5 % 4), i % 3), CASE WHEN i % 5 = 0 THEN NULL ELSE i % 17 END
     FROM generate_series(${String(from)}, ${String(to)}) AS x(i)`;
  const part = Math.ceil(rows / 3);
  await both(row(1, part));
  await both("CREATE INDEX c_a_at ON c (a, at)");
  await both("CREATE INDEX c_k ON c (k)");
  await both(row(part + 1, 2 * part));
  if (stored) await core.harness.path.recycleLog();
  // Lowering first finds the index on the key alone.
  await both("CREATE INDEX c_big ON c (big)");
  await both("CREATE INDEX c_big_v_id ON c (big, v, id)");
  await both("CREATE INDEX c_k_s_at ON c (k, s, at)");
  await both("CREATE INDEX c_a_n ON c (a, n)");
  await both("CREATE INDEX c_big_n ON c (big, n)");
  await both(row(2 * part + 1, rows));
  await both("DELETE FROM c WHERE id % 11 = 3");
  await both("UPDATE c SET at = at + INTERVAL '3 hours', v = -v WHERE id % 13 = 5");
}

const KEYS = { a: "id", k: "k", big: "big" } as const;
const statement = fc.record({
  key: fc.constantFrom("a", "a", "k", "big"),
  shape: fc.constantFrom(
    "left lateral",
    "left lateral",
    "left lateral",
    "cross lateral",
    "scalar",
    "ranked",
    "ranked",
    "distinct on",
    "extreme",
    "extreme",
    "extreme",
    "one key",
    "one key",
  ),
  order: fc.constantFrom("at", "at", "at", "v", "v, id", "s, at", "s", "n", "at, v", "nothing"),
  descending: fc.boolean(),
  /** The later sort keys go the other way; NULLs of the only one come last. */
  mixed: fc.constantFrom(false, false, true),
  total: fc.constantFrom(false, false, true),
  rows: fc.integer({ min: 1, max: 6 }),
  offset: fc.constantFrom(0, 0, 0, 1, 3),
  extra: fc.constantFrom("", "", "", "key", "other", "range", "range", "range", "none", "null"),
  parents: fc.constantFrom(1, 3, 12),
  rank: fc.constantFrom("<=", "<", "=", "between"),
  tight: fc.boolean(),
});

it.each(
  seedsFor("next-key-ends", [0x0c01, 0x0c02]).flatMap((seed) => [
    { seed, stored: false },
    { seed, stored: true },
  ]),
)(
  "reads what whole keys give, and PostgreSQL (seed $seed, stored rows: $stored)",
  { timeout: 240_000 },
  async ({ seed, stored }) => {
    const reach = createReach<State>("key ends", KEY_ENDS_REACH);
    core = await new StorageCore().open();
    await load(6_000, seed, stored);
    core.useStoredStatistics();
    await fc.assert(
      fc.asyncProperty(statement, async (q) => {
        reach.beginHistory();
        // The listed parents name the messages by their own key only.
        const key = q.shape === "cross lateral" ? "a" : q.key;
        const [way, other] = q.descending ? ["DESC", "ASC"] : ["ASC", "DESC"];
        const names = q.order === "nothing" ? [] : q.order.split(", ");
        const nulls = q.order === "n" && q.descending && q.mixed ? " NULLS LAST" : "";
        const keys = [
          ...names.map(
            (name, at) =>
              `c.${name} ${at > 0 && q.mixed ? other : way}${name === "n" ? nulls : ""}`,
          ),
          ...(q.total ? ["c.id"] : []),
        ];
        const order = keys.length === 0 ? "" : `ORDER BY ${keys.join(", ")}`;
        const conditions =
          q.extra === "key"
            ? [key === "k" ? "c.k <> 'k3'" : `c.${key} % 5 <> 2`]
            : q.extra === "other"
              ? ["c.v % 3 <> 0"]
              : q.extra === "range"
                ? [q.order.startsWith("v") ? "c.v < 3" : "c.at < TIMESTAMPTZ '2024-01-01 07:00+00'"]
                : q.extra === "none"
                  ? [
                      q.order.startsWith("v")
                        ? "c.v < -9"
                        : "c.at < TIMESTAMPTZ '2023-01-02 03:00+00'",
                    ]
                  : q.extra === "null"
                    ? ["c.n IS NOT NULL"]
                    : [];
        const and = conditions.map((condition) => ` AND ${condition}`).join("");
        const cut = `LIMIT ${String(q.rows)}${q.offset === 0 ? "" : ` OFFSET ${String(q.offset)}`}`;
        const columns = "c.id AS cid, c.at::text AS at, c.v, c.s, c.n";
        const outer = `p.${KEYS[key]}`;
        const lateral = `(SELECT ${columns} FROM c WHERE c.${key} = ${outer}${and} ${order} ${cut}) AS x`;
        const some = `SELECT p.${KEYS[key]} FROM p WHERE p.rank < ${String(q.parents * 2)}`;
        const literal =
          key === "k"
            ? Array.from({ length: Math.min(q.parents, 7) }, (_, at) => `'k${String(at)}'`)
            : key === "a"
              ? Array.from({ length: q.parents }, (_, at) => String(at * 3 + 1))
              : Array.from({ length: q.parents }, (_, at) => String(9007199254740n * BigInt(at)));
        const rank =
          q.rank === "between"
            ? "BETWEEN 2 AND 4"
            : `${q.rank} ${String(q.rank === "<" ? q.rows + 1 : q.rows)}`;
        const first = names[0] ?? "at";
        const sql = {
          "left lateral": `SELECT p.id, x.* FROM p LEFT JOIN LATERAL ${lateral} ON true ORDER BY p.rank, p.id${q.rows > 1 ? ", x.cid" : ""} LIMIT ${String(q.parents)}`,
          "cross lateral": `SELECT p.id, x.* FROM p CROSS JOIN LATERAL ${lateral} WHERE p.id IN (${Array.from({ length: q.parents }, (_, at) => String(at * 3 + 1)).join(", ")}) ORDER BY p.id, x.cid`,
          scalar: `SELECT p.id, (SELECT c.id FROM c WHERE c.${key} = ${outer}${and} ${order} LIMIT 1 OFFSET ${String(q.offset)}) AS cid FROM p ORDER BY p.rank, p.id LIMIT ${String(q.parents)}`,
          ranked: `SELECT * FROM (SELECT ${columns}, row_number() OVER (PARTITION BY c.${key} ${order}) AS r FROM c WHERE c.${key} IN (${literal.join(", ")})${and}) AS x WHERE r ${rank} ORDER BY cid`,
          "distinct on": `SELECT * FROM (SELECT DISTINCT ON (c.${key}) ${columns} FROM c WHERE c.${key} IN (${literal.join(", ")})${and} ORDER BY c.${key}${keys.map((key) => `, ${key}`).join("")}) AS x ORDER BY cid`,
          extreme: `SELECT c.${key} AS k, ${q.descending ? "max" : "min"}(c.${first})::text AS m FROM c WHERE c.${key} IN (${q.offset === 0 ? literal.join(", ") : some})${and} GROUP BY c.${key} ORDER BY 1`,
          "one key": `SELECT p.id, x.* FROM p LEFT JOIN LATERAL ${lateral} ON true WHERE p.${KEYS[key]} = ${literal[0] ?? ""} ORDER BY p.id, x.cid`,
        }[q.shape];

        const ends = await read(sql, true);
        const whole = await read(sql, false);
        expect(text(ends.rows), sql).toEqual(text(whole.rows));
        if (q.tight) {
          const governor = new Governor(TIGHT_CAP);
          expect(text((await read(sql, true, governor)).rows), `${sql} (tight)`).toEqual(
            text(whole.rows),
          );
          expect(governor.usedBytes, sql).toBe(0);
        }
        const decided = q.total || q.order === "v, id" || q.shape === "extreme";
        if (decided) {
          const expected = (await pg.query<Record<string, unknown>>(sql)).rows;
          expect(text(ends.rows), sql).toEqual(text(expected));
        }

        const [of] = ends.used;
        if (of === undefined) {
          if (q.extra === "other") reach.reach("a condition drops some rows of a key");
          if (q.order === "at, v") reach.reach("a sort key the index lacks");
          if (q.order === "n") reach.reach("rows the index lacks");
          return;
        }
        reach.reach(q.shape);
        reach.reach(of.descending ? "descending" : "ascending");
        if (ends.used.length > 2) reach.reach("many keys");
        if (of.rows > 1) reach.reach("several rows of a key");
        if (of.tied > 0) reach.reach("ties read on");
        if (q.mixed && names.length > 1) reach.reach("sort keys in both directions");
        if (key === "big") reach.reach("another index has the order");
        if (q.extra === "key") reach.reach("a condition on the key");
        if (q.extra === "range" || q.extra === "none") reach.reach("bounded within a key");
        if (q.offset > 0 && q.shape !== "extreme") reach.reach("offset");
        if (ends.rows.length === 0) reach.reach("no rows");
      }),
      { seed, numRuns: 500 },
    );
    reach.assertReached();
  },
);

describe("the work of the newest rows", () => {
  const lookups = (rel: Rel): Rel[] => {
    const inputs = rel.op === "join" ? [rel.left, rel.right] : "input" in rel ? [rel.input] : [];
    return [
      ...(rel.op === "keyLookup" || rel.op === "indexRange" ? [rel] : []),
      ...inputs.flatMap(lookups),
    ];
  };
  it.each([
    [
      "an inbox",
      "SELECT p.id, x.v FROM p LEFT JOIN LATERAL (SELECT c.v FROM c WHERE c.a = p.id ORDER BY c.at DESC LIMIT 1) x ON true ORDER BY p.rank LIMIT 10",
      10,
    ],
    [
      "three each of listed parents",
      "SELECT p.id, x.v FROM p CROSS JOIN LATERAL (SELECT c.v FROM c WHERE c.a = p.id ORDER BY c.at DESC LIMIT 3) x WHERE p.id IN (4, 5, 6, 7)",
      12,
    ],
    [
      "the last time of each",
      "SELECT p.id, (SELECT max(c.at) FROM c WHERE c.a = p.id)::text AS m FROM p ORDER BY p.rank LIMIT 10",
      10,
    ],
  ])("does not grow with a key's rows: %s", { timeout: 60_000 }, async (_, sql, most) => {
    core = await new StorageCore().open();
    for (const statement of [
      "CREATE TABLE p (id INT PRIMARY KEY, rank INT NOT NULL)",
      "INSERT INTO p SELECT i, i * 37 % 61 FROM generate_series(1, 60) AS x(i)",
      "CREATE TABLE c (id INT PRIMARY KEY, a INT NOT NULL, at INT NOT NULL, v INT NOT NULL)",
      // Every time is there once: nothing ties.
      "INSERT INTO c SELECT i, i % 60 + 1, i, i % 7 FROM generate_series(1, 30000) AS x(i)",
      "CREATE INDEX c_a_at ON c (a, at)",
    ])
      await core.execute(statement);
    await core.execute(sql);
    const { root } = core.prepare(sql).plan;
    const reads = lookups(root)
      .filter(
        (rel) =>
          (rel as { tableId: number }).tableId ===
          core.harness.path.catalog.tables.find(({ name }) => name === "c")?.id,
      )
      .map((rel) => core.lastProfile?.operators.find((op) => op.relId === rel.id)?.rowsOut ?? 0);
    expect(reads.length, sql).toBeGreaterThan(0);
    // 500 rows a key.
    expect(Math.max(...reads), sql).toBeLessThanOrEqual(most);
  });
});
