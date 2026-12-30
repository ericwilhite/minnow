/**
 * Native scan FTS verified against the documented FTS specification
 * (`apps/site/content/docs/sql/full-text-search.mdx`, as fts-model.test-support.ts), including
 * whole-corpus snapshot statistics, wildcard rebinding, logical type rendering, joins, and limits.
 */
import { expect, it } from "vitest";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import { createReach, FTS_SCAN_REACH } from "../../testing/reach.js";
import { allocateFlat } from "../vector/vector.js";
import { parseDate, timestampFromDate } from "../temporal.js";
import { encodeArrayValue } from "../vector/array-value.js";
import { FTS_WORKSPACE_BYTES, ftsWorkspaceBytes } from "../exec/fts-value.js";
import { ftsScanMinimum } from "../exec/fts-scan.js";
import { StorageCore } from "./storage-core.js";
import { checkPlan } from "./ir-check.js";
import { oracleRows } from "./differential-adapter.js";
import { evalFtsBm25, evalFtsMatch } from "./fts-model.test-support.js";

for (const seed of seedsFor("next-fts-scan", [0xb7f3, 0xb7f4]))
  it(`matches FTS specification on unfiltered snapshot statistics (${String(seed)})`, async () => {
    const core = await new StorageCore(16).open();
    const random = mulberry32(seed),
      reach = createReach(`FTS scan ${String(seed)}`, FTS_SCAN_REACH);
    try {
      await core.execute("CREATE TABLE docs(id INTEGER PRIMARY KEY,a TEXT,b TEXT,flag BOOLEAN)");
      const vocab = ["alpha", "alpine", "beta", "ﬁle", "東京タワー", "Straße", "ＡＢＣ", "!!!"];
      const pick = () => vocab[Math.floor(random() * vocab.length)] ?? "alpha";
      const allDocs: Array<{ id: number; a: string | null; b: string | null; flag: boolean }> = [];
      const sortByScoreDescIdAsc = <T extends { id: number; s: number | null }>(items: T[]) =>
        [...items].sort((x, y) => {
          if (x.s === null) return y.s === null ? x.id - y.id : 1;
          if (y.s === null) return -1;
          return y.s - x.s || x.id - y.id;
        });

      for (let round = 0; round < 4; round++) {
        const rows = [
          { id: round * 100, a: null, b: null, flag: false },
          { id: round * 100 + 1, a: "", b: null, flag: true },
          { id: round * 100 + 2, a: "alpha alpha", b: "alpine", flag: true },
          { id: round * 100 + 3, a: "alpha beta", b: "alpha", flag: false },
          ...Array.from({ length: 28 }, (_, i) => ({
            id: round * 100 + 4 + i,
            a: random() < 0.2 ? null : `${pick()} ${pick()}`,
            b: random() < 0.2 ? null : pick(),
            flag: random() < 0.5,
          })),
        ];
        await core.writeBatch("insertBatch", "docs", rows);
        allDocs.push(...rows);
        allDocs.sort((x, y) => x.id - y.id);

        // FILE is spelled otherwise in the text, and 東 and タ are there but not side by side.
        const queries = [
          "alpha al*",
          "beta",
          "東京",
          "東タ",
          "ﬁle",
          "FILE",
          "",
          "!!!",
          "alpha alpha",
        ];
        for (const query of queries) {
          reach.beginHistory();
          reach.reach("whole corpus");
          reach.reach("NULL empty");
          reach.reach("prefix union");
          reach.reach("Unicode");
          reach.reach("duplicate terms and columns");
          const q = `'${query}'`;
          const abDocs = allDocs.map((r) => [r.a, r.b]);
          const starDocs = allDocs.map((r) => [String(r.id), r.a, r.b]); // flag (bool) is skipped
          const aabDocs = allDocs.map((r) => [r.a, r.a, r.b]);
          const bDocs = allDocs.map((r) => [r.b]);
          const abScores = evalFtsBm25(abDocs, query);
          const aabScores = evalFtsBm25(aabDocs, query);
          const bScores = evalFtsBm25(bDocs, query);

          const cases: Array<readonly [string, Array<Record<string, unknown>>]> = [
            [
              `SELECT id,MATCH(a,b) AGAINST ${q} m FROM docs ORDER BY id`,
              allDocs.map((r, i) => ({ id: r.id, m: evalFtsMatch(abDocs[i] ?? [], query) })),
            ],
            [
              `SELECT id FROM docs WHERE NOT MATCH(a,b) AGAINST ${q} OR id%3=0 ORDER BY id`,
              allDocs
                .filter((r, i) => evalFtsMatch(abDocs[i] ?? [], query) === false || r.id % 3 === 0)
                .map((r) => ({ id: r.id })),
            ],
            [
              `SELECT id,MATCH(*) AGAINST ${q} m FROM docs ORDER BY id`,
              allDocs.map((r, i) => ({ id: r.id, m: evalFtsMatch(starDocs[i] ?? [], query) })),
            ],
            [
              `SELECT id,BM25(a,b) AGAINST ${q} s FROM docs WHERE id%3=0 ORDER BY s DESC NULLS LAST,id LIMIT 5 OFFSET 1`,
              sortByScoreDescIdAsc(
                allDocs
                  .map((r, i) => ({ id: r.id, s: abScores[i] ?? null }))
                  .filter((r) => r.id % 3 === 0),
              ).slice(1, 6),
            ],
            [
              `SELECT id,BM25(a,a,b) AGAINST ${q} s,BM25(b) AGAINST ${q} t FROM docs ORDER BY id`,
              allDocs.map((r, i) => ({
                id: r.id,
                s: aabScores[i] ?? null,
                t: bScores[i] ?? null,
              })),
            ],
            [
              `SELECT count(*) n FROM docs WHERE BM25(a,b) AGAINST ${q}>0`,
              [{ n: abScores.filter((s) => s !== null && s > 0).length }],
            ],
            [
              `SELECT id,CASE WHEN flag THEN MATCH(a,b) AGAINST ${q} ELSE NULL END m FROM docs ORDER BY id`,
              allDocs.map((r, i) => ({
                id: r.id,
                m: r.flag ? evalFtsMatch(abDocs[i] ?? [], query) : null,
              })),
            ],
          ];
          for (const [sql, expected] of cases) {
            const actual = await core.execute(sql);
            if (!("batches" in actual)) throw Error("query");
            expect(oracleRows(actual), sql).toEqual(expected);
          }
        }
      }
      reach.reach("parameters");
      const sql =
        "SELECT id,BM25(a,b) AGAINST $1 s FROM docs WHERE MATCH(a,b) AGAINST $1 ORDER BY s DESC NULLS LAST,id";
      const lowered = core.lowerer.lower(sql, core.context());
      if (lowered.kind !== "query") throw Error("query plan");
      checkPlan(lowered.plan, core.harness.path.catalog);
      const prepared = core.prepare(sql),
        prepare = core.executor.prepare.bind(core.executor);
      core.executor.prepare = () => prepared;
      try {
        const abDocs = allDocs.map((r) => [r.a, r.b]);
        for (const q of ["al*", "beta", ""]) {
          const scores = evalFtsBm25(abDocs, q);
          const expected = sortByScoreDescIdAsc(
            allDocs
              .map((r, i) => ({
                id: r.id,
                s: scores[i] ?? null,
                m: evalFtsMatch(abDocs[i] ?? [], q),
              }))
              .filter((r) => r.m === true)
              .map(({ id, s }) => ({ id, s })),
          );
          const actual = await core.execute(sql, [q]);
          if (!("batches" in actual)) throw Error("query");
          expect(oracleRows(actual)).toEqual(expected);
        }
      } finally {
        core.executor.prepare = prepare;
      }
      await core.execute("CREATE TABLE heap(a TEXT,flag BOOLEAN)");
      const heap = [
        { a: "alpha", flag: true },
        { a: null, flag: false },
      ];
      await core.writeBatch("insertBatch", "heap", heap);
      // Boolean columns are skipped by MATCH(*), so row 0 has ["alpha"] (false) and row 1 has [null] (null).
      const wildcard = "SELECT MATCH(*) AGAINST '1' m FROM heap";
      const before = await core.execute(wildcard);
      if (!("batches" in before)) throw Error("heap query");
      expect(oracleRows(before)).toEqual([{ m: false }, { m: null }]);
      await core.harness.path.recycleLog();
      await core.harness.path.quiesce();
      const missing = "anchor " + (random() < 0.5 ? "東京".repeat(2048) : "ﬁle".repeat(2048));
      const repeated = "SELECT MATCH(*) AGAINST 'anchor' m FROM heap";
      const previous = await core.execute(repeated);
      if (!("batches" in previous)) throw Error("heap query");
      expect(oracleRows(previous)).toEqual([{ m: false }, { m: null }]);
      await core.execute("DROP TABLE heap");
      const replacement = `CREATE TABLE heap(a TEXT,flag BOOLEAN,extra TEXT DEFAULT '${missing}')`;
      await core.execute(replacement);
      const replacementRows = heap.map((row) => ({ ...row, extra: missing }));
      await core.writeBatch("insertBatch", "heap", replacementRows);
      const current = await core.execute(repeated);
      if (!("batches" in current)) throw Error("heap query");
      expect(oracleRows(current)).toEqual([{ m: true }, { m: true }]);
      const rebound = "SELECT BM25(*) AGAINST 'anchor' s,MATCH(*) AGAINST 'anchor' m FROM heap";
      const after = await core.execute(rebound);
      if (!("batches" in after)) throw Error("heap query");
      const heapDocs = replacementRows.map((r) => [r.a, r.extra]);
      const heapScores = evalFtsBm25(heapDocs, "anchor");
      expect(oracleRows(after)).toEqual(
        heapDocs.map((doc, i) => ({ s: heapScores[i], m: evalFtsMatch(doc, "anchor") })),
      );
      const missingBytes = new TextEncoder().encode(missing).length;
      expect(
        Math.max(
          ...(core.lastProfile?.operators
            .filter((op) => op.op === "fts")
            .map((op) => op.peakHeldBytes) ?? [0]),
        ),
      ).toBeGreaterThanOrEqual(
        ftsScanMinimum(
          [{ kind: "text" }, { kind: "bool" }, { kind: "text" }],
          1,
          ftsWorkspaceBytes(missingBytes),
        ),
      );
      reach.reach("schema and wildcard rebind");
      await core.execute("CREATE TABLE nums(id INTEGER PRIMARY KEY,n NUMERIC)");
      const nums = [
        { id: 0, n: "1e-1000" },
        { id: 1, n: "0" },
        { id: 2, n: "-1.50" },
      ];
      await core.writeBatch("insertBatch", "nums", nums);
      // Canonical numeric text for FTS (fts-value.ts): strips trailing fractional zeros:
      // 1e-1000 -> "0." + "0".repeat(999) + "1", "0" -> "0", "-1.50" -> "-1.5".
      const numDocs = [["0." + "0".repeat(999) + "1"], ["0"], ["-1.5"]];
      const numScores = evalFtsBm25(numDocs, "0");
      const numeric =
        "SELECT id,MATCH(n) AGAINST '0' m,BM25(n) AGAINST '0' s FROM nums ORDER BY id";
      const numericRows = await core.execute(numeric);
      if (!("batches" in numericRows)) throw Error("numeric query");
      expect(oracleRows(numericRows)).toEqual(
        nums.map((r, i) => ({
          id: r.id,
          m: evalFtsMatch(numDocs[i] ?? [], "0"),
          s: numScores[i],
        })),
      );
      expect(
        Math.max(
          ...(core.lastProfile?.operators
            .filter((op) => op.op === "fts")
            .map((op) => op.peakHeldBytes) ?? [0]),
        ),
      ).toBeGreaterThanOrEqual(
        ftsScanMinimum(
          [
            { kind: "int32", bits: 32 },
            { kind: "decimal", precision: null, scale: null },
          ],
          1,
          FTS_WORKSPACE_BYTES,
        ),
      );
      reach.reach("numeric display width");
      reach.assertReached();
    } finally {
      await core.close();
    }
  }, 60000);

it("renders logical types consistently with the FTS v2 specification", async () => {
  const core = await new StorageCore().open();
  try {
    const ddl =
      "CREATE TABLE typed(id INTEGER PRIMARY KEY,n NUMERIC(8,2),d DATE,t TIMESTAMP,z TIMESTAMPTZ,tm TIME,iv INTERVAL,j JSONB,u UUID,a TEXT[])";
    await core.execute(ddl);
    const table = core.harness.path.catalog.tableByName("typed");
    if (!table) throw Error("typed table missing");
    const encoded = new TextEncoder();
    const arrayBytes = encodeArrayValue(
      { kind: "text" },
      {
        dimensions: [2],
        lowerBounds: [1],
        elements: [encoded.encode("alpha"), encoded.encode("beta")],
      },
    );
    const columns = table.columns.map((column) => {
      const bytes =
        column.name === "a"
          ? arrayBytes
          : encoded.encode(column.name === "j" ? '{"foo":"alpha"}' : "");
      const source = allocateFlat(column.type, 1);
      const vector = {
        ...source,
        data:
          source.data.layout === "varlen"
            ? { layout: "varlen" as const, bytes, offsets: Int32Array.of(0, bytes.length) }
            : source.data,
      };
      vector.length = 1;
      const data = vector.data;
      if (data.layout === "i32")
        data.values[0] = column.name === "id" ? 1 : parseDate("2026-01-02");
      else if (data.layout === "int64" && data.values.repr === "safe")
        data.values.values[0] =
          column.name === "tm"
            ? 36_000_500_000
            : Number(timestampFromDate(new Date("2026-01-02T03:04:05Z")));
      else if (data.layout === "decimal" && data.coefficients.repr === "safe") {
        data.coefficients.values[0] = 150;
        if (data.scales) data.scales[0] = 2;
      } else if (data.layout === "interval") {
        data.months[0] = 0;
        data.days[0] = 1;
        if (data.micros.repr === "safe") data.micros.values[0] = 7_200_000_000;
      } else if (data.layout === "varlen") {
        expect(data.bytes.length).toBe(bytes.length);
      } else if (data.layout === "fixed16")
        data.bytes.set(
          Uint8Array.from("123e4567e89b12d3a456426614174000".match(/../gu) ?? [], (value) =>
            parseInt(value, 16),
          ),
        );
      else throw Error("typed fixture");
      return vector;
    });
    await core.insertVectors(table, { length: 1, selection: null, columns });
    // Authoritative canonical text per type (docs/sql/full-text-search.mdx & exec/fts-value.ts):
    const canonical: Record<string, string> = {
      n: "1.5",
      d: "2026-01-02",
      t: "2026-01-02T03:04:05.000Z",
      z: "2026-01-02T03:04:05.000Z",
      tm: "10:00:00.5",
      iv: "0 mons 1 days 7200000000 usecs",
      j: '{"foo":"alpha"}',
      u: "123e4567-e89b-12d3-a456-426614174000",
      a: "{alpha,beta}",
    };
    const differences: unknown[] = [];
    for (const [column, text] of Object.entries(canonical))
      for (const query of [
        "50",
        "5",
        "500",
        "000z",
        "2026",
        "alpha",
        "beta",
        "days",
        "7200000000",
        "null",
      ]) {
        const sql = `SELECT MATCH(${column}) AGAINST '${query}' m,BM25(${column}) AGAINST '${query}' s FROM typed`;
        const expected = [{ m: evalFtsMatch([text], query), s: evalFtsBm25([[text]], query)[0] }];
        const actual = await core.execute(sql);
        if (!("batches" in actual)) throw Error("query");
        if (JSON.stringify(oracleRows(actual)) !== JSON.stringify(expected))
          differences.push({ column, query, actual: oracleRows(actual), expected });
      }
    expect(differences).toEqual([]);
  } finally {
    await core.close();
  }
}, 60000);

for (const seed of seedsFor("next-fts-scan-shapes", [0xb7f9, 0xb7fa]))
  it(`preserves join residuals, grouping, parameter validation and empty input (${String(seed)})`, async () => {
    const core = await new StorageCore(8).open();
    try {
      await core.execute("CREATE TABLE l(id INTEGER PRIMARY KEY,a TEXT)");
      await core.execute("CREATE TABLE r(id INTEGER PRIMARY KEY,b TEXT)");
      const random = mulberry32(seed);
      const lRows = Array.from({ length: 12 }, (_, id) => ({
        id,
        a: id % 4 === 0 ? null : random() < 0.5 ? "alpha" : "beta",
      }));
      const rRows = Array.from({ length: 12 }, (_, id) => ({
        id,
        b: id % 4 === 0 ? null : random() < 0.5 ? "alpha" : "beta",
      }));
      await core.writeBatch("insertBatch", "l", lRows);
      await core.writeBatch("insertBatch", "r", rRows);

      const lAlphaScores = evalFtsBm25(
        lRows.map((row) => [row.a]),
        "alpha",
      );
      const groupCounts = new Map<string, number>();
      for (const row of lRows) {
        if (evalFtsMatch([row.a], "al*") === true && row.a !== null) {
          groupCounts.set(row.a, (groupCounts.get(row.a) ?? 0) + 1);
        }
      }
      const sumAfter2 = lRows
        .filter((row) => row.id > 2)
        .map((row) => lAlphaScores[row.id])
        .filter((s): s is number => s !== null);

      const cases: Array<readonly [string, Array<Record<string, unknown>>]> = [
        [
          "SELECT l.id,r.id j FROM l LEFT JOIN r ON l.id=r.id AND MATCH(l.a,r.b) AGAINST 'alpha beta' ORDER BY l.id,j",
          lRows.map((lr) => {
            const rr = rRows[lr.id];
            if (rr === undefined) throw Error("missing r row");
            const matched = evalFtsMatch([lr.a, rr.b], "alpha beta") === true;
            return { id: lr.id, j: matched ? rr.id : null };
          }),
        ],
        [
          "SELECT l.id,r.id j FROM l FULL JOIN r ON l.id=r.id WHERE MATCH(l.a,r.b) AGAINST 'alpha' ORDER BY l.id NULLS LAST,j NULLS LAST",
          lRows
            .filter((lr) => evalFtsMatch([lr.a, rRows[lr.id]?.b], "alpha") === true)
            .map((lr) => ({ id: lr.id, j: lr.id })),
        ],
        [
          "SELECT a,count(*) n FROM l WHERE MATCH(a) AGAINST 'al*' GROUP BY a ORDER BY a",
          [...groupCounts.entries()]
            .sort(([x], [y]) => x.localeCompare(y))
            .map(([a, n]) => ({ a, n })),
        ],
        [
          "SELECT sum(BM25(a) AGAINST 'alpha') s FROM l WHERE id>2",
          [{ s: sumAfter2.length === 0 ? null : sumAfter2.reduce((acc, v) => acc + v, 0) }],
        ],
        [
          "SELECT id FROM l WHERE CASE WHEN id%2=0 THEN MATCH(a) AGAINST '' ELSE MATCH(a) AGAINST 'beta' END ORDER BY id",
          lRows
            .filter((row) => (row.id % 2 === 0 ? false : evalFtsMatch([row.a], "beta") === true))
            .map((row) => ({ id: row.id })),
        ],
      ];
      for (const [sql, expected] of cases) {
        const actual = await core.execute(sql);
        if (!("batches" in actual)) throw Error("query");
        expect(oracleRows(actual), sql).toEqual(expected);
      }
      const grouped = "SELECT a,MATCH(a) AGAINST 'al*' m FROM l GROUP BY a ORDER BY a NULLS LAST";
      await expect(core.execute(grouped)).rejects.toThrow();
      await core.execute("CREATE TABLE mixed(id INTEGER PRIMARY KEY,n NUMERIC,a TEXT)");
      const mixed = [
        { id: 0, n: "1.50", a: "001 50" },
        { id: 1, n: "1.50", a: "1 5" },
        { id: 2, n: "2", a: "2 00" },
      ];
      await core.writeBatch("insertBatch", "mixed", mixed);
      const mixedDocs = mixed.map((row) => [row.a]);
      for (const [q, matchNumeric] of [
        ["001.50", 1.5],
        ["1.5", 1.5],
        ["2.00", 2],
      ] as const) {
        const mixedSql =
          "SELECT id,MATCH(a) AGAINST $1 m,BM25(a) AGAINST $1 s FROM mixed WHERE n=$1 ORDER BY id";
        const scores = evalFtsBm25(mixedDocs, q);
        const expected = mixed
          .map((row, i) => ({
            id: row.id,
            n: Number(row.n),
            m: evalFtsMatch(mixedDocs[i] ?? [], q),
            s: scores[i],
          }))
          .filter((row) => row.n === matchNumeric)
          .map(({ id, m, s }) => ({ id, m, s }));
        const result = await core.execute(mixedSql, [q]);
        if (!("batches" in result)) throw Error("mixed query");
        expect(oracleRows(result)).toEqual(expected);
      }
      for (const op of ["MATCH", "BM25"])
        for (const value of [null, 1, false, "a ".repeat(33), "a".repeat(16385)])
          for (const suffix of ["WHERE false", "LIMIT 0"]) {
            const sql = `SELECT ${op}(a) AGAINST $1 s FROM l ${suffix}`;
            await expect(core.execute(sql, [value])).rejects.toThrow();
          }
      await core.execute("CREATE TABLE empty(a TEXT)");
      for (const [sql, expected] of [
        ["SELECT MATCH(a) AGAINST 'alpha' m,BM25(a) AGAINST 'alpha' s FROM empty", []],
        ["SELECT count(*) n FROM empty WHERE BM25(a) AGAINST 'alpha'>0", [{ n: 0 }]],
      ] as const) {
        const actual = await core.execute(sql);
        if (!("batches" in actual)) throw Error("query");
        expect(oracleRows(actual), sql).toEqual(expected);
      }
    } finally {
      await core.close();
    }
  }, 60000);
