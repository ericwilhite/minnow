/**
 * Adaptive probe-first batched index lookup (`DirectJoinLookup` and `DirectUniqueJoin`) for
 * non-recursive inner and left joins: verifies exact rows (NULL keys, NULL as first key of a
 * batch, unmatched keys, duplicate keys, non-unique indexes, 6,000-row multi-batch rebuilds,
 * give-up fallback to full scan, and forced read refusals at every lookup read point), both
 * resident memory and compacted stored tables, zero governor leaks, and selective right-side
 * row counts.
 */
import { afterEach, describe, expect, it, vi } from "vitest";
import { MetadataReader } from "../access/metadata.js";
import { ReadDeniedError } from "../access/space.js";
import { DirectJoinLookup, DirectUniqueJoin } from "../exec/join-lookup.js";
import { QueryRuntime } from "../exec/run.js";
import { directChunkReads } from "../exec/scan.js";
import { ParseBudgetError } from "../format/manifest-codec.js";
import { Governor } from "../memory/governor.js";
import { PageBudgetError } from "../page/reader.js";
import { oracleRows, type NextStatementResult } from "./differential-adapter.js";
import { StorageCore } from "./storage-core.js";

afterEach(() => {
  vi.restoreAllMocks();
});

function rowsOf(res: NextStatementResult): Array<Record<string, unknown>> {
  if (res.kind !== "rows" || !("batches" in res)) throw new Error("Expected rows");
  return oracleRows(res);
}

describe("DirectJoinLookup adaptive probe-first joins", () => {
  it("matches exact SQL semantics across inner, left, NULL keys, non-unique indexes, and give-up fallback (memory and stored)", async () => {
    const core = await new StorageCore(4096).open();
    try {
      await core.execute("CREATE TABLE probe_t (id INT PRIMARY KEY, dk INT, nk INT, tag TEXT)");
      await core.execute("CREATE TABLE dim_u (id INT PRIMARY KEY, label TEXT, val INT)");
      await core.execute("CREATE TABLE dim_nu (id INT PRIMARY KEY, k INT, label TEXT)");
      await core.execute("CREATE INDEX dim_nu_k ON dim_nu (k)");

      // >128 rows on both right tables so DirectJoinLookup activates.
      await core.writeBatch(
        "insertBatch",
        "dim_u",
        Array.from({ length: 600 }, (_, i) => ({
          id: i + 1,
          label: (i + 1) % 5 === 0 ? null : `u-${String(i + 1)}`,
          val: (i + 1) * 10,
        })),
      );
      await core.writeBatch(
        "insertBatch",
        "dim_nu",
        Array.from({ length: 400 }, (_, i) => ({
          id: i + 1,
          k: (i % 200) + 1,
          label: `nu-${String(i + 1)}`,
        })),
      );
      await core.writeBatch("insertBatch", "probe_t", [
        { id: 1, dk: 5, nk: 10, tag: "hit-null-label" },
        { id: 2, dk: 5, nk: 10, tag: "dup-key" },
        { id: 3, dk: 12, nk: 999, tag: "hit-u-miss-nu" },
        { id: 4, dk: 9999, nk: 1, tag: "miss-u" },
        { id: 5, dk: null, nk: null, tag: "null-key" },
      ]);

      const verifyAll = async (mode: string) => {
        // LEFT JOIN on unique index (duplicates, NULLs, unmatched keys).
        const leftRes = await core.execute(
          "SELECT p.id, p.tag, d.label, d.val FROM probe_t p LEFT JOIN dim_u d ON d.id = p.dk ORDER BY p.id",
        );
        expect(rowsOf(leftRes), `${mode} left unique`).toEqual([
          { id: 1, tag: "hit-null-label", label: null, val: 50 },
          { id: 2, tag: "dup-key", label: null, val: 50 },
          { id: 3, tag: "hit-u-miss-nu", label: "u-12", val: 120 },
          { id: 4, tag: "miss-u", label: null, val: null },
          { id: 5, tag: "null-key", label: null, val: null },
        ]);
        const dimProfile = [...(core.lastProfile?.operators.values() ?? [])].find(
          (op) => op.op === "scan" && op.rowsOut <= 10 && op.rowsOut > 0,
        );
        expect(dimProfile?.rowsOut, `${mode} probed only matching rows`).toBeLessThanOrEqual(5);

        // All-NULL probe key skips reading the right table completely.
        const nullKeyRes = await core.execute(
          "SELECT p.id, d.label FROM probe_t p LEFT JOIN dim_u d ON d.id = p.dk WHERE p.dk IS NULL",
        );
        expect(rowsOf(nullKeyRes), `${mode} all-null left`).toEqual([{ id: 5, label: null }]);

        // INNER JOIN on non-unique index returns all duplicate matches.
        const nuRes = await core.execute(
          "SELECT p.id, d.id AS did FROM probe_t p JOIN dim_nu d ON d.k = p.nk WHERE p.id IN (1, 4) ORDER BY p.id, d.id",
        );
        expect(rowsOf(nuRes), `${mode} inner non-unique`).toEqual([
          { id: 1, did: 10 },
          { id: 1, did: 210 },
          { id: 4, did: 1 },
          { id: 4, did: 201 },
        ]);

        // Empty left side returns 0 rows cleanly.
        const emptyRes = await core.execute(
          "SELECT p.id, d.label FROM probe_t p LEFT JOIN dim_u d ON d.id = p.dk WHERE p.id < 0",
        );
        expect(rowsOf(emptyRes), `${mode} empty left`).toEqual([]);
      };

      await verifyAll("memory");
      await core.harness.path.compact();
      await verifyAll("stored");

      // Give-up fallback: >256 distinct probe keys exceed maxProbes and switch cleanly to full scan.
      await core.writeBatch(
        "insertBatch",
        "probe_t",
        Array.from({ length: 400 }, (_, i) => ({
          id: 100 + i,
          dk: i + 1,
          nk: (i % 200) + 1,
          tag: `bulk-${String(i)}`,
        })),
      );
      const bulkRes = await core.execute(
        "SELECT COUNT(*) AS c, SUM(d.val) AS s FROM probe_t p LEFT JOIN dim_u d ON d.id = p.dk WHERE p.id >= 100",
      );
      expect(rowsOf(bulkRes)).toEqual([{ c: 400, s: (400 * 401 * 10) / 2 }]);
    } finally {
      await core.close();
    }
    expect(core.harness.governor.usedBytes).toBe(0);
  }, 60_000);

  it("handles 6,000-row multi-batch probes with few distinct keys and a NULL first key per batch (memory and stored)", async () => {
    const core = await new StorageCore(4096).open();
    try {
      await core.execute("CREATE TABLE p (id INT PRIMARY KEY, k INT)");
      await core.execute("CREATE TABLE d (id INT PRIMARY KEY, k INT, v INT)");
      await core.execute("CREATE INDEX d_k ON d (k)");
      await core.execute(
        "INSERT INTO d SELECT g, g % 500, g * 3 FROM generate_series(0, 1999) x(g)",
      );
      // g % 1000 === 0 places a NULL as the first key of batch 0 (row 0) and later batches;
      // only ~11 distinct non-NULL keys exist across all 6,000 rows so the lookup stays active
      // across all 3 probe batches (rebuilding HashJoin between batches without doubling rows).
      await core.execute(
        "INSERT INTO p SELECT g, CASE WHEN g % 1000 = 0 THEN NULL ELSE (g % 7) + (g / 1500) END FROM generate_series(0, 5999) x(g)",
      );

      // Compute exact expected aggregates in JS (independent of engine execution).
      let expectedNonUniqueCount = 0;
      let expectedNonUniqueSum = 0;
      let expectedLeftMatched = 0;
      let expectedUniqueSum = 0;
      for (let g = 0; g < 6000; g++) {
        if (g % 1000 === 0) continue;
        const key = (g % 7) + Math.floor(g / 1500);
        // In d, ids with id % 500 === key are key, key+500, key+1000, key+1500 (4 matches each).
        expectedNonUniqueCount += 4;
        expectedNonUniqueSum += (key + (key + 500) + (key + 1000) + (key + 1500)) * 3;
        // Unique match on d.id === key exists for all non-NULL keys (0..9).
        expectedLeftMatched += 1;
        expectedUniqueSum += key * 3;
      }

      const verifyMultiBatch = async (mode: string) => {
        // Unique LEFT JOIN with cross-table residual exercises DirectJoinLookup across all 3
        // probe batches on both memory and stored tables (missing join.rebuild() doubles rows;
        // stopping on the leading NULL key drops matches).
        const djlMulti = rowsOf(
          await core.execute(
            "SELECT COUNT(*) AS total, COUNT(d.id) AS matched, SUM(d.v) AS s FROM p LEFT JOIN d ON d.id = p.k AND d.v >= p.id - 10000",
          ),
        );
        expect(djlMulti, `${mode} DirectJoinLookup 6,000-row multi-batch`).toEqual([
          { total: 6000, matched: expectedLeftMatched, s: expectedUniqueSum },
        ]);

        // Non-unique JOIN across 3 batches with leading NULLs.
        const nu = rowsOf(
          await core.execute(
            "SELECT COUNT(*) AS n, SUM(d.v) AS s FROM p LEFT JOIN d ON d.k = p.k WHERE d.id IS NOT NULL",
          ),
        );
        expect(nu, `${mode} non-unique 6,000-row multi-batch`).toEqual([
          { n: expectedNonUniqueCount, s: expectedNonUniqueSum },
        ]);

        const nuInner = rowsOf(
          await core.execute("SELECT COUNT(*) AS n, SUM(d.v) AS s FROM p JOIN d ON d.k = p.k"),
        );
        expect(nuInner, `${mode} non-unique inner 6,000-row multi-batch`).toEqual([
          { n: expectedNonUniqueCount, s: expectedNonUniqueSum },
        ]);

        // Unique LEFT JOIN exercises DirectUniqueJoin across 3 batches with leading NULLs.
        const uniq = rowsOf(
          await core.execute(
            "SELECT COUNT(*) AS total, COUNT(d.id) AS matched FROM p LEFT JOIN d ON d.id = p.k",
          ),
        );
        expect(uniq, `${mode} unique left 6,000-row multi-batch`).toEqual([
          { total: 6000, matched: expectedLeftMatched },
        ]);
      };

      await verifyMultiBatch("memory");
      await core.harness.path.recycleLog();
      await core.harness.path.quiesce();
      await verifyMultiBatch("stored");
    } finally {
      await core.close();
    }
    expect(core.harness.governor.usedBytes).toBe(0);
  }, 60_000);

  it("falls back cleanly without leaking or doubling rows on forced read refusals at every lookup read point", async () => {
    const core = await new StorageCore(4096).open();
    try {
      await core.execute("CREATE TABLE p (id INT PRIMARY KEY, k INT)");
      await core.execute("CREATE TABLE d (id INT PRIMARY KEY, k INT, label TEXT, v INT)");
      await core.execute("CREATE INDEX d_k ON d (k)");
      // Low-cardinality text column ensures dictionary encoding so loadDictionary runs on stored reads.
      await core.execute(
        "INSERT INTO d SELECT g, g % 500, 'tag-' || (g % 8)::text, g * 5 FROM generate_series(0, 1999) x(g)",
      );
      await core.execute(
        "INSERT INTO p SELECT g, CASE WHEN g % 7 = 0 THEN NULL ELSE (g % 5) + 1 END FROM generate_series(0, 29) x(g)",
      );
      await core.harness.path.recycleLog();
      await core.harness.path.quiesce();

      const snapD = core.harness.path.pin({ label: "inspect-d" });
      const dGroups = snapD.internalTable(2).tableView.groups;
      const dRootOffsets = new Set<number>();
      for (let g = 0; g < dGroups.count; g++) {
        const ref = dGroups.get(g).root;
        dRootOffsets.add(ref.extent.offset + ref.offset);
      }
      const dColIds = new Set(snapD.catalog.table(2)?.columns.map((c) => c.id) ?? []);
      snapD.release();

      let activeJoinGrant: unknown = null;
      const isJoinBudget = (budget: unknown): boolean =>
        activeJoinGrant !== null && budget === activeJoinGrant;

      const queries = [
        // Unique LEFT JOIN with cross-table residual -> exercises DirectJoinLookup on stored unique index.
        {
          name: "DirectJoinLookup",
          sql: "SELECT p.id, d.id AS did, d.label, d.v FROM p LEFT JOIN d ON d.id = p.k AND d.v >= p.id - 100 ORDER BY p.id, d.id",
        },
        // Unique LEFT JOIN without residual -> exercises DirectUniqueJoin on stored unique index.
        {
          name: "DirectUniqueJoin",
          sql: "SELECT p.id, d.id AS did, d.label, d.v FROM p LEFT JOIN d ON d.id = p.k ORDER BY p.id",
        },
      ] as const;

      for (const { name, sql } of queries) {
        const expected = rowsOf(await core.execute(sql));
        const points = [
          "runtime.table",
          "planProbe.next",
          "meta.groupRoot",
          "reads.open",
          "reader.load",
          "reader.loadDictionary",
        ] as const;

        // Each account that a read passes through refuses with its own error.
        const errors = [ReadDeniedError, PageBudgetError, ParseBudgetError] as const;
        for (const [point, Refusal] of points.flatMap((point) =>
          errors.map((error) => [point, error] as const),
        )) {
          activeJoinGrant = null;
          const origDjlOpen = Object.getOwnPropertyDescriptor(DirectJoinLookup.prototype, "open")
            ?.value as typeof DirectJoinLookup.prototype.open;
          vi.spyOn(DirectJoinLookup.prototype, "open").mockImplementation(function (
            this: DirectJoinLookup,
          ) {
            activeJoinGrant = this.context.grant;
            return origDjlOpen.call(this);
          });
          const origDujOpen = Object.getOwnPropertyDescriptor(DirectUniqueJoin.prototype, "open")
            ?.value as typeof DirectUniqueJoin.prototype.open;
          vi.spyOn(DirectUniqueJoin.prototype, "open").mockImplementation(function (
            this: DirectUniqueJoin,
          ) {
            activeJoinGrant = this.context.grant;
            return origDujOpen.call(this);
          });
          let refused = 0;
          const denyOnce = () => {
            if (refused === 0) {
              refused++;
              throw new Refusal(65536);
            }
          };

          if (point === "runtime.table") {
            const proto = QueryRuntime.prototype;
            const descriptor = Object.getOwnPropertyDescriptor(proto, "table");
            const impl = descriptor?.value as typeof proto.table;
            vi.spyOn(proto, "table").mockImplementation(function (
              this: QueryRuntime,
              tableId,
              budget,
            ) {
              if (tableId === 2 && isJoinBudget(budget)) denyOnce();
              return impl.call(this, tableId, budget);
            });
          } else if (point === "planProbe.next") {
            const origPin = core.harness.path.pin.bind(core.harness.path);
            vi.spyOn(core.harness.path, "pin").mockImplementation((opts) => {
              const snap = origPin(opts);
              const origIndex = snap.index.bind(snap);
              vi.spyOn(snap, "index").mockImplementation((tableId, indexId) => {
                const reader = origIndex(tableId, indexId);
                const origPlanProbe = reader.planProbe.bind(reader);
                vi.spyOn(reader, "planProbe").mockImplementation((key) => {
                  const plan = origPlanProbe(key);
                  return {
                    minimumBytes: plan.minimumBytes,
                    open: (openOpts) => {
                      const inner = plan.open(openOpts);
                      return {
                        next(out: Float64Array) {
                          if (isJoinBudget(openOpts.budget)) denyOnce();
                          return inner.next(out);
                        },
                        skip: (n: number) => inner.skip(n),
                        close: () => inner.close(),
                      };
                    },
                  };
                });
                return reader;
              });
              return snap;
            });
          } else if (point === "meta.groupRoot") {
            const proto = MetadataReader.prototype;
            const descriptor = Object.getOwnPropertyDescriptor(proto, "groupRoot");
            const impl = descriptor?.value as typeof proto.groupRoot;
            vi.spyOn(proto, "groupRoot").mockImplementation(function (
              this: MetadataReader,
              ref,
              budget,
            ) {
              if (dRootOffsets.has(ref.extent.offset + ref.offset) && isJoinBudget(budget))
                denyOnce();
              return impl.call(this, ref, budget);
            });
          } else if (point === "reads.open") {
            const origOpen = directChunkReads.open.bind(directChunkReads);
            vi.spyOn(directChunkReads, "open").mockImplementation((pages, chunk, opts) => {
              if (dColIds.has(chunk.columnId) && isJoinBudget(opts.budget)) denyOnce();
              return origOpen(pages, chunk, opts);
            });
          } else if (point === "reader.load") {
            const origOpen = directChunkReads.open.bind(directChunkReads);
            vi.spyOn(directChunkReads, "open").mockImplementation((pages, chunk, opts) => {
              const res = origOpen(pages, chunk, opts);
              if (!dColIds.has(chunk.columnId) || !isJoinBudget(opts.budget)) return res;
              const wrap = (r: Awaited<typeof res>) => {
                vi.spyOn(r, "isLoaded").mockReturnValue(false);
                const origLoad = r.load.bind(r);
                vi.spyOn(r, "load").mockImplementation((p) => {
                  denyOnce();
                  return origLoad(p);
                });
                return r;
              };
              return res instanceof Promise ? res.then(wrap) : wrap(res);
            });
          } else {
            const origOpen = directChunkReads.open.bind(directChunkReads);
            vi.spyOn(directChunkReads, "open").mockImplementation((pages, chunk, opts) => {
              const res = origOpen(pages, chunk, opts);
              if (!dColIds.has(chunk.columnId) || !isJoinBudget(opts.budget)) return res;
              const wrap = (r: Awaited<typeof res>) => {
                // Force dictionary branch to enter loadDictionary on the lookup reader.
                Object.defineProperty(r, "dictionary", { get: () => null, configurable: true });
                const origDict = r.loadDictionary.bind(r);
                vi.spyOn(r, "loadDictionary").mockImplementation(() => {
                  denyOnce();
                  return origDict();
                });
                return r;
              };
              return res instanceof Promise ? res.then(wrap) : wrap(res);
            });
          }

          const queryGovernor = new Governor(256 << 20);
          try {
            const actual = rowsOf(await core.execute(sql, [], undefined, queryGovernor));
            const where = `${name}, ${Refusal.name} at ${point}`;
            expect(refused, `${where} must trigger`).toBe(1);
            expect(actual, where).toEqual(expected);
          } finally {
            vi.restoreAllMocks();
          }
          expect(queryGovernor.usedBytes, `${name} leak check at ${point}`).toBe(0);
        }
      }
    } finally {
      await core.close();
    }
    expect(core.harness.governor.usedBytes).toBe(0);
  }, 60_000);
});
