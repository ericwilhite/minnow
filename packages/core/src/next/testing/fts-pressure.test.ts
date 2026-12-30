/** Actual SQL scan fallback under all-credit competition, verified against the FTS spec model. */
import { expect, it } from "vitest";
import { seedsFor, mulberry32 } from "../../testing/seeds.js";
import { createReach, FTS_SQL_PRESSURE_REACH } from "../../testing/reach.js";
import { Governor, type Grant } from "../memory/governor.js";
import { StorageCore } from "./storage-core.js";
import { oracleRows } from "./differential-adapter.js";
import { evalFtsBm25, evalFtsMatch } from "./fts-model.test-support.js";

for (const seed of seedsFor("next-fts-sql-pressure", [0xb7fb, 0xb7fc]))
  it(`executes and spills with no ordinary credit left (${String(seed)})`, async () => {
    const core = await new StorageCore(32).open();
    const governor = new Governor(128 << 20),
      native = governor.admitGroup.bind(governor),
      random = mulberry32(seed);
    const reach = createReach(`FTS SQL pressure ${String(seed)}`, FTS_SQL_PRESSURE_REACH);
    reach.beginHistory();
    let blocker: Grant | undefined,
      occupied = 0;
    const controlled = new Proxy(governor, {
      get(target, key) {
        if (key === "tryAdmit")
          return (options: Parameters<Governor["tryAdmit"]>[0]) =>
            options.label.endsWith("/fixed-buffers") ? null : target.tryAdmit(options);
        if (key === "admitGroup")
          return async (options: Parameters<Governor["admitGroup"]>[0]) => {
            if (options.label.endsWith("/fixed-buffers")) {
              blocker?.close();
              blocker = undefined;
            }
            const grants = await native(options);
            if (options.label.endsWith("/fixed-buffers")) {
              const bytes = governor.capBytes - governor.usedBytes;
              [blocker] = await native({
                label: "competitor",
                includesProgress: true,
                grants: [{ label: "competitor", minimumBytes: bytes, spillable: true }],
              });
              if (!blocker?.allocate(bytes)) throw Error("competitor");
              occupied++;
            }
            return grants;
          };
        const value: unknown = Reflect.get(target, key, target);
        return typeof value === "function"
          ? (value as (...args: unknown[]) => unknown).bind(target)
          : value;
      },
    });
    try {
      const ddl = "CREATE TABLE docs(id INTEGER PRIMARY KEY,a TEXT,b TEXT)";
      await core.execute(ddl);
      const rows = Array.from({ length: 2400 }, (_, id) => ({
        id,
        a: id % 17 === 0 ? null : (random() < 0.5 ? "alpha " : "alpine ") + "x".repeat(4096),
        b: id % 9 === 0 ? "alpha beta" : null,
      }));
      await core.writeBatch("insertBatch", "docs", rows);
      await core.harness.path.recycleLog();
      await core.harness.path.quiesce();
      const prepare = core.executor.prepare.bind(core.executor);
      core.executor.prepare = (plan) => {
        const prepared = prepare(plan);
        return {
          ...prepared,
          execute: (request) =>
            prepared.execute({
              ...request,
              governor: controlled,
              signal: AbortSignal.any([
                ...(request.signal ? [request.signal] : []),
                AbortSignal.timeout(45000),
              ]),
            }),
        };
      };
      const sql =
        "SELECT id,BM25(a,a,b) AGAINST 'al* alpha' s FROM docs WHERE id%4=0 AND MATCH(a,b) AGAINST 'al*' ORDER BY s DESC NULLS LAST,id LIMIT 25";
      const allScores = evalFtsBm25(
        rows.map((r) => [r.a, r.a, r.b]),
        "al* alpha",
      );
      const expectedRows = rows
        .map((r, i) => ({ id: r.id, s: allScores[i] ?? null, row: r }))
        .filter(
          (entry) => entry.id % 4 === 0 && evalFtsMatch([entry.row.a, entry.row.b], "al*") === true,
        )
        .sort((x, y) => {
          if (x.s === null) return y.s === null ? x.id - y.id : 1;
          if (y.s === null) return -1;
          return y.s - x.s || x.id - y.id;
        })
        .slice(0, 25)
        .map(({ id, s }) => ({ id, s }));
      const actual = await core.execute(sql);
      if (!("batches" in actual)) throw Error("query");
      expect(oracleRows(actual)).toEqual(expectedRows);
      reach.reach("shipped exact");
      expect(occupied).toBeGreaterThan(0);
      reach.reach("all credit occupied");
      expect(
        Math.max(
          ...(core.lastProfile?.operators
            .filter((operator) => operator.op === "fts")
            .map((operator) => operator.spilledBytes) ?? [0]),
        ),
      ).toBeGreaterThan(0);
      reach.reach("native SQL spill");
      // A MATCH wrapper must preserve the ordinary projection's pressure fallback.
      // The tokenized document is small; only its reachable TEXT result is wide.
      const payload = seed & 1 ? "x".repeat(710000) : "汉".repeat(230000);
      // id=0 has b="alpha beta" (MATCH=true -> payload), id=1 has b=null (MATCH=null -> 'k').
      const expectedProjectionRows = [{ k: payload }, { k: "k" }];
      for (const expression of [
        "CASE WHEN MATCH(b) AGAINST 'alpha' THEN $1::text ELSE 'k'::text END",
        "coalesce(CASE WHEN MATCH(b) AGAINST 'alpha' THEN nullif($1::text,'absent'::text) END,'k'::text)",
      ]) {
        const projection = `SELECT ${expression} k FROM docs WHERE id<2 ORDER BY id`;
        // An unrelated previous execution's pinned holder must leave before the
        // next execution admits its owned bindings; re-pin after atomic preflight.
        blocker?.close();
        blocker = undefined;
        const projected = await core.execute(projection, [payload]);
        if (!("batches" in projected)) throw Error("projection query");
        expect(oracleRows(projected)).toEqual(expectedProjectionRows);
      }
      reach.reach("wide FTS projection");
    } finally {
      blocker?.close();
      await core.close();
    }
    expect(governor.usedBytes).toBe(0);
    expect(core.spill.bytesInUse).toBe(0);
    reach.reach("drained");
    reach.assertReached();
  }, 60000);
