/** OFFSET law: PostgreSQL supplies ordered results; snapshot copies freeze its single connection.
 * Minnow pins stay open across later commits, staging, rollback and publication.
 */
import { PGlite } from "@electric-sql/pglite";
import fc from "fast-check";
import { afterAll, expect, it, vi } from "vitest";
import { seedsFor } from "../../testing/seeds.js";
import { createReach, WRITE_RANGE_SKIP_REACH } from "../../testing/reach.js";
import type { Snapshot } from "../access/snapshot.js";
import { KeyBatch, encodeKeyBatch } from "../keys/key-encoding.js";
import { SnapshotReleasedError } from "../access/snapshot.js";
import { IndexCorruptionError } from "../access/key-index.js";
import {
  Harness,
  autocommit,
  batch,
  BIG,
  column,
  INT,
  ints,
  locators,
  rules,
  tableInput,
  TEXT,
  texts,
} from "./test-support.js";
import type { PhysicalType } from "../types.js";
import type { FlatVector, VectorData } from "../vector/vector.js";
import { need } from "./bytes.js";
import { Governor } from "../memory/governor.js";
import { RunRangeInput } from "./range-input.js";

const ALL = { lower: null, upper: null };
const FREE = { allocate: () => true, free: () => undefined };
const reach = createReach("visible index skip", WRITE_RANGE_SKIP_REACH);
let pg: PGlite | null = null;
afterAll(async () => {
  await pg?.close();
  reach.assertReached();
});

async function locate(
  view: Snapshot,
  table: number,
  ids: number[],
  type: PhysicalType = INT,
): Promise<number[]> {
  const keys = new KeyBatch(FREE);
  if (
    !encodeKeyBatch(
      "equality",
      [{ vector: ints(ids, type), direction: "asc", nulls: "first" }],
      { length: ids.length, selection: null },
      keys,
    ).done
  )
    throw new Error("A key batch was not encoded whole");
  const out = {
    probes: new Int32Array(ids.length),
    locators: new Float64Array(ids.length),
    count: 0,
  };
  try {
    await view.index(table, view.catalog.table(table)?.primaryKey ?? 0).probe(keys, out);
    expect(out.count).toBe(ids.length);
    return Array.from(out.locators.subarray(0, out.count));
  } finally {
    keys.close();
  }
}

async function check(
  view: Snapshot,
  table: number,
  source: string,
  offset: number,
  type: PhysicalType = INT,
): Promise<void> {
  for (const direction of ["asc", "desc"] as const) {
    reach.reach(direction);
    if (direction === "desc" && offset >= 546) reach.reach("descending multiple pages");
    const result = await need(pg).query<{ id: number }>(
      `SELECT id FROM ${source} ORDER BY id ${direction} OFFSET $1`,
      [offset],
    );
    const total = need(
      (await need(pg).query<{ n: number }>(`SELECT count(*)::int AS n FROM ${source}`)).rows[0],
    ).n;
    const expected = await locate(
      view,
      table,
      result.rows.map((r) => r.id),
      type,
    );
    const index = view.index(table, view.catalog.table(table)?.primaryKey ?? 0);
    if (index.planRange === undefined) throw new Error("admitted range capability missing");
    const plan = index.planRange(ALL, direction);
    const governor = new Governor(plan.minimumBytes + 1024 * 1024);
    const grant = await governor.admit({
      label: "admitted OFFSET",
      minimumBytes: plan.minimumBytes,
      spillable: false,
    });
    const cursor = plan.open({ budget: grant, signal: new AbortController().signal });
    try {
      expect(await cursor.skip(0)).toBe(0);
      const first = Math.floor(offset / 2);
      expect(await cursor.skip(first)).toBe(Math.min(total, first));
      expect(await cursor.skip(offset - first)).toBe(
        Math.min(Math.max(0, total - first), offset - first),
      );
      const actual: number[] = [],
        out = new Float64Array(3);
      for (;;) {
        const n = await cursor.next(out);
        if (n === 0) break;
        actual.push(...out.subarray(0, n));
      }
      expect(actual).toEqual(expected);
      expect(await cursor.skip(1)).toBe(0);
      reach.reach("repeated skip");
      reach.reach("end");
      if (offset === 0) reach.reach("zero");
      if (offset > total) reach.reach("past end");
    } finally {
      cursor.close();
      expect(grant.allocated).toBe(0);
      expect(grant.held).toBe(plan.minimumBytes);
      grant.close();
      expect(governor.usedBytes).toBe(0);
    }
  }
}

for (const seed of seedsFor("next-write-range-skip", [0xb701, 0xb702]))
  it(`agrees with PostgreSQL OFFSET across concurrent pins and pending staging (seed ${String(seed)})`, async () => {
    pg ??= await PGlite.create();
    await fc.assert(
      fc.asyncProperty(
        fc.uniqueArray(fc.integer({ min: -100, max: 100 }), { minLength: 16, maxLength: 40 }),
        fc.array(
          fc.record({
            kind: fc.constantFrom("insert", "delete", "update"),
            key: fc.integer({ min: 0, max: 100 }),
          }),
          { minLength: 5, maxLength: 12 },
        ),
        fc.integer({ min: 0, max: 60 }),
        fc.boolean(),
        fc.boolean(),
        async (values, actions, offset, stored, wide) => {
          reach.beginHistory();
          const key = wide ? BIG : INT;
          reach.reach(wide ? "int64 key" : "int32 key");
          await need(pg).exec(
            "DROP TABLE IF EXISTS t, old, pending; CREATE TABLE t(id int PRIMARY KEY)",
          );
          await need(pg).query("INSERT INTO t SELECT unnest($1::int[])", [values]);
          const h = new Harness("strict", "memory", 4),
            p = await h.open();
          let table = 0;
          try {
            await autocommit(p, async (s) => {
              table =
                (
                  await s.changeCatalog({
                    kind: "createTable",
                    table: tableInput("t", [column("id", key, false)]),
                  })
                ).id ?? 0;
            });
            await autocommit(p, (s) => s.table(table).insert(batch(ints(values, key)), null));
            if (stored) {
              await p.recycleLog();
              await p.quiesce();
              reach.reach("stored");
            } else reach.reach("memtable");
            const old = p.pin();
            await need(pg).exec("CREATE TEMP TABLE old AS SELECT * FROM t");
            try {
              // Every history exercises delete and key-changing update, plus randomized operations.
              for (const [step, a] of [
                { kind: "delete", key: 0 },
                { kind: "update", key: 1 },
                ...actions,
              ].entries()) {
                const ids = (
                  await need(pg).query<{ id: number }>("SELECT id FROM t ORDER BY id")
                ).rows.map((r) => r.id);
                const chosen = need(ids[a.key % ids.length]),
                  added = 1000 + step;
                const pin = p.pin();
                try {
                  if (a.kind === "insert" || ids.length === 0) {
                    await autocommit(p, (s) =>
                      s.table(table).insert(batch(ints([added], key)), null),
                    );
                    await need(pg).query("INSERT INTO t VALUES ($1)", [added]);
                    reach.reach("insert");
                  } else if (a.kind === "delete") {
                    const at = await locate(pin, table, [chosen], key);
                    await autocommit(p, (s) =>
                      s.table(table).delete(batch(locators(at, table)), null),
                    );
                    await need(pg).query("DELETE FROM t WHERE id=$1", [chosen]);
                    reach.reach("delete");
                  } else {
                    const at = await locate(pin, table, [chosen], key);
                    await autocommit(p, (s) =>
                      s
                        .table(table, {
                          assigned: [need(need(p.catalog.table(table)).columns[0]).id],
                        })
                        .update(batch(locators(at, table), ints([added], key)), null),
                    );
                    await need(pg).query("UPDATE t SET id=$1 WHERE id=$2", [added, chosen]);
                    reach.reach("update");
                  }
                } finally {
                  pin.release();
                }
              }
              if (stored) {
                await p.recycleLog();
                await p.quiesce();
              }
              const current = p.pin(),
                tx = await p.begin();
              await need(pg).exec("CREATE TEMP TABLE pending AS SELECT * FROM t");
              try {
                for (let from = 0; from < 20; from += 4) {
                  const s = tx.statement({ rules }),
                    ids = Array.from({ length: 4 }, (_, k) => -200 + from + k);
                  await s.table(table).insert(batch(ints(ids, key)), null);
                  await s.end();
                  await need(pg).query("INSERT INTO pending SELECT unnest($1::int[])", [ids]);
                }
                expect(p.maintenance.stages).toBeGreaterThan(0);
                const outsider = p.pin();
                try {
                  expect(
                    outsider
                      .internalTable(table)
                      .tableView.memtables.some(
                        (m) => m.staged !== null && m.visibleRowIdEnd(outsider.bound) !== Infinity,
                      ),
                  ).toBe(true);
                  for (const n of [0, offset, 100]) await check(outsider, table, "t", n, key);
                  reach.reach("other staged rows");
                } finally {
                  outsider.release();
                }
                reach.reach("old pin");
                const own = tx.statement({ rules });
                try {
                  await check(own.view, table, "pending", offset, key);
                  reach.reach("own earlier statement");
                } finally {
                  await own.end();
                }
                for (const [view, source] of [
                  [old, "old"],
                  [current, "t"],
                ] as const) {
                  for (const n of [0, offset, 100]) await check(view, table, source, n, key);
                }
                const late = p.pin();
                try {
                  if (offset % 2 === 0) {
                    await (
                      await tx.commit(null)
                    ).durable;
                    await p.quiesce();
                    reach.reach("pending commit while pinned");
                  } else {
                    tx.rollback();
                    reach.reach("rollback");
                  }
                  await check(late, table, "t", offset, key);
                  const after = p.pin();
                  try {
                    await check(after, table, offset % 2 === 0 ? "pending" : "t", offset, key);
                  } finally {
                    after.release();
                  }
                  await check(current, table, "t", offset, key);
                } finally {
                  late.release();
                }
              } finally {
                tx.rollback();
                current.release();
              }
            } finally {
              old.release();
            }
          } finally {
            await h.close();
          }
          expect(h.governor.usedBytes).toBe(0);
        },
      ),
      { seed, numRuns: 12 },
    );
  }, 120_000);

it("skips fixed-width primary keys by directory lengths without reading skipped blocks", async () => {
  const rows = 4000;
  // Reverse insertion: the run's order comes from the keys, not the insertion order.
  const ids = Array.from({ length: rows }, (_, i) => rows - 1 - i);
  const flat = (type: PhysicalType, data: VectorData): FlatVector => ({
    form: "flat",
    type,
    length: rows,
    validity: null,
    data,
  });
  const int64 = (values: number[]) =>
    ({ layout: "int64", values: { repr: "safe", values: Float64Array.from(values) } }) as const;
  const shapes = [
    { name: "int32" as const, fixed: true, columns: [column("id", INT, false)], data: [ints(ids)] },
    {
      name: "int64" as const,
      fixed: true,
      columns: [column("id", BIG, false)],
      data: [ints(ids, BIG)],
    },
    {
      name: "composite" as const,
      fixed: true,
      columns: [column("a", INT, false), column("b", BIG, false)],
      primaryKey: [0, 1],
      data: [ints(ids.map((i) => i % 3)), ints(ids, BIG)],
    },
    {
      // Every fixed-width kind, wide enough (137 key bytes) for a two-byte key length.
      name: "every fixed kind" as const,
      fixed: true,
      columns: [
        column("b", { kind: "bool" }, false),
        column("d", { kind: "date" }, false),
        column("tm", { kind: "time" }, false),
        column("ts", { kind: "timestamp", zoned: true }, false),
        column("f8", { kind: "float64" }, false),
        column("f4", { kind: "float32" }, false),
        column("u1", { kind: "uuid" }, false),
        column("u2", { kind: "uuid" }, false),
        column("u3", { kind: "uuid" }, false),
        column("u4", { kind: "uuid" }, false),
        column("iv", { kind: "interval" }, false),
        column("id", BIG, false),
      ],
      primaryKey: [0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11],
      data: [
        flat({ kind: "bool" }, { layout: "bool", values: Uint8Array.from(ids, (i) => i % 2) }),
        ints(
          ids.map((i) => (i % 5) - 2),
          { kind: "date" },
        ),
        flat({ kind: "time" }, int64(ids.map((i) => (i % 3) * 1e6))),
        flat({ kind: "timestamp", zoned: true }, int64(ids.map((i) => -(i % 4) * 1e9))),
        flat(
          { kind: "float64" },
          { layout: "f64", values: Float64Array.from(ids, (i) => (i % 7) - 3.5) },
        ),
        flat({ kind: "float32" }, { layout: "f32", values: Float32Array.from(ids, (i) => i % 2) }),
        ...[0, 1, 2, 3].map((u) =>
          flat(
            { kind: "uuid" },
            {
              layout: "fixed16",
              bytes: Uint8Array.from({ length: ids.length * 16 }, (_, k) => (k * (u + 3)) & 0xff),
            },
          ),
        ),
        flat(
          { kind: "interval" },
          {
            layout: "interval",
            months: Int32Array.from(ids, (i) => i % 2),
            days: Int32Array.from(ids, (i) => -(i % 3)),
            micros: int64(ids.map((i) => i % 5)).values,
          },
        ),
        ints(ids, BIG),
      ],
    },
    {
      name: "text" as const,
      fixed: false,
      columns: [column("id", TEXT, false)],
      data: [texts(ids.map((i) => String(i).padStart(5, "0")))],
    },
  ];
  for (const shape of shapes) {
    reach.beginHistory();
    const h = new Harness("strict", "memory"),
      p = await h.open();
    let t = 0;
    try {
      await autocommit(p, async (s) => {
        t =
          (
            await s.changeCatalog({
              kind: "createTable",
              table: tableInput("t", shape.columns, {
                ...(shape.primaryKey ? { primaryKey: shape.primaryKey } : {}),
              }),
            })
          ).id ?? 0;
      });
      await autocommit(p, (s) => s.table(t).insert(batch(...shape.data), null));
      await p.recycleLog();
      await p.quiesce();
      const pin = p.pin();
      const index = pin.index(t, need(need(p.catalog.table(t)).primaryKey));
      const runs =
        pin.internalTable(t).tableView.runs.get(need(need(p.catalog.table(t)).primaryKey)) ?? [];
      expect(runs.length).toBe(1);
      const entries = need(runs[0]).entries;
      // Distinct run data blocks among the space requests (directories lie past their offset).
      const dataBlocks = (refs: ReadonlyArray<{ extent: unknown; offset: number }>) =>
        new Set(
          refs
            .filter((r) => r.extent === entries.extent && r.offset < entries.offset)
            .map((r) => r.offset),
        ).size;
      try {
        for (const direction of ["asc", "desc"] as const) {
          // The oracle is the ordinary visibility merge, which never skips.
          const all: number[] = [],
            out = new Float64Array(97);
          const full = index.range(ALL, direction);
          for (let n; (n = await full.next(out)) > 0;) all.push(...out.subarray(0, n));
          full.close();
          expect(all.length).toBe(rows);
          for (const offsets of [
            [1],
            [214],
            [215],
            [216],
            [2150],
            [3999],
            [4000],
            [4001],
            [107, 2043],
            [215, 215],
            [0, 3998, 1],
          ]) {
            const pages = vi.spyOn(RunRangeInput.prototype, "skipPages");
            const peek = vi.spyOn(h.space, "peek"),
              read = vi.spyOn(h.space, "read");
            const cursor = index.range(ALL, direction);
            try {
              let at = 0;
              for (const n of offsets) {
                peek.mockClear();
                read.mockClear();
                expect(await cursor.skip(n)).toBe(Math.min(n, rows - at));
                at = Math.min(rows, at + n);
                // A directory skip loads at most the data block it lands in.
                if (shape.fixed)
                  expect(
                    dataBlocks([
                      ...peek.mock.calls.map((c) => c[0]),
                      ...read.mock.calls.flatMap((c) => c[0]),
                    ]),
                    `${shape.name} ${direction} ${String(offsets)}`,
                  ).toBeLessThanOrEqual(1);
              }
              // Variable-width keys cannot be counted from lengths: they resolve entry by entry.
              if (!shape.fixed) expect(pages).not.toHaveBeenCalled();
              const rest: number[] = [];
              for (let n; (n = await cursor.next(out)) > 0;) rest.push(...out.subarray(0, n));
              expect(rest).toEqual(all.slice(at));
              reach.reach(`fixed-width ${shape.name}`);
            } finally {
              cursor.close();
              pages.mockRestore();
              peek.mockRestore();
              read.mockRestore();
            }
          }
        }
      } finally {
        pin.release();
      }
    } finally {
      await h.close();
    }
    expect(h.governor.usedBytes).toBe(0);
  }
});

for (const seed of seedsFor("next-write-range-skip-read-own", [0xb704]))
  it(`reports an unchecked duplicate key on a current-write-prefix view (seed ${String(seed)})`, async () => {
    // Statement.end checks uniqueness, so readOwn() can see a staged run with two live rows
    // for one key. The unique-index contract is to raise on the second, never to skip it.
    await fc.assert(
      fc.asyncProperty(
        fc.integer({ min: 0, max: 998 }),
        fc.integer({ min: 0, max: 1100 }),
        fc.constantFrom("asc" as const, "desc" as const),
        fc.boolean(),
        async (dup, offset, direction, secondary) => {
          reach.beginHistory();
          const h = new Harness("strict", "memory", 1000),
            p = await h.open();
          let t = 0;
          try {
            await autocommit(p, async (s) => {
              t =
                (
                  await s.changeCatalog({
                    kind: "createTable",
                    table: tableInput("t", [column("id", BIG, false), column("u", BIG, false)], {
                      unique: [{ name: "t_u", columns: [1] }],
                    }),
                  })
                ).id ?? 0;
            });
            // Key dup + 1 is replaced by dup, in the primary key or in the unique column.
            const keys = Array.from({ length: 1000 }, (_, i) => (i === dup + 1 ? dup : i));
            const ids = secondary ? keys.map((_, i) => i) : keys;
            const tx = await p.begin();
            try {
              const s = tx.statement({ rules });
              await s.table(t).insert(batch(ints(ids, BIG), ints(keys, BIG)), null);
              // Two more admissions stage the frozen first memtable.
              for (const k of [2000, 2001])
                await s.table(t).insert(batch(ints([k], BIG), ints([k], BIG)), null);
              const view = s.readOwn();
              expect(view.internalTable(t).tableView.memtables.some((m) => m.staged !== null)).toBe(
                true,
              );
              const def = need(p.catalog.table(t));
              const indexId = secondary
                ? need(def.indexes.find((i) => i.unique && i.id !== def.primaryKey)).id
                : need(def.primaryKey);
              // The ordinary merge raises on reaching the second copy: its position in order.
              const second = direction === "asc" ? dup + 1 : 1001 - dup;
              const cursor = view.index(t, indexId).range(ALL, direction);
              let delivered = 0,
                error: unknown = null;
              try {
                const first = Math.floor(offset / 2);
                await cursor.skip(first);
                await cursor.skip(offset - first);
                const out = new Float64Array(1);
                while ((await cursor.next(out)) > 0) delivered++;
              } catch (e) {
                error = e;
              } finally {
                cursor.close();
              }
              expect(error).toBeInstanceOf(IndexCorruptionError);
              expect(delivered).toBe(Math.max(0, second - offset));
              reach.reach(
                secondary ? "read own duplicate secondary" : "read own duplicate primary",
              );
              reach.reach(
                offset > second
                  ? "read own duplicate skipped over"
                  : "read own duplicate reached by next",
              );
            } finally {
              tx.rollback();
            }
          } finally {
            await h.close();
          }
          expect(h.governor.usedBytes).toBe(0);
        },
      ),
      {
        seed,
        numRuns: 16,
        examples: [
          [300, 301, "asc", false],
          [300, 701, "desc", false],
          [300, 301, "asc", true],
        ],
      },
    );
  }, 120_000);

it("counts a partly visible staged run entry by entry", async () => {
  // Rolling back to a savepoint truncates a staged memtable's marks but not its stored run, so
  // the run stays pure but bounded: lengths would count the rolled-back rows too.
  reach.beginHistory();
  const h = new Harness("strict", "memory", 1000),
    p = await h.open();
  let t = 0;
  try {
    await autocommit(p, async (s) => {
      t =
        (
          await s.changeCatalog({
            kind: "createTable",
            table: tableInput("t", [column("id", BIG, false)]),
          })
        ).id ?? 0;
    });
    const tx = await p.begin();
    try {
      const insert = async (from: number, length: number) => {
        const s = tx.statement({ rules });
        const ids = Array.from({ length }, (_, i) => from + i);
        await s.table(t).insert(batch(ints(ids, BIG)), null);
        await s.end();
      };
      await insert(0, 600);
      const point = tx.savepoint();
      // The first memtable freezes at 1,000 rows; the next admission stages it.
      await insert(600, 600);
      await insert(1200, 1);
      tx.rollbackTo(point);
      const reader = tx.statement({ rules });
      try {
        const view = reader.view;
        expect(
          view
            .internalTable(t)
            .tableView.memtables.some(
              (m) => m.staged !== null && m.visibleRowIdEnd(view.bound) !== Infinity,
            ),
        ).toBe(true);
        const index = view.index(t, need(need(p.catalog.table(t)).primaryKey));
        for (const direction of ["asc", "desc"] as const)
          for (const offsets of [[700], [100, 600], [599, 1], [0, 2000]]) {
            const cursor = index.range(ALL, direction);
            try {
              let at = 0;
              for (const n of offsets) {
                expect(await cursor.skip(n)).toBe(Math.min(n, 600 - at));
                at = Math.min(600, at + n);
              }
              const out = new Float64Array(700);
              const n = await cursor.next(out);
              expect(n).toBe(600 - at);
              const expected = await locate(
                view,
                t,
                Array.from({ length: 600 - at }, (_, i) =>
                  direction === "asc" ? at + i : 599 - at - i,
                ),
                BIG,
              );
              expect(Array.from(out.subarray(0, n))).toEqual(expected);
            } finally {
              cursor.close();
            }
          }
        reach.reach("bounded staged run");
      } finally {
        await reader.end();
      }
    } finally {
      tx.rollback();
    }
  } finally {
    await h.close();
  }
  expect(h.governor.usedBytes).toBe(0);
});

it("drains disjoint stored blocks, mixes next/skip, and refuses bad counts", async () => {
  const h = new Harness("strict", "memory"),
    p = await h.open();
  let t = 0;
  try {
    await autocommit(p, async (s) => {
      t =
        (
          await s.changeCatalog({
            kind: "createTable",
            table: tableInput("t", [column("id", INT, false)]),
          })
        ).id ?? 0;
    });
    await autocommit(p, (s) =>
      s.table(t).insert(batch(ints(Array.from({ length: 4000 }, (_, i) => i))), null),
    );
    await p.recycleLog();
    await p.quiesce();
    const pin = p.pin(),
      cursor = pin.index(t, need(need(p.catalog.table(t)).primaryKey)).range(ALL, "asc");
    const spy = vi.spyOn(RunRangeInput.prototype, "skipBlock");
    try {
      for (const n of [-1, 0.5, NaN, Infinity, 2 ** 53])
        expect(() => cursor.skip(n)).toThrow(RangeError);
      const out = new Float64Array(2);
      expect(await cursor.next(out)).toBe(2);
      expect(await cursor.skip(3995)).toBe(3995);
      expect(spy).toHaveBeenCalled();
      reach.reach("disjoint blocks");
      expect(await cursor.next(out)).toBe(2);
      expect(Array.from(out)).toEqual(await locate(pin, t, [3997, 3998]));
      expect(await cursor.skip(4)).toBe(1);
      expect(await cursor.next(out)).toBe(0);
      for (const direction of ["asc", "desc"] as const) {
        const seek = pin.index(t, need(need(p.catalog.table(t)).primaryKey)).range(ALL, direction);
        const pages = vi.spyOn(RunRangeInput.prototype, "skipPages");
        try {
          expect(await seek.skip(3995)).toBe(3995);
          expect(pages).toHaveBeenCalled();
          reach.reach("fixed page counts");
          expect(await seek.next(out)).toBe(2);
          expect(Array.from(out)).toEqual(
            await locate(pin, t, direction === "asc" ? [3995, 3996] : [4, 3]),
          );
        } finally {
          seek.close();
          pages.mockRestore();
        }
      }
      const whole = pin.index(t, need(need(p.catalog.table(t)).primaryKey)).range(ALL, "asc");
      const advance = vi.spyOn(RunRangeInput.prototype, "advance");
      try {
        expect(await whole.skip(4000)).toBe(4000);
        expect(advance).not.toHaveBeenCalled();
        reach.reach("whole run count");
      } finally {
        whole.close();
        advance.mockRestore();
      }
      pin.release();
      expect(() => cursor.skip(1)).toThrow(SnapshotReleasedError);
    } finally {
      spy.mockRestore();
      cursor.close();
      pin.release();
    }
  } finally {
    await h.close();
  }
  expect(h.governor.usedBytes).toBe(0);
});

for (const seed of seedsFor("next-write-range-skip-pages", [0xb703]))
  it(`uses fixed page counts across generated boundaries (seed ${String(seed)})`, async () => {
    pg ??= await PGlite.create();
    await fc.assert(
      fc.asyncProperty(
        fc.integer({ min: 300, max: 2000 }),
        fc.integer({ min: 0, max: 100000 }),
        fc.boolean(),
        fc.boolean(),
        async (count, choice, reverse, wide) => {
          reach.beginHistory();
          const key = wide ? BIG : INT;
          if (wide) reach.reach("fixed page counts int64");
          const ids = Array.from({ length: count }, (_, i) => i - 1000);
          if (reverse) {
            ids.reverse();
            reach.reach("reverse insertion");
          }
          await need(pg).exec("DROP TABLE IF EXISTS fixed; CREATE TABLE fixed(id int PRIMARY KEY)");
          await need(pg).query("INSERT INTO fixed SELECT unnest($1::int[])", [ids]);
          const h = new Harness("strict", "memory"),
            p = await h.open();
          let table = 0;
          try {
            await autocommit(p, async (s) => {
              table =
                (
                  await s.changeCatalog({
                    kind: "createTable",
                    table: tableInput("t", [column("id", key, false)]),
                  })
                ).id ?? 0;
            });
            await autocommit(p, (s) => s.table(table).insert(batch(ints(ids, key)), null));
            await p.recycleLog();
            await p.quiesce();
            const view = p.pin();
            try {
              await check(view, table, "fixed", choice % (count + 20), key);
            } finally {
              view.release();
            }
            reach.reach("fixed page counts generated");
          } finally {
            await h.close();
          }
          expect(h.governor.usedBytes).toBe(0);
        },
      ),
      {
        seed,
        numRuns: 12,
        examples: [
          [1089, 6091, false, false],
          [1089, 6091, false, true],
        ],
      },
    );
  }, 120_000);
