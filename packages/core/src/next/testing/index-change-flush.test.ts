/**
 * Index changes that commit while a flush of older rows is still writing.
 *
 * Law: an idle writer keeps no unflushed rows once it is asked for its memory. next/README.md
 * ("Holder priority") counts memtable rows as credit the idle spill returns, never as a
 * lifetime holding, and every waiting request's bound relies on it: rows that no flush can ever
 * publish are memory nobody returns, so a request waits for them forever. The rows and the
 * indexes must also stay right: every read and `checkIntegrity()` agree with the shadow rows,
 * before and after a reopen.
 *
 * Found by the mixed load beside `REINDEX` (2026-12-23): an UPDATE's memtable was being flushed
 * when a REINDEX dropped the stored index and created its replacement in one commit. The flush was
 * abandoned, and from then on the shortest prefix was refused for good: the root it would make
 * claimed the LSN before that commit, whose catalog names the dropped index. Only that prefix was
 * ever tried, so the table never flushed again and its memtables grew with every later change.
 */
import { afterAll, describe, expect, it, vi } from "vitest";
import { createReach, INDEX_CHANGE_FLUSH_REACH } from "../../testing/reach.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import { publicOwner } from "./public-owner.test.fixture.js";
import type { StorageCore } from "./storage-core.js";

vi.setConfig({ testTimeout: 60_000 });

const SUITE = "index change beside a flush";
const reach = createReach(SUITE, INDEX_CHANGE_FLUSH_REACH);
const TABLES = ["t", "u"] as const;
type Name = (typeof TABLES)[number];
/** The shadow rows of a table, and its indexes on `k` by name. */
interface Shadow {
  readonly rows: Map<number, { k: string | null; n: number }>;
  readonly indexes: Set<string>;
}

/** An owner whose next flush can be held after its groups are written, before it publishes. */
async function gated(core?: StorageCore) {
  let arm: (() => Promise<void>) | null = null;
  const owner = await publicOwner({
    memtableRows: 64,
    tuning: {
      beforeFlushPublish: async () => {
        const held = arm;
        arm = null;
        await held?.();
      },
    },
    ...(core === undefined ? {} : { core }),
  });
  const db = new MinnowDatabaseClient(owner.client, {
    ready: Promise.resolve(),
    status: () => "ready",
    subscribeStatus: () => () => undefined,
    close: () => owner.close(),
  });
  const path = owner.core.harness.path;
  return {
    owner,
    db,
    path,
    /** Runs `during` while the flush of what is in memory now waits to publish. */
    besideFlush: async (during: () => Promise<void>): Promise<boolean> => {
      const gate: { open: (() => void) | null } = { open: null };
      const reached = new Promise<void>((resolve) => {
        arm = () =>
          new Promise<void>((open) => {
            gate.open = open;
            resolve();
          });
      });
      const spill = path.reclaimIdleForRetry();
      await Promise.race([reached, spill]);
      arm = null;
      const held = gate.open !== null;
      try {
        await during();
      } finally {
        gate.open?.();
      }
      await spill;
      return held;
    },
  };
}

/** The idle writer's reclaim, as a waiting request asks for it: nothing stays unflushed. */
async function expectFlushed(path: Awaited<ReturnType<typeof gated>>["path"], when: string) {
  for (let round = 0; round < 4 && (await path.reclaimIdleForRetry()); round++);
  const { frozenMemtables } = path.stats();
  expect(
    { frozenMemtables, pendingIndexBuilds: path.pendingIndexBuilds },
    `${when}: an idle writer keeps no rows or index builds that only a flush returns`,
  ).toEqual({ frozenMemtables: 0, pendingIndexBuilds: 0 });
}

async function expectRows(db: MinnowDatabaseClient, shadow: Record<Name, Shadow>, when: string) {
  for (const name of TABLES) {
    const { rows } = shadow[name];
    const all = await db.query(`SELECT id, k, n FROM ${name} ORDER BY id`);
    expect(all.rows(), `${when}: ${name}`).toEqual(
      [...rows].sort(([a], [b]) => a - b).map(([id, row]) => ({ id, ...row })),
    );
    // Read by the indexed column: the replaced index answers from its own entries.
    for (const key of new Set([...rows.values()].map((row) => row.k).slice(0, 4))) {
      if (key === null) continue;
      const found = await db.query(`SELECT id FROM ${name} WHERE k = $1 ORDER BY id`, [key]);
      expect(found.rows(), `${when}: ${name} by k = ${key}`).toEqual(
        [...rows]
          .filter(([, row]) => row.k === key)
          .map(([id]) => ({ id }))
          .sort((a, b) => a.id - b.id),
      );
    }
  }
  expect(await db.checkIntegrity(), when).toMatchObject({ ok: true });
}

describe("index changes beside a flush", () => {
  it("flushes older rows after a REINDEX that committed while they were being flushed", async () => {
    const { db, path, besideFlush, owner } = await gated();
    try {
      await db.execute("CREATE TABLE t (id INT PRIMARY KEY, k TEXT, n INT)");
      await db.execute("INSERT INTO t SELECT g, 'k' || g, g FROM generate_series(1, 20) s(g)");
      await db.execute("CREATE INDEX t_k ON t (k)");
      await expectFlushed(path, "set up");
      await db.execute("UPDATE t SET k = 'moved' WHERE id = 5");
      const held = await besideFlush(async () => {
        await db.reindex("t", "t_k");
      });
      expect(held, "the UPDATE's rows were being flushed").toBe(true);
      await expectFlushed(path, "after the REINDEX");
      expect((await db.query("SELECT id FROM t WHERE k = 'moved'")).rows()).toEqual([{ id: 5 }]);
      expect(await db.checkIntegrity()).toMatchObject({ ok: true });
    } finally {
      await owner.close();
    }
  });

  const seeds = seedsFor(
    SUITE,
    Array.from({ length: 24 }, (_, k) => k + 1),
  );
  it.each(seeds)("keeps every row flushable and every index right (seed %i)", async (seed) => {
    reach.beginHistory();
    const random = mulberry32(seed);
    const below = (n: number) => Math.floor(random() * n);
    const pick = <T>(values: readonly T[]): T => values[below(values.length)] as T;
    let open = await gated();
    const shadow: Record<Name, Shadow> = {
      t: { rows: new Map(), indexes: new Set() },
      u: { rows: new Map(), indexes: new Set() },
    };
    let nextName = 0;
    const key = () => (below(8) === 0 ? null : `k${String(below(12))}`);
    const literal = (value: string | null) => (value === null ? "NULL" : `'${value}'`);
    const write = async (name: Name) => {
      const { rows } = shadow[name];
      const id = 1 + below(40);
      if (!rows.has(id)) {
        const row = { k: key(), n: below(100) };
        await open.db.execute(
          `INSERT INTO ${name} VALUES (${String(id)}, ${literal(row.k)}, ${String(row.n)})`,
        );
        rows.set(id, row);
      } else if (below(3) === 0) {
        await open.db.execute(`DELETE FROM ${name} WHERE id = ${String(id)}`);
        rows.delete(id);
      } else {
        const row = { k: key(), n: below(100) };
        await open.db.execute(
          `UPDATE ${name} SET k = ${literal(row.k)}, n = ${String(row.n)} WHERE id = ${String(id)}`,
        );
        rows.set(id, row);
      }
    };
    const create = (name: Name) => {
      const index = `${name}_k${String(nextName++)}`;
      shadow[name].indexes.add(index);
      return `CREATE INDEX ${index} ON ${name} (k)`;
    };
    /** DROP then CREATE of one of the table's indexes, in the caller's transaction. */
    const replace = (name: Name): string[] => {
      const index = [...shadow[name].indexes][0];
      if (index === undefined) return [create(name)];
      return [`DROP INDEX ${index}`, `CREATE INDEX ${index} ON ${name} (k)`];
    };
    try {
      for (const name of TABLES) {
        await open.db.execute(`CREATE TABLE ${name} (id INT PRIMARY KEY, k TEXT, n INT)`);
        for (let row = 0; row < 12; row++) await write(name);
        await open.db.execute(create(name));
      }
      await expectFlushed(open.path, "set up");
      for (let round = 0; round < 6; round++) {
        const when = `round ${String(round)}`;
        for (let k = 1 + below(4); k > 0; k--) await write(pick(TABLES));
        const abandoned = open.path.maintenance.flushesAbandoned;
        const met: Array<(typeof INDEX_CHANGE_FLUSH_REACH)[number]> = [];
        const held = await open.besideFlush(async () => {
          let replaced = 0;
          for (let step = 1 + below(3); step > 0; step--) {
            const name = pick(TABLES);
            const { indexes } = shadow[name];
            const change = below(6);
            if (change <= 1 && indexes.size > 0) {
              const index = pick([...indexes]);
              await open.db.reindex(name, index);
              replaced++;
              met.push("stored index replaced in one commit behind a flush of older rows");
            } else if (change === 2) {
              const statements = TABLES.flatMap(replace);
              await open.db.transaction(async (tx) => {
                for (const sql of statements) await tx.execute(sql);
              });
              replaced++;
              met.push("two tables' indexes replaced in one commit behind a flush");
            } else if (change === 3 && indexes.size > 1) {
              const index = pick([...indexes]);
              await open.db.execute(`DROP INDEX ${index}`);
              indexes.delete(index);
              met.push("index dropped behind a flush");
            } else if (change === 4 && indexes.size < 3) {
              await open.db.execute(create(name));
              met.push("index created behind a flush");
            } else {
              await write(name);
              if (met.length > 0) met.push("rows written after the change, behind the same flush");
            }
          }
          if (replaced > 1) met.push("index replaced several times behind one flush");
        });
        if (held) for (const state of met) reach.reach(state);
        if (open.path.maintenance.flushesAbandoned > abandoned)
          reach.reach("a flush abandoned for the change");
        await expectFlushed(open.path, when);
        await expectRows(open.db, shadow, when);
        if (below(3) === 0) {
          const { core } = open.owner;
          await open.owner.close();
          open = await gated(core);
          reach.reach("reopened");
          await expectRows(open.db, shadow, `${when}, reopened`);
        }
      }
    } finally {
      await open.owner.close();
    }
  });

  afterAll(() => {
    reach.assertReached();
  });
});
