/**
 * A statement refused while it appends its rows leaves no trace, wherever the refusal falls in the
 * memtable's 2,048-row memory chunks (#98 review P1-1: `Memtable.append` took back only the chunk
 * it failed in, so the rows a batch had put in an earlier chunk stayed, counted and with no undo
 * entry; the next statement's mark showed them with no index entries, a primary key could then be
 * stored twice, and through a savepoint they were durable).
 *
 * Law (PostgreSQL: a failed statement changes nothing, in or out of a transaction, and ROLLBACK TO
 * SAVEPOINT undoes it; next/ refuses a NUMERIC past 128 bits with 0A000 and a refused memory charge
 * with 53200, PostgreSQL's out-of-memory class): after the refused statement, the table holds the
 * rows it held before (and the transaction's own, where it goes on), alike by scan, by its primary
 * key and by its secondary index, and the same after a reopen, with or without a flush first. A key
 * of the refused batch can then be inserted once, and a second time is 23505.
 *
 * The generated dimensions: the rows before (around the chunk and memtable sizes), the batch's
 * size and where it fails, encode (a NUMERIC past 128 bits) or memory (a refused charge, injected
 * into a column's append at that row), autocommit, transaction or savepoint, and a flush before the
 * reopen. A second property drives `Memtable.append` alone, a refused charge after a random number
 * of allocations: its rows, chunks and charged bytes are as before.
 */
import fc from "fast-check";
import { expect, it } from "vitest";
import { createReach, REFUSED_BATCH_REACH } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import type { ColumnDef } from "../access/catalog.js";
import { directChunkReads } from "../exec/scan.js";
import { ProtocolClient } from "../owner/client.js";
import { composeEngine } from "../owner/compose.js";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import { OwnerServer } from "../owner/server.js";
import { MemtableMemoryError } from "../write/bytes.js";
import { ColumnChunk } from "../write/columns.js";
import { Memtable } from "../write/memtable.js";
import { column, INT, ints, TEXT, texts } from "../write/test-support.js";
import { StorageCore } from "./storage-core.js";

type Db = MinnowDatabaseClient;
/** write/memtable.ts `MEMORY_CHUNK_ROWS`: the histories' sizes gather around it (the reach states
 * see a crossing whatever the size is). */
const MEMORY_CHUNK_ROWS = 2048;
type Reached = (typeof REFUSED_BATCH_REACH)[number];

async function owner(core: StorageCore) {
  const engine = composeEngine({
    planner: core.lowerer,
    writePath: core.harness.path,
    governor: core.harness.governor,
    spill: core.spill,
    reads: directChunkReads,
  });
  const server = new OwnerServer(engine, { ownerId: "refused-batch", epoch: 1, build: "test" });
  const channel = new MessageChannel();
  const client = new ProtocolClient();
  server.accept(channel.port2);
  await client.connect(channel.port1);
  const db = new MinnowDatabaseClient(client, { ready: Promise.resolve() });
  const close = async () => {
    const drain = server.quiesce("closing");
    await drain.drained;
    client.close();
    await engine.close();
    drain.finish();
    channel.port1.close();
    channel.port2.close();
  };
  return { db, close };
}

const tuples = async (db: Db, sql: string) =>
  (await db.execute(sql)).tuples().map((row) => [...row].map((v) => String(v)));
const answer = (db: Db, sql: string) =>
  db.execute(sql).then(
    () => "ok",
    (error: unknown) => String((error as { sqlState?: string }).sqlState ?? error),
  );

/** The refused batch's keys start here, past every row the history writes otherwise. */
const BATCH = 100_000;

interface History {
  /** Rows the table holds before (ids 1 … before), and whether they were flushed. */
  readonly before: number;
  readonly flushedBefore: boolean;
  readonly size: number;
  /** The batch's row that is refused (an index into it). */
  readonly at: number;
  readonly refusal: "encode" | "memory";
  readonly mode: "autocommit" | "transaction" | "savepoint";
  /** Whether the history flushes before its reopen. */
  readonly flush: boolean;
}

/**
 * The memory refusal, injected into `ColumnChunk.append` while the refused statement runs: the
 * append that reaches the batch's row `at` stores the rows before it and throws the write path's
 * `MemtableMemoryError`, as a refused charge for that row does. `touched` counts the chunks the
 * statement appended to, so a refusal in a later chunk than the batch's first is seen.
 */
const injected = {
  armed: false,
  memory: false,
  at: 0,
  /** The batch's rows the `id` column (the table's first, its integer one) has taken. */
  rows: 0,
  chunks: new Set<ColumnChunk>(),
  refused: null as "first chunk" | "later chunk" | null,
};
/** The table's columns: an append call that took more chunks than these crossed a chunk. */
const TABLE_COLUMNS = 3;
// A refusal in a later chunk than the one the same `Memtable.append` call started in is the case
// the take-back must reach: rows of the call's earlier chunks have no undo entry yet.
const memtableAppend = Reflect.get(Memtable.prototype, "append");
Memtable.prototype.append = function (this: Memtable, ...args: Parameters<Memtable["append"]>) {
  injected.chunks = new Set();
  memtableAppend.apply(this, args);
};
const append = Reflect.get(ColumnChunk.prototype, "append");
ColumnChunk.prototype.append = function (this: ColumnChunk, vector, rows, from, to) {
  if (!injected.armed) return append.call(this, vector, rows, from, to);
  injected.chunks.add(this);
  const where = injected.chunks.size > TABLE_COLUMNS ? "later chunk" : "first chunk";
  const id = this.type.kind === "int32";
  if (id && injected.memory && injected.rows + (to - from) > injected.at) {
    append.call(this, vector, rows, from, from + (injected.at - injected.rows));
    injected.refused = where;
    throw new MemtableMemoryError(64);
  }
  try {
    append.call(this, vector, rows, from, to);
  } catch (error) {
    injected.refused = where;
    throw error;
  }
  if (id) injected.rows += to - from;
};

/** The table as each access path reads it: by scan, by primary key and by the index on t. */
async function table(db: Db, keys: readonly number[]) {
  const scan = await tuples(
    db,
    "SELECT count(*), coalesce(sum(id), 0), count(DISTINCT id), coalesce(sum(n), 0) FROM nt WHERE id + 0 > 0",
  );
  const byKey: string[][] = [];
  for (const k of keys) {
    const key = await tuples(db, `SELECT id, n, t FROM nt WHERE id = ${String(k)}`);
    const scanned = await tuples(db, `SELECT id, n, t FROM nt WHERE id + 0 = ${String(k)}`);
    const indexed = await tuples(db, `SELECT id FROM nt WHERE t = 'r${String(k)}'`);
    expect({ key, indexed: indexed.length }, `row ${String(k)}: by key, by scan, by t`).toEqual({
      key: scanned,
      indexed: scanned.length,
    });
    byKey.push(...key);
  }
  return { scan, byKey };
}

async function check(h: History, reach?: (state: Reached) => void): Promise<void> {
  const core = new StorageCore(4096);
  await core.open();
  let o = await owner(core);
  try {
    const db = () => o.db;
    await db().execute("CREATE TABLE nt (id int PRIMARY KEY, n numeric, t text)");
    await db().execute("CREATE INDEX nt_t ON nt (t)");
    if (h.before > 0)
      await db().execute(
        `INSERT INTO nt SELECT g, g, 'r' || g FROM generate_series(1, ${String(h.before)}) g`,
      );
    if (h.flushedBefore) await core.harness.path.quiesce();
    // The rows the history keeps beside the refused batch, by the transaction's end.
    const kept: number[] = [];
    if (h.mode !== "autocommit") {
      await db().execute("BEGIN");
      await db().execute("INSERT INTO nt VALUES (90001, 1, 'r90001')");
      if (h.mode === "savepoint") {
        kept.push(90001);
        await db().execute("SAVEPOINT s");
      }
    }
    const refused = BATCH + h.at;
    const value =
      h.refusal === "encode" ? `CASE WHEN g = ${String(refused)} THEN 1e39 ELSE g END` : "g";
    Object.assign(injected, {
      armed: true,
      memory: h.refusal === "memory",
      at: h.at,
      rows: 0,
      chunks: new Set(),
      refused: null,
    });
    let refusal: string;
    try {
      refusal = await answer(
        db(),
        `INSERT INTO nt SELECT g, ${value}, 'r' || g FROM generate_series(${String(BATCH)}, ${String(BATCH + h.size - 1)}) g`,
      );
    } finally {
      injected.armed = false;
    }
    expect(refusal, "the batch is refused").toBe(h.refusal === "encode" ? "0A000" : "53200");
    if (injected.refused !== null)
      reach?.(`${h.refusal} refusal in the batch's ${injected.refused}`);
    reach?.(`refused in ${h.mode}`);
    if (h.mode === "transaction") expect(await answer(db(), "ROLLBACK")).toBe("ok");
    if (h.mode === "savepoint") {
      expect(await answer(db(), "ROLLBACK TO SAVEPOINT s")).toBe("ok");
      await db().execute("INSERT INTO nt VALUES (90002, 2, 'r90002')");
      kept.push(90002);
      expect(await answer(db(), "COMMIT")).toBe("ok");
    }
    // The next statement's mark: rows the refused batch left would show from here on.
    await db().execute("INSERT INTO nt VALUES (90003, 3, 'r90003')");
    kept.push(90003);
    const ids = [...Array.from({ length: h.before }, (_, k) => k + 1), ...kept];
    const expected = [
      [
        String(ids.length),
        String(ids.reduce((a, b) => a + b, 0)),
        String(ids.length),
        String(ids.reduce((a, b) => a + (b > 90000 ? b - 90000 : b), 0)),
      ],
    ];
    const probes = [
      ...new Set([BATCH, BATCH + h.at, BATCH + h.size - 1, 90001, 90002, 1, h.before]),
    ];
    const law = async (when: string) => {
      const seen = await table(db(), probes);
      expect(seen.scan, `${when}: rows by scan`).toEqual(expected);
      expect(
        seen.byKey.map(([id]) => Number(id)),
        `${when}: rows by key`,
      ).toEqual(probes.filter((k) => ids.includes(k)));
    };
    await law("after the refusal");
    if (h.flush) await core.harness.path.quiesce();
    reach?.(h.flush ? "reopened after a flush" : "reopened without a flush");
    await o.close();
    await core.harness.reopen();
    o = await owner(core);
    await law("after a reopen");
    // A key of the refused batch is free: stored once, and refused a second time.
    expect(await answer(db(), `INSERT INTO nt VALUES (${String(refused)}, 0, 'x')`)).toBe("ok");
    expect(await answer(db(), `INSERT INTO nt VALUES (${String(refused)}, 0, 'x')`)).toBe("23505");
  } finally {
    injected.armed = false;
    await o.close().catch(() => undefined);
    await core.close();
  }
}

const near = (size: number) =>
  fc.oneof(
    fc.integer({ min: 0, max: 2 * size + 64 }),
    fc.constantFrom(1, size - 48, size - 1, size, size + 1, 2 * size - 1, 2 * size),
  );
const histories = fc
  .record({
    before: near(MEMORY_CHUNK_ROWS),
    // Flushed, the memtable starts empty: a batch then crosses a chunk only past 2,048 rows.
    flushedBefore: fc.constantFrom(false, false, true),
    size: fc.oneof(fc.integer({ min: 1, max: 2 * MEMORY_CHUNK_ROWS + 8 }), fc.constantFrom(1, 100)),
    // Anywhere in the batch, or just past the first chunk boundary the batch meets (the rows
    // before that boundary are then the batch's own, in an earlier chunk of the same append).
    at: fc.oneof(
      fc.nat().map((at) => ({ at })),
      fc.integer({ min: 0, max: 64 }).map((past) => ({ past })),
    ),
    refusal: fc.constantFrom("encode" as const, "memory" as const),
    mode: fc.constantFrom("autocommit" as const, "transaction" as const, "savepoint" as const),
    flush: fc.boolean(),
  })
  .map(({ at: where, ...h }): History => {
    if ("at" in where) return { ...h, at: where.at % h.size };
    const inMemtable = h.flushedBefore ? 0 : h.before;
    const at =
      ((MEMORY_CHUNK_ROWS - (inMemtable % MEMORY_CHUNK_ROWS)) % MEMORY_CHUNK_ROWS) + where.past;
    return { ...h, at, size: Math.max(h.size, at + 1) };
  });

/**
 * The review's histories: a batch of 100 on 2,000 rows refused at its 60th row (A, B, D), and the
 * take-back's other branch, a refused row that starts a new chunk (k: 2,048 rows, the memtable
 * empty after a flush, and the 2,048th row the transaction's own).
 */
const PINNED: History[] = [
  ...(["autocommit", "transaction", "savepoint"] as const).flatMap((mode) =>
    [false, true].map((flush) => ({
      before: 2000,
      flushedBefore: false,
      size: 100,
      at: 59,
      mode,
      flush,
    })),
  ),
  { before: 2048, flushedBefore: false, size: 1, at: 0, mode: "autocommit" as const, flush: false },
  { before: 4096, flushedBefore: true, size: 1, at: 0, mode: "autocommit" as const, flush: true },
  {
    before: 2047,
    flushedBefore: false,
    size: 1,
    at: 0,
    mode: "transaction" as const,
    flush: false,
  },
].flatMap((h) => (["encode", "memory"] as const).map((refusal) => ({ ...h, refusal })));

it.each(PINNED.map((h) => [JSON.stringify(h), h] as const))(
  "a refused batch across a chunk boundary leaves no trace: %s",
  async (_name, h) => {
    await check(h);
  },
  120_000,
);

for (const seed of seedsFor("next-refused-batch", [0x98b1]))
  it(`a refused batch leaves no trace wherever it fails (seed ${String(seed)})`, async () => {
    const reach = createReach("refused batch", REFUSED_BATCH_REACH);
    await fc.assert(
      fc.asyncProperty(histories, async (h) => {
        reach.beginHistory();
        await check(h, (state) => reach.reach(state));
      }),
      { seed, numRuns: 64, examples: PINNED.map((h) => [h]) },
    );
    reach.assertReached();
  }, 1_800_000);

/**
 * `Memtable.append` alone, refused a charge after a random number of allocations, with its rows
 * before around the chunk size (#98 review P3-1: the take-back's branch for a refused row that
 * starts a new chunk, W6 to W8): its rows, its chunks and its charged bytes are as before, and the
 * same batch then appends whole.
 */
const COLUMNS: ColumnDef[] = [column("id", INT, false), column("a", TEXT)].map(
  ({ defaultDependencies, generatedDependencies, ...definition }, id) => {
    if (defaultDependencies !== undefined || generatedDependencies !== undefined)
      throw new Error("unexpected expression dependencies");
    return { ...definition, id };
  },
);
for (const seed of seedsFor("next-refused-batch-memtable", [0x98b2]))
  it(`a refused charge leaves a memtable as it was (seed ${String(seed)})`, () => {
    fc.assert(
      fc.property(
        near(MEMORY_CHUNK_ROWS),
        fc.integer({ min: 1, max: 2 * MEMORY_CHUNK_ROWS + 8 }),
        fc.nat({ max: 12 }),
        (before, size, allowed) => {
          let left = Number.POSITIVE_INFINITY;
          const fresh = () =>
            new Memtable(1, 0, 1, COLUMNS, [], {
              allocate: () => left-- > 0,
              free: () => undefined,
            });
          const batch = (start: number, n: number) => [
            ints(Array.from({ length: n }, (_, k) => start + k)),
            texts(Array.from({ length: n }, (_, k) => `v${String((start + k) % 97)}`)),
          ];
          const shape = (memtable: Memtable, bytes: boolean) => ({
            rows: memtable.rowCount,
            chunks: memtable.chunks.map((list) => list.map((chunk) => chunk.length)),
            ids: (memtable.chunks[0] ?? []).flatMap((chunk) => {
              const data = chunk.view().data;
              return data.layout === "i32" ? [...data.values.subarray(0, chunk.length)] : [];
            }),
            ...(bytes ? { bytes: memtable.bytes } : {}),
          });
          const memtable = fresh();
          const control = fresh();
          for (const m of [memtable, control]) {
            if (before > 0) m.append(batch(0, before), null, 0, before);
            m.mark(1);
          }
          const was = shape(memtable, false);
          left = allowed;
          let refused = false;
          try {
            memtable.append(batch(before, size), null, 0, size);
          } catch (error) {
            if (!(error instanceof MemtableMemoryError)) throw error;
            refused = true;
          }
          left = Number.POSITIVE_INFINITY;
          if (!refused) return;
          expect(shape(memtable, false), "rows and chunks as before").toEqual(was);
          // Then the batch appends whole, and the memtable holds and charges what one that was
          // never refused does: a chunk kept, or a charge kept for one dropped, shows here.
          memtable.append(batch(before, size), null, 0, size);
          control.append(batch(before, size), null, 0, size);
          expect(shape(memtable, true), "as a memtable never refused").toEqual(
            shape(control, true),
          );
        },
      ),
      { seed, numRuns: 300 },
    );
  });
