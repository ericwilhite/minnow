/**
 * A transaction's commit body leaves out what its TRUNCATE discarded, in both encoders: the small
 * one (transaction.ts `effects`) and the streaming one a large transaction uses (stream-body.ts),
 * including the streaming encoder's sizing and delete-order passes. One rule decides it for both
 * (`TransactionImpl.discardedByTruncate`). #88 review: the streaming body replayed rows the
 * transaction had truncated (a reopen brought them back), and a body over staged rows failed its
 * invariant.
 *
 * Law: PostgreSQL 18 TRUNCATE (a transaction's rows written before its TRUNCATE of the table are
 * gone when it commits); access/write-path.ts durability (a reopen replays exactly what committed).
 */
import { expect, it, vi } from "vitest";
import type { Snapshot } from "../access/snapshot.js";
import { KeyBatch, encodeKeyBatch } from "../keys/key-encoding.js";
import type { WritePathImpl } from "./engine.js";
import {
  autocommit,
  batch,
  column,
  Harness,
  INT,
  ints,
  locators,
  rowsOf,
  rules,
  tableInput,
  TEXT,
  texts,
} from "./test-support.js";

vi.setConfig({ testTimeout: 120_000 });

const FREE = { allocate: () => true, free: () => undefined };
/** Past the small encoder's workspace: the commit streams its body. */
const LARGE = "z".repeat(600_000);

type Statement = Parameters<Parameters<typeof autocommit>[1]>[0];
type Transaction = Awaited<ReturnType<WritePathImpl["begin"]>>;

async function create(path: WritePathImpl, name: string, text = false): Promise<number> {
  let id = 0;
  await autocommit(path, async (st) => {
    id =
      (
        await st.changeCatalog({
          kind: "createTable",
          table: tableInput(name, [column("id", INT, false), column("v", text ? TEXT : INT)]),
        })
      ).id ?? 0;
  });
  if (!text)
    await autocommit(path, (st) =>
      st.changeCatalog({
        kind: "createIndex",
        index: {
          tableId: id,
          name: `${name}_v`,
          columnIds: [path.catalog.table(id)?.columns[1]?.id ?? 0],
          unique: false,
          role: "secondary",
        },
      }),
    );
  return id;
}

const insert = (st: Statement, t: number, keys: readonly number[]) =>
  st.table(t).insert(batch(ints(keys), ints(keys.map((k) => k * 10))), null);

async function statement(tx: Transaction, work: (st: Statement) => unknown) {
  const st = tx.statement({ rules });
  await work(st);
  await st.end();
}

/** Rows of `t`, and the keys both indexes find among `tested`. */
async function check(view: Snapshot, t: number, expected: number[], tested: number[]) {
  const rows = (await rowsOf(view, t)).map((row) => Number(row[0])).sort((a, b) => a - b);
  expect(rows, "rows").toEqual(expected);
  const def = view.catalog.table(t);
  for (const index of def?.indexes ?? []) {
    const primary = index.id === def?.primaryKey;
    const keys = new KeyBatch(FREE);
    try {
      if (
        !encodeKeyBatch(
          "equality",
          [
            {
              vector: ints(tested.map((k) => (primary ? k : k * 10))),
              direction: "asc",
              nulls: "first",
            },
          ],
          { length: tested.length, selection: null },
          keys,
        ).done
      )
        throw new Error("A key batch was not encoded whole");
      const out = { probes: new Int32Array(256), locators: new Float64Array(256), count: 0 };
      await view.index(t, index.id).probe(keys, out);
      const found = Array.from(out.probes.subarray(0, out.count), (probe) => tested[probe] ?? -1);
      expect(
        found.sort((a, b) => a - b),
        `index ${index.name}`,
      ).toEqual(expected);
    } finally {
      keys.close();
    }
  }
}

it("a streamed commit leaves out staged rows its truncate discarded", async () => {
  const h = new Harness("strict", "sim", 4);
  try {
    let path = await h.open();
    const t = await create(path, "items");
    const notes = await create(path, "notes", true);
    const tx = await path.begin();
    for (let i = 0; i < 4; i++)
      await statement(tx, (st) =>
        insert(
          st,
          t,
          [1, 2, 3, 4].map((k) => k + 4 * i),
        ),
      );
    expect(path.maintenance.stages, "the transaction staged its full memtables").toBeGreaterThan(0);
    await statement(tx, (st) => st.changeCatalog({ kind: "truncateTable", tableId: t }));
    await statement(tx, (st) => insert(st, t, [101]));
    await statement(tx, (st) => st.table(notes).insert(batch(ints([1]), texts([LARGE])), null));
    await (
      await tx.commit(null)
    ).durable;
    path = await h.reopen();
    const view = path.pin();
    try {
      await check(view, t, [101], [1, 16, 101]);
      expect(await rowsOf(view, notes)).toEqual([[1, LARGE]]);
    } finally {
      view.release();
    }
  } finally {
    await h.close();
  }
});

it("a streamed body replayed under a newer catalog checkpoint keeps discarded rows out", async () => {
  const h = new Harness("strict", "sim", 4);
  try {
    let path = await h.open();
    const t = await create(path, "items");
    const notes = await create(path, "notes", true);
    const busy = await create(path, "busy");
    await path.recycleLog();
    const tx = await path.begin();
    await statement(tx, (st) => insert(st, t, [17]));
    await statement(tx, (st) => st.changeCatalog({ kind: "truncateTable", tableId: t }));
    await statement(tx, (st) => st.table(notes).insert(batch(ints([1]), texts([LARGE])), null));
    const receipt = await tx.commit(null);
    await receipt.durable;
    // Another table's root covers the commit's catalog change; the target's rows do not.
    for (const ids of [[1, 2, 3, 4], [5]]) await autocommit(path, (st) => insert(st, busy, ids));
    await path.quiesce();
    const root = path.state().root;
    expect(root.globalLsn).toBeGreaterThanOrEqual(receipt.lsn);
    expect(root.tables.find((table) => table.tableId === t)?.flushedThroughLsn).toBeLessThan(
      receipt.lsn,
    );
    path = await h.reopen();
    const view = path.pin();
    try {
      await check(view, t, [], [17]);
    } finally {
      view.release();
    }
  } finally {
    await h.close();
  }
});

it("a streamed body leaves out deletes its truncate discarded, in and out of row order", async () => {
  const h = new Harness("strict", "sim", 4);
  try {
    let path = await h.open();
    const t = await create(path, "items");
    const notes = await create(path, "notes", true);
    for (const keys of [
      [1, 2, 3, 4],
      [5, 6, 7, 8],
    ])
      await autocommit(path, (st) => insert(st, t, keys));
    await path.quiesce();
    const tx = await path.begin();
    // Deletes in descending row order: the streaming encoder sorts them (its delete-order pass).
    await statement(tx, async (st) => {
      const view = await st.view.table(t, { budget: FREE });
      const all: number[] = [];
      for (const segment of view.segments)
        for (let position = 0; position < segment.rowCount; position++)
          all.push(segment.index * 65_536 + position);
      await st.table(t).delete(batch(locators(all.reverse(), t)), null);
    });
    await statement(tx, (st) => insert(st, t, [9]));
    await statement(tx, (st) => st.changeCatalog({ kind: "truncateTable", tableId: t }));
    await statement(tx, (st) => insert(st, t, [10]));
    // A delete after the truncate stays in the body.
    await statement(tx, (st) => insert(st, t, [11]));
    await statement(tx, async (st) => {
      const view = await st.view.table(t, { budget: FREE });
      const segment = view.segments[view.segments.length - 1];
      await st
        .table(t)
        .delete(
          batch(locators([(segment?.index ?? 0) * 65_536 + (segment?.rowCount ?? 1) - 1], t)),
          null,
        );
    });
    await statement(tx, (st) => st.table(notes).insert(batch(ints([1]), texts([LARGE])), null));
    await (
      await tx.commit(null)
    ).durable;
    path = await h.reopen();
    const view = path.pin();
    try {
      await check(view, t, [10], [1, 5, 8, 9, 10, 11]);
    } finally {
      view.release();
    }
  } finally {
    await h.close();
  }
});
