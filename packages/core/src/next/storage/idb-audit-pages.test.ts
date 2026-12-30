/**
 * `ByteStore.audit` reads a space one page of `LOAD_PAGE` entries at a time, each in its own
 * transaction and turn, and what is written between two pages is no damage.
 *
 * Law: `StoreSession.audit` (contract.ts): it finds a record without an entry, an entry without a
 * record and entries that overlap, wherever they are, and holds a turn for one page at most.
 */
import { IDBFactory, IDBKeyRange } from "fake-indexeddb";
import { expect, it } from "vitest";
import { StoreCorruptionError } from "./contract.js";
import { ByteStore, LOAD_PAGE } from "./idb-bytes.js";
import { openIndexedDb, type IdbDatabaseLike, type IdbTransactionLike } from "./idb-like.js";

(globalThis as { IDBKeyRange?: unknown }).IDBKeyRange ??= IDBKeyRange;

const ENTRIES = 2 * LOAD_PAGE + 100;
const change = (db: IdbDatabaseLike, work: (tx: IdbTransactionLike) => void) =>
  db.transaction(["data", "data-index"], "readwrite", "strict", work);
const put = (tx: IdbTransactionLike, at: number, length = 1) => {
  tx.store("data").put(at * 4096, { offset: at * 4096, bytes: new ArrayBuffer(1) });
  tx.store("data-index").put(at * 4096, { offset: at * 4096, length });
};
const remove = (tx: IdbTransactionLike, at: number) => {
  tx.store("data").delete(at * 4096);
  tx.store("data-index").delete(at * 4096);
};

it("one page a turn, and damage in any of them", async () => {
  const db = await openIndexedDb(new IDBFactory(), "audit-pages");
  await change(db, (tx) => {
    for (let at = 0; at < ENTRIES; at++) put(tx, at);
  });
  /** Audits; `between` runs after the turn of its number. Returns the turns taken. */
  const audit = async (between: Partial<Record<number, () => Promise<unknown>>> = {}) => {
    let turns = 0;
    await ByteStore.audit(db, "data", undefined, async (step) => {
      await step();
      await between[++turns]?.();
    });
    return turns;
  };
  expect(await audit()).toBe(3);

  // The last entry of the first page, where the second starts, goes; so do some on either side of
  // it, and others come in their place.
  await audit({
    1: () =>
      change(db, (tx) => {
        for (const at of [5, LOAD_PAGE - 1, LOAD_PAGE, LOAD_PAGE + 3]) remove(tx, at);
        put(tx, 5);
      }),
    2: () => change(db, (tx) => put(tx, LOAD_PAGE)),
  });
  await change(db, (tx) => {
    for (const at of [LOAD_PAGE - 1, LOAD_PAGE + 3]) put(tx, at);
  });
  expect(await audit()).toBe(3);

  for (const at of [0, LOAD_PAGE - 1, LOAD_PAGE, 2 * LOAD_PAGE - 1, ENTRIES - 1]) {
    for (const store of ["data", "data-index"]) {
      await change(db, (tx) => {
        tx.store(store).delete(at * 4096);
      });
      await expect(audit(), `${store} without ${String(at)}`).rejects.toThrow(StoreCorruptionError);
      await change(db, (tx) => put(tx, at));
    }
    if (at === ENTRIES - 1) continue;
    await change(db, (tx) => put(tx, at, 4097));
    await expect(audit(), `${String(at)} over the next`).rejects.toThrow("overlap");
    await change(db, (tx) => put(tx, at));
  }
  expect(await audit()).toBe(3);
  db.close();
});
