import { describe, expect, it } from "vitest";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import { ByteStore, IDB_RECORD_BYTES, READ_MANY_BYTES } from "./idb-bytes.js";
import type { IdbTransactionLike } from "./idb-like.js";
import { SimDisk } from "./sim-disk.js";
import { simIndexedDb } from "./sim-idb.js";

const SEEDS = seedsFor("next-idb-bytes", [0xb17e, 5]);

/** `tx`, noting the key of every record fetched from store `name`. */
function countingGets(
  tx: IdbTransactionLike,
  name: string,
  fetched: number[],
  settled?: (key: number) => void,
): IdbTransactionLike {
  return new Proxy(tx, {
    get(target, property) {
      const value: unknown = Reflect.get(target, property, target);
      if (property === "store")
        return (store: string) => {
          const inner = target.store(store);
          if (store !== name) return inner;
          return new Proxy(inner, {
            get(records, member) {
              const found: unknown = Reflect.get(records, member, records);
              if (member !== "get")
                return typeof found === "function" ? (found.bind(records) as unknown) : found;
              return (key: number, onValue: (value: unknown) => void) => {
                fetched.push(key);
                records.get(key, (got: unknown) => {
                  settled?.(key);
                  onValue(got);
                });
              };
            },
          });
        };
      return typeof value === "function" ? (value.bind(target) as unknown) : value;
    },
  });
}

describe("IndexedDB byte space (records + in-memory index)", () => {
  it.each(SEEDS)(
    "reads back a byte image under random writes and clears (seed %i)",
    async (seed) => {
      const random = mulberry32(seed);
      const db = simIndexedDb(new SimDisk());
      const space = await ByteStore.load(db, "data");
      const image = new Uint8Array(2 << 20);
      let length = 0;
      const run = (body: Parameters<typeof db.transaction>[3]) =>
        db.transaction([space.name, space.indexName], "readwrite", "relaxed", body).then(
          () => space.commit(),
          (error: unknown) => {
            space.rollback();
            throw error;
          },
        );
      // The simulated disk copies its log image per write: keep the space at ~1 MiB.
      for (let step = 0; step < 100; step++) {
        const offset = Math.floor(random() * 200) * 4096 + (random() < 0.3 ? 1000 : 0);
        const size = 1 + Math.floor(random() * (random() < 0.08 ? 2 * IDB_RECORD_BYTES : 20_000));
        if (random() < 0.7) {
          const bytes = Uint8Array.from({ length: size }, (_, index) => (step * 7 + index) & 0xff);
          await run((tx) => {
            space.write(tx, offset, bytes.slice(), () => undefined);
          });
          image.set(bytes, offset);
          length = Math.max(length, offset + size);
        } else {
          await run((tx) => {
            space.clear(tx, offset, offset + size, () => undefined);
          });
          image.fill(0, offset, offset + size);
        }
        if (step % 10 === 9) {
          const target = new Uint8Array(space.end);
          await db.transaction([space.name, space.indexName], "readonly", "relaxed", (tx) => {
            space.read(tx, 0, target, () => undefined);
          });
          const expected = image.subarray(0, space.end);
          const differs = target.findIndex((byte, index) => byte !== expected[index]);
          expect(differs, `step ${String(step)}: first differing byte`).toBe(-1);
          // The same bytes as several disjoint ranges of one transaction, from adjacent to far
          // apart, each record fetched once however many ranges it holds.
          const reads: Array<{ offset: number; target: Uint8Array }> = [];
          for (let at = Math.floor(random() * 5000); at < space.end;) {
            const size = Math.min(space.end - at, Math.floor(random() * 30_000));
            reads.push({ offset: at, target: new Uint8Array(size).fill(0xee) });
            at += size + (random() < 0.4 ? 0 : Math.floor(random() * 60_000));
          }
          const fetched: number[] = [];
          await db.transaction([space.name, space.indexName], "readonly", "relaxed", (tx) => {
            space.readMany(countingGets(tx, space.name, fetched), reads);
          });
          for (const { offset, target: part } of reads)
            expect(
              part.findIndex((byte, index) => byte !== expected[offset + index]),
              `step ${String(step)}: range at ${String(offset)}`,
            ).toBe(-1);
          expect(new Set(fetched).size).toBe(fetched.length);
          expect(space.end).toBeLessThanOrEqual(length);
        }
      }
      // A fresh load of the stored index agrees with the one kept in memory.
      const reloaded = await ByteStore.load(db, "data");
      expect(reloaded.end).toBe(space.end);
      expect(reloaded.records).toBe(space.records);
    },
  );

  it("undoes its in-memory index when the transaction aborts", async () => {
    const db = simIndexedDb(new SimDisk());
    const space = await ByteStore.load(db, "data");
    await db.transaction([space.name, space.indexName], "readwrite", "relaxed", (tx) => {
      space.write(tx, 0, new Uint8Array(5000).fill(1), () => undefined);
    });
    space.commit();
    await expect(
      db.transaction([space.name, space.indexName], "readwrite", "relaxed", (tx) => {
        space.write(tx, 8192, new Uint8Array(100).fill(2), () => {
          tx.abort(new Error("stop"));
        });
      }),
    ).rejects.toThrow("stop");
    space.rollback();
    expect(space.end).toBe(5000);
    expect((await ByteStore.load(db, "data")).end).toBe(5000);
  });

  it("bounds the records a grouped read holds in flight, and refuses unordered ranges", async () => {
    const db = simIndexedDb(new SimDisk());
    const space = await ByteStore.load(db, "data");
    const records = 12;
    for (let k = 0; k < records; k++) {
      await db.transaction([space.name, space.indexName], "readwrite", "relaxed", (tx) => {
        space.write(
          tx,
          k * IDB_RECORD_BYTES,
          new Uint8Array(IDB_RECORD_BYTES).fill(k + 1),
          () => undefined,
        );
      });
      space.commit();
    }
    const reads = Array.from({ length: records }, (_, k) => ({
      offset: k * IDB_RECORD_BYTES + 100,
      target: new Uint8Array(10),
    }));
    const fetched: number[] = [];
    let done = 0;
    let most = 0;
    await db.transaction([space.name, space.indexName], "readonly", "relaxed", (tx) => {
      space.readMany(
        countingGets(tx, space.name, fetched, () => {
          most = Math.max(most, fetched.length - done);
          done += 1;
        }),
        reads,
      );
    });
    expect(reads.map(({ target }) => target[9])).toEqual(reads.map((_, k) => k + 1));
    expect(fetched).toHaveLength(records);
    expect(most * IDB_RECORD_BYTES).toBeLessThanOrEqual(READ_MANY_BYTES);
    await expect(
      db.transaction([space.name, space.indexName], "readonly", "relaxed", (tx) => {
        space.readMany(tx, [...reads].reverse());
      }),
    ).rejects.toThrow(RangeError);
  });

  it("refuses a grouped read whose record is missing", async () => {
    const db = simIndexedDb(new SimDisk());
    const space = await ByteStore.load(db, "data");
    await db.transaction([space.name, space.indexName], "readwrite", "relaxed", (tx) => {
      space.write(tx, 0, new Uint8Array(5000).fill(1), () => undefined);
      space.write(tx, 8192, new Uint8Array(5000).fill(2), () => undefined);
    });
    space.commit();
    await db.transaction([space.name], "readwrite", "relaxed", (tx) => {
      tx.store(space.name).delete(8192);
    });
    const read = (offsets: readonly number[]) =>
      db.transaction([space.name, space.indexName], "readonly", "relaxed", (tx) => {
        space.readMany(
          tx,
          offsets.map((offset) => ({ offset, target: new Uint8Array(10) })),
        );
      });
    await read([0, 100]);
    await expect(read([0, 8200])).rejects.toThrow("missing or disagrees");
  });
});
