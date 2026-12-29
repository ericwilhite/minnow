import { describe, expect, it } from "vitest";
import { createReach, IDB_LAZY_CLEAR_REACH } from "../../testing/reach.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import { ByteStore, IDB_RECORD_BYTES, READ_MANY_BYTES } from "./idb-bytes.js";
import type { IdbTransactionLike } from "./idb-like.js";
import { SimDisk } from "./sim-disk.js";
import { simIndexedDb } from "./sim-idb.js";

/** An entry of the index store. */
interface IndexRecord {
  readonly offset: number;
  readonly length: number;
}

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

  const lazyReach = createReach("lazy batch clears", IDB_LAZY_CLEAR_REACH);
  it.each(seedsFor("next-idb-bytes-lazy", [0x1a27, 19]))(
    "lazy mode matches a byte image under random writes, clears, disjoint batches and aborts (seed %i)",
    async (seed) => {
      lazyReach.beginHistory();
      const random = mulberry32(seed);
      const db = simIndexedDb(new SimDisk());
      const space = await ByteStore.openLazy(db, "data");
      const image = new Uint8Array(1 << 20);
      // Which bytes are stored: the space ends after the last one, whatever its value.
      const stored = new Uint8Array(image.length);
      const wrote = (offset: number, bytes: Uint8Array) => {
        image.set(bytes, offset);
        stored.fill(1, offset, offset + bytes.length);
      };
      const cleared = (offset: number, end: number) => {
        image.fill(0, offset, end);
        stored.fill(0, offset, end);
      };
      const run = (body: Parameters<typeof db.transaction>[3]) =>
        db.transaction([space.name, space.indexName], "readwrite", "relaxed", body).then(
          () => space.commit(),
          (error: unknown) => {
            space.rollback();
            throw error;
          },
        );
      for (let step = 0; step < 80; step++) {
        const op = random();
        let compare = step % 16 === 15;
        if (op < 0.35) {
          // Single write (including gaps < end, straddlers, and tail extensions).
          const offset = Math.floor(random() * 120) * 4096 + (random() < 0.25 ? 500 : 0);
          const size = 1 + Math.floor(random() * 20_000);
          const bytes = Uint8Array.from({ length: size }, (_, i) => (step * 11 + i) & 0xff);
          await run((tx) => {
            space.write(tx, offset, bytes.slice(), () => undefined);
          });
          wrote(offset, bytes);
        } else if (op < 0.6) {
          // Pairwise-disjoint batch mixing >= end, empty gaps < end, and shared-record straddlers.
          const slots = new Set<number>();
          const count = 2 + Math.floor(random() * 8);
          const batch: Array<{ offset: number; bytes: Uint8Array }> = [];
          for (let k = 0; k < count; k++) {
            const slot = Math.floor(random() * 64);
            if (slots.has(slot)) continue;
            slots.add(slot);
            const offset = slot * 16_384 + (random() < 0.3 ? 1000 : 0);
            const size = 1 + Math.floor(random() * 10_000);
            batch.push({
              offset,
              bytes: Uint8Array.from({ length: size }, (_, i) => (step * 17 + k * 3 + i) & 0xff),
            });
          }
          await run((tx) => {
            space.writeDisjoint(tx, batch, () => undefined);
          });
          for (const item of batch) wrote(item.offset, item.bytes);
        } else if (op < 0.75) {
          const offset = Math.floor(random() * 120) * 4096;
          const size = 1 + Math.floor(random() * 40_000);
          await run((tx) => {
            space.clear(tx, offset, offset + size, () => undefined);
          });
          cleared(offset, offset + size);
        } else if (op < 0.92) {
          // Pairwise-disjoint clears in any order: into records, across them, past the end.
          const slots = new Set<number>();
          const ranges: Array<{ offset: number; length: number }> = [];
          for (let k = 2 + Math.floor(random() * 6); k > 0; k--) {
            const slot = random() < 0.2 ? space.end >>> 14 : Math.floor(random() * 64);
            if (slots.has(slot)) continue;
            slots.add(slot);
            const from = Math.floor(random() * 12_000);
            const length = 1 + Math.floor(random() * (16_384 - from));
            ranges.push({ offset: slot * 16_384 + from, length });
          }
          let records: IndexRecord[] = [];
          await db.transaction([space.indexName], "readonly", "relaxed", (tx) => {
            tx.store(space.indexName).getAll({ lower: 0 }, (found) => {
              records = found as IndexRecord[];
            });
          });
          for (const { offset, length } of ranges) {
            const end = offset + length;
            const met = records.filter((at) => at.offset < end && at.offset + at.length > offset);
            if (met.length === 0) lazyReach.reach("a cleared range holds nothing");
            else if (met.every((at) => at.offset < offset))
              lazyReach.reach("a record reaches into a cleared range where none starts");
            if (met.some((at) => at.offset + at.length > end))
              lazyReach.reach("a record reaches past a cleared range");
          }
          const beforeEnd = space.end;
          await run((tx) => {
            space.clearDisjoint(tx, ranges, () => undefined);
          });
          for (const { offset, length } of ranges) cleared(offset, offset + length);
          if (space.end < beforeEnd) lazyReach.reach("the stored end moves back");
          compare = true;
        } else {
          // Aborted transaction rolls back lazyEnd and leaves persisted image unchanged.
          const beforeEnd = space.end;
          await expect(
            run((tx) => {
              space.writeDisjoint(
                tx,
                [
                  { offset: 0, bytes: new Uint8Array(5000).fill(0xaa) },
                  { offset: beforeEnd + 4096, bytes: new Uint8Array(4096).fill(0xbb) },
                ],
                () => {
                  tx.abort(new Error("abort-lazy"));
                },
              );
            }),
          ).rejects.toThrow("abort-lazy");
          expect(space.end).toBe(beforeEnd);
        }
        if (compare) {
          const target = new Uint8Array(space.end);
          await db.transaction([space.name, space.indexName], "readonly", "relaxed", (tx) => {
            space.read(tx, 0, target, () => undefined);
          });
          const expected = image.subarray(0, space.end);
          expect(
            target.findIndex((byte, i) => byte !== expected[i]),
            `step ${String(step)}`,
          ).toBe(-1);
        }
        expect(space.end, `step ${String(step)}: end`).toBe(stored.lastIndexOf(1) + 1);
      }
      // Explicitly verify two disjoint writes straddling the SAME existing record do not race.
      await run((tx) => {
        space.write(tx, 0, new Uint8Array(24_576).fill(0x33), () => undefined);
      });
      image.fill(0x33, 0, 24_576);
      await run((tx) => {
        space.writeDisjoint(
          tx,
          [
            { offset: 4096, bytes: new Uint8Array(4096).fill(0x44) },
            { offset: 12_288, bytes: new Uint8Array(4096).fill(0x55) },
          ],
          () => undefined,
        );
      });
      image.fill(0x44, 4096, 8192);
      image.fill(0x55, 12_288, 16_384);
      const check = new Uint8Array(24_576);
      await db.transaction([space.name, space.indexName], "readonly", "relaxed", (tx) => {
        space.read(tx, 0, check, () => undefined);
      });
      expect(check.findIndex((byte, i) => byte !== image[i])).toBe(-1);
      const reloaded = await ByteStore.load(db, "data");
      expect(reloaded.end).toBe(space.end);
    },
  );

  it("the lazy histories reached clears into, past and between records", () => {
    lazyReach.assertReached();
  });

  it("lazy empty-gap writes use one cursor and zero deletes; writeDisjoint probes concurrently", async () => {
    const db = simIndexedDb(new SimDisk());
    const space = await ByteStore.openLazy(db, "data");
    await db.transaction([space.name, space.indexName], "readwrite", "relaxed", (tx) => {
      space.write(tx, 65_536, new Uint8Array(4096).fill(9), () => undefined);
    });
    space.commit();
    // Single write into an empty gap strictly before lazyEnd: 1 cursor, 0 deleteRange.
    let cursors = 0;
    let deletes = 0;
    const instrument = (tx: IdbTransactionLike, onLast?: () => void): IdbTransactionLike => ({
      abort: (reason) => tx.abort(reason),
      store(name) {
        const inner = tx.store(name);
        return {
          ...inner,
          last(range, then) {
            cursors += 1;
            onLast?.();
            inner.last(range, then);
          },
          deleteRange(range) {
            deletes += 1;
            inner.deleteRange(range);
          },
        };
      },
    });
    await db.transaction([space.name, space.indexName], "readwrite", "relaxed", (tx) => {
      space.write(instrument(tx), 4096, new Uint8Array(4096).fill(1), () => undefined);
    });
    space.commit();
    expect(cursors).toBe(1);
    expect(deletes).toBe(0);
    // Empty gap strictly between two existing records (4096 and 65536): tail exists < start,
    // still 1 cursor and 0 deleteRange.
    cursors = 0;
    deletes = 0;
    await db.transaction([space.name, space.indexName], "readwrite", "relaxed", (tx) => {
      space.write(instrument(tx), 49_152, new Uint8Array(4096).fill(7), () => undefined);
    });
    space.commit();
    expect(cursors).toBe(1);
    expect(deletes).toBe(0);

    // writeDisjoint: 3 empty gaps < baseEnd (3 concurrent probes before any callback) + 2 >= baseEnd (0 probes).
    cursors = 0;
    deletes = 0;
    let issued = 0;
    let maxIssuedBeforeCallback = 0;
    let callbackSeen = false;
    await db.transaction([space.name, space.indexName], "readwrite", "relaxed", (tx) => {
      const wrapped: IdbTransactionLike = {
        abort: (reason) => tx.abort(reason),
        store(name) {
          const inner = tx.store(name);
          return {
            ...inner,
            last(range, then) {
              cursors += 1;
              issued += 1;
              if (!callbackSeen)
                maxIssuedBeforeCallback = Math.max(maxIssuedBeforeCallback, issued);
              inner.last(range, (value) => {
                callbackSeen = true;
                then(value);
              });
            },
            deleteRange(range) {
              deletes += 1;
              inner.deleteRange(range);
            },
          };
        },
      };
      space.writeDisjoint(
        wrapped,
        [
          { offset: 12_288, bytes: new Uint8Array(4096).fill(2) },
          { offset: 24_576, bytes: new Uint8Array(4096).fill(3) },
          { offset: 36_864, bytes: new Uint8Array(4096).fill(4) },
          { offset: 73_728, bytes: new Uint8Array(4096).fill(5) },
          { offset: 81_920, bytes: new Uint8Array(4096).fill(6) },
        ],
        () => undefined,
      );
    });
    space.commit();
    expect(cursors).toBe(3);
    expect(deletes).toBe(0);
    expect(maxIssuedBeforeCallback).toBe(3);

    // ByteStore.read issues index.last and index.getAll together before either callback returns.
    let readIssued = 0;
    let readWidth = 0;
    let readCallbackSeen = false;
    const out = new Uint8Array(86_016);
    await db.transaction([space.name, space.indexName], "readonly", "relaxed", (tx) => {
      const wrapped: IdbTransactionLike = {
        abort: (reason) => tx.abort(reason),
        store(name) {
          const inner = tx.store(name);
          if (name !== space.indexName) return inner;
          return {
            ...inner,
            last(range, then) {
              readIssued += 1;
              if (!readCallbackSeen) readWidth = Math.max(readWidth, readIssued);
              inner.last(range, (value) => {
                readCallbackSeen = true;
                then(value);
              });
            },
            getAll(range, then, count) {
              readIssued += 1;
              if (!readCallbackSeen) readWidth = Math.max(readWidth, readIssued);
              inner.getAll(
                range,
                (values) => {
                  readCallbackSeen = true;
                  then(values);
                },
                count,
              );
            },
          };
        },
      };
      space.read(wrapped, 0, out, () => undefined);
    });
    expect(readWidth).toBe(2);
    expect(out[4096]).toBe(1);
    expect(out[12_288]).toBe(2);
    expect(out[24_576]).toBe(3);
    expect(out[36_864]).toBe(4);
    expect(out[65_536]).toBe(9);
    expect(out[73_728]).toBe(5);
    expect(out[81_920]).toBe(6);

    // clearDisjoint probes empty ranges concurrently with zero deletes, and still clears non-empty ones.
    let clearCursors = 0;
    let clearDeletes = 0;
    let clearIssued = 0;
    let clearWidth = 0;
    let clearCallbackSeen = false;
    await db.transaction([space.name, space.indexName], "readwrite", "relaxed", (tx) => {
      const wrapped: IdbTransactionLike = {
        abort: (reason) => tx.abort(reason),
        store(name) {
          const inner = tx.store(name);
          return {
            ...inner,
            last(range, then) {
              clearCursors += 1;
              clearIssued += 1;
              if (!clearCallbackSeen) clearWidth = Math.max(clearWidth, clearIssued);
              inner.last(range, (value) => {
                clearCallbackSeen = true;
                then(value);
              });
            },
            deleteRange(range) {
              clearDeletes += 1;
              inner.deleteRange(range);
            },
          };
        },
      };
      space.clearDisjoint(
        wrapped,
        [
          { offset: 8192, length: 4096 }, // empty gap < baseEnd
          { offset: 16_384, length: 4096 }, // empty gap < baseEnd
          { offset: 28_672, length: 4096 }, // empty gap < baseEnd
          { offset: 90_112, length: 4096 }, // >= baseEnd (0 probes)
        ],
        () => undefined,
      );
    });
    space.commit();
    expect(clearCursors).toBe(3);
    expect(clearDeletes).toBe(0);
    expect(clearWidth).toBe(3);
    // Non-empty range inside clearDisjoint still clears its bytes.
    await db.transaction([space.name, space.indexName], "readwrite", "relaxed", (tx) => {
      space.clearDisjoint(
        tx,
        [
          { offset: 4096, length: 4096 },
          { offset: 24_576, length: 4096 },
        ],
        () => undefined,
      );
    });
    space.commit();
    const afterClear = new Uint8Array(86_016);
    await db.transaction([space.name, space.indexName], "readonly", "relaxed", (tx) => {
      space.read(tx, 0, afterClear, () => undefined);
    });
    expect(afterClear[4096]).toBe(0);
    expect(afterClear[12_288]).toBe(2);
    expect(afterClear[24_576]).toBe(0);
    expect(afterClear[36_864]).toBe(4);
  });
});
