/**
 * Maintenance of a database with many small tables: random batches of DDL and writes across all of
 * them, compactions, reopens and a snapshot import, under a small memory cap.
 *
 * Law (docs, storage, "Automatic maintenance & compacting storage"): `compact()` rewrites storage,
 * changes no rows and works within the memory limit; background maintenance has no error of its
 * own to report. How many extents one publication writes is not a limit: past the writer's
 * resident window its inventory is read from the journal (storage/extents.ts `ExtentWriter`).
 * Metadata moves toward the front of the file or not at all (write/engine.ts
 * `#relocateTailMetadata`), wherever the writer keeps the extent that ends last.
 *
 * Generated: the number of tables and of indexes on each, the batches (one transaction or many),
 * what each does (rows, deletes, TRUNCATE, DROP, ADD COLUMN, CREATE INDEX) and what follows.
 *
 * Limits: the reach names the publications that wrote more extents than a writer keeps resident.
 * Merges, stagings and an idle publication of a small catalog write a bounded few, so they are
 * run here but never past it.
 */
import { afterAll, afterEach, beforeEach, expect, it, vi } from "vitest";
import { heavyTestTimeout } from "../../engine/storage-test-helpers.js";
import { createReach, MANY_TABLES_REACH } from "../../testing/reach.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import { MinnowDatabase } from "../owner/database.js";
import { column, schema, table } from "../../engine/schema.js";
import { FastSimDisk } from "../storage/fast-sim-disk.test-support.js";
import { UNLIMITED } from "../page/memory-extents.js";
import type { ExtentList } from "../storage/extent-list.js";
import type { ExtentRef, ExtentWriter } from "../storage/extents.js";
import { SimBackend } from "../storage/sim-disk.js";
import { captureWriterExtents, capturedWriterReferences } from "../storage/writer-extents.js";
import { WRITER_INVENTORY_WINDOW } from "../storage/writer-inventory.js";
import { need } from "../write/bytes.js";
import { WritePathImpl } from "../write/engine.js";

vi.setConfig({ testTimeout: heavyTestTimeout(240_000) });

const MB = 1024 * 1024;
const reach = createReach("many tables", MANY_TABLES_REACH);
afterAll(() => {
  reach.assertReached();
});

/** Publications by what they were, and the most extents one writer of each sealed. */
const sealed = new Map<string, number>();
/**
 * Each published move of tables' metadata: where what it wrote ends, and what that replaced. The
 * pages of the root's extent list are left out: every publication writes those wherever they fit.
 */
const moves: Array<{ readonly to: number; readonly from: number }> = [];
const end = (extents: Iterable<ExtentRef>, list: ExtentList) => {
  const pages = new Set(list.map((page) => page.blob.extent.offset));
  let last = 0;
  for (const { offset, length } of extents)
    if (!pages.has(offset)) last = Math.max(last, offset + length);
  return last;
};
/** Set while another writer takes the room below that a move of tables' metadata counted on. */
let crowded = false;
/** The most extents a move of tables' metadata wrote that was then given up. */
let givenUp = 0;
beforeEach(() => {
  sealed.clear();
  moves.length = 0;
  crowded = false;
  givenUp = 0;
  const open = WritePathImpl.open.bind(WritePathImpl);
  vi.spyOn(WritePathImpl, "open").mockImplementation((input) => {
    const { space } = input;
    const begin = space.beginWrite.bind(space);
    let other: ExtentWriter | null = null;
    /** Fills every hole of 4 KB or more below the end of the data. */
    const fill = async () => {
      if (!crowded || other !== null) return;
      other = begin("the room below");
      for (;;) {
        const { largest } = need(space.freeSpaceBelow?.(space.stats.dataBytes));
        if (largest < 4096) return;
        await other.write([new Uint8Array(largest)]);
      }
    };
    const leave = async () => {
      const writer = other;
      other = null;
      await writer?.abort();
    };
    space.beginWrite = (label, options) => {
      const writer = begin(label, options);
      if (label !== "compact tail relocate") return writer;
      const write = writer.write.bind(writer);
      writer.write = async (...input) => {
        // The engine looks for room again before each table's metadata: taken as this one writes.
        if ((writer.extentOrdinal ?? 0) > WRITER_INVENTORY_WINDOW) await fill();
        return write(...input);
      };
      const abort = writer.abort.bind(writer);
      writer.abort = async () => {
        givenUp = Math.max(givenUp, writer.extentOrdinal ?? 0);
        await abort();
        await leave();
      };
      return writer;
    };
    const publish = space.publish.bind(space);
    let list: ExtentList = [];
    space.publish = async (root, change) => {
      const sizes = change.writers.map(
        (writer) => [writer.label.replace(/ [ti]\d.*/, ""), writer.extentOrdinal ?? 0] as const,
      );
      for (const writer of change.writers) {
        if (writer.label !== "compact tail relocate") continue;
        const written = await captureWriterExtents(writer, UNLIMITED);
        const extents: ExtentRef[] = [];
        for await (const extent of capturedWriterReferences(written, UNLIMITED))
          extents.push(extent);
        await written.release();
        moves.push({ to: end(extents, change.list ?? []), from: end(change.retired, list) });
      }
      const generation = await publish(root, change);
      list = change.list ?? [];
      await leave();
      for (const [label, count] of sizes)
        sealed.set(label, Math.max(sealed.get(label) ?? 0, count));
      return generation;
    };
    return open(input);
  });
});
afterEach(() => {
  vi.restoreAllMocks();
});

/** Every move published so far put its tables' metadata lower. */
const movedLower = (label: string) => {
  expect(
    moves.filter(({ to, from }) => to >= from),
    `${label}: metadata moved up`,
  ).toEqual([]);
};

const open = (disk: FastSimDisk, mb: number) =>
  MinnowDatabase.open({ backend: new SimBackend(disk), memoryLimitBytes: mb * MB });

for (const seed of seedsFor("next-many-tables", [0x3a01, 0x3a02, 0x3a03, 0x3a04]))
  it(`maintains many small tables (seed ${String(seed)})`, async () => {
    reach.beginHistory();
    const random = mulberry32(seed);
    const int = (below: number) => Math.floor(random() * below);
    const mb = [32, 64][int(2)] ?? 32;
    const indexes = seed % 4;
    const count = indexes === 0 ? 150 + int(60) : 60 + int(60);
    const label = `seed ${String(seed)}: ${String(count)} tables, ${String(indexes)} indexes, ${String(mb)} MB`;
    const disk = new FastSimDisk({ seed });
    let db = await open(disk, mb);
    /** Each table's ids. */
    const model = new Map<string, Set<number>>();
    const ran: string[] = [];
    let named = 0;
    let next = 1;
    const run = async (what: string, work: () => Promise<unknown>) => {
      ran.push(what);
      await work().catch((error: unknown) => {
        throw new Error(`${label}: ${what}, after ${ran.join("; ")}: ${String(error)}`, {
          cause: error,
        });
      });
    };
    /** One statement for each of `tables`: together in transactions of `size`, or each alone. */
    const each = (
      what: string,
      tables: readonly string[],
      size: number,
      sql: (t: string) => string,
    ) =>
      run(`${what} (${String(tables.length)}, ${String(size)} at a time)`, async () => {
        for (let at = 0; at < tables.length; at += size)
          if (size === 1) await db.execute(sql(need(tables[at])));
          else
            await db.transaction(async (tx) => {
              for (const table of tables.slice(at, at + size)) await tx.execute(sql(table));
            });
      });
    const create = async (fresh: number) => {
      const tables = Array.from({ length: fresh }, () => `t${String(named++)}`);
      const columns = "(id INT PRIMARY KEY, a INT, b INT, w TEXT)";
      await each("create", tables, 100, (table) => `CREATE TABLE ${table} ${columns}`);
      for (let k = 0; k < indexes; k++)
        await each("index", tables, 100, (table) => {
          const on = ["a", "b, a", "w"][k] ?? "a";
          return `CREATE INDEX ${table}_${String(k)} ON ${table} (${on})`;
        });
      for (const table of tables) model.set(table, new Set());
    };
    const insert = (tables: readonly string[]) => {
      const rows = 5 + int(60);
      const width = int(400);
      const from = next;
      next += rows;
      for (const table of tables)
        for (let id = from; id < from + rows; id++) model.get(table)?.add(id);
      return each(
        "insert",
        tables,
        1,
        (table) =>
          `INSERT INTO ${table} SELECT g, g % 5, g % 7, repeat('z', ${String((width + table.length * 37) % 400)}) FROM generate_series(${String(from)}, ${String(from + rows - 1)}) s(g)`,
      );
    };
    const verify = async () => {
      const names = [...model.keys()];
      for (let at = 0; at < names.length; at += 40) {
        const part = names.slice(at, at + 40);
        const sql = part
          .map((name) => `(SELECT count(*)::int || ':' || coalesce(sum(id), 0) FROM ${name})`)
          .join(", ");
        const found = (await db.query(`SELECT ${sql}`)).tuples()[0];
        const wanted = part.map((name) => {
          const ids = [...(model.get(name) ?? [])];
          return `${String(ids.length)}:${String(ids.reduce((sum, id) => sum + id, 0))}`;
        });
        expect(found, `${label}: rows after ${ran.join("; ")}`).toEqual(wanted);
      }
    };
    try {
      await create(count);
      await insert([...model.keys()]);
      for (let round = 0; round < 4; round++) {
        const all = [...model.keys()];
        const some = all.filter(() => random() < 0.5);
        const size = [1, 10][int(2)] ?? 1;
        switch ((round + seed) % 5) {
          case 0:
            await each("delete", some, size, (table) => `DELETE FROM ${table} WHERE id % 3 <> 0`);
            for (const table of some)
              for (const id of [...(model.get(table) ?? [])])
                if (id % 3 !== 0) model.get(table)?.delete(id);
            break;
          case 1:
            await each("drop", some, 100, (table) => `DROP TABLE ${table}`);
            for (const table of some) model.delete(table);
            await create(some.length);
            break;
          case 2:
            await each("truncate", some, 100, (table) => `TRUNCATE ${table}`);
            for (const table of some) model.get(table)?.clear();
            break;
          case 3: {
            const column = `e${String(round)}`;
            await each(
              "alter",
              some,
              100,
              (table) => `ALTER TABLE ${table} ADD COLUMN ${column} INT`,
            );
            break;
          }
          default: {
            const suffix = `x${String(round)}`;
            await each(
              "index",
              some,
              10,
              (table) => `CREATE INDEX ${table}_${suffix} ON ${table} (b)`,
            );
          }
        }
        await insert(all.filter((table) => model.has(table)));
        await run("compact", () => db.compact());
        if (round === 1) {
          await run("reopen", async () => {
            await db.close();
            db = await open(disk, mb);
          });
          await run("compact", () => db.compact());
        }
      }
      movedLower(`${label}, after ${ran.join("; ")}`);
      await verify();
      expect(await db.checkIntegrity(), label).toMatchObject({ ok: true, issues: [] });
      await run("export and import", async () => {
        const bytes = await db.exportSnapshot();
        await db.close();
        db = await open(new FastSimDisk({ seed: seed + 1 }), mb);
        await db.importSnapshot(bytes);
        await db.close();
      });
    } finally {
      await db.close().catch(() => undefined);
    }
    const past = (what: string) => (sealed.get(what) ?? 0) > WRITER_INVENTORY_WINDOW;
    if (past("compact tail relocate")) reach.reach("tables' metadata moved together");
    if (past("flush")) reach.reach("tables flushed together");
    if (past("snapshot native generation")) reach.reach("tables imported together");
  });

it("migrates 200 tables together, then compacts and opens again", async () => {
  const count = 200;
  const tables = (indexed: boolean) =>
    schema(
      Array.from({ length: count }, (_, k) =>
        table(
          `m${String(k)}`,
          { id: column.integer().unique(), a: column.integer(), w: column.string() },
          indexed
            ? {
                indexes: [
                  { name: `m${String(k)}_a`, columns: ["a"] },
                  { name: `m${String(k)}_w`, columns: ["w"] },
                ],
              }
            : {},
        ),
      ),
    );
  const disk = new FastSimDisk({ seed: 1 });
  let db = await open(disk, 32);
  try {
    await db.migrate(tables(false));
    for (let k = 0; k < count; k++)
      await db.execute(
        `INSERT INTO m${String(k)} SELECT g, g % 5, repeat('z', 200) FROM generate_series(1, 60) x(g)`,
      );
    // Room below the tables' metadata, so `compact()` moves it.
    await db.compact();
    for (let k = 0; k < count; k++) await db.execute(`DELETE FROM m${String(k)} WHERE id > 20`);
    const { steps } = await db.migrate(tables(true));
    expect(steps.filter((step) => step.kind === "create-index")).toHaveLength(2 * count);
    for (let round = 0; round < 2; round++) {
      await db.compact();
      for (let k = 0; k < count; k += 50)
        expect(
          (await db.query(`SELECT id FROM m${String(k)} WHERE a = 3 ORDER BY id`)).tuples(),
        ).toEqual([[3], [8], [13], [18]]);
      await db.close();
      db = await open(disk, 32);
    }
    expect(await db.checkIntegrity()).toMatchObject({ ok: true, issues: [] });
    movedLower("migrated");
    expect(sealed.get("compact tail relocate")).toBeGreaterThan(WRITER_INVENTORY_WINDOW);
  } finally {
    await db.close().catch(() => undefined);
  }
});

it("gives up a move of 150 tables' metadata that finds no room below", async () => {
  const count = 150;
  const db = await open(new FastSimDisk({ seed: 1 }), 64);
  try {
    await db.transaction(async (tx) => {
      for (let k = 0; k < count; k++)
        await tx.execute(`CREATE TABLE f${String(k)} (id INT PRIMARY KEY, w TEXT)`);
    });
    for (let k = 0; k < count; k++)
      await db.execute(
        `INSERT INTO f${String(k)} SELECT g, repeat('z', 200) FROM generate_series(1, 60) x(g)`,
      );
    await db.compact();
    for (let k = 0; k < count; k++) await db.execute(`DELETE FROM f${String(k)} WHERE id > 20`);
    // With 64 extents written lower, the next finds the room gone and lands past them all.
    crowded = true;
    await db.compact();
    movedLower("no room below");
    expect(givenUp).toBeGreaterThan(WRITER_INVENTORY_WINDOW);
    expect((await db.query("SELECT count(*)::int FROM f149")).tuples()).toEqual([[20]]);
    expect(await db.checkIntegrity()).toMatchObject({ ok: true, issues: [] });
  } finally {
    await db.close().catch(() => undefined);
  }
});
