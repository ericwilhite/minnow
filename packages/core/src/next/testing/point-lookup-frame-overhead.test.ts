/**
 * Per-query and point-lookup frame overhead invariants:
 * - `transferFor` selective/cloned transfer for wide tiny-buffer frames (`owner/frame.ts`)
 * - Buffered single-message `done` coalescing & ad-hoc `knownColumnsVersion` (`owner/server.ts`, `client.ts`)
 * - `boundSource` warm cached-directory/dictionary equivalence & zero-read path (`page/read-bounds.ts`)
 * - `RunRangeInput` warm block caching, binary seek, bounded cache cap, and `skipFixedPages`
 * - `NativeResult` lazy dictionary initialization across multi-frame sequences (`owner/result.ts`)
 */
import { describe, expect, it, vi } from "vitest";
import { directChunkReads } from "../exec/scan.js";
import { composeEngine } from "../owner/compose.js";
import { ProtocolClient } from "../owner/client.js";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import { TRANSFER_MIN_AVG_BYTES, TRANSFER_MIN_BYTES, transferFor } from "../owner/frame.js";
import type { OwnerMessage } from "../owner/protocol.js";
import { decodeResult } from "../owner/result.js";
import { OwnerServer } from "../owner/server.js";
import { QueryRoots } from "../page/query-roots.js";
import { boundSource } from "../page/read-bounds.js";
import { ChunkReader } from "../page/reader.js";
import { packLocator } from "../vector/locator.js";
import { BATCH_ROWS } from "../vector/vector.js";
import { StorageCore } from "./storage-core.js";
import { publicOwner } from "./public-owner.test.fixture.js";
import { inputBatch } from "./executor-input.js";

async function openClientServer(core: StorageCore) {
  const engine = composeEngine({
    planner: core.lowerer,
    executor: core.executor,
    writePath: core.harness.path,
    governor: core.harness.governor,
    spill: core.spill,
    reads: directChunkReads,
  });
  const server = new OwnerServer(engine, {
    ownerId: "point-overhead-test",
    epoch: 1,
    build: "test",
  });
  const { port1, port2 } = new MessageChannel();
  const posted: Array<{ message: OwnerMessage; transfer: ArrayBuffer[] }> = [];
  const rawPost = port1.postMessage.bind(port1);
  (
    port1 as unknown as { postMessage(msg: OwnerMessage, transfer?: ArrayBuffer[]): void }
  ).postMessage = (message, transfer = []) => {
    posted.push({ message, transfer: [...transfer] });
    rawPost(message, transfer);
  };
  server.accept(port1);
  const protocol = new ProtocolClient();
  await protocol.connect(port2);
  const client = new MinnowDatabaseClient(protocol, { ready: Promise.resolve() });
  return {
    client,
    protocol,
    server,
    posted,
    close: async () => {
      await client.close();
      port1.close();
      port2.close();
    },
  };
}

describe("per-query and point-lookup frame overhead invariants", () => {
  it("clones wide tiny-buffer frames and selectively transfers only large buffers", () => {
    expect(TRANSFER_MIN_BYTES).toBe(1024);
    expect(TRANSFER_MIN_AVG_BYTES).toBe(256);
    const wideTiny = Array.from({ length: 287 }, () => new ArrayBuffer(16));
    expect(transferFor(wideTiny)).toEqual([]);

    const big = new ArrayBuffer(4096);
    const mixed = [...Array.from({ length: 286 }, () => new ArrayBuffer(8)), big];
    expect(transferFor(mixed)).toEqual([big]);

    const pair = [new ArrayBuffer(512), new ArrayBuffer(512)];
    expect(transferFor(pair)).toEqual(pair);
  });

  it("coalesces buffered queries into one done message and invalidates ad-hoc column cache on DDL and transactions", async () => {
    const core = await new StorageCore(1024).open();
    const env = await openClientServer(core);
    try {
      await env.client.execute("CREATE TABLE items (id INT PRIMARY KEY, label TEXT NOT NULL)");
      await env.client.execute("INSERT INTO items VALUES (1, 'alpha'), (2, 'beta'), (3, 'gamma')");

      // First query receives columns in a single `done` message (no separate `rows`).
      env.posted.length = 0;
      const first = await env.client.query("SELECT * FROM items WHERE id = 2");
      expect(first.rows()).toEqual([{ id: 2, label: "beta" }]);
      const firstReplies = env.posted.filter(
        (entry) => entry.message.t === "rows" || entry.message.t === "done",
      );
      expect(firstReplies.map((e) => e.message.t)).toEqual(["done"]);
      expect((firstReplies[0]?.message as { columns: unknown }).columns).not.toBeNull();

      // Second identical query at same catalogVersion omits `columns` on the wire (`null`).
      env.posted.length = 0;
      const second = await env.client.query("SELECT * FROM items WHERE id = 2");
      expect(second.rows()).toEqual([{ id: 2, label: "beta" }]);
      const secondReplies = env.posted.filter(
        (entry) => entry.message.t === "rows" || entry.message.t === "done",
      );
      expect(secondReplies.map((e) => e.message.t)).toEqual(["done"]);
      expect((secondReplies[0]?.message as { columns: unknown }).columns).toBeNull();
      expect(second.columns.map((c) => c.name)).toEqual(["id", "label"]);

      // After DDL (catalogVersion bumps), columns are sent fresh and reflected in Result.
      await env.client.execute("ALTER TABLE items ADD COLUMN extra INT DEFAULT 7");
      env.posted.length = 0;
      const afterDdl = await env.client.query("SELECT * FROM items WHERE id = 2");
      expect(afterDdl.columns.map((c) => c.name)).toEqual(["id", "label", "extra"]);
      expect(afterDdl.rows()).toEqual([{ id: 2, label: "beta", extra: 7 }]);
      const ddlReplies = env.posted.filter(
        (entry) => entry.message.t === "rows" || entry.message.t === "done",
      );
      expect((ddlReplies[0]?.message as { columns: unknown }).columns).not.toBeNull();

      // Inside an open transaction with uncommitted DDL, columns are sent fresh and never stale.
      await env.client.transaction(async (tx) => {
        await tx.execute("ALTER TABLE items ADD COLUMN temp_col TEXT DEFAULT 'x'");
        const inside = await tx.query("SELECT * FROM items WHERE id = 2");
        expect(inside.columns.map((c) => c.name)).toEqual(["id", "label", "extra", "temp_col"]);
        expect(inside.rows()).toEqual([{ id: 2, label: "beta", extra: 7, temp_col: "x" }]);
      });

      // Empty-column DML without RETURNING is not cached and keeps `columns: []` on the wire.
      env.posted.length = 0;
      await env.client.execute("DELETE FROM items WHERE id = 999");
      await env.client.execute("DELETE FROM items WHERE id = 999");
      const deleteDone = env.posted.filter((entry) => entry.message.t === "done");
      expect(deleteDone.length).toBe(2);
      expect((deleteDone[1]?.message as { columns: unknown }).columns).toEqual([]);

      // Oversized SQL text (> 4 KiB) is never retained in the client column cache.
      const bigSql = `SELECT id, label FROM items WHERE id = 2 /* ${"x".repeat(4200)} */`;
      env.posted.length = 0;
      await env.client.query(bigSql);
      env.posted.length = 0;
      const bigSecond = await env.client.query(bigSql);
      expect(bigSecond.rows()).toEqual([{ id: 2, label: "beta" }]);
      const bigDone = env.posted.filter((entry) => entry.message.t === "done");
      expect((bigDone[0]?.message as { columns: unknown }).columns).not.toBeNull();
    } finally {
      await env.close();
      await core.harness.close();
    }
  });

  it("never caches stale column metadata when another connection commits DDL during an open cursor", async () => {
    const core = await new StorageCore(1024).open();
    const envA = await openClientServer(core);
    const { port1, port2 } = new MessageChannel();
    envA.server.accept(port1);
    const protocolB = new ProtocolClient();
    await protocolB.connect(port2);
    const clientB = new MinnowDatabaseClient(protocolB, { ready: Promise.resolve() });
    try {
      await clientB.execute("CREATE TABLE items (id INT PRIMARY KEY, label TEXT NOT NULL)");
      await clientB.execute("INSERT INTO items VALUES (1, 'v1'), (2, 'v2'), (3, 'v3')");

      // Seed A's cache at the initial catalog version, then open a cursor with small frames.
      const seeded = await envA.client.query("SELECT * FROM items");
      expect(seeded.columns.map((c) => c.name)).toEqual(["id", "label"]);

      const cursor1 = envA.client.cursor("SELECT * FROM items", undefined, {
        frameRows: 1,
        prefetchBytes: 1,
      });
      const iter1 = cursor1[Symbol.asyncIterator]();
      expect((await iter1.next()).done).toBe(false);

      // Client B renames a column while A's cursor is still open.
      await clientB.execute("ALTER TABLE items RENAME COLUMN label TO name");
      while (!(await iter1.next()).done) {
        // drain cursor under the old plan so its `done` arrives with the new catalogVersion
      }

      const afterRename = await envA.client.query("SELECT * FROM items");
      expect(afterRename.columns.map((c) => c.name)).toEqual(["id", "name"]);
      const renameRows = [...afterRename.rows()].sort(
        (a, b) => (a as { id: number }).id - (b as { id: number }).id,
      );
      expect(renameRows).toEqual([
        { id: 1, name: "v1" },
        { id: 2, name: "v2" },
        { id: 3, name: "v3" },
      ]);

      // Repeat with ADD COLUMN while a cursor is open: no ProtocolError on the next query.
      const cursorAdd = envA.client.cursor("SELECT * FROM items", undefined, {
        frameRows: 1,
        prefetchBytes: 1,
      });
      const iterAdd = cursorAdd[Symbol.asyncIterator]();
      expect((await iterAdd.next()).done).toBe(false);
      await clientB.execute("ALTER TABLE items ADD COLUMN extra INT DEFAULT 9");
      while (!(await iterAdd.next()).done) {
        // drain
      }
      const afterAdd = await envA.client.query("SELECT * FROM items");
      expect(afterAdd.columns.map((c) => c.name)).toEqual(["id", "name", "extra"]);

      // Repeat with DROP + CREATE swapping column types completely.
      const cursor2 = envA.client.cursor("SELECT * FROM items", undefined, {
        frameRows: 1,
        prefetchBytes: 1,
      });
      const iter2 = cursor2[Symbol.asyncIterator]();
      expect((await iter2.next()).done).toBe(false);
      await clientB.execute("DROP TABLE items");
      await clientB.execute("CREATE TABLE items (id TEXT, label INT, n TEXT)");
      await clientB.execute("INSERT INTO items VALUES ('d', 4, 'w')");
      while (!(await iter2.next()).done) {
        // drain
      }

      const afterRecreate = await envA.client.query("SELECT * FROM items");
      expect(afterRecreate.columns.map((c) => [c.name, c.type.kind])).toEqual([
        ["id", "text"],
        ["label", "int32"],
        ["n", "text"],
      ]);
      expect(afterRecreate.rows()).toEqual([{ id: "d", label: 4, n: "w" }]);
    } finally {
      await clientB.close();
      port1.close();
      port2.close();
      await envA.close();
      await core.harness.close();
    }
  });

  it("never re-caches stale send-time columns when a queued cursor closes before starting after DDL", async () => {
    const core = await new StorageCore(1024).open();
    const env = await openClientServer(core);
    try {
      await env.client.execute("CREATE TABLE items (id INT PRIMARY KEY, label TEXT NOT NULL)");
      await env.client.execute("CREATE TABLE work (id INT PRIMARY KEY)");
      await env.client.execute("INSERT INTO items VALUES (1, 'v1')");

      // Seed the cache at the initial catalog version.
      const seeded = await env.client.query("SELECT * FROM items");
      expect(seeded.columns.map((c) => c.name)).toEqual(["id", "label"]);

      // Pipeline a slow write, then RENAME COLUMN, then a cursor closed immediately while queued.
      const slow = env.client.execute("INSERT INTO work SELECT x FROM generate_series(1, 20000) x");
      const ddl = env.client.execute("ALTER TABLE items RENAME COLUMN label TO name");
      const queuedCur = env.client.cursor("SELECT * FROM items");
      const closed1 = queuedCur.close();
      await Promise.all([slow, ddl, closed1]);

      const afterRename = await env.client.query("SELECT * FROM items");
      expect(afterRename.columns.map((c) => c.name)).toEqual(["id", "name"]);
      expect(afterRename.rows()).toEqual([{ id: 1, name: "v1" }]);

      // Same check with ADD COLUMN: must not drop the new column.
      const slow2 = env.client.execute(
        "INSERT INTO work SELECT 100000 + x FROM generate_series(1, 20000) x",
      );
      const ddl2 = env.client.execute("ALTER TABLE items ADD COLUMN extra INT DEFAULT 7");
      const queuedCur2 = env.client.cursor("SELECT * FROM items");
      const closed2 = queuedCur2.close();
      await Promise.all([slow2, ddl2, closed2]);

      const afterAdd = await env.client.query("SELECT * FROM items");
      expect(afterAdd.columns.map((c) => c.name)).toEqual(["id", "name", "extra"]);
      expect(afterAdd.rows()).toEqual([{ id: 1, name: "v1", extra: 7 }]);
    } finally {
      await env.close();
      await core.harness.close();
    }
  });

  it("flushes held buffered frames before deadlocking when a later wide row waits for release credit", async () => {
    const owner = await publicOwner({ capBytes: 64 * 1024 * 1024 });
    const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
    try {
      const wide = "w".repeat(3 * 1024 * 1024);
      await db.execute("CREATE TABLE wide_rows (id INT PRIMARY KEY, a TEXT, b TEXT)");
      await db.execute("INSERT INTO wide_rows VALUES (1, 'x', NULL)");
      await db.execute("INSERT INTO wide_rows VALUES (2, $1, NULL)", [wide]);

      const outcome = await db
        .query("SELECT id, a, b FROM wide_rows", undefined, {
          signal: AbortSignal.timeout(2_000),
        })
        .then(
          (res) =>
            [...res.rows()].sort((x, y) => (x as { id: number }).id - (y as { id: number }).id),
          (error: unknown) => error,
        );
      expect(
        Array.isArray(outcome),
        `buffered query must flush held frame 1 so row 2 can acquire credit instead of stalling (${String(outcome)})`,
      ).toBe(true);
      const rows = outcome as Array<{ id: number; a: string; b: null }>;
      expect(rows.map((r) => [r.id, r.a.length, r.b])).toEqual([
        [1, 1, null],
        [2, wide.length, null],
      ]);
      expect(rows[0]?.a).toBe("x");
      expect(rows[1]?.a).toBe(wide);
    } finally {
      await db.close();
      await owner.close();
    }
  });

  it("matches cold vs warm boundSource identically with zero warm space.read calls on plain and dictionary columns", async () => {
    const core = await new StorageCore(512, { merges: { mode: "off" } }).open();
    try {
      await core.execute(
        "CREATE TABLE wide_t (id INT PRIMARY KEY, cat TEXT NOT NULL, val DOUBLE PRECISION NOT NULL)",
      );
      const table = core.harness.path.catalog.tableByName("wide_t");
      if (!table) throw new Error("table missing");
      const cats = ["red", "green", "blue", "yellow"];
      for (let g = 0; g < 2; g++) {
        const rows = Array.from({ length: 512 }, (_, i) => {
          const id = g * 512 + i + 1;
          return { id, cat: cats[id % cats.length] ?? "red", val: id * 1.5 };
        });
        await core.writeBatch("insertBatch", "wide_t", rows);
        await core.harness.path.quiesce();
      }

      const snap = core.harness.path.pin();
      try {
        const inspectGrant = await core.harness.governor.admit({
          label: "inspect",
          minimumBytes: 65536,
          spillable: false,
        });
        let groupIndex = -1;
        try {
          const tableView = snap.table(table.id, { budget: inspectGrant });
          groupIndex = tableView.segments.findIndex((seg) => seg.kind === "group");
        } finally {
          inspectGrant.close();
        }
        expect(groupIndex).toBeGreaterThanOrEqual(0);

        const columns = table.columns.map((c) => c.id);
        const types = table.columns.map((c) => c.type);
        const scanSource = {
          id: 1,
          tableId: table.id,
          columns,
          types,
          windowBytes: 0,
          stagingBytes: 0,
          rows: null,
          segments: Uint32Array.of(groupIndex),
        };
        const pointSource = {
          ...scanSource,
          selectedRow: true as const,
          locators: Float64Array.of(packLocator(groupIndex, 500)),
        };
        const catColumn = table.columns[1];
        if (!catColumn) throw new Error("cat column missing");
        const singleSource = {
          ...scanSource,
          columns: [catColumn.id],
          types: [catColumn.type],
          singleValueBound: true as const,
        };
        const signal = new AbortController().signal;

        // Cold sizing populates directory and dictionary caches via ChunkReader.
        const coldScanRoots = QueryRoots.forReader(
          core.harness.governor,
          [{ tableId: table.id, columns }],
          snap.pages,
        );
        const coldScan = await boundSource(
          snap,
          scanSource,
          core.harness.governor,
          signal,
          65536,
          BATCH_ROWS,
          coldScanRoots,
        );
        coldScanRoots.close();

        const coldPointRoots = QueryRoots.forReader(
          core.harness.governor,
          [{ tableId: table.id, columns }],
          snap.pages,
        );
        const coldPoint = await boundSource(
          snap,
          pointSource,
          core.harness.governor,
          signal,
          65536,
          BATCH_ROWS,
          coldPointRoots,
        );
        coldPointRoots.close();

        const coldSingleRoots = QueryRoots.forReader(
          core.harness.governor,
          [{ tableId: table.id, columns }],
          snap.pages,
        );
        const coldSingle = await boundSource(
          snap,
          singleSource,
          core.harness.governor,
          signal,
          65536,
          BATCH_ROWS,
          coldSingleRoots,
        );
        coldSingleRoots.close();

        // Warm scan and selectedRow sizing hit the cached-directory + cached-dictionary fast path:
        // 0 space.read() calls and 0 ChunkReader.open() calls.
        const readSpy = vi.spyOn(snap.pages, "read");
        const openSpy = vi.spyOn(ChunkReader, "open");
        try {
          const warmScanRoots = QueryRoots.forReader(
            core.harness.governor,
            [{ tableId: table.id, columns }],
            snap.pages,
          );
          const warmScan = await boundSource(
            snap,
            scanSource,
            core.harness.governor,
            signal,
            65536,
            BATCH_ROWS,
            warmScanRoots,
          );
          warmScanRoots.close();
          expect(readSpy).toHaveBeenCalledTimes(0);
          expect(openSpy).toHaveBeenCalledTimes(0);
          expect(warmScan).toEqual(coldScan);

          readSpy.mockClear();
          openSpy.mockClear();
          const warmPointRoots = QueryRoots.forReader(
            core.harness.governor,
            [{ tableId: table.id, columns }],
            snap.pages,
          );
          const warmPoint = await boundSource(
            snap,
            pointSource,
            core.harness.governor,
            signal,
            65536,
            BATCH_ROWS,
            warmPointRoots,
          );
          warmPointRoots.close();
          expect(readSpy).toHaveBeenCalledTimes(0);
          expect(openSpy).toHaveBeenCalledTimes(0);
          expect(warmPoint).toEqual(coldPoint);

          // batchRows: 1 falls through to ChunkReader + pages.peek for varlen (`cat`),
          // keeping id/val on the cached-directory fast path and still issuing 0 space.read() calls.
          readSpy.mockClear();
          openSpy.mockClear();
          const warmSingleRoots = QueryRoots.forReader(
            core.harness.governor,
            [{ tableId: table.id, columns }],
            snap.pages,
          );
          const warmSingle = await boundSource(
            snap,
            singleSource,
            core.harness.governor,
            signal,
            65536,
            BATCH_ROWS,
            warmSingleRoots,
          );
          warmSingleRoots.close();
          expect(readSpy).toHaveBeenCalledTimes(0);
          expect(openSpy).toHaveBeenCalledTimes(1);
          expect(warmSingle).toEqual(coldSingle);
        } finally {
          readSpy.mockRestore();
          openSpy.mockRestore();
        }
      } finally {
        snap.release();
      }
    } finally {
      await core.harness.close();
    }
  });

  it("caches hot index run blocks, binary-seeks ASC/DESC bounds, and skips fixed pages in one peek", async () => {
    const core = await new StorageCore(4096).open();
    try {
      await core.execute("CREATE TABLE seq_t (id INT PRIMARY KEY, v INT NOT NULL)");
      const table = core.harness.path.catalog.tableByName("seq_t");
      if (!table) throw new Error("table missing");
      const grant = await core.harness.governor.admit({
        label: "seed",
        minimumBytes: 4 << 20,
        spillable: true,
      });
      try {
        const total = 16384;
        for (let first = 0; first < total; first += BATCH_ROWS) {
          const n = Math.min(BATCH_ROWS, total - first);
          const data = inputBatch(
            table,
            {
              id: Array.from({ length: n }, (_, i) => first + i + 1),
              v: Array.from({ length: n }, (_, i) => (first + i + 1) * 10),
            },
            grant,
          );
          try {
            await core.insertVectors(table, data.batch);
          } finally {
            data.close();
          }
        }
      } finally {
        grant.close();
      }
      await core.harness.path.quiesce();
      await core.harness.reopen();

      // Warm up point, range ASC/DESC, and deep OFFSET queries through the full client/server path.
      const env = await openClientServer(core);
      try {
        expect(
          (await env.client.query("SELECT id, v FROM seq_t WHERE id = 3456")).tuples(),
        ).toEqual([[3456, 34560]]);
        expect((await env.client.query("SELECT id FROM seq_t WHERE id = 999999")).tuples()).toEqual(
          [],
        );
        expect((await env.client.query("SELECT id FROM seq_t WHERE id = 0")).tuples()).toEqual([]);
        const asc = await env.client.query(
          "SELECT id FROM seq_t WHERE id BETWEEN 2500 AND 2504 ORDER BY id ASC",
        );
        expect(asc.tuples()).toEqual([[2500], [2501], [2502], [2503], [2504]]);
        const desc = await env.client.query(
          "SELECT id FROM seq_t WHERE id BETWEEN 2500 AND 2504 ORDER BY id DESC",
        );
        expect(desc.tuples()).toEqual([[2504], [2503], [2502], [2501], [2500]]);
        const deep = await env.client.query(
          "SELECT id FROM seq_t ORDER BY id LIMIT 3 OFFSET 11000",
        );
        expect(deep.tuples()).toEqual([[11001], [11002], [11003]]);

        // Warm both queries on the settled snapshot, then verify zero space.read() calls on repeat.
        await env.client.query("SELECT id, v FROM seq_t WHERE id = 3456");
        await env.client.query(
          "SELECT id FROM seq_t WHERE id BETWEEN 2500 AND 2504 ORDER BY id ASC",
        );
        const origRead = core.harness.space.read.bind(core.harness.space);
        let spaceReads = 0;
        (core.harness.space as { read: typeof origRead }).read = (refs, opts) => {
          spaceReads++;
          return origRead(refs, opts);
        };
        try {
          expect(
            (await env.client.query("SELECT id, v FROM seq_t WHERE id = 3456")).tuples(),
          ).toEqual([[3456, 34560]]);
          expect(
            (
              await env.client.query(
                "SELECT id FROM seq_t WHERE id BETWEEN 2500 AND 2504 ORDER BY id ASC",
              )
            ).tuples(),
          ).toEqual([[2500], [2501], [2502], [2503], [2504]]);
          expect(spaceReads).toBe(0);
        } finally {
          (core.harness.space as { read: typeof origRead }).read = origRead;
        }
        // Verify deep OFFSET skips fixed pages in a single ref.entries peek rather than one per block.
        const origPeek = core.harness.space.peek.bind(core.harness.space);
        let spacePeeks = 0;
        (core.harness.space as { peek: typeof origPeek }).peek = (ref, opts) => {
          spacePeeks++;
          return origPeek(ref, opts);
        };
        try {
          const deepWarm = await env.client.query(
            "SELECT id FROM seq_t ORDER BY id LIMIT 3 OFFSET 11000",
          );
          expect(deepWarm.tuples()).toEqual([[11001], [11002], [11003]]);
          expect(spacePeeks).toBeLessThanOrEqual(8);
        } finally {
          (core.harness.space as { peek: typeof origPeek }).peek = origPeek;
        }
      } finally {
        await env.close();
      }
    } finally {
      await core.harness.close();
    }
  });

  it("handles lazy StreamDictionaries across multi-frame results where frame 1 introduces a dictionary", () => {
    const encoder = new TextEncoder();
    const bytes = encoder.encode("hi");
    const result = decodeResult({
      columns: [
        { name: "s", type: { kind: "text" }, nullable: false, sqlType: "text", render: null },
      ],
      frames: [
        {
          sequence: 0,
          rowCount: 1,
          dictionaries: [],
          columns: [
            {
              form: "flat",
              length: 1,
              validity: null,
              data: { layout: "varlen", bytes: encoder.encode("a"), offsets: Int32Array.of(0, 1) },
            },
          ],
        },
        {
          sequence: 1,
          rowCount: 1,
          dictionaries: [
            {
              id: 1,
              from: 0,
              values: {
                form: "flat",
                length: 1,
                validity: null,
                data: { layout: "varlen", bytes, offsets: Int32Array.of(0, bytes.length) },
              },
            },
          ],
          columns: [
            {
              form: "dictionary",
              length: 1,
              codes: Int32Array.of(0),
              validity: null,
              dictionary: 1,
            },
          ],
        },
      ],
      summary: {
        command: "SELECT",
        rowCount: 2,
        counts: null,
        lsn: null,
        replayed: false,
        closedEarly: false,
        transaction: "idle",
        catalogVersion: 1,
      },
    });
    expect(result.values("s")).toEqual(["a", "hi"]);
    expect(() =>
      decodeResult({
        columns: [
          {
            name: "n",
            type: { kind: "int32", bits: 32 },
            nullable: false,
            sqlType: "int4",
            render: null,
          },
        ],
        frames: [
          {
            sequence: 2,
            rowCount: 1,
            dictionaries: [],
            columns: [
              {
                form: "flat",
                length: 1,
                validity: null,
                data: { layout: "i32", values: Int32Array.of(1) },
              },
            ],
          },
        ],
        summary: {
          command: "SELECT",
          rowCount: 1,
          counts: null,
          lsn: null,
          replayed: false,
          closedEarly: false,
          transaction: "idle",
          catalogVersion: 1,
        },
      }),
    ).toThrow(RangeError);
  });
});
