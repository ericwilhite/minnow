/**
 * Workstream B regression tests covering reliability fixes R1–R7 and performance paths P0–P7.
 */
import { describe, expect, it } from "vitest";
import { ChangeFeed, CHANGE_FEED_BYTES } from "../access/changes.js";
import { ftsDef } from "../access/fts-def.js";
import { prefixRange } from "../access/key-index.js";
import { ForeignKeyViolationError, UniqueViolationError } from "../access/modify.js";
import { PENDING_BASE } from "../access/snapshot.js";
import { WritePathClosedError } from "../access/write-path.js";
import { ftsValue, FTS_WORKSPACE_BYTES } from "../exec/fts-value.js";
import { scanLog } from "../format/log-frame.js";
import { ftsSemantics } from "../fts-config.js";
import {
  encodeEqualityKey,
  encodeKeyBatch,
  isCompleteEqualityKey,
  KEY_WRITER_WARM_BYTES,
  KeyBatch,
  KeyWriter,
} from "../keys/key-encoding.js";
import { Governor } from "../memory/governor.js";
import type { StoreSession } from "../storage/contract.js";
import { decodeBody } from "../write/body.js";
import { MemtableMemoryError, need, type Charge } from "../write/bytes.js";
import { ColumnChunk, gatherExactColumn, sourceSlot } from "../write/columns.js";
import { KeyDelta } from "../write/key-hash.js";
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
} from "../write/test-support.js";

const FREE: Charge = { allocate: () => true, free: () => undefined };

function encodeIntKey(value: number): Uint8Array {
  return encodeEqualityKey([{ type: INT, value }]);
}

function encodeCompositeIntKey(a: number, b: number): Uint8Array {
  return encodeEqualityKey([
    { type: INT, value: a },
    { type: INT, value: b },
  ]);
}

async function createTable(
  path: Awaited<ReturnType<Harness["open"]>>,
  name: string,
  cols: Parameters<typeof tableInput>[1],
  extra: Parameters<typeof tableInput>[2] = {},
): Promise<number> {
  let id = 0;
  await autocommit(path, async (s) => {
    id =
      (await s.changeCatalog({ kind: "createTable", table: tableInput(name, cols, extra) })).id ??
      0;
  });
  return id;
}

describe("R1: FTS + transactional sequence overlay WAL ordering", () => {
  for (const invalidate of [false, true])
    for (const streaming of [false, true])
      it(`preserves sequence reservedThrough and ftsEffect.invalidated=${String(invalidate)} (${streaming ? "streaming" : "small"} body)`, async () => {
        const harness = new Harness("strict", "sim");
        const sessions: { active: StoreSession | null } = { active: null };
        const origOpen = harness.backend.open.bind(harness.backend);
        harness.backend.open = async (...args) => {
          sessions.active = await origOpen(...args);
          return sessions.active;
        };
        const path = await harness.open();
        try {
          const adapter = {
            ...ftsSemantics(),
            config: { version: 1 },
            workspaceBytes: FTS_WORKSPACE_BYTES,
            render: ftsValue,
          };
          path.installFtsRenderer(adapter);

          let tableId = 0;
          await autocommit(path, async (s) => {
            tableId =
              (
                await s.changeCatalog({
                  kind: "createTable",
                  table: tableInput("docs", [column("id", INT, false), column("body", TEXT)], {
                    primaryKey: [0],
                  }),
                })
              ).id ?? 0;
            const bodyCol = need(s.catalog.table(tableId)?.columns[1]).id;
            const { id: _id, ...input } = ftsDef(1, tableId, bodyCol);
            void _id;
            await s.changeCatalog({ kind: "createFts", fts: input });
          });

          // Commit both an FTS table insert AND a transactional sequence overlay effect (createSequence
          // + next() inside the same tx so txSequenceResets emits a sequence effect with a distinctive
          // non-zero low byte `0xbc` in `reservedThrough`, catching any byte-clobbering by #sealFtsClaim).
          const targetSeq = 0x1234_5678_9abcn;
          const tx = await path.begin();
          const st = tx.statement({ rules });
          await st.table(tableId).insert(batch(ints([1]), texts(["hello world"])), null);
          const seqId =
            (
              await st.changeCatalog({
                kind: "createSequence",
                sequence: {
                  name: "s1",
                  start: targetSeq,
                  increment: 1n,
                  min: 1n,
                  max: 0x7fff_ffff_ffffn,
                  cycle: false,
                  ownedBy: null,
                },
              })
            ).id ?? 0;
          const initialOut = new BigInt64Array(1);
          await tx.sequences.next(seqId, 1, { repr: "int64", values: initialOut }, 0);
          expect(initialOut[0]).toBe(targetSeq);
          await st.end();
          if (streaming) {
            // Force streaming commit body codec via commitWorkspaceBytes override.
            tx.commitWorkspaceBytes = () => 1024 * 1024 * 16;
          }
          if (invalidate) {
            // Mutate renderer version synchronously inside commitWorkspaceBytes (after FTS
            // preparation, before LogAppender invokes #sealFtsClaim) so #sealFtsClaim flips the
            // final body byte (ftsEffect.invalidated) to 1 in both small and streaming paths.
            const origWorkspace = tx.commitWorkspaceBytes.bind(tx);
            tx.commitWorkspaceBytes = () => {
              adapter.rendererVersion++;
              return origWorkspace();
            };
          }
          const receipt = await tx.commit(null);
          await receipt.durable;

          // Inspect the raw WAL commit body directly: sequence effect must precede fts effect,
          // reservedThrough must be untouched, and fts.invalidated must match `invalidate`.
          const activeSession = need(sessions.active);
          const scan = scanLog(
            await activeSession.readLog(0, activeSession.logLength()),
            await activeSession.readLogHeaders(),
            path.state().root.log,
          );
          const last = need(scan.frames.at(-1));
          const startLsn = last.lsn - last.partIndex;
          const parts = scan.frames.filter((f) => f.lsn - f.partIndex === startLsn);
          const bodyBytes = new Uint8Array(parts.reduce((n, f) => n + f.body.length, 0));
          let at = 0;
          for (const f of parts) {
            bodyBytes.set(f.body, at);
            at += f.body.length;
          }
          const decoded = decodeBody(bodyBytes);
          const seqIdx = decoded.effects.findIndex((e) => e.kind === "sequence");
          const ftsIdx = decoded.effects.findIndex((e) => e.kind === "fts");
          expect(seqIdx).toBeGreaterThanOrEqual(0);
          expect(ftsIdx).toBe(decoded.effects.length - 1);
          expect(seqIdx).toBeLessThan(ftsIdx);
          const seqEff = decoded.effects[seqIdx];
          const ftsEff = decoded.effects[ftsIdx];
          expect(seqEff?.kind === "sequence" ? seqEff.reservedThrough : null).toBe(targetSeq + 1n);
          expect(ftsEff?.kind === "fts" ? ftsEff.invalidated : null).toBe(invalidate);

          // Reopen after crash and verify sequence next() continues from targetSeq + 1 and row survived.
          const reopened = await harness.reopen();
          reopened.installFtsRenderer(adapter);
          const view = reopened.pin();
          expect(await rowsOf(view, tableId)).toEqual([[1, "hello world"]]);
          view.release();
          const tx2 = await reopened.begin();
          const out = new BigInt64Array(1);
          await tx2.sequences.next(seqId, 1, { repr: "int64", values: out }, 0);
          tx2.rollback();
          expect(out[0]).toBe(targetSeq + 1n);
        } finally {
          await harness.close();
        }
      });
});

describe("R2: KeyDelta.addOrderedBatch OOM rollback safety with pre-existing leaves", () => {
  it("falls back safely when _ordered already has leaves so OOM rollback never corrupts state", () => {
    let limit = Infinity;
    let used = 0;
    const charge: Charge = {
      allocate(bytes) {
        if (used + bytes > limit) return false;
        used += bytes;
        return true;
      },
      free(bytes) {
        used -= bytes;
      },
    };
    const delta = new KeyDelta(charge);
    // Add key 10 with descending rowIds so _ordered materializes a leaf while _ascendingKeys stays true.
    const k10 = encodeIntKey(10);
    delta.add(k10, 0, k10.length, 2, 1, false);
    delta.add(k10, 0, k10.length, 1, 1, false);
    expect(delta.ascendingKeys).toBe(true);
    expect(delta.ordered()?.leafCount).toBeGreaterThan(0);

    // Build a strictly ascending batch of 100 5-byte INT keys > 10.
    const keys = new KeyBatch(FREE);
    encodeKeyBatch(
      "equality",
      [
        {
          vector: ints(Array.from({ length: 100 }, (_, i) => 100 + i)),
          direction: "asc",
          nulls: "first",
        },
      ],
      { length: 100, selection: null },
      keys,
    );

    // Tight budget: enough for initial array growth, but NOT enough for leaf splits.
    limit = used + 1200;
    const tookFast = delta.addOrderedBatch(keys.writer.bytes, keys.offsets, 100, 10, 2);
    expect(tookFast).toBe(false);
    expect(delta.entryCount).toBe(2);

    // Fallback per-entry add hits OOM partway through; rolling back via pop() must succeed cleanly.
    const before = delta.entryCount;
    let threw = false;
    try {
      for (let i = 0; i < 100; i++) {
        const s = keys.offsets[i] ?? 0;
        const e = keys.offsets[i + 1] ?? 0;
        delta.add(keys.writer.bytes, s, e, 10 + i, 2, false);
      }
    } catch (error) {
      expect(error).toBeInstanceOf(MemtableMemoryError);
      threw = true;
    }
    expect(threw).toBe(true);
    while (delta.entryCount > before) delta.pop(delta.entryCount - 1);
    expect(delta.entryCount).toBe(before);
    expect(delta.sorted(10).map((g) => g.entries.map((e) => e.rowId))).toEqual([[1, 2]]);
    delta.releaseCharge();
    expect(used).toBe(0);
  });
});

describe("R3: close() drain race against in-flight begin()", () => {
  it("does not deadlock or install a transaction when close() races an in-flight begin()", async () => {
    const harness = new Harness("strict", "sim", 4, undefined, { logRecycleBytes: 1 });
    const path = await harness.open();
    try {
      const t = await createTable(path, "t", [column("id", INT, false)]);
      await autocommit(path, (s) => s.table(t).insert(batch(ints([1])), null));

      // Launch begin() and immediately race close() against it.
      const beginning = path.begin();
      const closing = path.close();

      // Both must settle promptly (no deadlock). If begin() won the slot first, close() aborts/waits;
      // if close() drained first, begin() must reject with WritePathClosedError.
      const [beginResult] = await Promise.allSettled([beginning, closing]);
      if (beginResult.status === "fulfilled") {
        // If begin() obtained tx before close() set closed, close() rolled it back.
        expect(beginResult.value.state).toBe("rolledBack");
      } else {
        expect(beginResult.reason).toBeInstanceOf(WritePathClosedError);
      }
    } finally {
      await harness.close();
    }
  });
});

describe("R4: ON DELETE RESTRICT vs NO ACTION timing (PostgreSQL 23001 vs 23503)", () => {
  it("throws RestrictViolationError (23001) for RESTRICT and ForeignKeyViolationError (23503) for NO ACTION, and enforces RESTRICT immediately even when a replacement key is re-inserted in the same statement", async () => {
    const harness = new Harness();
    const path = await harness.open();
    try {
      const pRestrict = await createTable(path, "p_r", [column("id", INT, false)], {
        primaryKey: [0],
      });
      const cRestrict = await createTable(
        path,
        "c_r",
        [column("id", INT, false), column("p", INT)],
        {
          primaryKey: [0],
          foreignKeys: [
            {
              name: "fk_r",
              columns: [1],
              parentTableId: pRestrict,
              parentIndexId: "primary",
              onDelete: "restrict",
              enforced: true,
            },
          ],
        },
      );
      const pNoAction = await createTable(path, "p_n", [column("id", INT, false)], {
        primaryKey: [0],
      });
      const cNoAction = await createTable(
        path,
        "c_n",
        [column("id", INT, false), column("p", INT)],
        {
          primaryKey: [0],
          foreignKeys: [
            {
              name: "fk_n",
              columns: [1],
              parentTableId: pNoAction,
              parentIndexId: "primary",
              onDelete: "noAction",
              enforced: true,
            },
          ],
        },
      );

      await autocommit(path, async (s) => {
        await s.table(pRestrict).insert(batch(ints([1])), null);
        await s.table(cRestrict).insert(batch(ints([10]), ints([1])), null);
        await s.table(pNoAction).insert(batch(ints([1])), null);
        await s.table(cNoAction).insert(batch(ints([10]), ints([1])), null);
      });

      // Plain delete: PostgreSQL 18 raises 23001 for RESTRICT and 23503 for NO ACTION.
      await expect(
        autocommit(path, (s) => s.table(pRestrict).delete(batch(locators([0], pRestrict)), null)),
      ).rejects.toMatchObject({ name: "RestrictViolationError", sqlState: "23001" });
      await expect(
        autocommit(path, (s) => s.table(pNoAction).delete(batch(locators([0], pNoAction)), null)),
      ).rejects.toMatchObject({ name: "ForeignKeyViolationError", sqlState: "23503" });

      // Delete + re-insert of the same parent key in ONE statement:
      // NO ACTION succeeds (replacement key is live at statement end), while RESTRICT still rejects (23001).
      await autocommit(path, async (s) => {
        await s.table(pNoAction).delete(batch(locators([0], pNoAction)), null);
        await s.table(pNoAction).insert(batch(ints([1])), null);
      });
      await expect(
        autocommit(path, async (s) => {
          await s.table(pRestrict).delete(batch(locators([0], pRestrict)), null);
          await s.table(pRestrict).insert(batch(ints([1])), null);
        }),
      ).rejects.toMatchObject({ name: "RestrictViolationError", sqlState: "23001" });
    } finally {
      await harness.close();
    }
  });
});

describe("R5: addIndexDelta freeze undo entry & buildBulkOrder scratch charging", () => {
  it("rolls back a frozen memtable created by addIndexDelta during failed CREATE UNIQUE INDEX", async () => {
    // 2-row memtable cap so live memtable is full after 2 inserts; CREATE UNIQUE INDEX forces a freeze.
    const harness = new Harness("strict", "memory", 2);
    const path = await harness.open();
    try {
      const t = await createTable(path, "t", [column("id", INT, false), column("v", INT)]);
      // Insert 2 rows with duplicate `v = 7` to fill the 2-row live memtable.
      await autocommit(path, (s) => s.table(t).insert(batch(ints([1, 2]), ints([7, 7])), null));
      const vCol = need(path.catalog.table(t)?.columns[1]).id;
      const beforeMemtables = path.state().tables.get(t)?.memtables.length ?? 0;

      // CREATE UNIQUE INDEX fails on duplicate `7` and rolls back the statement including the freeze.
      await expect(
        autocommit(path, (s) =>
          s.changeCatalog({
            kind: "createIndex",
            index: { name: "u_v", tableId: t, columnIds: [vCol], unique: true, role: "secondary" },
          }),
        ),
      ).rejects.toThrow(UniqueViolationError);

      expect(path.state().tables.get(t)?.memtables.length).toBe(beforeMemtables);
    } finally {
      await harness.close();
    }
    expect(harness.governor.usedBytes).toBe(0);
  });

  it("charges buildBulkOrder scratch arrays and releases them cleanly on both success and OOM", () => {
    let limit = Infinity;
    let used = 0;
    let peak = 0;
    const charge: Charge = {
      allocate(bytes) {
        if (used + bytes > limit) return false;
        used += bytes;
        if (used > peak) peak = used;
        return true;
      },
      free(bytes) {
        used -= bytes;
        expect(used).toBeGreaterThanOrEqual(0);
      },
    };

    // Out-of-order keys with >64 duplicate entries on one key to force keyOrder + chain growth + flushBuf.
    const delta = new KeyDelta(charge);
    const keys = new KeyBatch(FREE);
    const values = Array.from({ length: 150 }, (_, i) => (i < 80 ? 50 : 150 - i));
    encodeKeyBatch(
      "equality",
      [{ vector: ints(values), direction: "asc", nulls: "first" }],
      { length: values.length, selection: null },
      keys,
    );
    delta.addUnorderedBatch(keys.writer.bytes, keys.offsets, values.length, 1, 0, 1);
    const beforeBuild = used;

    // Force OOM inside buildBulkOrder: scratch must be fully freed and ordered reset to null.
    limit = beforeBuild + 128 + 256;
    expect(() => delta.buildBulkOrder()).toThrow(MemtableMemoryError);
    expect(used).toBe(beforeBuild);
    expect(delta.ordered()).toBeNull();

    // Now succeed with sufficient headroom: peak exceeds settled usage (scratch was charged) and returns cleanly.
    limit = Infinity;
    peak = used;
    const estimate = delta.bulkOrderBytes();
    delta.buildBulkOrder();
    expect(peak - beforeBuild).toBeLessThanOrEqual(estimate);
    expect(peak).toBeGreaterThan(used);
    expect(delta.ordered()).not.toBeNull();
    delta.releaseCharge();
    expect(used).toBe(0);
  });
});

describe("R6: #validateAlterForeignKeys with newly added column and multi-segment streaming", () => {
  it("validates a foreign key referencing a newly added column with a DEFAULT across segments", async () => {
    const harness = new Harness("strict", "memory", 4);
    const path = await harness.open();
    try {
      const parent = await createTable(path, "p", [column("id", INT, false)], { primaryKey: [0] });
      const child = await createTable(path, "c", [column("id", INT, false)], { primaryKey: [0] });
      await autocommit(path, (s) => s.table(parent).insert(batch(ints([10])), null));
      // Insert 10 rows across multiple 4-row memtables.
      for (let i = 1; i <= 10; i++) {
        await autocommit(path, (s) => s.table(child).insert(batch(ints([i])), null));
      }

      // ALTER TABLE c ADD COLUMN p_ref INT DEFAULT 999 REFERENCES p(id): missing parent 999 must fail!
      const badTable = need(path.catalog.table(child));
      const existingIdCol = need(badTable.columns[0]);
      await expect(
        autocommit(path, (s) =>
          s.changeCatalog({
            kind: "alterTable",
            tableId: child,
            table: tableInput(
              "c",
              [
                { ...column("id", INT, false), id: existingIdCol.id },
                {
                  ...column("p_ref", INT, true),
                  missing: ints([999]),
                },
              ],
              {
                primaryKey: [0],
                foreignKeys: [
                  {
                    name: "fk_new_col",
                    columns: [1],
                    parentTableId: parent,
                    parentIndexId: "primary",
                    onDelete: "noAction",
                    enforced: true,
                  },
                ],
              },
            ),
          }),
        ),
      ).rejects.toThrow(ForeignKeyViolationError);

      // Same alter with DEFAULT 10 (present in parent) must succeed!
      await autocommit(path, (s) =>
        s.changeCatalog({
          kind: "alterTable",
          tableId: child,
          table: tableInput(
            "c",
            [
              { ...column("id", INT, false), id: existingIdCol.id },
              {
                ...column("p_ref", INT, true),
                missing: ints([10]),
              },
            ],
            {
              primaryKey: [0],
              foreignKeys: [
                {
                  name: "fk_new_col",
                  columns: [1],
                  parentTableId: parent,
                  parentIndexId: "primary",
                  onDelete: "noAction",
                  enforced: true,
                },
              ],
            },
          ),
        }),
      );
      expect(path.catalog.table(child)?.foreignKeys.length).toBe(1);
    } finally {
      await harness.close();
    }
  });
});

describe("R7: ChangeFeed.install drops pending and history on reset or owner mismatch", () => {
  it("drops pending and history without copying unreachable entries when #rekeyReset or #prepared !== owner", () => {
    let bytes = 0;
    const feed = ChangeFeed.create(
      {
        allocate: (n) => {
          bytes += n;
          return true;
        },
        free: (n) => {
          bytes -= n;
        },
      },
      0,
    );
    const rekey = {
      lsn: 0,
      tableId: 1,
      fromRowId: 1,
      toRowId: 2,
      keyChanged: true,
      kind: "update" as const,
      table: "items",
      columns: [{ name: "id", type: INT }],
      from: [new Uint8Array([1, 2, 3, 4])],
      to: [new Uint8Array([5, 6, 7, 8])],
      bytes: 64,
    };

    // Normal install stores rekey in history.
    feed.prepare("tx1", [{ kind: "deletes", tableId: 1, liveRekeys: [rekey] }]);
    feed.install("tx1", 10);
    expect(feed.historyBytes).toBe(64);
    expect(feed.rekeysSince(9, 10).rekeys.length).toBe(1);

    // Case 1: #rekeyReset is true (rekey followed by catalog DDL in same tx).
    feed.prepare("tx2", [
      { kind: "deletes", tableId: 1, liveRekeys: [{ ...rekey }] },
      { kind: "catalog" },
    ]);
    feed.install("tx2", 20);
    expect(feed.historyBytes).toBe(0);
    expect(bytes).toBe(CHANGE_FEED_BYTES);
    expect(feed.rekeysSince(10, 20)).toEqual({ reset: true, rekeys: [] });
    expect(feed.rekeysSince(20, 20)).toEqual({ reset: false, rekeys: [] });

    // Re-populate history, then prepare tx4 and install with mismatched owner "wrong".
    feed.prepare("tx3", [{ kind: "deletes", tableId: 1, liveRekeys: [{ ...rekey }] }]);
    feed.install("tx3", 30);
    expect(feed.historyBytes).toBe(64);

    feed.prepare("tx4", [{ kind: "deletes", tableId: 1, liveRekeys: [{ ...rekey }] }]);
    feed.install("wrong", 40);
    expect(feed.historyBytes).toBe(0);
    expect(bytes).toBe(CHANGE_FEED_BYTES);
    expect(feed.rekeysSince(30, 40)).toEqual({ reset: true, rekeys: [] });

    feed.close();
    expect(bytes).toBe(0);
  });
});

describe("P0: O(1) KeyDelta minSeq / maxSeq", () => {
  it("matches exact full scan across commits, restampRange, savepoint pops, and rollbacks", () => {
    const delta = new KeyDelta();
    const check = () => {
      let refMin = Infinity;
      let refMax = 0;
      for (let i = 0; i < delta.entryCount; i++) {
        const s = delta.seq(i);
        if (s < refMin) refMin = s;
        if (s > refMax) refMax = s;
      }
      expect(delta.minSeq()).toBe(refMin);
      expect(delta.maxSeq()).toBe(refMax);
    };

    check();
    // 50 single-row commits (the exact hot path!)
    for (let lsn = 1; lsn <= 50; lsn++) {
      const k = encodeIntKey(lsn);
      const e = delta.add(k, 0, k.length, lsn, PENDING_BASE + 1, false);
      check();
      delta.restampRange(e, e + 1, lsn);
      check();
    }
    // Multi-statement tx with savepoint rollback
    const start = delta.entryCount;
    for (let i = 0; i < 5; i++) {
      const k = encodeIntKey(1000 + i);
      delta.add(k, 0, k.length, 1000 + i, PENDING_BASE + 1 + (i % 3), false);
      check();
    }
    // Pop 2 entries (savepoint rollback)
    delta.pop(delta.entryCount - 1);
    check();
    delta.pop(delta.entryCount - 1);
    check();
    // Rollback remaining pending entries back to committed prefix
    while (delta.entryCount > start) {
      delta.pop(delta.entryCount - 1);
      check();
    }
    // Pop all committed entries
    while (delta.entryCount > 0) {
      delta.pop(delta.entryCount - 1);
      check();
    }
  });
});

describe("P1 & P6a: Fast PointProbePlan/PointProbeCursor and ordered ViewIndex.collect", () => {
  it("probes flushed runs with ~16 KiB minimumBytes for complete keys while keeping prefix fallback for partial composite keys", async () => {
    const harness = new Harness("strict", "memory", 16);
    const path = await harness.open();
    try {
      const t = await createTable(
        path,
        "items",
        [column("a", INT, false), column("b", INT, false), column("v", INT)],
        { primaryKey: [0, 1] },
      );
      const vCol = need(path.catalog.table(t)?.columns[2]).id;
      await autocommit(path, (s) =>
        s.changeCatalog({
          kind: "createIndex",
          index: { name: "idx_v", tableId: t, columnIds: [vCol], unique: false, role: "secondary" },
        }),
      );
      // Insert 48 rows across 3 flushed runs + keep a 4th live memtable with updates/deletes.
      for (let g = 0; g < 3; g++) {
        const as = Array.from({ length: 16 }, (_, i) => g * 4 + (i % 4));
        const bs = Array.from({ length: 16 }, (_, i) => Math.floor(i / 4));
        const vs = Array.from({ length: 16 }, (_, i) => i % 5);
        await autocommit(path, (s) => s.table(t).insert(batch(ints(as), ints(bs), ints(vs)), null));
      }
      await path.quiesce();
      // Add live delta entries + delete one flushed row.
      await autocommit(path, (s) =>
        s.table(t).insert(batch(ints([99]), ints([1]), ints([0])), null),
      );

      const view = path.pin();
      const pkId = need(path.catalog.table(t)?.primaryKey);
      const secId = need(path.catalog.table(t)?.indexes.find((i) => i.name === "idx_v")).id;
      const pkIndex = view.index(t, pkId);
      const secIndex = view.index(t, secId);

      // 1. Complete composite unique key over flushed runs: ~16 KiB minimumBytes (not 2.125 MiB!)
      const fullPkKey = encodeCompositeIntKey(5, 2);
      const pkPlan = pkIndex.planProbe(fullPkKey);
      expect(pkPlan.minimumBytes).toBeLessThanOrEqual(16 * 1024);

      const gov = new Governor(4 * 1024 * 1024);
      const grant = await gov.admit({
        label: "point-probe-test",
        minimumBytes: 16 * 1024,
        spillable: false,
      });
      const pkCur = pkPlan.open({ budget: grant, signal: new AbortController().signal });
      const out = new Float64Array(8);
      const n1 = await pkCur.next(out);
      expect(n1).toBe(1);
      expect(await pkCur.next(out)).toBe(0);
      pkCur.close();

      // 2. Non-unique secondary keys stay on bounded StreamingRangeCursor so high-duplicate keys
      // never accumulate unbounded row IDs in memory.
      const secKey = encodeIntKey(0);
      const secPlan = secIndex.planProbe(secKey);
      expect(secPlan.minimumBytes).toBeGreaterThan(16 * 1024);
      const secGrant = await gov.admit({
        label: "sec-probe-test",
        minimumBytes: secPlan.minimumBytes,
        spillable: false,
      });
      const secCur = secPlan.open({ budget: secGrant, signal: new AbortController().signal });
      const gotSec: number[] = [];
      for (;;) {
        const n = await secCur.next(out);
        if (n === 0) break;
        for (let i = 0; i < n; i++) gotSec.push(need(out[i]));
      }
      secCur.close();
      secGrant.close();
      expect(gotSec.length).toBeGreaterThan(1);
      for (let i = 1; i < gotSec.length; i++)
        expect(need(gotSec[i])).toBeGreaterThan(need(gotSec[i - 1]));

      // 3. Partial composite prefix key MUST fall back to range scan and return all 4 rows for a=5.
      const partialPrefix = encodeIntKey(5);
      const prefixPlan = pkIndex.planProbe(partialPrefix);
      expect(prefixPlan.minimumBytes).toBeGreaterThan(16 * 1024);
      const collected = await pkIndex.collect(prefixRange(partialPrefix));
      expect(collected.length).toBe(4);

      grant.close();
      view.release();
    } finally {
      await harness.close();
    }
  });
});

describe("P2/P4/P6b: Post-NULL vectorized append, warm KeyWriter, and batched ON UPDATE CASCADE", () => {
  it("handles ColumnChunk.append with validity bitmaps and post-NULL non-null batches cleanly", () => {
    const chunk = new ColumnChunk(INT);
    // Append a batch with NULLs
    const withNulls = ints([10, null, 30, null]);
    chunk.append(withNulls, null, 0, 4);
    expect(chunk.length).toBe(4);
    expect(chunk.nullCount).toBe(2);
    // Append a non-null batch after NULLs exist
    const nonNulls = ints([40, 50, 60]);
    chunk.append(nonNulls, null, 0, 3);
    expect(chunk.length).toBe(7);
    expect(chunk.nullCount).toBe(2);
    // Truncate back to 1 (clearing a NULL slot at 1) and re-append non-null values
    chunk.truncate(1);
    expect(chunk.length).toBe(1);
    chunk.append(ints([20, 21, 22]), null, 0, 3);
    expect(chunk.length).toBe(4);
    const view = chunk.view();
    expect(view.validity).not.toBeNull();
    for (let i = 0; i < 4; i++) {
      expect(((view.validity?.[i >>> 5] ?? 0) & (1 << (i & 31))) !== 0).toBe(true);
    }
  });

  it("keeps KeyWriter warm up to KEY_WRITER_WARM_BYTES and shrinks oversized buffers back to initialBytes", () => {
    let allocated = 0;
    const charge: Charge = {
      allocate(n) {
        allocated += n;
        return true;
      },
      free(n) {
        allocated -= n;
      },
    };
    const writer = new KeyWriter(4096, charge);
    writer.escaped(new Uint8Array(12_000).fill(0x41), 0, 12_000);
    const warmLen = writer.bytes.length;
    expect(warmLen).toBeGreaterThan(4096);
    expect(warmLen).toBeLessThanOrEqual(KEY_WRITER_WARM_BYTES);
    writer.reset();
    expect(writer.bytes.length).toBe(warmLen);
    expect(allocated).toBe(warmLen);

    // Oversized > 64 KiB shrinks back to 4096
    writer.escaped(new Uint8Array(100_000).fill(0x41), 0, 100_000);
    expect(writer.bytes.length).toBeGreaterThan(KEY_WRITER_WARM_BYTES);
    writer.reset();
    expect(writer.bytes.length).toBe(4096);
    expect(allocated).toBe(4096);
    writer.close();
    expect(allocated).toBe(0);
  });

  it("batches ON UPDATE CASCADE (#follow) across many child rows and multiple parents", async () => {
    const harness = new Harness();
    const path = await harness.open();
    try {
      const p = await createTable(path, "p", [column("id", INT, false)], { primaryKey: [0] });
      const c = await createTable(path, "c", [column("id", INT, false), column("p", INT)], {
        primaryKey: [0],
        foreignKeys: [
          {
            name: "fk",
            columns: [1],
            parentTableId: p,
            parentIndexId: "primary",
            onDelete: "cascade",
            onUpdate: "follow",
            enforced: true,
          },
        ],
      });
      await autocommit(path, (s) => s.table(p).insert(batch(ints([1, 2])), null));
      const cIds = Array.from({ length: 40 }, (_, i) => i + 1);
      const cRefs = Array.from({ length: 40 }, (_, i) => (i % 2 === 0 ? 1 : 2));
      await autocommit(path, (s) => s.table(c).insert(batch(ints(cIds), ints(cRefs)), null));

      const pCol = need(path.catalog.table(p)?.columns[0]).id;
      await autocommit(path, (s) =>
        s.table(p, { assigned: [pCol] }).update(batch(locators([0, 1], p), ints([10, 20])), null),
      );
      const view = path.pin();
      const childRows = (await rowsOf(view, c)).sort((a, b) => Number(a[0]) - Number(b[0]));
      view.release();
      expect(childRows).toEqual(cIds.map((id, i) => [id, i % 2 === 0 ? 10 : 20]));
    } finally {
      await harness.close();
    }
  });

  it("round-trips isCompleteEqualityKey across all indexable types and rejects partial/null/corrupt keys", () => {
    const encoder = new TextEncoder();
    const cases: Array<{
      readonly parts: Parameters<typeof encodeEqualityKey>[0];
      readonly types: Parameters<typeof isCompleteEqualityKey>[1];
    }> = [
      { parts: [{ type: { kind: "bool" }, value: true }], types: [{ kind: "bool" }] },
      { parts: [{ type: INT, value: -42 }], types: [INT] },
      { parts: [{ type: { kind: "date" }, value: 19_000 }], types: [{ kind: "date" }] },
      {
        parts: [{ type: { kind: "int64" }, value: 9_000_000_000_000n }],
        types: [{ kind: "int64" }],
      },
      { parts: [{ type: { kind: "float64" }, value: -0.5 }], types: [{ kind: "float64" }] },
      {
        parts: [{ type: TEXT, value: new Uint8Array([97, 0, 98, 0, 0, 99]) }],
        types: [TEXT],
      },
      {
        parts: [{ type: { kind: "uuid" }, value: new Uint8Array(16).fill(0xab) }],
        types: [{ kind: "uuid" }],
      },
      {
        parts: [{ type: { kind: "interval" }, value: { months: 2, days: 3, micros: 500n } }],
        types: [{ kind: "interval" }],
      },
      {
        parts: [
          {
            type: { kind: "decimal", precision: 10, scale: 2 },
            value: { coefficient: -12345n, scale: 2 },
          },
          {
            type: { kind: "decimal", precision: 10, scale: 2 },
            value: { coefficient: 0n, scale: 2, special: "NaN" },
          },
          {
            type: { kind: "enum", name: "color", labels: ["red", "blue"] },
            value: encoder.encode("blue"),
          },
        ],
        types: [
          { kind: "decimal", precision: 10, scale: 2 },
          { kind: "decimal", precision: 10, scale: 2 },
          { kind: "enum", name: "color", labels: ["red", "blue"] },
        ],
      },
    ];
    for (const { parts, types } of cases) {
      const encoded = encodeEqualityKey(parts);
      expect(isCompleteEqualityKey(encoded, types)).toBe(true);
      // Every proper prefix must be rejected.
      for (let len = 0; len < encoded.length; len++) {
        expect(isCompleteEqualityKey(encoded.subarray(0, len), types)).toBe(false);
      }
      // Trailing bytes must be rejected.
      const extra = new Uint8Array(encoded.length + 1);
      extra.set(encoded);
      expect(isCompleteEqualityKey(extra, types)).toBe(false);
    }
    // Null component must be rejected as a complete equality key.
    expect(isCompleteEqualityKey(encodeEqualityKey([{ type: INT, value: null }]), [INT])).toBe(
      false,
    );
    // Partial composite prefix must be rejected.
    const prefixOnly = encodeEqualityKey([{ type: INT, value: 7 }]);
    expect(isCompleteEqualityKey(prefixOnly, [INT, TEXT])).toBe(false);
  });

  it("throws TypeError in gatherExactColumn on layout mismatch instead of silently writing 0", () => {
    const intVec = ints([1, 2, 3]);
    expect(() =>
      gatherExactColumn(TEXT, 3, (slot, out) => {
        sourceSlot(intVec, slot, out);
      }),
    ).toThrow(TypeError);
  });
});
