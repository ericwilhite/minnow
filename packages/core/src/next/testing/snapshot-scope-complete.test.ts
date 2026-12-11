/** Wave 5 Lane 3: Portable snapshot scope completeness across all 5 newly wired capabilities:
 * closed-set allowedValues, managed tables/views, triggers, offline CHECK evaluation, and FTS.
 */
// eslint-disable-next-line no-restricted-imports -- Test-only GC access for the heap measurement.
import { setFlagsFromString } from "node:v8";
// eslint-disable-next-line no-restricted-imports -- Test-only GC access for the heap measurement.
import { runInNewContext } from "node:vm";
import { describe, expect, it } from "vitest";
import { ftsDef } from "../access/fts-def.js";
import { ftsPreparedEntries, readFtsJournal, walkFtsJournal } from "../format/fts-journal.js";
import { walkFtsTree } from "../format/fts-storage.js";
import { decodeManifestRoot } from "../format/manifest-codec.js";
import {
  SnapshotKind,
  SnapshotStreamReader,
  SnapshotStreamWriter,
  snapshotCrc32,
  snapshotNumbers,
} from "../format/snapshot.js";
import { MAX_INDEXED_STRING_CHARACTERS } from "../full-text.js";
import { Governor } from "../memory/governor.js";
import {
  createSnapshotCheckValidator,
  createSnapshotFtsRenderer,
} from "../owner/snapshot-check.js";
import type { BlobRef } from "../storage/extents.js";
import { decodeCatalogStream, encodeCatalogStream } from "../write/catalog-stream.js";
import { exportSnapshot } from "../write/snapshot-capture.js";
import {
  decodeSnapshotCatalogHeader,
  encodeSnapshotCatalogHeader,
} from "../write/snapshot-catalog.js";
import { loadSnapshot } from "../write/snapshot-load.js";
import { snapshotBlob } from "../write/snapshot-source.js";
import { snapshotTestTarget } from "../write/snapshot-test-support.js";
import {
  Harness,
  autocommit,
  batch,
  column,
  INT,
  ints,
  rowsOf,
  tableInput,
  texts,
} from "../write/test-support.js";
import { ownerCatalog, snapshotOwner } from "./snapshot-owner-support.js";

/** Rewrites the portable catalog inside an archive with valid frame CRCs. */
async function rewriteCatalog(
  bytes: Uint8Array,
  mutate: (data: Record<string, unknown>) => void,
): Promise<Uint8Array> {
  const governor = new Governor(16 << 20),
    grant = await governor.admit({
      label: "rewrite archive catalog",
      minimumBytes: 8 << 20,
      spillable: false,
    });
  const parts: Uint8Array[] = [];
  const reader = await SnapshotStreamReader.open(
    (async function* () {
      yield bytes;
    })(),
    grant,
  );
  const writer = await SnapshotStreamWriter.open(
    { id: reader.header.id, sourceLsn: reader.header.sourceLsn },
    { write: (chunk) => void parts.push(chunk.slice()) },
    grant,
  );
  const catalogParts: Uint8Array[] = [];
  try {
    for await (const frame of reader.frames()) {
      if (frame.kind === SnapshotKind.footer) continue;
      if (frame.kind === SnapshotKind.catalogPart) {
        catalogParts.push(frame.payload.slice());
        continue;
      }
      if (frame.kind === SnapshotKind.catalogEnd) {
        const whole = new Uint8Array(catalogParts.reduce((n, p) => n + p.length, 0));
        let at = 0;
        for (const p of catalogParts) {
          whole.set(p, at);
          at += p.length;
        }
        const header = decodeSnapshotCatalogHeader(whole.subarray(0, 24)),
          data = decodeCatalogStream(whole.subarray(24, 24 + header.length));
        mutate(data as unknown as Record<string, unknown>);
        const native = encodeCatalogStream(data);
        const body = new Uint8Array(whole.length - header.length + native.length);
        encodeSnapshotCatalogHeader(native.length, header.count, body.subarray(0, 24));
        body.set(native, 24);
        body.set(whole.subarray(24 + header.length), 24 + native.length);
        await writer.frame(SnapshotKind.catalogPart, frame.objectId, 1, body);
        const end = new Uint8Array(16);
        snapshotNumbers([body.length, 0], end);
        new DataView(end.buffer).setUint32(8, snapshotCrc32(body), true);
        await writer.frame(SnapshotKind.catalogEnd, frame.objectId, 2, end);
        continue;
      }
      await writer.frame(frame.kind, frame.objectId, frame.partIndex, frame.payload);
    }
    await writer.finish();
  } finally {
    reader.close();
    writer.close();
    grant.close();
  }
  expect(governor.usedBytes).toBe(0);
  const out = new Uint8Array(parts.reduce((n, p) => n + p.length, 0));
  let offset = 0;
  for (const p of parts) {
    out.set(p, offset);
    offset += p.length;
  }
  return out;
}

/** Collects all reconstructed FTS documents and term postings from a published checkpoint chain. */
async function collectReconstructedFts(h: Harness): Promise<{
  readonly checkpoint: BlobRef | null;
  readonly staged: BlobRef | null;
  readonly documents: Array<{
    readonly ftsId: number;
    readonly id: number;
    readonly length: number;
    readonly renderable: boolean;
  }>;
  readonly postings: Map<string, Array<{ readonly id: number; readonly frequency: number }>>;
  readonly invalidations: number[];
}> {
  const rootBytes = h.space.root;
  if (rootBytes === null) throw new Error("Missing durable root");
  const grant = await h.governor.admit({
    label: "inspect reconstructed FTS",
    minimumBytes: 8 << 20,
    spillable: false,
  });
  const documents: Array<{ ftsId: number; id: number; length: number; renderable: boolean }> = [];
  const postings = new Map<string, Array<{ id: number; frequency: number }>>();
  const invalidations: number[] = [];
  try {
    const parsed = decodeManifestRoot(rootBytes, grant);
    try {
      const checkpoint = parsed.value.fts.checkpoint;
      const staged = parsed.value.fts.staged;
      let ref = checkpoint;
      while (ref !== null) {
        const held = await readFtsJournal(ref, grant, h.space);
        try {
          const page = held.value;
          if (page.kind !== "checkpoint") throw new Error("Expected FTS checkpoint page");
          for await (const entry of ftsPreparedEntries(page.staged, grant, h.space)) {
            if (entry.kind === "invalidate") {
              invalidations.push(entry.ftsId);
              continue;
            }
            if (entry.kind !== "insert") continue;
            for await (const event of walkFtsTree(entry.documents.ref, grant, h.space, undefined, {
              kind: "ftsDocuments",
              bounds: entry.documents,
            })) {
              if (event.kind === "ftsDocuments" && event.value.kind === "leaf") {
                for (let i = 0; i < event.value.ids.length; i++) {
                  documents.push({
                    ftsId: entry.ftsId,
                    id: event.value.ids[i] ?? 0,
                    length: event.value.lengths[i] ?? 0,
                    renderable: (event.value.renderable[i] ?? 0) === 1,
                  });
                }
              }
            }
            if (entry.terms !== null) {
              for await (const event of walkFtsTree(entry.terms.ref, grant, h.space, undefined, {
                kind: "ftsTerms",
                bounds: entry.terms,
              })) {
                if (event.kind === "ftsTerms" && event.value.kind === "leaf") {
                  for (const termEntry of event.value.entries) {
                    const key = `${String(entry.ftsId)}:${termEntry.term}`;
                    const list = postings.get(key) ?? [];
                    for await (const postEvent of walkFtsTree(
                      termEntry.postings.ref,
                      grant,
                      h.space,
                      undefined,
                      { kind: "ftsPostings", bounds: termEntry.postings },
                    )) {
                      if (postEvent.kind === "ftsPostings" && postEvent.value.kind === "leaf") {
                        for (let i = 0; i < postEvent.value.ids.length; i++) {
                          list.push({
                            id: postEvent.value.ids[i] ?? 0,
                            frequency: postEvent.value.frequencies[i] ?? 0,
                          });
                        }
                      }
                    }
                    postings.set(key, list);
                  }
                }
              }
            }
          }
          ref = page.previous;
        } finally {
          held.release();
        }
      }
      return { checkpoint, staged, documents, postings, invalidations };
    } finally {
      grant.free(parsed.charge);
    }
  } finally {
    grant.close();
  }
}

describe("portable snapshot scope completeness", () => {
  it("round-trips closed-set allowedValues and refuses disallowed imported values before publication", async () => {
    const source = await snapshotOwner("OPFS", "closed-set-source"),
      target = await snapshotOwner("OPFS", "closed-set-target");
    try {
      const from = await source.current.connect(),
        into = await target.current.connect();
      const sourcePath = source.current.path.writePath;
      await autocommit(sourcePath, (st) =>
        st.changeCatalog({
          kind: "createTable",
          table: tableInput("tickets", [
            column("id", INT, false),
            {
              ...column("status", { kind: "text" }),
              declared: {
                ...column("status", { kind: "text" }).declared,
                enumValues: ["open", "closed", "é"],
              },
              allowedValues: ["open", "closed", "é"],
            },
          ]),
        }),
      );
      await from.query("INSERT INTO tickets VALUES (1, 'open'), (2, 'é'), (3, NULL)");
      await into.query("CREATE TABLE keep_me (v INT)");
      await into.query("INSERT INTO keep_me VALUES (42)");
      const oldId = target.current.engine.databaseId;

      const archive = await from.exportSnapshot();
      // Build a checksum-valid archive whose catalog narrows allowedValues so 'é' is disallowed.
      const violating = await rewriteCatalog(archive, (data) => {
        const table = (data.tables as Array<Record<string, unknown>>)[0];
        if (!table) throw new Error("missing tickets table");
        const col = (table.columns as Array<Record<string, unknown>>)[1];
        if (!col) throw new Error("missing status column");
        col.allowedValues = ["open", "closed"];
        col.declared = {
          ...(col.declared as Record<string, unknown>),
          enumValues: ["open", "closed"],
        };
      });
      await expect(into.importSnapshot(violating)).rejects.toMatchObject({
        code: "MINNOW_SNAPSHOT_FORMAT",
      });
      await target.current.reconnect(into);
      expect(target.current.engine.databaseId).toBe(oldId);
      expect((await into.query("SELECT v FROM keep_me")).rows()).toEqual([[42]]);

      // Valid archive imports cleanly and preserves allowedValues enforcement across reopen.
      await into.importSnapshot(archive);
      const fresh = await target.current.connect();
      expect((await fresh.query("SELECT id, status FROM tickets ORDER BY id")).rows()).toEqual([
        [1, "open"],
        [2, "é"],
        [3, null],
      ]);
      await fresh.query("INSERT INTO tickets VALUES (4, 'closed')");
      await expect(fresh.query("INSERT INTO tickets VALUES (5, 'invalid')")).rejects.toThrow();

      const reopened = await target.restart(),
        again = await reopened.connect();
      expect((await again.query("SELECT id, status FROM tickets ORDER BY id")).rows()).toEqual([
        [1, "open"],
        [2, "é"],
        [3, null],
        [4, "closed"],
      ]);
      expect(
        reopened.path.writePath.catalog.tableByName("tickets")?.columns[1]?.allowedValues,
      ).toEqual(["open", "closed", "é"]);
      await expect(again.query("INSERT INTO tickets VALUES (6, 'nope')")).rejects.toThrow();
    } finally {
      await target.close();
      await source.close();
    }
  }, 60_000);

  it("round-trips managed tables and managed views cleanly across reopen", async () => {
    const source = await snapshotOwner("IndexedDB", "managed-source"),
      target = await snapshotOwner("IndexedDB", "managed-target");
    try {
      const from = await source.current.connect(),
        into = await target.current.connect();
      const sourcePath = source.current.path.writePath;
      await autocommit(sourcePath, (st) =>
        st.changeCatalog({
          kind: "createTable",
          table: {
            ...tableInput("managed_items", [
              column("id", INT, false),
              column("label", { kind: "text" }),
            ]),
            managed: true,
          },
        }),
      );
      await from.query("INSERT INTO managed_items VALUES (1, 'alpha'), (2, 'beta')");
      await autocommit(sourcePath, (st) =>
        st.changeCatalog({
          kind: "createView",
          view: {
            name: "managed_view",
            bodySql: "SELECT id, label FROM managed_items WHERE id >= 1",
            managed: true,
          },
        }),
      );

      const expectedCatalog = await ownerCatalog(from);
      const bytes = await from.exportSnapshot();
      await into.importSnapshot(bytes);

      const fresh = await target.current.connect();
      expect(await ownerCatalog(fresh)).toEqual(expectedCatalog);
      expect(target.current.path.writePath.catalog.tableByName("managed_items")?.managed).toBe(
        true,
      );
      expect(
        target.current.path.writePath.catalog.views.find((v) => v.name === "managed_view")?.managed,
      ).toBe(true);
      expect((await fresh.query("SELECT id, label FROM managed_view ORDER BY id")).rows()).toEqual([
        [1, "alpha"],
        [2, "beta"],
      ]);
      await fresh.query("INSERT INTO managed_items VALUES (3, 'gamma')");

      const reopened = await target.restart(),
        again = await reopened.connect();
      expect(reopened.path.writePath.catalog.tableByName("managed_items")?.managed).toBe(true);
      expect(
        reopened.path.writePath.catalog.views.find((v) => v.name === "managed_view")?.managed,
      ).toBe(true);
      expect((await again.query("SELECT id, label FROM managed_view ORDER BY id")).rows()).toEqual([
        [1, "alpha"],
        [2, "beta"],
        [3, "gamma"],
      ]);
    } finally {
      await target.close();
      await source.close();
    }
  }, 60_000);

  it("preserves triggers without firing during import, then fires them on post-import writes and reopen", async () => {
    const source = await snapshotOwner("OPFS", "trigger-source"),
      target = await snapshotOwner("OPFS", "trigger-target");
    try {
      const from = await source.current.connect(),
        into = await target.current.connect();
      await from.query("CREATE TABLE items (id INT PRIMARY KEY, label TEXT)");
      await from.query("CREATE TABLE audit (item_id INT, label TEXT)");
      await from.query(
        "CREATE TRIGGER log_items AFTER INSERT ON items BEGIN INSERT INTO audit VALUES (NEW.id, NEW.label); END",
      );
      await from.query("INSERT INTO items VALUES (1, 'first'), (2, 'second')");
      expect(
        (await from.query("SELECT item_id, label FROM audit ORDER BY item_id")).rows(),
      ).toEqual([
        [1, "first"],
        [2, "second"],
      ]);

      const bytes = await from.exportSnapshot();
      await into.importSnapshot(bytes);

      const fresh = await target.current.connect();
      // Triggers must NOT have fired during snapshot import (no duplicate audit rows).
      expect(
        (await fresh.query("SELECT item_id, label FROM audit ORDER BY item_id")).rows(),
      ).toEqual([
        [1, "first"],
        [2, "second"],
      ]);

      // Post-import write fires the restored trigger.
      await fresh.query("INSERT INTO items VALUES (3, 'third')");
      expect(
        (await fresh.query("SELECT item_id, label FROM audit ORDER BY item_id")).rows(),
      ).toEqual([
        [1, "first"],
        [2, "second"],
        [3, "third"],
      ]);

      // Trigger remains active after reopen.
      const reopened = await target.restart(),
        again = await reopened.connect();
      await again.query("INSERT INTO items VALUES (4, 'fourth')");
      expect(
        (await again.query("SELECT item_id, label FROM audit ORDER BY item_id")).rows(),
      ).toEqual([
        [1, "first"],
        [2, "second"],
        [3, "third"],
        [4, "fourth"],
      ]);
    } finally {
      await target.close();
      await source.close();
    }
  }, 60_000);

  it("evaluates CHECK constraints offline (3-valued logic pass, violation/error refusal, low-level scope error)", async () => {
    const source = await snapshotOwner("OPFS", "check-source"),
      target = await snapshotOwner("OPFS", "check-target");
    try {
      const from = await source.current.connect(),
        into = await target.current.connect();
      await from.query(
        "CREATE TABLE orders (id INT PRIMARY KEY, qty INT CHECK (qty >= 0), note TEXT, max_qty INT, CHECK (qty <= max_qty))",
      );
      // Include NULLs: SQL 3-valued logic allows UNKNOWN (NULL) to pass CHECK constraints.
      await from.query(
        "INSERT INTO orders VALUES (1, 5, 'ok', 10), (2, NULL, 'null qty', 10), (3, 7, 'null max', NULL)",
      );
      await into.query("CREATE TABLE preserved (v INT)");
      await into.query("INSERT INTO preserved VALUES (99)");
      const oldId = target.current.engine.databaseId;

      const archive = await from.exportSnapshot();

      // Mutant 2 killer: tamper catalog CHECK so existing row (qty=5) violates it -> refused before publication.
      const violating = await rewriteCatalog(archive, (data) => {
        const table = (data.tables as Array<Record<string, unknown>>)[0];
        if (!table) throw new Error("missing orders table");
        const checks = table.checks as Array<Record<string, unknown>>;
        if (!checks[0]) throw new Error("missing first check");
        checks[0].conditionSql = "qty >= 100";
      });
      await expect(into.importSnapshot(violating)).rejects.toMatchObject({
        code: "MINNOW_SNAPSHOT_FORMAT",
      });
      await target.current.reconnect(into);
      expect(target.current.engine.databaseId).toBe(oldId);
      expect((await into.query("SELECT v FROM preserved")).rows()).toEqual([[99]]);

      // Evaluation error inside CHECK (division by zero on qty - 5 = 0) also refuses before publication.
      const evalError = await rewriteCatalog(archive, (data) => {
        const table = (data.tables as Array<Record<string, unknown>>)[0];
        if (!table) throw new Error("missing orders table");
        const checks = table.checks as Array<Record<string, unknown>>;
        if (!checks[0]) throw new Error("missing first check");
        checks[0].conditionSql = "10 / (qty - 5) > 0";
      });
      await expect(into.importSnapshot(evalError)).rejects.toMatchObject({
        code: "MINNOW_SNAPSHOT_FORMAT",
      });
      await target.current.reconnect(into);
      expect(target.current.engine.databaseId).toBe(oldId);
      expect((await into.query("SELECT v FROM preserved")).rows()).toEqual([[99]]);

      // Valid archive imports cleanly via streaming API and enforces CHECK on subsequent writes & reopen.
      await into.importSnapshotStream(
        (async function* () {
          for (let at = 0; at < archive.length; at += 193) yield archive.subarray(at, at + 193);
        })(),
      );
      const fresh = await target.current.connect();
      expect(
        (await fresh.query("SELECT id, qty, note, max_qty FROM orders ORDER BY id")).rows(),
      ).toEqual([
        [1, 5, "ok", 10],
        [2, null, "null qty", 10],
        [3, 7, "null max", null],
      ]);
      await fresh.query("INSERT INTO orders VALUES (4, 0, 'zero', 0)");
      await expect(fresh.query("INSERT INTO orders VALUES (5, -1, 'neg', 10)")).rejects.toThrow();
      await expect(fresh.query("INSERT INTO orders VALUES (6, 20, 'over', 10)")).rejects.toThrow();

      const reopened = await target.restart(),
        again = await reopened.connect();
      expect((await again.query("SELECT id, qty FROM orders ORDER BY id")).rows()).toEqual([
        [1, 5],
        [2, null],
        [3, 7],
        [4, 0],
      ]);
      await expect(again.query("INSERT INTO orders VALUES (7, -2, 'bad', 10)")).rejects.toThrow();

      // Low-level loadSnapshot without checkValidator refuses cleanly with MINNOW_SNAPSHOT_SCOPE (no TODO).
      const low = new Harness("strict", "memory");
      try {
        await low.open();
        await low.close();
        const loader = new Governor(32 << 20);
        let opens = 0;
        const rejection = await loadSnapshot(
          snapshotBlob(new Blob([archive.slice()])),
          () => {
            opens++;
            return snapshotTestTarget(low, 0, true);
          },
          loader,
        ).then(
          () => null,
          (error: unknown) => error,
        );
        expect(rejection).toMatchObject({ code: "MINNOW_SNAPSHOT_SCOPE" });
        expect((rejection as Error).message).not.toContain("TODO");
        expect(opens).toBe(0);
        expect(loader.usedBytes).toBe(0);

        // Passing createSnapshotCheckValidator() succeeds at low level too.
        await loadSnapshot(
          snapshotBlob(new Blob([archive.slice()])),
          () => snapshotTestTarget(low, 0, true),
          loader,
          { checkValidator: createSnapshotCheckValidator() },
        );
        expect(loader.usedBytes).toBe(0);
        await low.reopen();
        const pin = low.path.pin();
        try {
          expect(await rowsOf(pin, 1)).toHaveLength(3);
        } finally {
          pin.release();
        }
        await low.space.audit();
      } finally {
        await low.close();
      }
    } finally {
      await target.close();
      await source.close();
    }
  }, 60_000);

  it("reconstructs FTS postings/checkpoints on import, serves search, handles writes/reopen/audit/invalidation/cancel", async () => {
    const source = await snapshotOwner("OPFS", "fts-source"),
      target = await snapshotOwner("OPFS", "fts-target");
    try {
      const from = await source.current.connect(),
        into = await target.current.connect();
      await from.query("CREATE TABLE docs (id INT PRIMARY KEY, body TEXT, code INT)");
      const sourcePath = source.current.path.writePath;
      const docsTable = sourcePath.catalog.tableByName("docs");
      if (!docsTable) throw new Error("missing docs table");
      const bodyCol = docsTable.columns.find((c) => c.name === "body");
      const codeCol = docsTable.columns.find((c) => c.name === "code");
      if (!bodyCol || !codeCol) throw new Error("missing docs columns");
      await autocommit(sourcePath, (st) =>
        st.changeCatalog({ kind: "createFts", fts: ftsDef(1, docsTable.id, bodyCol.id) }),
      );
      await autocommit(sourcePath, (st) =>
        st.changeCatalog({ kind: "createFts", fts: ftsDef(2, docsTable.id, codeCol.id) }),
      );
      await from.query(
        "INSERT INTO docs VALUES (1, 'alpha beta alpha', 101), (2, 'gamma delta', 202), (3, NULL, 303), (4, '', 404)",
      );

      // Seed target with an older FTS table to prove replacement retires old FTS cleanly too.
      await into.query("CREATE TABLE old_docs (id INT PRIMARY KEY, body TEXT)");
      const oldTable = target.current.path.writePath.catalog.tableByName("old_docs");
      if (!oldTable) throw new Error("missing old_docs");
      const oldBodyCol = oldTable.columns[1];
      if (!oldBodyCol) throw new Error("missing old_docs body column");
      await autocommit(target.current.path.writePath, (st) =>
        st.changeCatalog({
          kind: "createFts",
          fts: ftsDef(1, oldTable.id, oldBodyCol.id),
        }),
      );
      await into.query("INSERT INTO old_docs VALUES (1, 'retired legacy document')");
      await target.current.path.writePath.recycleLog();

      const archive = await from.exportSnapshot();
      await into.importSnapshot(archive);

      const fresh = await target.current.connect();
      // Immediate SQL FTS MATCH and BM25 queries after import.
      expect(
        (
          await fresh.query("SELECT id, MATCH(body) AGAINST 'alpha' m FROM docs ORDER BY id")
        ).rows(),
      ).toEqual([
        [1, true],
        [2, false],
        [3, null],
        [4, false],
      ]);
      expect(
        (
          await fresh.query("SELECT id FROM docs WHERE MATCH(body) AGAINST 'gamma' ORDER BY id")
        ).rows(),
      ).toEqual([[2]]);
      const ranked = (
        await fresh.query(
          "SELECT id, BM25(body) AGAINST 'alpha' s FROM docs WHERE MATCH(body) AGAINST 'alpha'",
        )
      ).rows();
      expect(ranked).toHaveLength(1);
      expect(ranked[0]?.[0]).toBe(1);
      expect(Number(ranked[0]?.[1])).toBeGreaterThan(0);

      // Subsequent write + recycle + reopen preserves FTS search & checkpoint chain.
      await fresh.query("INSERT INTO docs VALUES (5, 'alpha epsilon', 505)");
      await target.current.path.writePath.recycleLog();
      const reopened = await target.restart(),
        again = await reopened.connect();
      expect(
        (
          await again.query("SELECT id FROM docs WHERE MATCH(body) AGAINST 'alpha' ORDER BY id")
        ).rows(),
      ).toEqual([[1], [5]]);
      expect(reopened.path.writePath.catalog.fts).toHaveLength(2);

      // Low-level verification: inspect exact reconstructed postings/documents + space.audit() + walkFtsJournal.
      // This directly kills Mutant 3 (skipping FTS postings reconstruction).
      const low = new Harness("strict", "memory");
      try {
        await low.open();
        await low.close();
        const loader = new Governor(32 << 20);
        await loadSnapshot(
          snapshotBlob(new Blob([archive.slice()])),
          () => snapshotTestTarget(low, 0, true),
          loader,
          { ftsRenderer: createSnapshotFtsRenderer() },
        );
        expect(loader.usedBytes).toBe(0);

        await low.reopen();
        const ftsState = await collectReconstructedFts(low);
        expect(ftsState.checkpoint).not.toBeNull();
        expect(ftsState.staged).toBeNull();
        expect(ftsState.invalidations).toEqual([]);
        // Verify exact reconstructed document lengths & renderable flags for ftsId=1 (body).
        const bodyDocs = ftsState.documents
          .filter((d) => d.ftsId === 1)
          .sort((a, b) => a.id - b.id);
        expect(bodyDocs).toEqual([
          { ftsId: 1, id: 1, length: 3, renderable: true },
          { ftsId: 1, id: 2, length: 2, renderable: true },
          { ftsId: 1, id: 3, length: 0, renderable: false },
          { ftsId: 1, id: 4, length: 0, renderable: true },
        ]);
        // Verify exact reconstructed term postings for both text (ftsId=1) and integer (ftsId=2).
        expect(ftsState.postings.get("1:alpha")).toEqual([{ id: 1, frequency: 2 }]);
        expect(ftsState.postings.get("1:beta")).toEqual([{ id: 1, frequency: 1 }]);
        expect(ftsState.postings.get("1:gamma")).toEqual([{ id: 2, frequency: 1 }]);
        expect(ftsState.postings.get("1:delta")).toEqual([{ id: 2, frequency: 1 }]);
        expect(ftsState.postings.get("2:101")).toEqual([{ id: 1, frequency: 1 }]);
        expect(ftsState.postings.get("2:202")).toEqual([{ id: 2, frequency: 1 }]);
        expect(ftsState.postings.get("2:303")).toEqual([{ id: 3, frequency: 1 }]);
        expect(ftsState.postings.get("2:404")).toEqual([{ id: 4, frequency: 1 }]);

        // Verify full reachability walk and storage audit.
        const walkGrant = await low.governor.admit({
          label: "walk reconstructed FTS",
          minimumBytes: 4 << 20,
          spillable: false,
        });
        const checkpointRef = ftsState.checkpoint;
        if (checkpointRef === null) throw new Error("missing FTS checkpoint");
        try {
          let walked = 0;
          for await (const _ of walkFtsJournal(checkpointRef, true, walkGrant, low.space)) {
            void _;
            walked++;
          }
          expect(walked).toBeGreaterThan(4);
        } finally {
          walkGrant.close();
        }
        await low.space.audit();

        // Subsequent write + recycle + reopen on the low-level harness keeps FTS checkpoint chain valid.
        low.path.installFtsRenderer(createSnapshotFtsRenderer());
        await autocommit(low.path, (st) =>
          st.table(1).insert(batch(ints([5]), texts(["zeta alpha"]), ints([505])), null),
        );
        await low.path.recycleLog();
        await low.reopen();
        await low.space.audit();

        // Cancellation test during FTS load leaves zero leaked bytes and preserves old root.
        const abort = new AbortController();
        const reason = new Error("cancel FTS import");
        abort.abort(reason);
        const lsnBefore = low.path.appliedLsn;
        await low.close();
        await expect(
          loadSnapshot(
            snapshotBlob(new Blob([archive.slice()])),
            () => snapshotTestTarget(low, lsnBefore, false),
            loader,
            {
              replace: true,
              signal: abort.signal,
              ftsRenderer: createSnapshotFtsRenderer(),
            },
          ),
        ).rejects.toBe(reason);
        expect(loader.usedBytes).toBe(0);
        await low.reopen();
        const pin = low.path.pin();
        try {
          expect(await rowsOf(pin, 1)).toHaveLength(5);
        } finally {
          pin.release();
        }
        await low.space.audit();
      } finally {
        await low.close();
      }
    } finally {
      await target.close();
      await source.close();
    }
  }, 60_000);

  it("handles oversized FTS values by invalidating the binding cleanly without rejecting legal rows", async () => {
    const src = new Harness("strict", "memory"),
      dst = new Harness("strict", "memory");
    try {
      const srcPath = await src.open();
      await autocommit(srcPath, (st) =>
        st.changeCatalog({
          kind: "createTable",
          table: tableInput("articles", [column("id", INT), column("body", { kind: "text" })]),
        }),
      );
      await autocommit(srcPath, (st) =>
        st.changeCatalog({ kind: "createFts", fts: ftsDef(1, 1, 2) }),
      );
      const huge = "word ".repeat(Math.ceil((MAX_INDEXED_STRING_CHARACTERS + 64) / 5));
      await autocommit(srcPath, (st) =>
        st.table(1).insert(batch(ints([1, 2]), texts(["normal text", huge])), null),
      );
      const exportGrant = await src.governor.admit({
        label: "export oversized FTS",
        minimumBytes: 8 << 20,
        spillable: false,
      });
      const parts: Array<Uint8Array<ArrayBuffer>> = [];
      try {
        await exportSnapshot(
          srcPath,
          new Uint8Array(16).fill(7),
          { write: (chunk) => void parts.push(chunk.slice()) },
          exportGrant,
        );
      } finally {
        exportGrant.close();
      }

      await dst.open();
      await dst.close();
      // Tighter governor cap exercises retry + growth alongside FTS reconstruction.
      const loader = new Governor(24 << 20);
      await loadSnapshot(
        snapshotBlob(new Blob(parts)),
        () => snapshotTestTarget(dst, 0, true),
        loader,
        { ftsRenderer: createSnapshotFtsRenderer() },
      );
      expect(loader.usedBytes).toBe(0);
      await dst.reopen();
      const pin = dst.path.pin();
      try {
        expect(await rowsOf(pin, 1)).toEqual([
          [1, "normal text"],
          [2, huge],
        ]);
      } finally {
        pin.release();
      }
      const ftsState = await collectReconstructedFts(dst);
      expect(ftsState.checkpoint).not.toBeNull();
      expect(ftsState.invalidations).toEqual([1]);
      await dst.space.audit();
    } finally {
      await dst.close();
      await src.close();
    }
  }, 60_000);

  it("detaches retained FTS terms so 256 NFKC-expanded rows do not retain ~32 MiB of uncharged heap", async () => {
    setFlagsFromString("--expose_gc");
    const gc = runInNewContext("gc") as () => void;
    const src = new Harness("strict", "memory"),
      dst = new Harness("strict", "memory");
    try {
      const srcPath = await src.open();
      await autocommit(srcPath, (st) =>
        st.changeCatalog({
          kind: "createTable",
          table: tableInput("nfkc_docs", [column("id", INT), column("body", { kind: "text" })]),
        }),
      );
      await autocommit(srcPath, (st) =>
        st.changeCatalog({ kind: "createFts", fts: ftsDef(1, 1, 2) }),
      );
      // 256 rows right at the 16,384-character limit: U+2057 expands 4x under NFKC (~128 KiB UTF-16
      // per row), followed by one 20-char token (>=13 chars so V8 sliced strings would pin the parent).
      const prefix = "\u2057".repeat(16363);
      const ids = Array.from({ length: 256 }, (_, i) => i + 1);
      const bodies = ids.map((id) => `${prefix} token${String(id).padStart(15, "0")}`);
      await autocommit(srcPath, (st) => st.table(1).insert(batch(ints(ids), texts(bodies)), null));
      const exportGrant = await src.governor.admit({
        label: "export nfkc FTS",
        minimumBytes: 16 << 20,
        spillable: false,
      });
      const parts: Array<Uint8Array<ArrayBuffer>> = [];
      try {
        await exportSnapshot(
          srcPath,
          new Uint8Array(16).fill(9),
          { write: (chunk) => void parts.push(chunk.slice()) },
          exportGrant,
        );
      } finally {
        exportGrant.close();
      }
      await src.close();

      await dst.open();
      await dst.close();
      const baseRenderer = createSnapshotFtsRenderer();
      let seen = 0;
      let baselineHeap = 0;
      let peakDeltaBytes = 0;
      const measuringRenderer = {
        ...baseRenderer,
        render(flat: Parameters<typeof baseRenderer.render>[0], row: number): string | undefined {
          seen += 1;
          if (seen === 1) {
            gc();
            gc();
            baselineHeap = process.memoryUsage().heapUsed;
          } else if (seen === 256) {
            // 255 rows are currently retained in SnapshotFtsBuilder's block postings array while
            // every rowAccount has closed; detached terms must not pin the 255 x ~128 KiB parents.
            gc();
            gc();
            peakDeltaBytes = process.memoryUsage().heapUsed - baselineHeap;
          }
          return baseRenderer.render(flat, row);
        },
      };

      const loader = new Governor(32 << 20);
      await loadSnapshot(
        snapshotBlob(new Blob(parts)),
        () => snapshotTestTarget(dst, 0, true),
        loader,
        { ftsRenderer: measuringRenderer },
      );
      expect(seen).toBe(256);
      expect(loader.usedBytes).toBe(0);
      // Without detaching terms, 255 x 128 KiB parent strings retain ~32 MiB on the V8 heap.
      expect(peakDeltaBytes).toBeLessThan(8 << 20);

      await dst.reopen();
      const ftsState = await collectReconstructedFts(dst);
      expect(ftsState.checkpoint).not.toBeNull();
      expect(ftsState.invalidations).toEqual([]);
      expect(ftsState.documents).toHaveLength(256);
      expect(ftsState.postings.get("1:token000000000000256")).toEqual([{ id: 256, frequency: 1 }]);
      await dst.space.audit();
    } finally {
      await dst.close();
      await src.close();
    }
  }, 60_000);

  it("preserves raw UTF-16 code units (including lone surrogates) in reconstructed FTS terms", async () => {
    const src = new Harness("strict", "memory"),
      dst = new Harness("strict", "memory");
    try {
      const srcPath = await src.open();
      await autocommit(srcPath, (st) =>
        st.changeCatalog({
          kind: "createTable",
          table: tableInput("astral_docs", [column("id", INT), column("body", { kind: "text" })]),
        }),
      );
      await autocommit(srcPath, (st) =>
        st.changeCatalog({ kind: "createFts", fts: ftsDef(1, 1, 2) }),
      );
      // 33 UTF-16 code units ("a" + 16 Gothic astral letters): tokenize() slices to 32 units,
      // cutting mid-surrogate-pair so the trailing unit is a lone high surrogate (U+D800).
      const astralWord = `a${"𐌰".repeat(16)}`;
      const expectedTerm = astralWord.slice(0, 32);
      expect(expectedTerm.charCodeAt(31)).toBe(0xd800);
      await autocommit(srcPath, (st) =>
        st.table(1).insert(batch(ints([1]), texts([astralWord])), null),
      );
      const exportGrant = await src.governor.admit({
        label: "export astral FTS",
        minimumBytes: 16 << 20,
        spillable: false,
      });
      const parts: Array<Uint8Array<ArrayBuffer>> = [];
      try {
        await exportSnapshot(
          srcPath,
          new Uint8Array(16).fill(11),
          { write: (chunk) => void parts.push(chunk.slice()) },
          exportGrant,
        );
      } finally {
        exportGrant.close();
      }
      await src.close();

      await dst.open();
      await dst.close();
      const loader = new Governor(32 << 20);
      await loadSnapshot(
        snapshotBlob(new Blob(parts)),
        () => snapshotTestTarget(dst, 0, true),
        loader,
        { ftsRenderer: createSnapshotFtsRenderer() },
      );
      expect(loader.usedBytes).toBe(0);

      await dst.reopen();
      const ftsState = await collectReconstructedFts(dst);
      expect(ftsState.checkpoint).not.toBeNull();
      expect(ftsState.invalidations).toEqual([]);
      expect(ftsState.documents).toHaveLength(1);
      const expectedKey = `1:${expectedTerm}`;
      expect(ftsState.postings.has(expectedKey)).toBe(true);
      expect(ftsState.postings.get(expectedKey)).toEqual([{ id: 1, frequency: 1 }]);
      const [storedKey] = ftsState.postings.keys();
      expect(storedKey).toBe(expectedKey);
      expect(storedKey?.charCodeAt(storedKey.length - 1)).toBe(0xd800);
      await dst.space.audit();
    } finally {
      await dst.close();
      await src.close();
    }
  }, 60_000);
});
