/** Cancellation/producer cleanup, quota, corruption and scope through the owner snapshot API. */
import fc from "fast-check";
import { expect, it } from "vitest";
import { seedsFor } from "../../testing/seeds.js";
import { createReach, SNAPSHOT_OWNER_FAILURE_REACH } from "../../testing/reach.js";
import {
  SnapshotKind,
  SnapshotStreamReader,
  SnapshotStreamWriter,
  snapshotCrc32,
  snapshotNumbers,
} from "../format/snapshot.js";
import { Governor } from "../memory/governor.js";
import { snapshotOwner } from "./snapshot-owner-support.js";

async function unsupportedCatalogVersion(bytes: Uint8Array): Promise<Uint8Array> {
  const governor = new Governor(8 << 20),
    grant = await governor.admit({
      label: "rewrite scope fixture",
      minimumBytes: 4 << 20,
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
        const body = new Uint8Array(catalogParts.reduce((n, p) => n + p.length, 0));
        let at = 0;
        for (const p of catalogParts) {
          body.set(p, at);
          at += p.length;
        }
        // Bump MCAT logical stream version (offset 24 + 4) to an unsupported future version.
        new DataView(body.buffer, body.byteOffset, body.byteLength).setUint16(28, 99, true);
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
  const out = new Uint8Array(parts.reduce((n, p) => n + p.length, 0));
  let offset = 0;
  for (const p of parts) {
    out.set(p, offset);
    offset += p.length;
  }
  return out;
}

for (const seed of seedsFor("next-snapshot-owner-failures", [0xb2e5, 0xb2e6]))
  it(`failed public transfers preserve the target and retry ${String(seed)}`, async () => {
    const reach = createReach("snapshot owner failures", SNAPSHOT_OWNER_FAILURE_REACH);
    await fc.assert(
      fc.asyncProperty(
        fc.constantFrom("cancel", "quota", "corrupt", "scope"),
        fc.integer({ min: 1, max: 999 }),
        async (mode, value) => {
          reach.beginHistory();
          for (const kind of ["OPFS", "IndexedDB"] as const) {
            const source = await snapshotOwner(kind, "failure-source"),
              target = await snapshotOwner(kind, "failure-target");
            try {
              const from = await source.current.connect(),
                into = await target.current.connect();
              await from.query("CREATE TABLE t (v INT)");
              await from.query("INSERT INTO t VALUES ($1)", [value]);
              await into.query("CREATE TABLE t (v INT)");
              await into.query("INSERT INTO t VALUES ($1)", [-value]);
              await target.current.path.writePath.recycleLog();
              const oldId = target.current.engine.databaseId,
                bytes = await from.exportSnapshot(),
                copy = bytes.slice();
              if (mode === "cancel") {
                const abort = new AbortController(),
                  reason = new Error("stop public load");
                let started!: () => void,
                  returned = false;
                const entered = new Promise<void>((resolve) => {
                  started = resolve;
                });
                const input: AsyncIterable<Uint8Array> = {
                  [Symbol.asyncIterator]() {
                    return {
                      next() {
                        started();
                        return new Promise<IteratorResult<Uint8Array>>(() => undefined);
                      },
                      return() {
                        returned = true;
                        return new Promise<IteratorResult<Uint8Array>>(() => undefined);
                      },
                    };
                  },
                };
                const pending = into.importSnapshotStream(input, { signal: abort.signal });
                const outcome = pending.then(
                  () => ({ error: null }),
                  (error: unknown) => ({ error }),
                );
                await entered;
                abort.abort(reason);
                expect(await outcome).toEqual({ error: reason });
                expect(returned).toBe(true);
                reach.reach("stalled input cancelled");
                reach.reach("unbounded return ignored");
                await target.current.reconnect(into);
              } else if (mode === "quota") {
                target.failSpool();
                await expect(into.importSnapshot(bytes)).rejects.toMatchObject({
                  code: "MINNOW_STORE_QUOTA",
                });
                reach.reach("quota refused");
                await target.current.reconnect(into);
              } else if (mode === "corrupt") {
                const corrupt = bytes.slice();
                corrupt[corrupt.length - 1] = (corrupt[corrupt.length - 1] ?? 0) ^ 1;
                await expect(into.importSnapshot(corrupt)).rejects.toMatchObject({
                  code: "MINNOW_SNAPSHOT_FORMAT",
                });
                reach.reach("corruption refused");
                await target.current.reconnect(into);
              } else {
                const unsupported = await unsupportedCatalogVersion(bytes);
                await expect(into.importSnapshot(unsupported)).rejects.toMatchObject({
                  code: "MINNOW_SNAPSHOT_SCOPE",
                });
                reach.reach("scope refused");
                await target.current.reconnect(into);
              }
              expect(target.current.engine.databaseId).toBe(oldId);
              expect((await into.query("SELECT v FROM t")).rows()).toEqual([[-value]]);
              expect((await from.query("SELECT v FROM t")).rows()).toEqual([[value]]);
              expect(bytes).toEqual(copy);
              reach.reach("old target and source intact");
              await into.importSnapshot(bytes);
              const fresh = await target.current.connect();
              expect((await fresh.query("SELECT v FROM t")).rows()).toEqual([[value]]);
              reach.reach("retry completes");
              reach.reach(kind);
            } finally {
              await target.close();
              await source.close();
            }
          }
        },
      ),
      {
        seed,
        numRuns: 8,
        examples: [
          ["cancel", 1],
          ["quota", 2],
          ["corrupt", 3],
          ["scope", 4],
        ],
      },
    );
    reach.assertReached();
  }, 180000);
