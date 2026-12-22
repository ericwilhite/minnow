import { Catalog } from "./catalog.js";
import { decodeJson, need } from "./bytes.js";
import type { CatalogStreamData } from "./catalog-stream.js";
import { ByteReader } from "../format/bytes.js";
import { encodeCatalogPage, encodeCatalogRoot } from "../format/catalog-pages.js";
import { decodeListPage, encodeListPage, LIST_PAGE_EXTENTS } from "../storage/extent-list.js";
import type { BlobRef } from "../storage/extents.js";
import { xxHash32 } from "../hash/xxhash32.js";
import { MANIFEST_FORMAT_VERSION } from "../durable-format.js";
/** Current-metadata bootstrap over unchanged value-page payloads, not a next-to-next upgrade.
 * Archived root slots are discarded. Current and independently bundled current writers own
 * the continuing-writer tests; archived writers/roots are used only for explicit refusal. */
import { build } from "esbuild";
import { mkdtemp, writeFile, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath, pathToFileURL } from "node:url";
import { SimBackend, SimLocks, type SimDisk } from "../storage/sim-disk.js";
import {
  decodeGroupIndex,
  decodeGroupPage,
  decodeGroupRoot,
  encodeGroupIndex,
  encodeGroupPage,
  encodeGroupRoot,
  encodeManifestRoot,
} from "../format/manifest-codec.js";
import { readDirectoryFixture } from "./directory-frozen.js";
import { DirectoryFiles, type DirectoryImage } from "./directory-fixture-files.js";
import type { openDirectory } from "./directory-compat-api.js";
/** Current-format test metadata over unchanged packed value-page payloads.
 * Never loaded as a migration; old root slots are discarded before these are freshly encoded. */
import type { ManifestRoot } from "../format/manifest.js";
export const DIRECTORY_RECIPES = {
  "packed-0": {
    formatVersion: MANIFEST_FORMAT_VERSION,
    databaseId: 1n,
    fts: { checkpoint: null, staged: null },
    sequence: 2,
    epoch: 1,
    log: {
      salt: 378410529,
      firstLsn: 2,
      rootSequence: 2,
    },
    globalLsn: 1,
    catalogVersion: 2,
    catalog: {
      extent: {
        offset: 8192,
        length: 679,
      },
      offset: 0,
      length: 679,
      checksum: 2957321151,
    },
    nextTableId: 2,
    sequences: [],
    tables: [
      {
        tableId: 1,
        schemaVersion: 1,
        nextRowId: 1,
        flushedThroughLsn: 1,
        truncatedThroughLsn: 0,
        liveRowCount: 0,
        groups: {
          extent: {
            offset: 0,
            length: 0,
          },
          offset: 0,
          length: 0,
          checksum: 0,
        },
        groupCount: 0,
        staged: [],
        keyIndex: null,
        secondaryIndexes: [],
        statistics: null,
      },
    ],
    clients: [],
    extentList: [
      {
        blob: {
          extent: {
            offset: 12288,
            length: 32,
          },
          offset: 0,
          length: 32,
          checksum: 613664295,
        },
        first: 8192,
        count: 1,
      },
    ],
  },
  "packed-4095": {
    formatVersion: MANIFEST_FORMAT_VERSION,
    databaseId: 1n,
    fts: { checkpoint: null, staged: null },
    sequence: 3,
    epoch: 1,
    log: {
      salt: 2069787747,
      firstLsn: 3,
      rootSequence: 3,
    },
    globalLsn: 2,
    catalogVersion: 2,
    catalog: {
      extent: {
        offset: 33648640,
        length: 679,
      },
      offset: 0,
      length: 679,
      checksum: 2957321151,
    },
    nextTableId: 2,
    sequences: [],
    tables: [
      {
        tableId: 1,
        schemaVersion: 1,
        nextRowId: 4096,
        flushedThroughLsn: 2,
        truncatedThroughLsn: 0,
        liveRowCount: 4095,
        groups: {
          extent: {
            offset: 33640448,
            length: 32,
          },
          offset: 0,
          length: 32,
          checksum: 3338744856,
        },
        groupCount: 4095,
        staged: [],
        keyIndex: null,
        secondaryIndexes: [],
        statistics: {
          extent: {
            offset: 33644544,
            length: 34,
          },
          offset: 0,
          length: 34,
          checksum: 1396776289,
        },
      },
    ],
    clients: [],
    extentList: [
      {
        blob: {
          extent: {
            offset: 33652736,
            length: 65552,
          },
          offset: 0,
          length: 65552,
          checksum: 3070741974,
        },
        first: 8192,
        count: 4096,
      },
      {
        blob: {
          extent: {
            offset: 33722368,
            length: 65552,
          },
          offset: 0,
          length: 65552,
          checksum: 3550003529,
        },
        first: 16785408,
        count: 4096,
      },
      {
        blob: {
          extent: {
            offset: 33792000,
            length: 48,
          },
          offset: 0,
          length: 48,
          checksum: 1679828674,
        },
        first: 33644544,
        count: 2,
      },
    ],
  },
  "packed-4099": {
    formatVersion: MANIFEST_FORMAT_VERSION,
    databaseId: 1n,
    fts: { checkpoint: null, staged: null },
    sequence: 3,
    epoch: 1,
    log: {
      salt: 2809723960,
      firstLsn: 3,
      rootSequence: 3,
    },
    globalLsn: 2,
    catalogVersion: 2,
    catalog: {
      extent: {
        offset: 33681408,
        length: 679,
      },
      offset: 0,
      length: 679,
      checksum: 2957321151,
    },
    nextTableId: 2,
    sequences: [],
    tables: [
      {
        tableId: 1,
        schemaVersion: 1,
        nextRowId: 4100,
        flushedThroughLsn: 2,
        truncatedThroughLsn: 0,
        liveRowCount: 4099,
        groups: {
          extent: {
            offset: 33673216,
            length: 47,
          },
          offset: 0,
          length: 47,
          checksum: 3160694728,
        },
        groupCount: 4099,
        staged: [],
        keyIndex: null,
        secondaryIndexes: [],
        statistics: {
          extent: {
            offset: 33677312,
            length: 34,
          },
          offset: 0,
          length: 34,
          checksum: 1102165933,
        },
      },
    ],
    clients: [],
    extentList: [
      {
        blob: {
          extent: {
            offset: 33685504,
            length: 65552,
          },
          offset: 0,
          length: 65552,
          checksum: 3070741974,
        },
        first: 8192,
        count: 4096,
      },
      {
        blob: {
          extent: {
            offset: 33755136,
            length: 65552,
          },
          offset: 0,
          length: 65552,
          checksum: 2615667190,
        },
        first: 16785408,
        count: 4096,
      },
      {
        blob: {
          extent: {
            offset: 33824768,
            length: 176,
          },
          offset: 0,
          length: 176,
          checksum: 2211226632,
        },
        first: 33562624,
        count: 10,
      },
    ],
  },
} satisfies Record<string, ManifestRoot>;
export interface RawDirectoryImage {
  readonly epoch: number;
  readonly files: ReadonlyArray<readonly [string, Uint8Array]>;
}

/** Fast base64 -> standalone Uint8Array without `Uint8Array.from`'s per-byte JS iterator loop. */
function decodeBase64Bytes(b64: string): Uint8Array {
  const buf = Buffer.from(b64, "base64");
  const out = new Uint8Array(buf.byteLength);
  out.set(buf);
  return out;
}

const readyRaw = new Map<string, Promise<RawDirectoryImage>>();
const ready = new Map<string, Promise<DirectoryImage>>();

export function currentDirectoryRawFixture(
  name: keyof typeof DIRECTORY_RECIPES,
): Promise<RawDirectoryImage> {
  let image = readyRaw.get(name);
  if (image !== undefined) return image;
  image = (async () => {
    const source = await readDirectoryFixture(name);
    const files = new DirectoryFiles();
    files.epoch = source.epoch;
    for (const [key, b64] of Object.entries(source.files)) {
      if (key === "root-0" || key === "root-1") continue;
      const bytes = decodeBase64Bytes(b64);
      files.files.set(key, { bytes, size: bytes.length, holder: null });
    }
    const backend = new SimBackend(files as unknown as SimDisk, "handle", {
      locks: new SimLocks(),
    });
    const lease = await backend.acquire();
    try {
      const session = await backend.open(lease);
      try {
        const recipe = DIRECTORY_RECIPES[name];
        const stored = files.files.get("data");
        if (!stored) throw new Error("Missing physical directory payload");
        const raw = (ref: BlobRef) =>
          stored.bytes.subarray(
            ref.extent.offset + ref.offset,
            ref.extent.offset + ref.offset + ref.length,
          );
        // Test-only bootstrap, not an upgrade: archive roots are discarded above. Reuse only
        // the frozen value-page payloads. Definitions are fresh current-writer input, and the
        // current writer creates the new MCAT tree/list; ordinary open never accepts old JSON.
        const legacy = decodeJson(raw(recipe.catalog)) as CatalogStreamData;
        const data = Catalog.fromStored({
          ...legacy,
          // These archived JSON recipes predate FTS and triggers. Supply current logical
          // declarations, never defaults in the ordinary stored decoder or an old-root upgrade
          // path.
          fts: [],
          triggers: [],
          counters: { ...legacy.counters, nextFtsId: 1, nextTriggerId: 1 },
        }).encode();
        let extents = recipe.extentList
          .flatMap((page) => decodeListPage(raw(page.blob), page))
          .filter((ref) => ref.offset !== recipe.catalog.extent.offset);
        let at = Math.ceil(stored.size / 4096) * 4096;
        const put = async (bytes: Uint8Array): Promise<BlobRef> => {
          const extent = { offset: at, length: bytes.length };
          at += Math.ceil(bytes.length / 4096) * 4096;
          await session.writeData(extent.offset, bytes);
          return { extent, offset: 0, length: bytes.length, checksum: xxHash32(bytes) };
        };
        // Only ordinary value/directory pages remain unchanged. The archived one-column
        // roots predate A1's optional reference: materialize fresh CURRENT metadata here,
        // never teach ordinary open to accept an unreleased predecessor's grammar.
        const table = need(recipe.tables[0]);
        const removed = new Set<number>();
        let groups = table.groups;
        if (table.groupCount !== 0) {
          const free = { allocate: () => true, free: () => undefined };
          const pages = decodeGroupIndex(raw(table.groups), free).value;
          removed.add(table.groups.extent.offset);
          const packed = new Map<number, Array<{ index: number; bytes: Uint8Array }>>();
          for (const [index, entry] of pages.entries()) {
            const values = decodeGroupPage(raw(entry.ref), free).value;
            for (const group of values) {
              const old = raw(group.root);
              // The archived root has neither `decodedBytes` (after the row count) nor the last
              // column's aggregate flag: both absent, a zero byte each.
              const reader = new ByteReader(old);
              reader.u32();
              reader.u8();
              for (let extents = reader.uint(); extents > 0; extents--) {
                reader.uint();
                reader.uint();
              }
              reader.uint();
              const expanded = new Uint8Array(old.length + 2);
              expanded.set(old.subarray(0, reader.at));
              expanded.set(old.subarray(reader.at), reader.at + 1);
              const current = decodeGroupRoot(expanded, free).value;
              if (
                current.rowCount !== 1 ||
                current.columns.length !== 1 ||
                current.columns[0]?.type.kind !== "int32" ||
                current.columns[0].aggregateSummary !== null
              )
                throw new Error("Unexpected archived one-column INT root recipe");
              removed.add(group.root.extent.offset);
              const root = await put(encodeGroupRoot(current));
              extents.push(root.extent);
              Object.assign(group, { root });
            }
            removed.add(entry.ref.extent.offset);
            const sharing = packed.get(entry.ref.extent.offset) ?? [];
            sharing.push({ index, bytes: encodeGroupPage(values) });
            packed.set(entry.ref.extent.offset, sharing);
          }
          // Preserve the original pages' shared-extent relationship, which is a campaign
          // dimension (packed-4099 has two directory pages in one extent).
          for (const sharing of packed.values()) {
            const bytes = new Uint8Array(sharing.reduce((sum, part) => sum + part.bytes.length, 0));
            let offset = 0;
            for (const part of sharing) {
              bytes.set(part.bytes, offset);
              offset += part.bytes.length;
            }
            const whole = await put(bytes);
            extents.push(whole.extent);
            offset = 0;
            for (const part of sharing) {
              Object.assign(need(pages[part.index]), {
                ref: {
                  extent: whole.extent,
                  offset,
                  length: part.bytes.length,
                  checksum: xxHash32(part.bytes),
                },
              });
              offset += part.bytes.length;
            }
          }
          groups = await put(encodeGroupIndex(pages));
          extents.push(groups.extent);
        }
        extents = extents.filter((extent) => !removed.has(extent.offset));
        const page = await put(encodeCatalogPage({ offset: 0, data }));
        const catalog = await put(
          encodeCatalogRoot({
            depth: 0,
            bytes: data.length,
            pages: 1,
            children: [{ ref: page, bytes: data.length, pages: 1 }],
          }),
        );
        extents.push(page.extent, catalog.extent);
        extents.sort((a, b) => a.offset - b.offset);
        const extentList: Array<ManifestRoot["extentList"][number]> = [];
        for (let i = 0; i < extents.length; i += LIST_PAGE_EXTENTS) {
          const values = extents.slice(i, i + LIST_PAGE_EXTENTS),
            first = values[0];
          if (!first) throw new Error("Empty current directory fixture list");
          extentList.push({
            blob: await put(encodeListPage(values)),
            first: first.offset,
            count: values.length,
          });
        }
        const root = { ...recipe, catalog, extentList, tables: [{ ...table, groups }] };
        // Both slots are fresh current publications. No old root parser or converter runs.
        for (let step = 1; step <= 2; step++)
          await session.publish(
            encodeManifestRoot({ ...root, epoch: lease.epoch, sequence: root.sequence + step }),
          );
      } finally {
        await session.close();
      }
    } finally {
      await lease.release();
    }
    return {
      epoch: files.epoch,
      files: [...files.files].map(([key, c]) => [key, c.bytes.slice(0, c.size)] as const),
    };
  })();
  readyRaw.set(name, image);
  return image;
}

export function currentDirectoryFixture(
  name: keyof typeof DIRECTORY_RECIPES,
): Promise<DirectoryImage> {
  let image = ready.get(name);
  if (image !== undefined) return image;
  image = currentDirectoryRawFixture(name).then((raw) => ({
    epoch: raw.epoch,
    files: Object.fromEntries(
      raw.files.map(([key, bytes]) => [key, Buffer.from(bytes).toString("base64")]),
    ),
  }));
  ready.set(name, image);
  return image;
}
/** Independent current module graph: only native files/locks cross its boundary. */
export async function directoryPeer() {
  const scratch = await mkdtemp(join(tmpdir(), "minnow-directory-current-"));
  try {
    const result = await build({
      entryPoints: [fileURLToPath(new URL("./directory-compat-api.ts", import.meta.url))],
      platform: "node",
      target: "node22",
      format: "esm",
      bundle: true,
      write: false,
    });
    const file = join(scratch, "current.mjs");
    await writeFile(file, need(result.outputFiles[0]).contents);
    const current = (await import(/* @vite-ignore */ pathToFileURL(file).href)) as {
      openDirectory: typeof openDirectory;
    };
    return {
      open: current.openDirectory,
      dispose: () => rm(scratch, { recursive: true, force: true }),
    };
  } catch (error) {
    await rm(scratch, { recursive: true, force: true });
    throw error;
  }
}
