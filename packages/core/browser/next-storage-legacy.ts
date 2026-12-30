/** Frozen 0.x databases in real browser storage: write one, open it with 1.0, compare every byte. */
import {
  hydrateLegacyIdb,
  hydrateLegacyOpfs,
  type LegacyIdbFixture,
  type LegacyOpfsFixture,
} from "../src/next/storage/legacy-0x-fixtures.test-support.js";

/** Each directory, file, database and record of this origin, with its content as text. */
export type StorageImage = ReadonlyArray<readonly [path: string, content: string]>;

const hex = (bytes: Uint8Array): string =>
  Array.from(bytes, (byte) => byte.toString(16).padStart(2, "0")).join("");

async function opfsImage(
  directory: FileSystemDirectoryHandle,
  prefix: string,
): Promise<Array<[string, string]>> {
  const image: Array<[string, string]> = [];
  for await (const [name, handle] of directory.entries()) {
    const path = `${prefix}/${name}`;
    if (handle.kind === "directory") {
      image.push([path, "directory"]);
      image.push(...(await opfsImage(handle as FileSystemDirectoryHandle, path)));
    } else {
      const file = await (handle as FileSystemFileHandle).getFile();
      image.push([path, hex(new Uint8Array(await file.arrayBuffer()))]);
    }
  }
  return image;
}

function recordText(value: unknown): string {
  return JSON.stringify(value, (_key, part: unknown) => {
    if (part instanceof ArrayBuffer) return { buffer: hex(new Uint8Array(part)) };
    if (part instanceof Uint8Array) return { bytes: hex(part) };
    if (typeof part === "bigint") return { bigint: String(part) };
    return part;
  });
}

function settled<T>(request: IDBRequest<T>): Promise<T> {
  return new Promise((resolve, reject) => {
    request.onsuccess = () => resolve(request.result);
    request.onerror = () => reject(request.error ?? new Error("An IndexedDB request failed"));
  });
}

async function indexedDbImage(): Promise<Array<[string, string]>> {
  const image: Array<[string, string]> = [];
  for (const { name, version } of await indexedDB.databases()) {
    if (name === undefined) continue;
    image.push([`idb:${name}`, `version ${String(version)}`]);
    const database = await settled(indexedDB.open(name));
    try {
      for (const storeName of Array.from(database.objectStoreNames)) {
        const store = database.transaction(storeName).objectStore(storeName);
        const [keys, values] = await Promise.all([
          settled(store.getAllKeys()),
          settled(store.getAll() as IDBRequest<unknown[]>),
        ]);
        image.push([`idb:${name}/${storeName}`, Array.from(store.indexNames).join()]);
        keys.forEach((key, index) => {
          image.push([`idb:${name}/${storeName}/${recordText(key)}`, recordText(values[index])]);
        });
      }
    } finally {
      database.close();
    }
  }
  return image;
}

export async function storageImage(): Promise<StorageImage> {
  const image = [
    ...(await opfsImage(await navigator.storage.getDirectory(), "opfs:")),
    ...(await indexedDbImage()),
  ];
  return image.sort(([a], [b]) => (a < b ? -1 : 1));
}

export async function writeLegacyDatabase(
  store: "opfs" | "indexeddb",
  name: string,
  fixture: unknown,
): Promise<void> {
  if (store === "opfs")
    await hydrateLegacyOpfs(
      await navigator.storage.getDirectory(),
      name,
      fixture as LegacyOpfsFixture,
    );
  else await hydrateLegacyIdb(indexedDB, name, fixture as LegacyIdbFixture);
}
