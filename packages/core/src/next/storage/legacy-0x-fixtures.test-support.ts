import { encodeLegacySegment } from "./select.js";

export interface LegacyIdbIndexSpec {
  readonly name: string;
  readonly keyPath: string | string[];
  readonly unique: boolean;
  readonly multiEntry: boolean;
}

export interface LegacyIdbFixture {
  readonly schemaVersion: number;
  readonly stores: Readonly<Record<string, readonly LegacyIdbIndexSpec[]>>;
  readonly records: Readonly<Record<string, ReadonlyArray<readonly [unknown, unknown]>>>;
}

export interface LegacyOpfsFixture {
  readonly layoutFormatVersion: number;
  readonly files: Readonly<Record<string, string>>;
}

function decodeBase64(base64: string): Uint8Array {
  const binary = atob(base64);
  const bytes = new Uint8Array(binary.length);
  for (let i = 0; i < binary.length; i++) bytes[i] = binary.charCodeAt(i);
  return bytes;
}

function decodeValue(value: unknown): unknown {
  if (Array.isArray(value)) return value.map(decodeValue);
  if (typeof value === "object" && value !== null) {
    const record = value as Record<string, unknown>;
    const keys = Object.keys(record);
    if (keys.length === 1) {
      if (typeof record.$u8 === "string") return decodeBase64(record.$u8);
      if (typeof record.$ab === "string") return decodeBase64(record.$ab).buffer;
      if (typeof record.$date === "string") return new Date(record.$date);
      if (typeof record.$bigint === "string") return BigInt(record.$bigint);
    }
    const out: Record<string, unknown> = {};
    for (const [k, v] of Object.entries(record)) out[k] = decodeValue(v);
    return out;
  }
  return value;
}

/**
 * Hydrates a frozen Minnow 0.x IndexedDB fixture into `factory` under `name` with its original
 * schema version, object stores, indexes, and record bytes. When `keepOpen` is true, returns the
 * live `IDBDatabase` handle so callers can verify 1.0 refuses without disturbing an open 0.x tab.
 */
export async function hydrateLegacyIdb(
  factory: IDBFactory,
  name: string,
  fixture: LegacyIdbFixture,
  options?: { readonly keepOpen?: boolean },
): Promise<IDBDatabase | undefined> {
  const db = await new Promise<IDBDatabase>((resolve, reject) => {
    const req = factory.open(name, fixture.schemaVersion);
    req.onupgradeneeded = () => {
      for (const [storeName, indexes] of Object.entries(fixture.stores)) {
        const store = req.result.createObjectStore(storeName);
        for (const idx of indexes) {
          store.createIndex(idx.name, idx.keyPath, {
            unique: idx.unique,
            multiEntry: idx.multiEntry,
          });
        }
      }
    };
    req.onsuccess = () => resolve(req.result);
    req.onerror = () => reject(req.error ?? new Error(`Cannot hydrate legacy IDB ${name}`));
  });
  try {
    const storeNames = Object.keys(fixture.stores);
    await new Promise<void>((resolve, reject) => {
      const tx = db.transaction(storeNames, "readwrite");
      for (const [storeName, entries] of Object.entries(fixture.records)) {
        const store = tx.objectStore(storeName);
        for (const [k, v] of entries) store.put(decodeValue(v), decodeValue(k) as IDBValidKey);
      }
      tx.oncomplete = () => resolve();
      tx.onabort = () => reject(tx.error ?? new Error(`Cannot populate legacy IDB ${name}`));
    });
    if (options?.keepOpen === true) return db;
    db.close();
    return undefined;
  } catch (error) {
    db.close();
    throw error;
  }
}

/**
 * Hydrates a frozen Minnow 0.x OPFS fixture into `minnowdb/<encodeLegacySegment(name)>/`.
 * Accepts either a standard `FileSystemDirectoryHandle` (browser main thread or worker) or a
 * synchronous writer callback (for Node `MemoryOpfs`).
 */
export async function hydrateLegacyOpfs(
  target: FileSystemDirectoryHandle | ((path: string, bytes: Uint8Array) => void),
  name: string,
  fixture: LegacyOpfsFixture,
): Promise<void> {
  const segment = encodeLegacySegment(name);
  if (typeof target === "function") {
    for (const [relPath, base64] of Object.entries(fixture.files)) {
      target(`minnowdb/${segment}/${relPath}`, decodeBase64(base64));
    }
    return;
  }
  const ns = await target.getDirectoryHandle("minnowdb", { create: true });
  const dbDir = await ns.getDirectoryHandle(segment, { create: true });
  for (const [relPath, base64] of Object.entries(fixture.files)) {
    const parts = relPath.split("/");
    let dir = dbDir;
    for (const part of parts.slice(0, -1)) {
      dir = await dir.getDirectoryHandle(part, { create: true });
    }
    const fileName = parts[parts.length - 1];
    if (fileName === undefined) continue;
    const fileHandle = await dir.getFileHandle(fileName, { create: true });
    const bytes = decodeBase64(base64);
    const maybeSync = fileHandle as unknown as {
      createSyncAccessHandle?: () => Promise<{
        truncate(size: number): void;
        write(data: Uint8Array, opts?: { at?: number }): number;
        flush(): void;
        close(): void;
      }>;
    };
    if (typeof fileHandle.createWritable === "function") {
      const writable = await fileHandle.createWritable();
      await writable.write(bytes as unknown as BufferSource);
      await writable.close();
    } else if (typeof maybeSync.createSyncAccessHandle === "function") {
      const handle = await maybeSync.createSyncAccessHandle();
      try {
        handle.truncate(0);
        handle.write(bytes, { at: 0 });
        handle.flush();
      } finally {
        handle.close();
      }
    } else {
      throw new Error("OPFS handle supports neither createWritable nor createSyncAccessHandle");
    }
  }
}
