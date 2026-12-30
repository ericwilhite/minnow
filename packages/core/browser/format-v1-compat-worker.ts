/**
 * The frozen 1.0 stored-format fixtures (`format-fixtures/next-v1/`) in a real browser: hydrates
 * the OPFS image into real OPFS files and the IndexedDB image into a real IndexedDB database, then
 * opens each through the ordinary API (`chooseBackend` + `MinnowDatabase.open`) in this dedicated
 * worker, where OPFS sync access handles exist. Driven by format-v1-compat-run.ts; checked by
 * browser-tests/format-v1-compat.spec.ts.
 */
import { MinnowDatabase } from "../src/next/owner/database.js";
import { chooseBackend } from "../src/next/storage/select.js";

export interface FixtureImages {
  readonly name: string;
  readonly opfs: { readonly directory: string; readonly files: Record<string, string> };
  readonly indexeddb: {
    readonly name: string;
    readonly version: number;
    readonly records: Record<string, ReadonlyArray<readonly [IDBValidKey, unknown]>>;
  };
}

export interface CompatRequest {
  readonly kind: "opfs" | "indexeddb";
  readonly images: FixtureImages;
}

export interface CompatResult {
  readonly kind: string;
  readonly chosen: string;
  readonly tables: Record<string, number>;
  readonly totalRows: number;
  readonly bulk: unknown[];
  readonly lookup: unknown[];
  readonly docsMatch: unknown[];
  /** What the primary keys that were changed lead to. */
  readonly keys: unknown[];
  readonly integrity: { ok: boolean; checkedTables: number; checkedIndexes: number };
  readonly afterWrite: {
    readonly totalRows: number;
    readonly written: unknown[];
    readonly integrity: { ok: boolean; checkedTables: number; checkedIndexes: number };
  };
  readonly secondReopen: { readonly totalRows: number; readonly ok: boolean };
}

const TABLES = [
  "customers",
  "orders",
  "kinds",
  "kinds_audit",
  "docs",
  "blobs",
  "tickets",
  "bulk",
  "accounts",
  "account_lines",
  "files",
] as const;

function base64Bytes(text: string): Uint8Array<ArrayBuffer> {
  const binary = atob(text);
  const bytes = new Uint8Array(binary.length);
  for (let i = 0; i < binary.length; i++) bytes[i] = binary.charCodeAt(i);
  return bytes;
}

/** The JSON image's `{ $bytes }` values become the ArrayBuffers the fixture writer stored. */
function decodeValue(value: unknown): unknown {
  if (typeof value !== "object" || value === null) return value;
  if ("$bytes" in value) return base64Bytes((value as { $bytes: string }).$bytes).buffer;
  return Object.fromEntries(
    Object.entries(value as Record<string, unknown>).map(([key, inner]) => [
      key,
      decodeValue(inner),
    ]),
  );
}

async function deleteIdb(name: string): Promise<void> {
  await new Promise<void>((resolve, reject) => {
    const req = indexedDB.deleteDatabase(name);
    req.onsuccess = () => resolve();
    req.onerror = () => reject(req.error ?? new Error(`Cannot delete ${name}`));
  });
}

async function hydrateOpfs(images: FixtureImages): Promise<void> {
  const root = await navigator.storage.getDirectory();
  const [namespace, segment] = images.opfs.directory.split("/");
  if (namespace === undefined || segment === undefined) throw new Error("Bad fixture directory");
  const parent = await root.getDirectoryHandle(namespace, { create: true });
  await parent.removeEntry(segment, { recursive: true }).catch((error: unknown) => {
    if (!(error instanceof DOMException && error.name === "NotFoundError")) throw error;
  });
  const directory = await parent.getDirectoryHandle(segment, { create: true });
  for (const [file, text] of Object.entries(images.opfs.files)) {
    const handle = await (
      await directory.getFileHandle(file, { create: true })
    ).createSyncAccessHandle();
    try {
      const bytes = base64Bytes(text);
      handle.truncate(0);
      let written = 0;
      while (written < bytes.length)
        written += handle.write(bytes.subarray(written), { at: written });
      handle.flush();
    } finally {
      handle.close();
    }
  }
}

async function hydrateIndexedDb(images: FixtureImages): Promise<void> {
  const image = images.indexeddb;
  await deleteIdb(image.name);
  const db = await new Promise<IDBDatabase>((resolve, reject) => {
    const req = indexedDB.open(image.name, image.version);
    req.onupgradeneeded = () => {
      for (const store of Object.keys(image.records)) req.result.createObjectStore(store);
    };
    req.onsuccess = () => resolve(req.result);
    req.onerror = () => reject(req.error ?? new Error("Cannot create the fixture database"));
  });
  try {
    await new Promise<void>((resolve, reject) => {
      const tx = db.transaction(Object.keys(image.records), "readwrite");
      for (const [store, records] of Object.entries(image.records))
        for (const [key, value] of records) tx.objectStore(store).put(decodeValue(value), key);
      tx.oncomplete = () => resolve();
      tx.onabort = () => reject(tx.error ?? new Error("Cannot hydrate the fixture database"));
    });
  } finally {
    db.close();
  }
}

async function open(
  kind: "opfs" | "indexeddb",
  name: string,
): Promise<{ db: MinnowDatabase; chosen: string }> {
  // The worker's own platform for OPFS; for IndexedDB, the same platform without OPFS (as in a
  // context that refuses it), so the chooser takes the IndexedDB image.
  const platform =
    kind === "opfs" ? globalThis : { indexedDB, navigator: { locks: navigator.locks } };
  const { kind: chosen, backend } = await chooseBackend(name, platform);
  return { db: await MinnowDatabase.open({ backend }), chosen };
}

async function rows(db: MinnowDatabase, sql: string): Promise<unknown[]> {
  return (await db.query(sql)).rows();
}

async function counts(db: MinnowDatabase): Promise<Record<string, number>> {
  const result: Record<string, number> = {};
  for (const table of TABLES) {
    const [row] = (await rows(db, `SELECT count(*)::INT AS c FROM ${table}`)) as Array<{
      c: number;
    }>;
    result[table] = row?.c ?? -1;
  }
  return result;
}

const total = (tables: Record<string, number>) =>
  Object.values(tables).reduce((sum, count) => sum + count, 0);

async function integrity(db: MinnowDatabase) {
  const report = await db.checkIntegrity();
  return {
    ok: report.ok,
    checkedTables: report.checkedTables,
    checkedIndexes: report.checkedIndexes,
  };
}

async function run({ kind, images }: CompatRequest): Promise<CompatResult> {
  if (kind === "opfs") await hydrateOpfs(images);
  else await hydrateIndexedDb(images);

  const first = await open(kind, images.name);
  let result: Omit<CompatResult, "afterWrite" | "secondReopen">;
  try {
    const tables = await counts(first.db);
    result = {
      kind,
      chosen: first.chosen,
      tables,
      totalRows: total(tables),
      bulk: await rows(first.db, "SELECT v, count(*)::INT AS c FROM bulk GROUP BY v ORDER BY v"),
      lookup: await rows(first.db, "SELECT id, tier FROM customers WHERE email = 'di@example.com'"),
      docsMatch: await rows(
        first.db,
        "SELECT id FROM docs WHERE MATCH(body) AGAINST 'grinder' ORDER BY id",
      ),
      keys: await first.db.resolveKeys("accounts", [-4, 40, 3, 5, 7]),
      integrity: await integrity(first.db),
    };
    // New writes on the upgraded-in-place store: a flushed table and the log-tail table.
    await first.db.execute("INSERT INTO docs VALUES (500, 'written in the browser')");
    await first.db.execute("UPDATE customers SET tier = 2 WHERE id = 4");
  } finally {
    await first.db.close();
  }

  const reopened = await open(kind, images.name);
  let afterWrite: CompatResult["afterWrite"];
  try {
    const tables = await counts(reopened.db);
    afterWrite = {
      totalRows: total(tables),
      written: [
        ...(await rows(reopened.db, "SELECT id, body FROM docs WHERE id = 500")),
        ...(await rows(reopened.db, "SELECT id, tier FROM customers WHERE id = 4")),
      ],
      integrity: await integrity(reopened.db),
    };
    await reopened.db.execute("INSERT INTO docs VALUES (501, 'second session')");
  } finally {
    await reopened.db.close();
  }

  const again = await open(kind, images.name);
  try {
    return {
      ...result,
      afterWrite,
      secondReopen: {
        totalRows: total(await counts(again.db)),
        ok: (await again.db.checkIntegrity()).ok,
      },
    };
  } finally {
    await again.db.close();
  }
}

self.onmessage = (event: MessageEvent<CompatRequest>) => {
  run(event.data).then(
    (result) => self.postMessage({ ok: true, result }),
    (error: unknown) =>
      self.postMessage({
        ok: false,
        error:
          error instanceof Error
            ? `${error.name}: ${error.message}\n${error.stack ?? ""}`
            : String(error),
      }),
  );
};
