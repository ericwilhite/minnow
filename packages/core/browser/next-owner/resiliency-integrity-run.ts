/**
 * Page harness for `browser-tests/next-owner-resiliency-integrity.spec.ts`.
 *
 * Drives the real 1.0 native worker owner (`connectWorkerClient` +
 * `resiliency-integrity-worker.ts`) with default `DEFAULT_MEMORY_LIMIT_BYTES` (omitted
 * `memoryLimitBytes`) on both OPFS and IndexedDB, and provides raw browser storage inspection and
 * fault-injection helpers (executed only after all owner tabs have closed cleanly).
 */
import { ROOT_SLOT_MAX_BYTES } from "../../dist/next/durable-format.js";
import type {
  IntegrityReport,
  MemoryStats,
  MinnowDatabaseClient,
  ReindexReport,
} from "../../dist/next/owner/database-client.js";
import { connectWorkerClient } from "../../dist/next/owner/entries/client.js";
import { LegacyDataError, StoreCorruptionError } from "../../dist/next/owner/errors.js";
import type { CatalogDescription } from "../../dist/next/owner/inspection.js";
import { encodeStoreName } from "../../dist/next/store-name.js";
import { LOG_HEADER_SLOT_BYTES } from "../../dist/next/storage/contract.js";
import {
  hasCorruptLogHeaderPadding,
  validLogHeaderEnvelope,
} from "../../dist/next/storage/durable-header.js";
import { decodeRootSlot } from "../../dist/next/storage/root-slot.js";
import {
  INDEXEDDB_PREFIX,
  LEGACY_OPFS_NAMESPACE,
  OPFS_NAMESPACE,
  encodeLegacySegment,
} from "../../dist/next/storage/select.js";

import type { Silence } from "./silent-storage-worker.js";

export type StoreKind = "opfs" | "indexeddb";

interface State {
  db: MinnowDatabaseClient;
  hosted: number;
  stopped: string[];
}

let state: State | null = null;
/** The modes `setSilence` set, for the workers that start later. */
const silences = new Map<string, Silence>();

export interface ErrorFields {
  readonly error: string;
  readonly message: string;
  readonly code?: string;
  readonly sqlState?: string;
  readonly effect?: string;
  readonly store?: string;
  readonly location?: string;
  readonly isLegacyDataError: boolean;
  readonly isStoreCorruptionError: boolean;
}

export interface Outcome extends Partial<ErrorFields> {
  readonly ok: boolean;
  readonly ms: number;
  readonly rows?: Array<Record<string, unknown>>;
}

function serializeErrorFields(error: unknown): ErrorFields {
  const err = error instanceof Error ? error : new Error(String(error));
  const extra =
    typeof error === "object" && error !== null
      ? (error as {
          code?: unknown;
          sqlState?: unknown;
          effect?: unknown;
          store?: unknown;
          location?: unknown;
        })
      : {};
  return {
    error: err.name,
    message: err.message.slice(0, 500),
    ...(typeof extra.code === "string" ? { code: extra.code } : {}),
    ...(typeof extra.sqlState === "string" ? { sqlState: extra.sqlState } : {}),
    ...(typeof extra.effect === "string" ? { effect: extra.effect } : {}),
    ...(typeof extra.store === "string" ? { store: extra.store } : {}),
    ...(typeof extra.location === "string" ? { location: extra.location } : {}),
    isLegacyDataError: error instanceof LegacyDataError,
    isStoreCorruptionError: error instanceof StoreCorruptionError,
  };
}

function current(): State {
  if (state === null) throw new Error("open() first");
  return state;
}

function serializeRows(raw: unknown, maxRows: number): Array<Record<string, unknown>> | undefined {
  if (!Array.isArray(raw)) return undefined;
  return (raw.slice(0, maxRows) as Array<Record<string, unknown>>).map((row) =>
    Object.fromEntries(
      Object.entries(row).map(([key, value]) => [
        key,
        typeof value === "bigint" ? String(value) : value,
      ]),
    ),
  );
}

async function timedSql(run: () => Promise<{ rows?: unknown }>, maxRows = 500): Promise<Outcome> {
  const start = performance.now();
  try {
    const result = await run();
    const method = result.rows;
    const rawRows = typeof method === "function" ? (method as () => unknown).call(result) : method;
    const rows = serializeRows(rawRows, maxRows);
    return {
      ok: true,
      ms: Math.round(performance.now() - start),
      ...(rows === undefined ? {} : { rows }),
    };
  } catch (error) {
    return {
      ok: false,
      ms: Math.round(performance.now() - start),
      ...serializeErrorFields(error),
    };
  }
}

export async function open(
  name: string,
  options: {
    store: StoreKind;
    broker: boolean;
    settings?: Record<string, unknown>;
    /** The channel of `full-storage-worker.ts`, whose disk `setFull` fills; absent: a real one. */
    disk?: string;
    /** The channel of `silent-storage-worker.ts`, whose IndexedDB `setSilence` silences. */
    silence?: { readonly channel: string; readonly silentMs?: number };
  },
): Promise<Outcome & { hosting: boolean }> {
  const s: State = { db: null as unknown as MinnowDatabaseClient, hosted: 0, stopped: [] };
  s.db = connectWorkerClient({
    database: name,
    locks: navigator.locks,
    openBroker: options.broker
      ? () =>
          new SharedWorker(new URL("./multitab-broker-worker.ts", import.meta.url), {
            type: "module",
            name: "minnow-next-resiliency-broker",
          }).port
      : null,
    context: () => ({
      kind: "page",
      visible: document.visibilityState === "visible",
      platform: { mobile: false },
      superseded: false,
    }),
    platform: { mobile: false },
    createOwnerWorker: () => {
      s.hosted++;
      const url =
        options.silence !== undefined
          ? new URL("./silent-storage-worker.ts", import.meta.url)
          : options.disk === undefined
            ? new URL("./resiliency-integrity-worker.ts", import.meta.url)
            : new URL("./full-storage-worker.ts", import.meta.url);
      url.searchParams.set("store", options.store);
      if (options.disk !== undefined) url.searchParams.set("disk", options.disk);
      if (options.silence !== undefined) {
        const { channel, silentMs } = options.silence;
        url.searchParams.set("channel", channel);
        url.searchParams.set("mode", String(silences.get(channel) ?? "none"));
        if (silentMs !== undefined) url.searchParams.set("silentMs", String(silentMs));
      }
      const worker = new Worker(url, { type: "module" });
      worker.addEventListener("message", (event: MessageEvent) => {
        const data = event.data as { t?: string; reason?: string };
        if (data.t === "minnow:stopped") s.stopped.push(data.reason ?? "?");
      });
      return worker;
    },
    // Omit `memoryLimitBytes` by default so the owner boots with `DEFAULT_MEMORY_LIMIT_BYTES`.
    ...(options.settings === undefined ? {} : { settings: options.settings }),
  });
  state = s;
  const start = performance.now();
  try {
    await s.db.ready();
    return { ok: true, ms: Math.round(performance.now() - start), hosting: s.hosted > 0 };
  } catch (error) {
    await s.db.close().catch(() => undefined);
    if (state === s) state = null;
    return {
      ok: false,
      ms: Math.round(performance.now() - start),
      hosting: s.hosted > 0,
      ...serializeErrorFields(error),
    };
  }
}

export async function close(): Promise<Outcome> {
  if (state === null) return { ok: true, ms: 0 };
  const s = state;
  state = null;
  const start = performance.now();
  try {
    await s.db.close();
    return { ok: true, ms: Math.round(performance.now() - start) };
  } catch (error) {
    return {
      ok: false,
      ms: Math.round(performance.now() - start),
      ...serializeErrorFields(error),
    };
  }
}

export function status() {
  const s = current();
  return { status: s.db.status, hosted: s.hosted, stopped: s.stopped };
}

export function query(sql: string, params: unknown[] = [], maxRows = 500): Promise<Outcome> {
  return timedSql(() => current().db.query(sql, params as never), maxRows);
}

export function execute(sql: string, params: unknown[] = [], maxRows = 500): Promise<Outcome> {
  return timedSql(() => current().db.execute(sql, params as never), maxRows);
}

export async function checkIntegrity(
  verifyIndexes?: boolean,
): Promise<Outcome & { report?: IntegrityReport }> {
  const start = performance.now();
  try {
    const report = await current().db.checkIntegrity(
      verifyIndexes === undefined ? {} : { verifyIndexes },
    );
    return { ok: true, ms: Math.round(performance.now() - start), report };
  } catch (error) {
    return {
      ok: false,
      ms: Math.round(performance.now() - start),
      ...serializeErrorFields(error),
    };
  }
}

/** Fills or frees the disk of the owners opened with `disk`. */
export async function setFull(disk: string, full: boolean): Promise<void> {
  const channel = new BroadcastChannel(disk);
  channel.postMessage(full);
  await new Promise((resolve) => setTimeout(resolve, 100)); // Closed at once, it may drop it.
  channel.close();
}

/** Stores every row outside the log, where a read has to fetch it. */
export function compact(): Promise<Outcome> {
  const { db } = current();
  return timedSql(async () => {
    await db.compact();
    return {};
  });
}

/** What the owners opened with `silence` hear of their IndexedDB from now on. */
export async function setSilence(channel: string, mode: Silence): Promise<void> {
  silences.set(channel, mode);
  const post = new BroadcastChannel(channel);
  post.postMessage(mode);
  await new Promise((resolve) => setTimeout(resolve, 100)); // Closed at once, it may drop it.
  post.close();
}

/** Exports the database and imports the copy over it. */
export function reimport(): Promise<Outcome> {
  const { db } = current();
  return timedSql(async () => {
    await db.importSnapshot(await db.exportSnapshot());
    return {};
  });
}

/** Watches `sql`; `liveRows` is what its subscriber last saw. */
export function watch(sql: string): void {
  const live = current().db.liveQuery(sql);
  live.subscribe(() => {
    const seen = live.getSnapshot();
    watched = seen.status === "ready" ? [...seen.rows] : seen.status;
  });
}
let watched: unknown = null;
export const liveRows = (): unknown => watched;

export async function reindex(
  tableName?: string,
  indexName?: string,
): Promise<Outcome & { report?: ReindexReport }> {
  const start = performance.now();
  try {
    const report = await current().db.reindex(tableName, indexName);
    return { ok: true, ms: Math.round(performance.now() - start), report };
  } catch (error) {
    return {
      ok: false,
      ms: Math.round(performance.now() - start),
      ...serializeErrorFields(error),
    };
  }
}

export async function memoryStats(): Promise<Outcome & { stats?: MemoryStats }> {
  const start = performance.now();
  try {
    const stats = await current().db.memoryStats();
    return { ok: true, ms: Math.round(performance.now() - start), stats };
  } catch (error) {
    return {
      ok: false,
      ms: Math.round(performance.now() - start),
      ...serializeErrorFields(error),
    };
  }
}

export async function describeCatalog(): Promise<Outcome & { catalog?: CatalogDescription }> {
  const start = performance.now();
  try {
    const catalog = await current().db.describeCatalog();
    return { ok: true, ms: Math.round(performance.now() - start), catalog };
  } catch (error) {
    return {
      ok: false,
      ms: Math.round(performance.now() - start),
      ...serializeErrorFields(error),
    };
  }
}

// ---- Raw browser storage inspection & fault injection (call only when all tabs are closed) ----

function deleteIdbDatabase(name: string): Promise<void> {
  return new Promise((resolve, reject) => {
    const req = indexedDB.deleteDatabase(name);
    req.onsuccess = () => resolve();
    req.onerror = () => reject(req.error ?? new Error(`Failed deleting IDB ${name}`));
    req.onblocked = () => resolve();
  });
}

function idbDatabaseExists(name: string): Promise<string[] | null> {
  return new Promise((resolve, reject) => {
    let missing = false;
    const req = indexedDB.open(name);
    req.onupgradeneeded = () => {
      missing = true;
      req.transaction?.abort();
    };
    req.onsuccess = () => {
      const db = req.result;
      const stores = Array.from(db.objectStoreNames).sort();
      db.close();
      resolve(stores);
    };
    req.onerror = (event) => {
      if (missing) {
        event.preventDefault();
        resolve(null);
      } else {
        reject(req.error ?? new Error(`Failed probing IDB ${name}`));
      }
    };
  });
}

function openExistingIdb(name: string): Promise<IDBDatabase> {
  return new Promise((resolve, reject) => {
    const req = indexedDB.open(name);
    req.onsuccess = () => resolve(req.result);
    req.onerror = () => reject(req.error ?? new Error(`Failed opening IDB ${name}`));
  });
}

function idbGet(store: IDBObjectStore, key: IDBValidKey): Promise<unknown> {
  return new Promise((resolve, reject) => {
    const req = store.get(key);
    req.onsuccess = () => resolve(req.result);
    req.onerror = () => reject(req.error ?? new Error(`IDB get(${JSON.stringify(key)}) failed`));
  });
}

function idbPut(store: IDBObjectStore, value: unknown, key?: IDBValidKey): Promise<void> {
  return new Promise((resolve, reject) => {
    const req = key === undefined ? store.put(value) : store.put(value, key);
    req.onsuccess = () => resolve();
    req.onerror = () => reject(req.error ?? new Error(`IDB put(${JSON.stringify(key)}) failed`));
  });
}

function txDone(tx: IDBTransaction): Promise<void> {
  return new Promise((resolve, reject) => {
    tx.oncomplete = () => resolve();
    tx.onerror = () => reject(tx.error ?? new Error("IDB transaction failed"));
    tx.onabort = () => reject(tx.error ?? new Error("IDB transaction aborted"));
  });
}

function toBytes(value: unknown): Uint8Array | null {
  if (value instanceof ArrayBuffer) return new Uint8Array(value);
  if (ArrayBuffer.isView(value))
    return new Uint8Array(value.buffer, value.byteOffset, value.byteLength);
  return null;
}

function hexHead(bytes: Uint8Array | null, count = 16): string {
  if (bytes === null) return "";
  return Array.from(bytes.subarray(0, count), (b) => b.toString(16).padStart(2, "0")).join("");
}

async function opfsDbDir(name: string): Promise<FileSystemDirectoryHandle> {
  const root = await navigator.storage.getDirectory();
  const ns = await root.getDirectoryHandle(OPFS_NAMESPACE, { create: false });
  return ns.getDirectoryHandle(encodeStoreName(name), { create: false });
}

async function readOpfsFile(
  dir: FileSystemDirectoryHandle,
  fileName: string,
): Promise<Uint8Array | null> {
  try {
    const handle = await dir.getFileHandle(fileName, { create: false });
    const file = await handle.getFile();
    return new Uint8Array(await file.arrayBuffer());
  } catch (error) {
    if (error instanceof DOMException && error.name === "NotFoundError") return null;
    throw error;
  }
}

async function writeOpfsFile(
  dir: FileSystemDirectoryHandle,
  fileName: string,
  bytes: Uint8Array,
): Promise<void> {
  const handle = await dir.getFileHandle(fileName, { create: true });
  const writable = await handle.createWritable();
  await writable.write(bytes as unknown as BufferSource);
  await writable.close();
}

export async function wipe(name: string): Promise<void> {
  try {
    const root = await navigator.storage.getDirectory();
    for (const [ns, seg] of [
      [OPFS_NAMESPACE, encodeStoreName(name)],
      [LEGACY_OPFS_NAMESPACE, encodeLegacySegment(name)],
    ] as const) {
      try {
        const dir = await root.getDirectoryHandle(ns, { create: false });
        await dir.removeEntry(seg, { recursive: true }).catch(() => undefined);
      } catch {
        /* namespace absent */
      }
    }
  } catch {
    /* OPFS absent */
  }
  await deleteIdbDatabase(`${INDEXEDDB_PREFIX}${name}`).catch(() => undefined);
  await deleteIdbDatabase(name).catch(() => undefined);
}

export interface StorageInspection {
  readonly roots: readonly [
    { readonly slot: 0; readonly length: number; readonly sequence: number | null },
    { readonly slot: 1; readonly length: number; readonly sequence: number | null },
  ];
  readonly logHeaders: readonly [
    { readonly slot: 0; readonly valid: boolean; readonly corruptPadding: boolean },
    { readonly slot: 1; readonly valid: boolean; readonly corruptPadding: boolean },
  ];
}

export async function inspectStorage(name: string, store: StoreKind): Promise<StorageInspection> {
  let r0: Uint8Array | null;
  let r1: Uint8Array | null;
  let h0: Uint8Array | null = null;
  let h1: Uint8Array | null = null;

  if (store === "opfs") {
    const dir = await opfsDbDir(name);
    r0 = await readOpfsFile(dir, "root-0");
    r1 = await readOpfsFile(dir, "root-1");
    const log = await readOpfsFile(dir, "log");
    if (log !== null) {
      h0 = log.subarray(0, Math.min(LOG_HEADER_SLOT_BYTES, log.length));
      h1 =
        log.length > LOG_HEADER_SLOT_BYTES
          ? log.subarray(LOG_HEADER_SLOT_BYTES, Math.min(2 * LOG_HEADER_SLOT_BYTES, log.length))
          : null;
    }
  } else {
    const db = await openExistingIdb(`${INDEXEDDB_PREFIX}${name}`);
    try {
      const tx = db.transaction(["roots", "meta"], "readonly");
      const roots = tx.objectStore("roots");
      const meta = tx.objectStore("meta");
      const [rawR0, rawR1, rawH0, rawH1] = await Promise.all([
        idbGet(roots, "slot-0"),
        idbGet(roots, "slot-1"),
        idbGet(meta, "header-0"),
        idbGet(meta, "header-1"),
      ]);
      await txDone(tx);
      r0 = toBytes(rawR0);
      r1 = toBytes(rawR1);
      h0 = toBytes(rawH0);
      h1 = toBytes(rawH1);
    } finally {
      db.close();
    }
  }

  return {
    roots: [
      { slot: 0, length: r0?.length ?? 0, sequence: decodeRootSlot(r0)?.sequence ?? null },
      { slot: 1, length: r1?.length ?? 0, sequence: decodeRootSlot(r1)?.sequence ?? null },
    ],
    logHeaders: [
      {
        slot: 0,
        valid: validLogHeaderEnvelope(h0),
        corruptPadding: hasCorruptLogHeaderPadding(h0),
      },
      {
        slot: 1,
        valid: validLogHeaderEnvelope(h1),
        corruptPadding: hasCorruptLogHeaderPadding(h1),
      },
    ],
  };
}

/**
 * Overwrites one root slot with `ROOT_SLOT_MAX_BYTES + 64` garbage bytes while keeping an intact
 * sibling root slot (choosing the higher-sequence valid slot to preserve all published data).
 */
export async function corruptSingleRootSlotOversized(
  name: string,
  store: StoreKind,
): Promise<{
  readonly corruptedSlot: 0 | 1;
  readonly keptSlot: 0 | 1;
  readonly keptSequence: number;
  readonly corruptedBytes: number;
}> {
  const info = await inspectStorage(name, store);
  const seq0 = info.roots[0].sequence;
  const seq1 = info.roots[1].sequence;
  let keptSlot: 0 | 1;
  let keptSequence: number;
  if (seq0 !== null && (seq1 === null || seq0 >= seq1)) {
    keptSlot = 0;
    keptSequence = seq0;
  } else if (seq1 !== null) {
    keptSlot = 1;
    keptSequence = seq1;
  } else {
    throw new Error(`No valid root slot found in ${store} store "${name}"`);
  }
  const corruptedSlot: 0 | 1 = keptSlot === 0 ? 1 : 0;
  const oversized = new Uint8Array(ROOT_SLOT_MAX_BYTES + 64).fill(0xaa);

  if (store === "opfs") {
    const dir = await opfsDbDir(name);
    await writeOpfsFile(dir, `root-${String(corruptedSlot)}`, oversized);
  } else {
    const db = await openExistingIdb(`${INDEXEDDB_PREFIX}${name}`);
    try {
      const tx = db.transaction(["roots"], "readwrite");
      await idbPut(tx.objectStore("roots"), oversized.buffer, `slot-${String(corruptedSlot)}`);
      await txDone(tx);
    } finally {
      db.close();
    }
  }

  return {
    corruptedSlot,
    keptSlot,
    keptSequence,
    corruptedBytes: oversized.length,
  };
}

/**
 * Corrupts unchecksummed reserved padding bytes (offset 64 and 511, inside 52..512) of one log
 * header slot while keeping its sibling log header slot intact.
 */
export async function corruptSingleLogHeaderPadding(
  name: string,
  store: StoreKind,
): Promise<{
  readonly corruptedSlot: 0 | 1;
  readonly keptSlot: 0 | 1;
}> {
  const info = await inspectStorage(name, store);
  if (!info.logHeaders[0].valid || !info.logHeaders[1].valid) {
    throw new Error(
      `Expected both log header slots valid before padding corruption in ${store}: ${JSON.stringify(info.logHeaders)}`,
    );
  }
  const corruptedSlot: 0 | 1 = 0;
  const keptSlot: 0 | 1 = 1;

  if (store === "opfs") {
    const dir = await opfsDbDir(name);
    const log = await readOpfsFile(dir, "log");
    if (log === null || log.length < 2 * LOG_HEADER_SLOT_BYTES)
      throw new Error(`OPFS log too short: ${String(log?.length ?? 0)}`);
    const mutated = new Uint8Array(log);
    mutated[64] = 0x5a;
    mutated[511] = 0xa5;
    await writeOpfsFile(dir, "log", mutated);
  } else {
    const db = await openExistingIdb(`${INDEXEDDB_PREFIX}${name}`);
    try {
      const tx = db.transaction(["meta"], "readwrite");
      const meta = tx.objectStore("meta");
      const raw = toBytes(await idbGet(meta, `header-${String(corruptedSlot)}`));
      if (raw === null || raw.length < LOG_HEADER_SLOT_BYTES)
        throw new Error(`IDB header-${String(corruptedSlot)} missing or short`);
      const mutated = new Uint8Array(raw);
      mutated[64] = 0x5a;
      mutated[511] = 0xa5;
      await idbPut(meta, mutated.buffer, `header-${String(corruptedSlot)}`);
      await txDone(tx);
    } finally {
      db.close();
    }
  }

  return { corruptedSlot, keptSlot };
}

export interface CorruptSnapshot {
  readonly slot0Len: number;
  readonly slot0HeadHex: string;
  readonly slot1Len: number;
  readonly slot1HeadHex: string;
}

/**
 * Corrupts BOTH root slots (slot-0 oversized > ROOT_SLOT_MAX_BYTES, slot-1 torn garbage) and
 * returns a fingerprint to verify zero mutation on refused open.
 */
export async function corruptBothRootSlots(
  name: string,
  store: StoreKind,
): Promise<CorruptSnapshot> {
  const oversized = new Uint8Array(ROOT_SLOT_MAX_BYTES + 64).fill(0xbb);
  const torn = Uint8Array.of(0xde, 0xad, 0xbe, 0xef, 0x01, 0x02, 0x03, 0x04);

  if (store === "opfs") {
    const dir = await opfsDbDir(name);
    await writeOpfsFile(dir, "root-0", oversized);
    await writeOpfsFile(dir, "root-1", torn);
  } else {
    const db = await openExistingIdb(`${INDEXEDDB_PREFIX}${name}`);
    try {
      const tx = db.transaction(["roots"], "readwrite");
      const roots = tx.objectStore("roots");
      await idbPut(roots, oversized.buffer, "slot-0");
      await idbPut(roots, torn.buffer, "slot-1");
      await txDone(tx);
    } finally {
      db.close();
    }
  }

  return snapshotCorruptStorage(name, store);
}

export async function snapshotCorruptStorage(
  name: string,
  store: StoreKind,
): Promise<CorruptSnapshot> {
  let r0: Uint8Array | null;
  let r1: Uint8Array | null;

  if (store === "opfs") {
    const dir = await opfsDbDir(name);
    r0 = await readOpfsFile(dir, "root-0");
    r1 = await readOpfsFile(dir, "root-1");
  } else {
    const db = await openExistingIdb(`${INDEXEDDB_PREFIX}${name}`);
    try {
      const tx = db.transaction(["roots"], "readonly");
      const roots = tx.objectStore("roots");
      const [raw0, raw1] = await Promise.all([idbGet(roots, "slot-0"), idbGet(roots, "slot-1")]);
      await txDone(tx);
      r0 = toBytes(raw0);
      r1 = toBytes(raw1);
    } finally {
      db.close();
    }
  }

  return {
    slot0Len: r0?.length ?? 0,
    slot0HeadHex: hexHead(r0),
    slot1Len: r1?.length ?? 0,
    slot1HeadHex: hexHead(r1),
  };
}

/** Seeds a simulated 0.x legacy store marker in OPFS or IndexedDB. */
export async function seedLegacyStore(
  name: string,
  store: StoreKind,
): Promise<{ readonly marker: string; readonly sentinel: string }> {
  const marker = '{"formatVersion":13,"engine":"minnow-0.x"}';
  const sentinel = "legacy-0x-untouched-payload";
  if (store === "opfs") {
    const root = await navigator.storage.getDirectory();
    const legacyNs = await root.getDirectoryHandle(LEGACY_OPFS_NAMESPACE, { create: true });
    const legacyDir = await legacyNs.getDirectoryHandle(encodeLegacySegment(name), {
      create: true,
    });
    const encoder = new TextEncoder();
    await writeOpfsFile(legacyDir, "format.json", encoder.encode(marker));
    await writeOpfsFile(legacyDir, "wal", encoder.encode(sentinel));
    return { marker, sentinel };
  }

  await new Promise<void>((resolve, reject) => {
    const req = indexedDB.open(name, 1);
    req.onupgradeneeded = () => {
      const db = req.result;
      db.createObjectStore("catalog");
      db.createObjectStore("manifests");
      db.createObjectStore("blocks");
    };
    req.onsuccess = () => {
      const db = req.result;
      const tx = db.transaction(["catalog", "manifests", "blocks"], "readwrite");
      tx.objectStore("catalog").put(marker, "meta");
      tx.objectStore("manifests").put({ seq: 1 }, "head");
      tx.objectStore("blocks").put(sentinel, "b0");
      tx.oncomplete = () => {
        db.close();
        resolve();
      };
      tx.onerror = () => {
        db.close();
        reject(tx.error ?? new Error("Legacy IDB seed failed"));
      };
    };
    req.onerror = () => reject(req.error ?? new Error("Legacy IDB open failed"));
  });
  return { marker, sentinel };
}

/** Verifies the simulated 0.x legacy store is completely unmutated and no 1.0 store was created. */
export async function verifyLegacyStoreUntouched(
  name: string,
  store: StoreKind,
): Promise<{
  readonly legacyIntact: boolean;
  readonly nativeStoreCreated: boolean;
  readonly marker: string | null;
  readonly sentinel: string | null;
  readonly stores?: string[] | null;
}> {
  if (store === "opfs") {
    const root = await navigator.storage.getDirectory();
    let nativeStoreCreated: boolean;
    try {
      const ns = await root.getDirectoryHandle(OPFS_NAMESPACE, { create: false });
      await ns.getDirectoryHandle(encodeStoreName(name), { create: false });
      nativeStoreCreated = true;
    } catch {
      nativeStoreCreated = false;
    }
    const legacyNs = await root.getDirectoryHandle(LEGACY_OPFS_NAMESPACE, { create: false });
    const legacyDir = await legacyNs.getDirectoryHandle(encodeLegacySegment(name), {
      create: false,
    });
    const decoder = new TextDecoder();
    const formatBytes = await readOpfsFile(legacyDir, "format.json");
    const walBytes = await readOpfsFile(legacyDir, "wal");
    const entries: string[] = [];
    for await (const key of (legacyDir as unknown as { keys(): AsyncIterable<string> }).keys()) {
      entries.push(key);
    }
    entries.sort();
    const marker = formatBytes === null ? null : decoder.decode(formatBytes);
    const sentinel = walBytes === null ? null : decoder.decode(walBytes);
    return {
      legacyIntact: entries.join(",") === "format.json,wal",
      nativeStoreCreated,
      marker,
      sentinel,
    };
  }

  const nativeStores = await idbDatabaseExists(`${INDEXEDDB_PREFIX}${name}`);
  const legacyStores = await idbDatabaseExists(name);
  let marker: string | null = null;
  let sentinel: string | null = null;
  if (legacyStores !== null) {
    const db = await openExistingIdb(name);
    try {
      const tx = db.transaction(["catalog", "blocks"], "readonly");
      const [rawMarker, rawSentinel] = await Promise.all([
        idbGet(tx.objectStore("catalog"), "meta"),
        idbGet(tx.objectStore("blocks"), "b0"),
      ]);
      await txDone(tx);
      marker = typeof rawMarker === "string" ? rawMarker : null;
      sentinel = typeof rawSentinel === "string" ? rawSentinel : null;
    } finally {
      db.close();
    }
  }
  return {
    legacyIntact: legacyStores !== null && legacyStores.join(",") === "blocks,catalog,manifests",
    nativeStoreCreated: nativeStores !== null,
    marker,
    sentinel,
    stores: legacyStores,
  };
}
