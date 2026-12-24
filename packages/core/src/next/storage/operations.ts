/**
 * Counts a store session's operations: how many are in flight, and how many have started or
 * settled. The write path's work holds no grant of its own while it runs, so the governor's quiet
 * watch (`MemoryGovernor.watchQuiet`) asks this whether any of it runs: work that neither computes
 * nor waits for storage waits for something else in this worker.
 */
import type { MetadataStore, StoreSession } from "./contract.js";

/** Every member of a session, by whether it is a storage operation. `estimateRoom` is not: it may
 * never answer, and its caller gives up on it. `metadata` gives a store of three operations. */
const MEMBERS = {
  epoch: "value",
  rootWriterToken: "value",
  keepsWrites: "value",
  reclaimsInterior: "value",
  metadata: "store",
  logLength: "call",
  estimateRoom: "call",
  close: "call",
  readRootSlot: "operation",
  readRoot: "operation",
  readPreviousRoot: "operation",
  publish: "operation",
  writeData: "operation",
  readData: "operation",
  readDataInto: "operation",
  readDataRanges: "operation",
  releaseData: "operation",
  dataLength: "operation",
  audit: "operation",
  readLog: "operation",
  readLogHeaders: "operation",
  appendLog: "operation",
  writeLogHeader: "operation",
  flushLog: "operation",
  truncateLog: "operation",
  resetLog: "operation",
} as const satisfies Readonly<Record<keyof StoreSession, "value" | "call" | "operation" | "store">>;

export interface StorageOperations {
  /** Operations started and not settled. */
  readonly inFlight: number;
  /** Changes whenever an operation starts or settles. */
  readonly moved: number;
  /** Counts `work` as one operation until it settles, and returns it: a test's pause of the write
   * path stands for a slow step of its store. */
  during<T>(work: Promise<T>): Promise<T>;
}

const counts = new WeakMap<StoreSession, StorageOperations>();
const counted = new WeakMap<StoreSession, StoreSession>();

/** `session`, whose operations are counted (`operationsOf`). One wrapper per session, so the
 * extent space and the write path over it share one count. */
export function countOperations(session: StoreSession): StoreSession {
  if (counts.has(session)) return session;
  const known = counted.get(session);
  if (known !== undefined) return known;
  const settle = () => {
    count.inFlight--;
    count.moved++;
  };
  const counting = <T>(result: Promise<T>): Promise<T> => {
    count.inFlight++;
    count.moved++;
    void result.then(settle, settle);
    return result;
  };
  const count = { inFlight: 0, moved: 0, during: counting };
  const stores = new WeakMap<MetadataStore, MetadataStore>();
  const countedStore = (store: MetadataStore | null): MetadataStore | null => {
    if (store === null) return null;
    let made = stores.get(store);
    if (made === undefined) {
      made = {
        read: (page, target) => counting(store.read(page, target)),
        write: (page, bytes) => counting(store.write(page, bytes)),
        reset: () => counting(store.reset()),
      };
      stores.set(store, made);
    }
    return made;
  };
  const source = session as unknown as Record<string, unknown>;
  // Looked up at each call: a test may replace a method of an open session.
  const call = (name: string, args: unknown[]) =>
    (source[name] as (...input: unknown[]) => unknown).apply(session, args);
  const wrapper: Record<string, unknown> = {};
  for (const [name, kind] of Object.entries(MEMBERS)) {
    if (kind === "value")
      Object.defineProperty(wrapper, name, { get: () => source[name], enumerable: true });
    else if (typeof source[name] !== "function") continue;
    else if (kind === "call") wrapper[name] = (...args: unknown[]) => call(name, args);
    else if (kind === "store")
      wrapper[name] = () => countedStore(call(name, []) as MetadataStore | null);
    else wrapper[name] = (...args: unknown[]) => counting(call(name, args) as Promise<unknown>);
  }
  const made = wrapper as unknown as StoreSession;
  counts.set(made, count);
  counted.set(session, made);
  return made;
}

/** The count of a session `countOperations` returned. */
export function operationsOf(session: StoreSession): StorageOperations {
  const count = counts.get(session);
  if (count === undefined) throw new TypeError("This session's operations are not counted");
  return count;
}
