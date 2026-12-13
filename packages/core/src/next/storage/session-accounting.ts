/**
 * Internal tree-shakeable hook for attaching an owner's governor accounting to a `StorageBackend`
 * when opening a session, without pulling any specific storage backend into `native-boot.ts` or
 * widening the public `StorageBackend` declaration.
 */
import type { OwnerLease, StorageBackend, StoreSession } from "./contract.js";
import type { CacheMemory, EvictableCacheLike } from "./extents.js";

export interface StorageSessionAccounting {
  readonly memory: CacheMemory;
  readonly registerCache: (cache: EvictableCacheLike) => CacheMemory;
}

type AccountingOpener = (
  lease: OwnerLease,
  accounting: StorageSessionAccounting,
) => Promise<StoreSession>;

const accountingOpeners = new WeakMap<StorageBackend, AccountingOpener>();

/** Register a backend-specific session opener that wires governor memory and cache registration. */
export function registerAccountingOpener(backend: StorageBackend, opener: AccountingOpener): void {
  accountingOpeners.set(backend, opener);
}

/** Open `backend` with owner governor accounting when supported, else fall back to `backend.open`. */
export function openBackendSession(
  backend: StorageBackend,
  lease: OwnerLease,
  accounting: StorageSessionAccounting,
): Promise<StoreSession> {
  const opener = accountingOpeners.get(backend);
  return opener === undefined ? backend.open(lease) : opener(lease, accounting);
}
