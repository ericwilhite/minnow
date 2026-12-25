import { ReservedGrant } from "./admission.js";
/** The result sink has no buffers before the plan's atomic whole-minimum admission. */
import { GrantClosedError, type Grant, type Loan } from "../memory/governor.js";
import { ResultBuffers, type ResultAllocator } from "./result-buffer.js";

/**
 * The governor's own grants behind `grant`. A statement that waits names what it keeps
 * (`WaitingHoldings.grants`), and the governor compares those with its grants: it does not know a
 * wrapper, and takes the bytes behind one for those of work that still runs and will end.
 */
export function accountsOf(grant: Grant): readonly Grant[] {
  if (grant instanceof DeferredGrant) return grant.inner === null ? [] : accountsOf(grant.inner);
  if (grant instanceof ReservedGrant) return grant.accounts.flatMap(accountsOf);
  return [grant];
}

export class DeferredGrant implements Grant {
  readonly spillable = true;
  #target: Grant | null = null;
  #closed = false;
  #reclaim: ((bytes: number) => void | Promise<void>) | null = null;
  #onClose: (() => void) | null = null;
  constructor(readonly label: string) {}
  install(target: Grant, onClose: () => void): void {
    if (this.#closed) {
      target.close();
      onClose();
      return;
    }
    if (this.#target !== null) throw new TypeError("Result budget already installed");
    this.#target = target;
    this.#onClose = onClose;
    if (this.#reclaim) target.onReclaimRequest(this.#reclaim);
  }
  /** A phase may move idle credit only after all frames and dictionary registry bytes return.
   * The caller owns the detached native parts until transfer/reinstallation or cancellation. */
  detach(): Grant {
    const target = this.#target;
    if (this.#closed || target === null) throw new GrantClosedError(this.label);
    if (target.allocated !== 0 || target.loaned !== 0)
      throw new TypeError("Result frames must return before budget handoff");
    this.#target = null;
    this.#onClose = null;
    return target;
  }
  /** Retention moves ordinary allocation from the installed account without exposing a stale
   * target across a phase handoff. The synchronous callback must publish ownership atomically. */
  adopt(take: (source: Grant, bytes: number) => boolean, bytes: number): boolean {
    if (this.#closed || this.#target === null) return false;
    return this.#target instanceof ReservedGrant
      ? this.#target.adopt(take, bytes)
      : take(this.#target, bytes);
  }
  get inner(): Grant | null {
    return this.#target;
  }
  get held(): number {
    return this.#target?.held ?? 0;
  }
  get allocated(): number {
    return this.#target?.allocated ?? 0;
  }
  get loaned(): number {
    return this.#target?.loaned ?? 0;
  }
  get lendable(): number | undefined {
    return this.#target?.lendable;
  }
  allocate(bytes: number): boolean {
    return this.#target?.allocate(bytes) ?? false;
  }
  free(bytes: number): void {
    this.#target?.free(bytes);
  }
  tryGrow(bytes: number): boolean {
    return this.#target?.tryGrow(bytes) ?? false;
  }
  makeRoom(bytes: number, signal?: AbortSignal): Promise<boolean> {
    return this.#target?.makeRoom?.(bytes, signal) ?? Promise.resolve(false);
  }
  reclaimRoom(bytes: number, signal?: AbortSignal, required?: boolean): Promise<boolean> {
    return this.#target?.reclaimRoom?.(bytes, signal, required) ?? Promise.resolve(false);
  }
  release(bytes: number): void {
    this.#target?.release(bytes);
  }
  borrow(bytes: number, signal?: AbortSignal): Promise<Loan> {
    return this.#target?.borrow(bytes, signal) ?? Promise.reject(new GrantClosedError(this.label));
  }
  onReclaimRequest(callback: (bytes: number) => void | Promise<void>): void {
    this.#reclaim = callback;
    this.#target?.onReclaimRequest(callback);
  }
  close(): void {
    if (this.#closed) return;
    this.#closed = true;
    this.#reclaim = null;
    this.#target?.close();
    this.#onClose?.();
    this.#target = null;
    this.#onClose = null;
  }
}

/** The result recipe of a runtime without a result sink (a modification's input, a scalar
 * subquery): each owned value borrows its room from the lane admitted for delivering it. */
export function deferredResultAllocator(
  deferred: DeferredGrant,
  signal?: AbortSignal,
): ResultAllocator {
  return async (bytes) => {
    const loan = await deferred.borrow(bytes, signal);
    try {
      return new ResultBuffers(deferred, bytes, () => loan.repay());
    } catch (error) {
      loan.repay();
      throw error;
    }
  };
}
