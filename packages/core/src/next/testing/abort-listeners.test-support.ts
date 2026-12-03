import { ownedSignal } from "../signals.js";
/**
 * Abort listeners on one signal, counted from its own `addEventListener`/`removeEventListener`
 * (no `node:events`: next/ code is browser-only). A `once` listener that has run is gone.
 */
export function countListeners(signal: AbortSignal): () => number {
  // The engine listens on a foreign signal's owned signal, not on it (next/signals.ts): both count.
  const owned = ownedSignal(signal);
  const own = owned === signal ? () => 0 : countOn(owned);
  const direct = countOn(signal);
  return () => direct() + own();
}

function countOn(signal: AbortSignal): () => number {
  const live = new Set<EventListenerOrEventListenerObject>();
  // A `once` listener is registered as a wrapper that forgets it when it runs, and its removal
  // removes that wrapper: no second callback that keeps the listener (#84 round 2 review, P3: 128
  // released links counted 0 while the signal held 128).
  const wrappers = new Map<EventListenerOrEventListenerObject, EventListener>();
  /* eslint-disable @typescript-eslint/unbound-method -- called with the signal below */
  const add = signal.addEventListener;
  const remove = signal.removeEventListener;
  /* eslint-enable @typescript-eslint/unbound-method */
  signal.addEventListener = function (
    this: AbortSignal,
    type: string,
    listener: EventListenerOrEventListenerObject | null,
    options?: boolean | AddEventListenerOptions,
  ): void {
    if (listener === null) return;
    if (type === "abort" && typeof options === "object" && options.once === true) {
      if (wrappers.has(listener)) return;
      const wrapper: EventListener = (event) => {
        live.delete(listener);
        wrappers.delete(listener);
        if (typeof listener === "function") listener.call(this, event);
        else listener.handleEvent(event);
      };
      live.add(listener);
      wrappers.set(listener, wrapper);
      add.call(this, type, wrapper, options);
      return;
    }
    if (type === "abort") live.add(listener);
    add.call(this, type, listener, options);
  } as AbortSignal["addEventListener"];
  signal.removeEventListener = function (
    this: AbortSignal,
    type: string,
    listener: EventListenerOrEventListenerObject | null,
    options?: boolean | EventListenerOptions,
  ): void {
    if (listener === null) return;
    if (type === "abort") {
      live.delete(listener);
      const wrapper = wrappers.get(listener);
      if (wrapper !== undefined) {
        wrappers.delete(listener);
        remove.call(this, type, wrapper, options);
        return;
      }
    }
    remove.call(this, type, listener, options);
  } as AbortSignal["removeEventListener"];
  return () => live.size;
}
