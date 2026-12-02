import { expect, it } from "vitest";
import { linkSignals, ownedController } from "./signals.js";

it("ends with the first source to abort, with its reason", () => {
  const a = new AbortController(),
    b = new AbortController();
  const linked = linkSignals([a.signal, b.signal]);
  expect(linked.signal.aborted).toBe(false);
  b.abort(new Error("second"));
  expect(linked.signal.aborted).toBe(true);
  expect((linked.signal.reason as Error).message).toBe("second");
  a.abort(new Error("first"));
  expect((linked.signal.reason as Error).message).toBe("second");
});

it("starts aborted when a source already is", () => {
  const a = new AbortController();
  a.abort("gone");
  const linked = linkSignals([new AbortController().signal, a.signal]);
  expect(linked.signal.aborted).toBe(true);
  expect(linked.signal.reason).toBe("gone");
});

it("follows one foreign source with its owned signal, and an owned one as it is", () => {
  const a = new AbortController();
  const owned = linkSignals([a.signal]).signal;
  expect(owned).not.toBe(a.signal);
  expect(linkSignals([a.signal]).signal, "made once per source").toBe(owned);
  const b = ownedController();
  expect(linkSignals([b.signal]).signal).toBe(b.signal);
});

/** A source that counts the abort listeners it holds. */
function counted(): { controller: AbortController; listeners: () => number } {
  const controller = new AbortController();
  const held = new Set<unknown>();
  const signal = controller.signal;
  const add = signal.addEventListener.bind(signal),
    remove = signal.removeEventListener.bind(signal);
  signal.addEventListener = (
    type: string,
    listener: EventListenerOrEventListenerObject,
    options?: AddEventListenerOptions | boolean,
  ) => {
    if (type === "abort") held.add(listener);
    add(type, listener, options);
  };
  signal.removeEventListener = (
    type: string,
    listener: EventListenerOrEventListenerObject,
    options?: EventListenerOptions | boolean,
  ) => {
    if (type === "abort") held.delete(listener);
    remove(type, listener, options);
  };
  return { controller, listeners: () => held.size };
}

it("keeps nothing on its sources once released, however many links it made", () => {
  const source = counted();
  const statement = source.controller;
  for (let read = 0; read < 10_000; read++) {
    const linked = linkSignals([statement.signal, new AbortController().signal]);
    linked.release();
    linked.release();
  }
  expect(source.listeners()).toBe(0);
  // A source that aborts releases the link's other listeners too.
  const other = new AbortController();
  const linked = linkSignals([statement.signal, other.signal]);
  other.abort();
  expect(linked.signal.aborted).toBe(true);
  expect(source.listeners()).toBe(0);
});
