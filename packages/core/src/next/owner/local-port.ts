/**
 * An in-process stand-in for `MessageChannel`, for an owner and its client on the same thread
 * (`MinnowDatabase`). A real channel costs a structured clone and a message task each way; here a
 * message is copied by `localClone` and delivered in a microtask. A keyed point read (bench q1)
 * went from about 48 to 35 µs end to end in Node and from 45 to 33 µs in Chromium.
 *
 * ## What it keeps from a MessagePort
 * - **Copies.** Every message is copied as `structuredClone` copies it, with its transfer list
 *   (`localClone`): transferred buffers are detached from the sender, everything else is a copy.
 *   Neither side ever holds an object the other can see or change, as across a real port, so the
 *   protocol's ownership rules (result frames, returned export buffers, retried request bodies)
 *   hold unchanged. A value that cannot be cloned throws from `postMessage`, as on a real port.
 * - **Asynchrony.** `postMessage` never runs the receiver: delivery is always later, so a
 *   listener or callback that calls back into the database cannot re-enter the sender.
 * - **Order.** Messages are delivered one at a time, in the order they were posted, across both
 *   directions of every local channel.
 * - **Start.** A port holds the messages posted to it until its `onmessage` is first set, as a
 *   `MessagePort`'s queue is enabled only then; they are then queued behind every message already
 *   waiting. Once started, a message that arrives while `onmessage` is null is dropped.
 * - **Close.** `close()` drops the closing port's undelivered messages and stops it sending and
 *   receiving. Messages it posted before closing are still delivered (a client's `bye`).
 * - **Errors.** A throwing `onmessage` is reported (`reportError`, or an uncaught exception where
 *   there is none) and the next message is still delivered.
 *
 * ## Delivery: a microtask per message, inside a task budget
 * Each message is delivered in a microtask of its own, queued once the previous delivery's
 * handler has returned, so behind every microtask that handler started. The deliveries of one
 * task form a burst; once a burst has run for `LOCAL_BURST_MS`, the next delivery waits for a
 * real task. A run of local round trips (a loop of awaited queries, a cursor's releases) so never
 * holds the thread for long, and timers, input and rendering still run between bursts. The server
 * begins the worker's task clock on each message it receives, local or not, so the engine's own
 * slices are unchanged.
 *
 * Tasks are taken without the global timers (`TaskTick`): fake timers (`vi.useFakeTimers()`)
 * neither count nor hold them, so a test that fakes timers still gets its queries answered, as
 * over the real channel. In Node the task that marks a burst's end never keeps the process alive;
 * the one a waiting delivery needs does, until it runs.
 */
import { reportListenerError } from "../report-error.js";
import { localClone } from "./local-clone.js";

/** How long one task may run local deliveries before the next waits for a real task (ms). */
export const LOCAL_BURST_MS = 4;

/** The slice of `MessagePort` the protocol client and server use. */
export interface ProtocolPort {
  postMessage(message: unknown, transfer?: Transferable[]): void;
  onmessage: ((event: MessageEvent) => void) | null;
  close(): void;
}

/** Gives up a connection. Without the word, its owner would serve it until the owner ends. */
export function leave(port: ProtocolPort): void {
  port.postMessage({ t: "bye" });
  port.close();
}

interface Delivery {
  readonly port: LocalPort;
  readonly data: unknown;
}

const queue: Delivery[] = [];
let head = 0;
/** A delivery is queued (a microtask, or a task after the burst ran out) or running. */
let scheduled = false;
/** A local delivery ran in the current task (its end is queued on `burstEnd`), since `burstStart`. */
let inTask = false;
let burstStart = 0;

/**
 * The host's clock and `setImmediate` (Node), taken when this module loads: fake timers installed
 * later (`vi.useFakeTimers()`) replace the globals, not these, so bursts still end on time.
 */
const now: () => number = performance.now.bind(performance);
const immediate: ((callback: () => void) => { unref?(): unknown }) | null =
  typeof setImmediate === "function" ? setImmediate.bind(globalThis) : null;

/**
 * Runs callbacks in later tasks, in order. In Node, `setImmediate`: one turn of the event loop,
 * timers and I/O between (a MessagePort there drains up to a thousand messages in one go, so it
 * would not give way). Elsewhere one `MessageChannel`, no 4 ms timer clamp, as the real channel
 * was; a timer only where neither exists.
 */
class TaskTick {
  readonly #keepsAlive: boolean;
  readonly #waiting: Array<() => void> = [];
  #sender: MessagePort | null = null;
  constructor(keepsAlive: boolean) {
    this.#keepsAlive = keepsAlive;
  }

  run(callback: () => void): void {
    if (immediate !== null) {
      const handle = immediate(callback);
      if (!this.#keepsAlive) handle.unref?.();
      return;
    }
    if (typeof MessageChannel !== "function") {
      setTimeout(callback, 0);
      return;
    }
    if (this.#sender === null) {
      const { port1, port2 } = new MessageChannel();
      port1.onmessage = () => {
        this.#waiting.shift()?.();
      };
      this.#sender = port2;
    }
    this.#waiting.push(callback);
    this.#sender.postMessage(null);
  }
}

/** Marks the end of the task a burst ran in. */
const burstEnd = new TaskTick(false);
/** Carries the next delivery once a burst ran out. */
const nextTask = new TaskTick(true);

function endBurst(): void {
  inTask = false;
}

function schedule(): void {
  if (scheduled || head === queue.length) return;
  scheduled = true;
  if (!inTask || now() - burstStart < LOCAL_BURST_MS) {
    queueMicrotask(deliverNext);
    return;
  }
  // This task has run its burst: the next message waits for a real task.
  nextTask.run(() => {
    inTask = false;
    deliverNext();
  });
}

function deliverNext(): void {
  const delivery = queue[head];
  if (delivery === undefined) {
    scheduled = false;
    return;
  }
  queue[head] = undefined as unknown as Delivery;
  head++;
  if (head === queue.length) {
    queue.length = 0;
    head = 0;
  } else if (head >= 1024 && head * 2 >= queue.length) {
    queue.splice(0, head);
    head = 0;
  }
  if (!inTask) {
    inTask = true;
    burstStart = now();
    burstEnd.run(endBurst);
  }
  const { port, data } = delivery;
  const handler = port.receiver;
  if (handler !== null) {
    try {
      handler({ data } as MessageEvent);
    } catch (error) {
      reportListenerError(error);
    }
  }
  // Queued only now, behind every microtask the handler started.
  scheduled = false;
  schedule();
}

/** Message currently being posted with exclusive ownership (zero-copy on `LocalPort`). */
let ownedInFlight: object | null = null;

/**
 * Posts a freshly constructed message that no other code will change: the sender either keeps no
 * reference into it, or keeps one it only reads (a client's retained request body, which neither
 * it nor the owner writes). On a `LocalPort`, skips `localClone` (a transfer list is then not
 * detached: the receiver is the buffers' only writer) while still invoking `port.postMessage`, so
 * spies and real `MessagePort`s, which copy as always, behave identically.
 */
export function postOwnedMessage(
  port: { postMessage(message: unknown, transfer?: Transferable[]): void },
  message: object,
  transfer?: Transferable[],
): void {
  const prev = ownedInFlight;
  ownedInFlight = message;
  try {
    if (transfer === undefined) port.postMessage(message);
    else port.postMessage(message, transfer);
  } finally {
    ownedInFlight = prev;
  }
}

/** One end of a `createLocalChannel` pair. */
export class LocalPort implements ProtocolPort {
  #onmessage: ((event: MessageEvent) => void) | null = null;
  #peer: LocalPort | null = null;
  #closed = false;
  /** `onmessage` was set once: messages go straight to the delivery queue. */
  #started = false;
  /** Messages posted to this port before it started, in post order. */
  #held: unknown[] = [];

  get onmessage(): ((event: MessageEvent) => void) | null {
    return this.#onmessage;
  }

  set onmessage(handler: ((event: MessageEvent) => void) | null) {
    this.#onmessage = handler;
    if (handler === null || this.#started) return;
    this.#started = true;
    const held = this.#held;
    this.#held = [];
    if (this.#closed || held.length === 0) return;
    for (const data of held) queue.push({ port: this, data });
    schedule();
  }

  /** The handler to deliver to, or null once closed. */
  get receiver(): ((event: MessageEvent) => void) | null {
    return this.#closed ? null : this.#onmessage;
  }

  static pair(): { readonly port1: LocalPort; readonly port2: LocalPort } {
    const port1 = new LocalPort();
    const port2 = new LocalPort();
    port1.#peer = port2;
    port2.#peer = port1;
    return { port1, port2 };
  }

  postMessage(message: unknown, transfer?: Transferable[]): void {
    // Cloned (and transferred) even when it goes nowhere: a real port detaches a transfer too.
    // Exclusively owned server replies posted via `postOwnedMessage` skip the clone on `LocalPort`.
    const data =
      ownedInFlight !== null && message === ownedInFlight ? message : localClone(message, transfer);
    const peer = this.#peer;
    if (this.#closed || peer === null || peer.#closed) return;
    if (!peer.#started) {
      peer.#held.push(data);
      return;
    }
    queue.push({ port: peer, data });
    schedule();
  }

  close(): void {
    if (this.#closed) return;
    this.#closed = true;
    this.#held = [];
    const peer = this.#peer;
    this.#peer = null;
    if (peer !== null) peer.#peer = null;
    // Its undelivered messages go with it; those it posted to its peer stay queued.
    for (let i = head; i < queue.length; i++) {
      const delivery = queue[i];
      if (delivery?.port === this) queue[i] = { port: delivery.port, data: undefined };
    }
  }
}

/** An in-process channel: `MessageChannel`'s shape, delivered as described above. */
export function createLocalChannel(): { readonly port1: LocalPort; readonly port2: LocalPort } {
  return LocalPort.pair();
}
