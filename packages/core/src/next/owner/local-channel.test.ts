import { afterEach, expect, it, vi } from "vitest";
import { StoreQuotaError } from "../storage-errors.js";
import { classifyError } from "./classify-error.js";
import { ProtocolClient } from "./client.js";
import { OutcomeUnknownError, OwnerUnreachableError, OwnerUnresponsiveError } from "./errors.js";
import { LOCAL_BURST_MS, createLocalChannel } from "./local-channel.js";
import { postOwnedMessage } from "./local-port.js";
import { PROTOCOL_VERSION } from "./protocol.js";

/** `ArrayBuffer.prototype.detached` (ES2024; the project's lib is older). */
function detached(buffer: ArrayBufferLike): boolean {
  return (buffer as { detached?: boolean }).detached === true;
}

/** The local channel keeps what the protocol relies on from a MessagePort (HTML "Channel messaging"). */

function collect(port: { onmessage: ((event: MessageEvent) => void) | null }): unknown[] {
  const seen: unknown[] = [];
  port.onmessage = (event) => seen.push(event.data);
  return seen;
}

/** Lets every queued local delivery run. Each may need a real task of its own: on a slow machine one
 * delivery can use up its burst (`LOCAL_BURST_MS`), and the next then waits for a task. */
async function settle(): Promise<void> {
  for (let turn = 0; turn < 20; turn++) await new Promise((resolve) => setTimeout(resolve, 0));
}

afterEach(() => {
  vi.unstubAllGlobals();
});

it("delivers later, never inside postMessage, in post order across both directions", async () => {
  const { port1, port2 } = createLocalChannel();
  const order: string[] = [];
  port1.onmessage = (event) => order.push(`1:${String(event.data)}`);
  port2.onmessage = (event) => {
    order.push(`2:${String(event.data)}`);
    if (event.data === "a") port2.postMessage("reply");
  };
  port1.postMessage("a");
  port2.postMessage("x");
  port1.postMessage("b");
  expect(order).toEqual([]);
  await settle();
  expect(order).toEqual(["2:a", "1:x", "2:b", "1:reply"]);
});

it("queues the next delivery behind the microtasks the previous handler started", async () => {
  const { port1, port2 } = createLocalChannel();
  const order: string[] = [];
  port2.onmessage = (event) => {
    order.push(String(event.data));
    void Promise.resolve().then(() => order.push(`after ${String(event.data)}`));
  };
  port1.postMessage("a");
  port1.postMessage("b");
  await settle();
  expect(order).toEqual(["a", "after a", "b", "after b"]);
});

it("copies messages: neither side sees the other's later changes", async () => {
  const { port1, port2 } = createLocalChannel();
  const seen = collect(port2);
  const message = { list: [1, 2], bytes: new Uint8Array([1]) };
  port1.postMessage(message);
  message.list.push(3);
  message.bytes[0] = 9;
  await settle();
  expect(seen).toEqual([{ list: [1, 2], bytes: new Uint8Array([1]) }]);
  expect(seen[0]).not.toBe(message);
});

it("detaches transferred buffers from the sender", async () => {
  const { port1, port2 } = createLocalChannel();
  const seen = collect(port2);
  const values = new Float64Array([1.5, 2.5]);
  port1.postMessage({ values }, [values.buffer]);
  expect(detached(values.buffer)).toBe(true);
  await settle();
  expect([...(seen[0] as { values: Float64Array }).values]).toEqual([1.5, 2.5]);
});

it("delivers an owned post as the posted object, uncopied and with its transfer attached", async () => {
  const { port1, port2 } = createLocalChannel();
  const seen = collect(port2);
  const values = new Float64Array([1.5, 2.5]);
  const owned = { values };
  const post = vi.spyOn(port1, "postMessage");
  postOwnedMessage(port1, owned);
  postOwnedMessage(port1, { values }, [values.buffer]);
  // The ownership mark is only for that one post: a plain post afterwards is copied again.
  port1.postMessage(owned);
  // A real port is called as it would be otherwise: no transfer argument when there is none.
  expect(post.mock.calls.map((call) => call.length)).toEqual([1, 2, 1]);
  expect(detached(values.buffer)).toBe(false);
  await settle();
  expect(seen[0]).toBe(owned);
  expect((seen[1] as { values: Float64Array }).values).toBe(values);
  expect(seen[2]).not.toBe(owned);
  expect(seen[2]).toEqual(owned);
});

it("throws an uncloneable message from postMessage and sends nothing", async () => {
  const { port1, port2 } = createLocalChannel();
  const seen = collect(port2);
  expect(() => {
    port1.postMessage({ f: () => 1 });
  }).toThrow(expect.objectContaining({ name: "DataCloneError" }));
  await settle();
  expect(seen).toEqual([]);
});

it("close drops the closed port's deliveries but delivers what it posted before", async () => {
  const { port1, port2 } = createLocalChannel();
  const atOne = collect(port1);
  const atTwo = collect(port2);
  port2.postMessage("to one, dropped");
  port1.postMessage("bye");
  port1.close();
  port1.postMessage("after close");
  port2.postMessage("to closed");
  await settle();
  expect(atOne).toEqual([]);
  expect(atTwo).toEqual(["bye"]);
});

it("holds messages posted before onmessage is first set, as a real MessagePort does", async () => {
  // The authority: a real channel's port queues until its onmessage starts it.
  const real = new MessageChannel();
  const local = createLocalChannel();
  const seen = { real: [] as unknown[], local: [] as unknown[] };
  /** Posts to both channels' first ports. */
  const post = (message: string) => {
    real.port1.postMessage(message);
    local.port1.postMessage(message);
  };
  try {
    post("a");
    post("b");
    await settle();
    expect(seen).toEqual({ real: [], local: [] });
    real.port2.onmessage = (event) => seen.real.push(event.data);
    local.port2.onmessage = (event) => seen.local.push(event.data);
    post("c");
    await settle();
    expect(seen.local).toEqual(["a", "b", "c"]);
    expect(seen.real).toEqual(seen.local);
  } finally {
    real.port1.close();
    real.port2.close();
  }
});

it("queues held messages behind those already waiting, and drops them if closed first", async () => {
  const first = createLocalChannel();
  const second = createLocalChannel();
  const closed = createLocalChannel();
  const order: string[] = [];
  first.port2.onmessage = (event) => {
    order.push(String(event.data));
    // Started inside a delivery: its held message goes behind "first 2", queued before it.
    if (event.data === "first 1") second.port2.onmessage = (next) => order.push(String(next.data));
  };
  second.port1.postMessage("second, held");
  closed.port1.postMessage("never delivered");
  first.port1.postMessage("first 1");
  first.port1.postMessage("first 2");
  closed.port2.close();
  const late: unknown[] = [];
  closed.port2.onmessage = (event) => late.push(event.data);
  await settle();
  expect(order).toEqual(["first 1", "first 2", "second, held"]);
  expect(late).toEqual([]);
  // Once started, a null onmessage drops what arrives (a real port dispatches to no listener).
  second.port2.onmessage = null;
  second.port1.postMessage("dropped");
  await settle();
  second.port2.onmessage = (event) => order.push(String(event.data));
  second.port1.postMessage("after");
  await settle();
  expect(order).toEqual(["first 1", "first 2", "second, held", "after"]);
});

it("reports a throwing handler and still delivers the next message", async () => {
  const reported: unknown[] = [];
  vi.stubGlobal("reportError", (error: unknown) => reported.push(error));
  const { port1, port2 } = createLocalChannel();
  const seen: unknown[] = [];
  port2.onmessage = (event) => {
    seen.push(event.data);
    if (event.data === "boom") throw new Error("handler failed");
  };
  port1.postMessage("boom");
  port1.postMessage("next");
  await settle();
  expect(seen).toEqual(["boom", "next"]);
  expect(reported).toEqual([new Error("handler failed")]);
});

it("yields to a real task once a burst of round trips has run its budget", async () => {
  const { port1, port2 } = createLocalChannel();
  port2.onmessage = (event) => {
    port2.postMessage(event.data);
  };
  let timerRan = false;
  let roundTrips = 0;
  let sawTimer = -1;
  const started = performance.now();
  const maxMs = (process.env.MINNOW_COVERAGE_RUN === "1" ? 200 : 20) * LOCAL_BURST_MS;
  await new Promise<void>((resolve) => {
    port1.onmessage = () => {
      roundTrips++;
      if (timerRan && sawTimer < 0) sawTimer = roundTrips;
      // Ping-pong until the timer has run, or long past the budget if it never does.
      if ((timerRan && roundTrips > sawTimer) || performance.now() - started > maxMs) resolve();
      else port1.postMessage("ping");
    };
    setTimeout(() => {
      timerRan = true;
    }, 0);
    port1.postMessage("ping");
  });
  // An endless microtask chain would have starved the timer; a burst gives way to it.
  expect(timerRan).toBe(true);
  expect(sawTimer).toBeGreaterThan(1);
  expect(performance.now() - started).toBeLessThan(maxMs);
});

it("answers under fake timers and leaves no fake timer behind", async () => {
  const { port1, port2 } = createLocalChannel();
  port2.onmessage = (event) => {
    port2.postMessage(event.data);
  };
  const pingPong = (count: number) =>
    new Promise<void>((resolve) => {
      let roundTrips = 0;
      port1.onmessage = () => {
        if (++roundTrips >= count) resolve();
        else port1.postMessage("ping");
      };
      port1.postMessage("ping");
    });
  vi.useFakeTimers();
  try {
    const before = vi.getTimerCount();
    const started = Date.now();
    // A short burst: its end is marked in a later task, which is not a (faked) global timer.
    await pingPong(10);
    expect(vi.getTimerCount()).toBe(before);
    // Far past a burst's budget (about 4 ms): deliveries that wait for a real task still get it
    // with the timers faked and never advanced.
    await pingPong(20_000);
    expect(vi.getTimerCount()).toBe(before);
    expect(Date.now()).toBe(started);
  } finally {
    vi.useRealTimers();
  }
});

it("an in-process owner that stopped is reported with its stop reason, never as a 10 s timeout", async () => {
  // A hand-driven owner on a local channel: it welcomes the client, then stops without answering
  // the requests it was sent. The local facade (database.ts) gives up with the stop reason.
  const { port1, port2 } = createLocalChannel();
  const sent: Array<{ t?: string }> = [];
  port2.onmessage = (event) => {
    const message = event.data as { t?: string };
    sent.push(message);
    if (message.t !== "hello") return;
    port2.postMessage({
      t: "welcome",
      databaseId: 1n,
      protocol: PROTOCOL_VERSION,
      build: "x",
      ownerId: "o",
      epoch: 1,
      durability: "strict",
      limits: {
        maxOutstanding: 64,
        retryWindowMs: 60_000,
        frameBytes: 65_536,
        aliveIntervalMs: 1_000,
      },
      lockHolder: null,
    });
  };
  const client = new ProtocolClient();
  try {
    await client.connect(port1);
    const write = client.query("INSERT INTO t VALUES (1)", [], { mutation: true });
    const read = client.query("SELECT 1");
    write.catch(() => undefined);
    read.catch(() => undefined);
    await settle();
    expect(sent.filter((message) => message.t === "statement")).toHaveLength(2);
    const detail = "The local native owner stopped (closing)";
    client.giveUp(detail);
    // The sent write may have committed: OutcomeUnknownError, whose cause says the owner stopped.
    const writeError = await write.then(
      () => null,
      (error: unknown) => error,
    );
    expect(writeError).toBeInstanceOf(OutcomeUnknownError);
    const cause = (writeError as Error).cause;
    expect(cause).toBeInstanceOf(OwnerUnreachableError);
    expect(cause).not.toBeInstanceOf(OwnerUnresponsiveError);
    expect((cause as OwnerUnreachableError).detail).toBe(detail);
    expect((cause as Error).message).not.toMatch(/did not respond within/u);
    // The read, and any request after the stop, fail with the same reason at once.
    for (const error of [
      await read.then(
        () => null,
        (failure: unknown) => failure,
      ),
      await client.query("SELECT 2").then(
        () => null,
        (failure: unknown) => failure,
      ),
    ]) {
      expect(error).toBeInstanceOf(OwnerUnreachableError);
      expect((error as OwnerUnreachableError).detail).toBe(detail);
      expect((error as Error).message).not.toMatch(/did not respond within/u);
    }
  } finally {
    client.close();
    port1.close();
    port2.close();
  }
});

it("names full storage as the reason when that is why no owner could start", async () => {
  const { port1, port2 } = createLocalChannel();
  port2.onmessage = (event) => {
    const message = event.data as { t?: string };
    if (message.t !== "hello") return;
    port2.postMessage({
      t: "welcome",
      databaseId: 1n,
      protocol: PROTOCOL_VERSION,
      build: "x",
      ownerId: "o",
      epoch: 1,
      durability: "strict",
      limits: {
        maxOutstanding: 64,
        retryWindowMs: 60_000,
        frameBytes: 65_536,
        aliveIntervalMs: 1_000,
      },
      lockHolder: null,
    });
  };
  const failure = (work: Promise<unknown>) =>
    work.then(
      () => null,
      (error: unknown) => error,
    );
  const client = new ProtocolClient();
  try {
    await client.connect(port1);
    const write = failure(client.query("INSERT INTO t VALUES (1)", [], { mutation: true }));
    const read = failure(client.query("SELECT 1"));
    await settle();
    client.giveUp("the owner could not open again", new StoreQuotaError("no room"));
    // The sent write may have committed: that comes first, with the reason as its cause.
    const writeError = await write;
    expect(writeError).toBeInstanceOf(OutcomeUnknownError);
    expect((writeError as Error).cause).toBeInstanceOf(StoreQuotaError);
    // Sent beside that write, so its own effect is not proven either: the reason is its cause.
    const readError = await read;
    expect(readError).toBeInstanceOf(OwnerUnreachableError);
    expect(readError).toMatchObject({
      effect: "unknown",
      cause: expect.any(StoreQuotaError) as unknown,
    });
    const later = await failure(client.query("SELECT 2"));
    expect(later).toBeInstanceOf(StoreQuotaError);
    expect(classifyError(later)).toMatchObject({
      kind: "quota",
      retryable: false,
      mayHavePublished: false,
    });
  } finally {
    client.close();
    port1.close();
    port2.close();
  }
});
