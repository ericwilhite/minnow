/**
 * `DeferredStream`: a result stream handed out before its execution exists (an unbuffered
 * RETURNING write waits for the writer slot first). Contract: exec/result.ts `ResultStream` —
 * `pacedByCaller()` is idempotent and reaches the execution's stream whether the consumer calls it
 * before or after that stream is attached, exactly as `cancel()` does.
 */
import { expect, it } from "vitest";
import type { ResultFrame, ResultStream } from "../exec/result.js";
import { DeferredStream } from "./compose.js";

function target() {
  const calls: string[] = [];
  const stream: ResultStream = {
    columns: [],
    next: () => Promise.resolve(null),
    poll: () => null,
    cancel: (reason?: unknown) => {
      calls.push(`cancel:${String(reason)}`);
    },
    pacedByCaller: () => {
      calls.push("paced");
    },
  };
  return { stream, calls };
}

it("pacedByCaller() before attach() reaches the stream once it is attached", () => {
  const deferred = new DeferredStream([]);
  const { stream, calls } = target();
  deferred.pacedByCaller();
  deferred.pacedByCaller();
  expect(calls).toEqual([]);
  deferred.attach(stream);
  expect(calls).toEqual(["paced"]);
});

it("pacedByCaller() after attach() forwards to the attached stream at once", () => {
  const deferred = new DeferredStream([]);
  const { stream, calls } = target();
  deferred.attach(stream);
  expect(calls).toEqual([]);
  deferred.pacedByCaller();
  expect(calls).toEqual(["paced"]);
});

it("an unpaced stream is attached unpaced; pacing and a cancel both reach it, paced first", () => {
  const unpaced = target();
  new DeferredStream([]).attach(unpaced.stream);
  expect(unpaced.calls).toEqual([]);
  const deferred = new DeferredStream([]);
  const { stream, calls } = target();
  deferred.cancel("stop");
  deferred.pacedByCaller();
  deferred.attach(stream);
  expect(calls).toEqual(["paced", "cancel:stop"]);
});

it("a stream without pacedByCaller() is attached and read as before", async () => {
  const deferred = new DeferredStream([]);
  const frame = { payload: { sequence: 0 } } as unknown as ResultFrame;
  const frames = [frame, null];
  deferred.pacedByCaller();
  deferred.attach({
    columns: [],
    next: () => Promise.resolve(frames.shift() ?? null),
    poll: () => undefined,
    cancel: () => undefined,
  });
  expect(await deferred.next()).toBe(frame);
  expect(await deferred.next()).toBeNull();
});

it("a stream that failed before attaching ignores pacing and the attach", async () => {
  const deferred = new DeferredStream([]);
  const { stream, calls } = target();
  deferred.fail(new Error("no writer slot"));
  deferred.pacedByCaller();
  deferred.attach(stream);
  expect(calls).toEqual([]);
  await expect(deferred.next()).rejects.toThrow("no writer slot");
});
