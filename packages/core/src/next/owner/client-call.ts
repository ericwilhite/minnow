/** Abort requests, not promises: only a terminal no-effect cancellation becomes signal.reason. */
import { ownedOrNone } from "../signals.js";
import type { ProtocolClient } from "./client.js";
import { packColumns } from "./client-input.js";
import { decodeResult } from "./result.js";
import type { Result, Row } from "./api.js";
export type RequestBody = Parameters<ProtocolClient["send"]>[0];
export function cancelledReason(error: unknown, signal?: AbortSignal): unknown {
  return signal?.aborted &&
    error instanceof Error &&
    "code" in error &&
    error.code === "MINNOW_CANCELLED"
    ? signal.reason
    : error;
}
export async function callTask<T>(
  client: ProtocolClient,
  task: { readonly seq: number; readonly promise: Promise<T> },
  signal?: AbortSignal,
): Promise<T> {
  const abort = () => client.cancel(task.seq);
  ownedOrNone(signal)?.addEventListener("abort", abort, { once: true });
  if (signal?.aborted) abort();
  try {
    return await task.promise;
  } catch (error) {
    throw cancelledReason(error, signal);
  } finally {
    ownedOrNone(signal)?.removeEventListener("abort", abort);
  }
}
export function callResult<TRow = Row>(
  client: ProtocolClient,
  body: RequestBody,
  signal?: AbortSignal,
): Promise<Result<TRow>> {
  // Clone BEFORE awaiting readiness or a terminal reply. Retries keep precisely this input;
  // a user's later mutation cannot change the meaning of an unanswered write (R9).
  signal?.throwIfAborted();
  const clone = structuredClone(body);
  // A batch write's columns cross as buffers, packed from the clone (client-input.ts).
  const input = clone.t === "write" ? { ...clone, columns: packColumns(clone.columns) } : clone;
  // Cloning can run the caller's code (a getter on its parameters), which may abort: the request
  // takes the signal, so it is refused unsent if that happened, and is cancelled through it after
  // (#84 round 4 review: an INSERT aborted during the clone was sent, and committed).
  const task = client.send(input, signal === undefined ? {} : { signal });
  return task.promise.then(decodeResult<TRow>, (error: unknown) => {
    throw cancelledReason(error, signal);
  });
}
