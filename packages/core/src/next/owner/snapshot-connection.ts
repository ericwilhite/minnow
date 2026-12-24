import { ownedController, ownedSignal } from "../signals.js";
import { SnapshotHandleError } from "../snapshot-errors.js";
export { SnapshotHandleError };
/** Connection-scoped, bounded portable archive transport. Native storage is supplied by the
 * owner composition, never by the page. Handles cannot cross reconnects.
 */
import type { MemoryGovernor, Grant, NativeGrantGroupOptions } from "../memory/governor.js";
import type { SnapshotSink } from "../format/snapshot.js";
import { SnapshotScopeError } from "../snapshot-errors.js";
import { SNAPSHOT_TRANSFER_BYTES, type SnapshotOp } from "./snapshot-api.js";
import type { WireValue } from "./protocol.js";

/**
 * An export gathers the writer's small pieces (a frame header, a value) into chunks of this size,
 * since each chunk costs a round trip to its reader. Half the transport's credit: the other half
 * pays for the exact copy of the last chunk, as a chunk's buffer holds nothing but the chunk.
 */
export const SNAPSHOT_GATHER_BYTES = SNAPSHOT_TRANSFER_BYTES / 2;

export interface SnapshotImportFunding {
  readonly transport: Grant;
  readonly work: readonly Grant[];
}
export interface OwnerSnapshotOperations {
  readonly governor: MemoryGovernor;
  /** Recovery failed: the server must step down rather than serve a stale path. */
  fatal?: boolean;
  fatalError?: unknown;
  /** Complete work minimum, admitted atomically with transport (zero for a pure sink).
   * The supplied work grant belongs to SnapshotConnection; export never admits again. */
  readonly exportMinimumBytes: number;
  export(sink: SnapshotSink, signal: AbortSignal, work: Grant): Promise<void>;
  /**
   * Throws or rejects when an import cannot start, with this database unchanged and still in use:
   * asked before other clients are disconnected for it. Null when it can start at once. `import`
   * itself may still refuse later.
   */
  importable?(): Promise<void> | null;
  /** Spool this one-shot producer, then use the replayable core loader with replace:true.
   * Settle/exclude ordinary writers and reopen ordinary recovery before resolving/rejecting.
   */
  readonly importGrants: NativeGrantGroupOptions["grants"];
  import(
    source: AsyncIterable<Uint8Array>,
    signal: AbortSignal,
    funding: SnapshotImportFunding,
  ): Promise<void>;
}

function deferred<T>() {
  let resolve!: (value: T) => void;
  let reject!: (reason: unknown) => void;
  const promise = new Promise<T>((yes, no) => {
    resolve = yes;
    reject = no;
  });
  // A producer can fail before its next pull; the consumer still observes the same promise.
  void promise.catch(() => undefined);
  return { promise, resolve, reject };
}
function abortError() {
  return new DOMException("Snapshot transport closed", "AbortError");
}
function checkedId(args: readonly WireValue[]): string {
  const id = args[0];
  if (typeof id !== "string" || id.length === 0)
    throw new SnapshotHandleError("Invalid snapshot handle");
  return id;
}
const OPS: ReadonlySet<string> = new Set([
  "snapshotExportOpen",
  "snapshotExportRead",
  "snapshotExportClose",
  "snapshotImportOpen",
  "snapshotImportWrite",
  "snapshotImportFinish",
  "snapshotImportAbort",
]);
export const isSnapshotOp = (op: string): op is SnapshotOp => OPS.has(op);

interface Flow {
  readonly id: string;
  readonly kind: "export" | "import";
  readonly abort: AbortController;
  readonly grant: Grant;
  readonly done: Promise<void>;
  failure?: { readonly reason: unknown };
  busy?: boolean;
  read?: () => Promise<Uint8Array | null>;
  write?: (bytes: Uint8Array) => Promise<void>;
  finish?: () => void;
}

export class SnapshotConnection {
  #flow: Flow | undefined;
  #closed = false;
  #opening: AbortController | undefined;
  #openingDone: Promise<string> | undefined;
  readonly #lifetime = ownedController();
  constructor(readonly operations: OwnerSnapshotOperations) {}

  get active(): boolean {
    return this.#flow !== undefined || this.#opening !== undefined;
  }

  async command(op: SnapshotOp, args: readonly WireValue[], signal: AbortSignal): Promise<unknown> {
    signal.throwIfAborted();
    if (this.#closed) throw new SnapshotHandleError("Snapshot connection has ended");
    if (op === "snapshotExportOpen" || op === "snapshotImportOpen") {
      if (this.#flow !== undefined || this.#opening !== undefined)
        throw new SnapshotHandleError("Close this connection's active snapshot first");
      const opening = ownedController();
      this.#opening = opening;
      try {
        const started = this.#open(
          op === "snapshotExportOpen" ? "export" : "import",
          AbortSignal.any([signal, opening.signal]),
        );
        this.#openingDone = started;
        return await started;
      } finally {
        if (this.#opening === opening) {
          this.#opening = undefined;
          this.#openingDone = undefined;
        }
      }
    }
    const id = checkedId(args),
      flow = this.#flow;
    if (op === "snapshotExportClose" || op === "snapshotImportAbort") {
      if (flow?.id === id) await this.#end(flow);
      return null;
    }
    if (flow?.id !== id)
      throw new SnapshotHandleError("Snapshot handle was lost or belongs to another connection");
    if (flow.failure !== undefined) throw flow.failure.reason;
    if (flow.busy === true) throw new SnapshotHandleError("A snapshot step is already pending");
    flow.busy = true;
    const abort = () => flow.abort.abort(signal.reason);
    ownedSignal(signal).addEventListener("abort", abort, { once: true });
    if (signal.aborted) abort();
    try {
      if (op === "snapshotExportRead") {
        if (flow.read === undefined) throw new SnapshotHandleError("Not an export handle");
        return await flow.read();
      }
      if (op === "snapshotImportWrite") {
        const chunk = args[1];
        if (
          flow.write === undefined ||
          !(chunk instanceof Uint8Array) ||
          chunk.length === 0 ||
          chunk.buffer.byteLength > SNAPSHOT_TRANSFER_BYTES
        )
          throw new SnapshotHandleError("Invalid bounded snapshot chunk");
        await flow.write(chunk);
        return null;
      }
      if (flow.finish === undefined) throw new SnapshotHandleError("Not an import handle");
      flow.finish();
      await flow.done;
      if (this.#flow === flow) this.#flow = undefined;
      return null;
    } finally {
      flow.busy = false;
      ownedSignal(signal).removeEventListener("abort", abort);
    }
  }

  async #open(kind: Flow["kind"], signal: AbortSignal): Promise<string> {
    // Fund the incoming clone or dedicated outgoing buffer BEFORE allowing any chunk message.
    const transport = {
      label: "snapshot transport",
      minimumBytes: SNAPSHOT_TRANSFER_BYTES + 1024,
      spillable: false,
    };
    const grants = await this.operations.governor.admitGroup({
      label: `portable snapshot ${kind}`,
      includesProgress: true,
      grants: [
        transport,
        ...(kind === "export"
          ? [
              {
                label: "portable export",
                minimumBytes: this.operations.exportMinimumBytes,
                spillable: true,
              },
            ]
          : this.operations.importGrants),
      ],
      signal,
    });
    const [grant, work] = grants;
    if (grant === undefined) throw new Error("Missing snapshot transport admission");
    const abort = ownedController(),
      id = crypto.randomUUID();
    const workSignal = AbortSignal.any([abort.signal, signal, this.#lifetime.signal]);
    if (!grant.allocate(SNAPSHOT_TRANSFER_BYTES + 1024)) {
      grant.close();
      for (const part of grants.slice(1)) part.close();
      throw new SnapshotScopeError("Snapshot transport lost its admission");
    }
    let flow: Flow;
    if (kind === "export") {
      if (work === undefined) {
        grant.close();
        throw new SnapshotScopeError("Missing complete snapshot export admission");
      }
      let available = deferred<Uint8Array | null>(),
        consumed = deferred<undefined>();
      let handedOut = false;
      const aborted = () => {
        available.reject(workSignal.reason);
        consumed.reject(workSignal.reason);
      };
      ownedSignal(workSignal).addEventListener("abort", aborted, { once: true });
      /** Hands `chunk` to the reader, and returns once the reader asks for the next. */
      const send = async (chunk: Uint8Array): Promise<void> => {
        workSignal.throwIfAborted();
        available.resolve(chunk);
        await consumed.promise;
      };
      let gathered: Uint8Array | null = null;
      let used = 0;
      const sendGathered = async (): Promise<void> => {
        if (gathered === null) return;
        const chunk = used === gathered.length ? gathered : gathered.slice(0, used);
        gathered = null;
        used = 0;
        await send(chunk);
      };
      const done = Promise.resolve()
        .then(() =>
          this.operations.export(
            {
              // The native sink borrows its input: only dedicated copies are transferred.
              write: async (bytes) => {
                workSignal.throwIfAborted();
                for (let at = 0; at < bytes.length;) {
                  if (gathered === null && bytes.length - at >= SNAPSHOT_GATHER_BYTES) {
                    const chunk = bytes.slice(at, at + SNAPSHOT_TRANSFER_BYTES);
                    at += chunk.length;
                    await send(chunk);
                    continue;
                  }
                  gathered ??= new Uint8Array(SNAPSHOT_GATHER_BYTES);
                  const part = bytes.subarray(at, at + gathered.length - used);
                  gathered.set(part, used);
                  used += part.length;
                  at += part.length;
                  if (used === gathered.length) await sendGathered();
                }
              },
            },
            workSignal,
            work,
          ),
        )
        .then(sendGathered)
        .then(() => {
          available.resolve(null);
        })
        .finally(() => {
          gathered = null;
        });
      flow = {
        id,
        kind,
        abort,
        grant,
        done,
        async read() {
          if (handedOut) {
            handedOut = false;
            const previous = consumed;
            consumed = deferred<undefined>();
            available = deferred<Uint8Array | null>();
            previous.resolve(undefined);
          }
          const chunk = await available.promise;
          handedOut = chunk !== null;
          return chunk;
        },
      };
      void done.catch((reason: unknown) => {
        flow.failure = { reason };
        available.reject(reason);
        consumed.reject(reason);
      });
      void done
        .finally(() => {
          ownedSignal(workSignal).removeEventListener("abort", aborted);
          grant.close();
          work.close();
        })
        .catch(() => undefined);
    } else {
      let waiting = deferred<IteratorResult<Uint8Array>>(),
        consumed = deferred<undefined>();
      const ready = deferred<undefined>();
      const inputState = { ended: false, abandoned: false };
      const isAbandoned = (): boolean => inputState.abandoned;
      let payloadHeld = true;
      const inputEnded = () => {
        if (!payloadHeld) return;
        payloadHeld = false;
        grant.free(SNAPSHOT_TRANSFER_BYTES);
        grant.release(SNAPSHOT_TRANSFER_BYTES);
      };
      const aborted = () => {
        waiting.reject(workSignal.reason);
        consumed.reject(workSignal.reason);
      };
      ownedSignal(workSignal).addEventListener("abort", aborted, { once: true });
      const iterator: AsyncIterator<Uint8Array> = {
        next: () => {
          ready.resolve(undefined);
          consumed.resolve(undefined);
          if (inputState.ended) {
            inputEnded();
            return Promise.resolve({ done: true, value: undefined });
          }
          return waiting.promise.then((result) => {
            waiting = deferred<IteratorResult<Uint8Array>>();
            if (result.done) inputEnded();
            return result;
          });
        },
        return: () => {
          inputState.ended = true;
          inputState.abandoned = true;
          // Abandoned (an import that failed before reading it): its payload is held no more.
          inputEnded();
          consumed.resolve(undefined);
          return Promise.resolve({ done: true, value: undefined });
        },
      };
      const done = Promise.resolve().then(() =>
        this.operations.import({ [Symbol.asyncIterator]: () => iterator }, workSignal, {
          transport: grant,
          work: grants.slice(1),
        }),
      );
      void done.catch((reason: unknown) => {
        flow.failure = { reason };
        ready.reject(reason);
        waiting.reject(reason);
        consumed.reject(reason);
      });
      void done
        .finally(() => {
          ownedSignal(workSignal).removeEventListener("abort", aborted);
          for (const part of grants) part.close();
        })
        .catch(() => undefined);
      flow = {
        id,
        kind,
        abort,
        grant,
        done,
        async write(bytes) {
          if (isAbandoned()) {
            await done;
            throw new SnapshotHandleError("Snapshot input already ended");
          }
          if (inputState.ended) throw new SnapshotHandleError("Snapshot input already ended");
          consumed = deferred<undefined>();
          waiting.resolve({ done: false, value: bytes });
          await consumed.promise;
          if (isAbandoned()) {
            await done;
            throw new SnapshotHandleError("Snapshot input already ended");
          }
        },
        finish() {
          inputState.ended = true;
          waiting.resolve({ done: true, value: undefined });
        },
      };
      // The native spool admits before asking for a chunk. Do not allow input before then.
      await Promise.race([ready.promise, done]);
    }
    if (this.#closed || signal.aborted) {
      abort.abort(signal.reason ?? abortError());
      await flow.done.catch(() => undefined);
      throw signal.reason ?? abortError();
    }
    this.#flow = flow;
    return id;
  }

  async #end(flow: Flow): Promise<void> {
    flow.abort.abort(abortError());
    await flow.done.catch(() => undefined);
    if (this.#flow === flow) this.#flow = undefined;
  }
  async close(): Promise<void> {
    this.#closed = true;
    this.#lifetime.abort(abortError());
    this.#opening?.abort(abortError());
    await this.#openingDone?.catch(() => undefined);
    if (this.#flow !== undefined) await this.#end(this.#flow);
  }
}
