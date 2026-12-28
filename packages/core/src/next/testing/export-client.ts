/**
 * A client that asks for recycling exports (protocol.ts `recycle`): the owner sends each frame in
 * buffers of its own, and gets them back when the consumer releases the frame. No part of the
 * public API asks for one, so this side of it is only here, for the tests and the export
 * benchmark. It runs as a cursor of the ordinary client, over a port that marks the request and
 * keeps the buffers' ids.
 */
import type { FramePayload } from "../exec/result.js";
import { ProtocolClient } from "../owner/client.js";
import { StreamDictionaries } from "../owner/frame.js";
import type { ProtocolPort } from "../owner/local-port.js";
import type {
  ClientMessage,
  OwnerMessage,
  StatementSummary,
  WireColumnMeta,
  WireValue,
} from "../owner/protocol.js";
import { recyclingFrame } from "./recycling-frame.js";

/** Valid until `release()`, also after a cancellation or a reconnect. */
export interface ExportFrame {
  readonly payload: FramePayload;
  /** The stream's dictionaries, in storage of their own: a released frame takes none away. */
  readonly dictionaries: StreamDictionaries;
  /** Gives the frame's buffers back at once: its views become empty. Idempotent. */
  release(): void;
}

export interface ExportStream {
  readonly seq: number;
  readonly columns: Promise<readonly WireColumnMeta[]>;
  readonly frames: AsyncIterableIterator<ExportFrame>;
  readonly done: Promise<StatementSummary>;
  close(): void;
  cancel(): void;
}

interface Receiving {
  sent: boolean;
  failure: Error | null;
  /** The release of each frame that arrived, by its sequence. */
  readonly releases: Map<number, () => void>;
}

export class ExportClient extends ProtocolClient {
  readonly #receiving = new Map<number, Receiving>();
  /** The export whose request is being issued: its seq is not known yet. */
  #issuing: Receiving | null = null;

  override connect(port: ProtocolPort, signal?: AbortSignal) {
    return super.connect(this.#exporting(port), signal);
  }

  override reconnect(port: ProtocolPort, signal?: AbortSignal) {
    return super.reconnect(this.#exporting(port), signal);
  }

  exportStream(
    sql: string,
    params: readonly WireValue[] = [],
    options: { readonly windowBytes?: number; readonly session?: number } = {},
  ): ExportStream {
    const receiving: Receiving = { sent: false, failure: null, releases: new Map() };
    this.#issuing = receiving;
    const cursor = this.cursor(sql, params, options);
    this.#issuing = null;
    const { seq } = cursor;
    this.#receiving.set(seq, receiving);
    const done = cursor.done.then((summary) => {
      if (receiving.failure !== null) throw receiving.failure;
      return summary;
    });
    done.catch(() => undefined);
    const dictionaries = new StreamDictionaries();
    let pulling = false;
    const close = () => {
      if (receiving.sent) cursor.close();
      else this.cancel(seq);
    };
    return {
      seq,
      columns: cursor.columns,
      done,
      close,
      cancel: () => {
        this.cancel(seq);
        if (receiving.sent) cursor.close();
      },
      frames: {
        [Symbol.asyncIterator]() {
          return this;
        },
        next: async () => {
          if (pulling) throw new TypeError("Only one export next() may be pending");
          pulling = true;
          try {
            const next = await cursor.frames.next();
            if (next.done === true) return { value: undefined, done: true };
            const payload = next.value;
            const release = receiving.releases.get(payload.sequence);
            if (release === undefined) throw new Error("Missing export frame capabilities");
            receiving.releases.delete(payload.sequence);
            dictionaries.apply({
              ...payload,
              dictionaries: payload.dictionaries.map((delta) => structuredClone(delta)),
            });
            return { value: { payload, dictionaries, release }, done: false };
          } finally {
            pulling = false;
          }
        },
        return: () => {
          close();
          return Promise.resolve({ value: undefined, done: true });
        },
      },
    };
  }

  /** `port`, with each export's request marked and the buffers it brings registered. */
  #exporting(port: ProtocolPort): ProtocolPort {
    const tap: ProtocolPort = {
      onmessage: null,
      postMessage: (posted: unknown, transfer?: Transferable[]) => {
        let message = posted as ClientMessage;
        if (message.t === "statement") {
          const receiving = this.#receiving.get(message.seq) ?? this.#issuing;
          if (receiving !== null) {
            receiving.sent = true;
            message = { ...message, result: { ...message.result, recycle: true } };
          }
        }
        if (transfer === undefined) port.postMessage(message);
        else port.postMessage(message, transfer);
      },
      close: () => {
        port.close();
      },
    };
    port.onmessage = (event: MessageEvent) => {
      const message = event.data as OwnerMessage;
      if (message.t === "rows" || message.t === "done") {
        const receiving = this.#receiving.get(message.seq);
        if (receiving?.failure === null)
          try {
            message.frames.forEach((frame, i) => {
              const recycling = recyclingFrame(
                frame,
                message.bufferIds?.[i] ?? [],
                // On the connection that brought them. One that has closed drops them.
                (buffers, transfer) => {
                  const back = { t: "returnBuffers", through: frame.sequence, buffers };
                  port.postMessage(back, transfer);
                },
              );
              receiving.releases.set(frame.sequence, () => {
                recycling.release();
              });
            });
          } catch (error) {
            receiving.failure = error as Error;
            this.cancel(message.seq);
          }
      }
      tap.onmessage?.(event);
    };
    return tap;
  }
}
