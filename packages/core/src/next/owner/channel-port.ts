/**
 * A connection between two tabs that share no broker: a port over a BroadcastChannel of its own
 * (election.ts "Without a shared broker").
 *
 * It keeps what the protocol relies on in a `MessagePort`: order, structured-clone copies taken
 * at the call, a `postMessage` after `close()` that does nothing, and detached transfers (a
 * BroadcastChannel cannot transfer, so the buffers are copied and then detached). Messages are
 * numbered. A channel that skipped one would hand the protocol a result with rows missing, so
 * from a gap on the port is silent: the client's silence deadline then ends the connection as it
 * ends one to a dead owner.
 */
import type { ProtocolPort } from "./local-port.js";

export class ChannelPort implements ProtocolPort {
  onmessage: ((event: MessageEvent) => void) | null = null;
  readonly #channel: BroadcastChannel;
  #closed = false;
  #sent = 0;
  #received = 0;

  constructor(channel: BroadcastChannel) {
    this.#channel = channel;
    channel.onmessage = (event: MessageEvent) => {
      const frame = event.data as { readonly n?: number; readonly message?: unknown } | null;
      if (frame?.n !== this.#received) return;
      this.#received++;
      this.onmessage?.({ data: frame.message } as MessageEvent);
    };
  }

  postMessage(message: unknown, transfer: Transferable[] = []): void {
    if (this.#closed) return;
    this.#channel.postMessage({ n: this.#sent, message });
    this.#sent++;
    if (transfer.length > 0) structuredClone(null, { transfer });
  }

  close(): void {
    this.#closed = true;
    this.onmessage = null;
    this.#channel.close();
  }
}
