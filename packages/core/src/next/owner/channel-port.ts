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
 *
 * Everyone on the channel hears everything, and a client can have two owners there for a moment: one
 * that lost the database without a word still answers what it was asked before. So every message
 * names the owner of its connection, once the client has its answer. The client stays with the owner
 * that answered first, and an owner takes no message of or for another one.
 */
import type { ProtocolPort } from "./local-port.js";

interface Frame {
  readonly n: number;
  readonly owner: string | undefined;
  readonly message: unknown;
}

export class ChannelPort implements ProtocolPort {
  onmessage: ((event: MessageEvent) => void) | null = null;
  readonly #channel: BroadcastChannel;
  #closed = false;
  #sent = 0;
  #received = 0;
  #owner: string | undefined;

  /** `owner`: the id of the owner whose end this is; a client's end learns it. */
  constructor(channel: BroadcastChannel, owner?: string) {
    this.#channel = channel;
    this.#owner = owner;
    channel.onmessage = (event: MessageEvent) => {
      const frame = event.data as Partial<Frame> | null;
      if (frame?.n !== this.#received) return;
      if (frame.owner !== undefined && frame.owner !== (this.#owner ??= frame.owner)) return;
      this.#received++;
      this.onmessage?.({ data: frame.message } as MessageEvent);
    };
  }

  postMessage(message: unknown, transfer: Transferable[] = []): void {
    if (this.#closed) return;
    this.#channel.postMessage({ n: this.#sent, owner: this.#owner, message } satisfies Frame);
    this.#sent++;
    if (transfer.length > 0) structuredClone(null, { transfer });
  }

  close(): void {
    this.#closed = true;
    this.onmessage = null;
    this.#channel.close();
  }
}
