/**
 * What a client and its owner need of a port, whichever kind it is. The in-process port itself is
 * in local-channel.ts, which a page that talks to a worker never loads.
 */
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

/** The message being posted with exclusive ownership: a `LocalPort` delivers it without a copy. */
let ownedInFlight: object | null = null;

/** Whether `message` is the one `postOwnedMessage` is posting now. */
export function isOwnedMessage(message: unknown): boolean {
  return ownedInFlight !== null && message === ownedInFlight;
}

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
