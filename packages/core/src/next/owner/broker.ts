/**
 * The port broker (election.ts "Reaching the owner"): runs in a SharedWorker shared by every
 * context of the origin. It keeps one registration per database and, for each `connect`, creates
 * a MessageChannel and hands one end to the owner and the other to the client. After that the
 * broker is off the path.
 *
 * - It checks the host lock (`navigator.locks.query()`) before handing out a port: a registration
 *   is live only while the context it names (`lockHolder`) holds the host lock. A dead one is
 *   dropped, never used (`noOwner`, or `unreachable` while a successor that has not registered yet
 *   holds the lock). A held host lock with no live registration here is `unreachable`: the owner
 *   registered with another broker (another build's script) or is still starting.
 * - A registration is announced (`registered`) to the contexts that asked about that database
 *   since its last registration, so waiting clients reconnect at once. The broker keeps no other
 *   reference to a client's port: a port is held only until the next registration of the database
 *   it asked about (or its `close` event, where the platform fires one), so closed tabs are not
 *   kept or broadcast to.
 * - It takes no locks itself.
 * - A message with no `v`, or a `v` outside `[MIN_BROKER_PROTOCOL, BROKER_PROTOCOL]`, is answered
 *   at once with `versionMismatch` (echoing its `nonce`), never dropped: its sender fails fast.
 * - Each instance has a random id (`instance`), announced first on every port it accepts: a port
 *   that sees a new id was reattached to a replaced broker (WebKit 26.6, owner/webkit-sharedworker.md)
 *   with no registrations, so owners register again and clients ask again.
 * - Register is acknowledged per instance; duplicate registrations re-send the acknowledgement.
 * - A request id (`connect`'s `nonce`, per client) is deduplicated within this instance's bounded
 *   1,024-entry cache. A duplicate (a client's retry
 *   of a request this instance already saw) makes no second connection: while the first is being
 *   answered, or after it got a port, it is dropped (the client keeps the port it asked on until
 *   it is answered); after `noOwner` or `unreachable` the same answer is sent again.
 */
import {
  BROKER_PROTOCOL,
  MIN_BROKER_PROTOCOL,
  brokerVersionSupported,
  hostLockName,
  randomId,
  type BrokerMessage,
} from "./election.js";

/** Request ids remembered per instance (oldest forgotten first). */
const ANSWERED_LIMIT = 1_024;
type Answer = "pending" | "port" | "noOwner" | "unreachable";

/** The slice of `navigator.locks` the broker uses. */
export interface LockQuery {
  query(): Promise<{
    readonly held?: ReadonlyArray<{ readonly name?: string; readonly clientId?: string }>;
  }>;
}

interface Registration {
  readonly ownerId: string;
  readonly protocol: number;
  readonly port: MessagePort;
  readonly lockHolder: string | null;
}

export class Broker {
  readonly #locks: LockQuery;
  readonly #owners = new Map<string, Registration>();
  /** Per database, the ports that asked since its last registration (told of the next one). */
  readonly #waiters = new Map<string, Set<MessagePort>>();

  /** This instance's id. */
  readonly instance = randomId();
  /** The outcome per `clientId:nonce` this instance saw, in arrival order. */
  readonly #answered = new Map<string, Answer>();
  #duplicates = 0;

  constructor(locks: LockQuery) {
    this.#locks = locks;
  }

  /** Duplicate requests this instance received (tests). */
  get duplicates(): number {
    return this.#duplicates;
  }

  /** The owner id registered per database (tests). */
  get registrations(): ReadonlyMap<string, string> {
    return new Map([...this.#owners].map(([db, owner]) => [db, owner.ownerId]));
  }

  /** Serves a newly connected context's port. */
  accept(port: MessagePort): void {
    port.onmessage = (event: MessageEvent) => {
      void this.#receive(port, event.data as BrokerMessage).catch(() => {
        this.#forget(port);
      });
    };
    this.#post(port, {
      t: "instance",
      v: BROKER_PROTOCOL,
      supportedMin: MIN_BROKER_PROTOCOL,
      instance: this.instance,
    });
    // Where the platform reports an entangled port's closing (a closed tab), forget it at once.
    if (typeof port.addEventListener === "function")
      port.addEventListener("close", () => {
        this.#forget(port);
      });
  }

  #post(port: MessagePort, message: BrokerMessage, transfer?: Transferable[]): boolean {
    try {
      if (transfer === undefined) port.postMessage(message);
      else port.postMessage(message, transfer);
      return true;
    } catch {
      this.#forget(port);
      return false;
    }
  }

  /** Ports held for announcements, over all databases (tests). */
  get heldPorts(): number {
    let count = 0;
    for (const ports of this.#waiters.values()) count += ports.size;
    return count;
  }

  #forget(port: MessagePort): void {
    for (const [db, ports] of this.#waiters) {
      ports.delete(port);
      if (ports.size === 0) this.#waiters.delete(db);
    }
  }

  /** Who holds the host lock: `null` when nobody does, `""` when the platform hides the id. */
  async #hostHolder(db: string): Promise<string | null> {
    const state = await this.#locks.query();
    const name = hostLockName(db);
    const held = (state.held ?? []).find((lock) => lock.name === name);
    return held === undefined ? null : (held.clientId ?? "");
  }

  async #receive(port: MessagePort, message: BrokerMessage): Promise<void> {
    if (typeof message !== "object" || (message as unknown) === null) return;
    const v = (message as { v?: unknown }).v;
    if (!brokerVersionSupported(v)) {
      // Never silence: a sender of another format would retry until its bound (15 s) first.
      const nonce = (message as { nonce?: unknown }).nonce;
      this.#post(port, {
        t: "versionMismatch",
        v: BROKER_PROTOCOL,
        supportedMin: MIN_BROKER_PROTOCOL,
        supportedMax: BROKER_PROTOCOL,
        ...(typeof nonce === "number" ? { nonce } : {}),
      });
      return;
    }
    switch (message.t) {
      case "ping":
        port.postMessage({ t: "pong", nonce: message.nonce } satisfies BrokerMessage);
        return;
      case "register":
        if (message.instance !== undefined && message.instance !== this.instance) return;
        this.#owners.set(message.db, {
          ownerId: message.ownerId,
          protocol: message.protocol,
          port,
          lockHolder: message.lockHolder,
        });
        this.#post(port, {
          t: "registrationAck",
          db: message.db,
          ownerId: message.ownerId,
          instance: this.instance,
        });
        {
          const waiting = this.#waiters.get(message.db);
          this.#waiters.delete(message.db);
          for (const other of waiting ?? [])
            this.#post(other, {
              t: "registered",
              db: message.db,
              ownerId: message.ownerId,
            });
        }
        return;
      case "unregister":
        if (this.#owners.get(message.db)?.ownerId === message.ownerId)
          this.#owners.delete(message.db);
        this.#forget(port);
        return;
      case "connect": {
        const key = `${message.clientId}:${String(message.nonce)}`;
        const seen = this.#answered.get(key);
        if (seen !== undefined) {
          this.#duplicates++;
          if (seen === "noOwner" || seen === "unreachable")
            port.postMessage({ t: seen, nonce: message.nonce } satisfies BrokerMessage);
          return;
        }
        this.#answered.set(key, "pending");
        if (this.#answered.size > ANSWERED_LIMIT) {
          const oldest = this.#answered.keys().next();
          if (oldest.done !== true) this.#answered.delete(oldest.value);
        }
        // Whatever the answer, the asker may wait for the next owner (none yet, a successor
        // starting, a version refusal to settle): it is told once, then forgotten.
        let waiting = this.#waiters.get(message.db);
        if (waiting === undefined) {
          waiting = new Set();
          this.#waiters.set(message.db, waiting);
        }
        waiting.add(port);
        const owner = this.#owners.get(message.db);
        let holder: string | null;
        try {
          holder = await this.#hostHolder(message.db);
        } catch {
          if (this.#answered.get(key) === "pending") this.#answered.delete(key);
          return;
        }
        const held = holder !== null;
        const isLive = (candidate: Registration | undefined): candidate is Registration =>
          candidate !== undefined &&
          held &&
          (candidate.lockHolder === null || holder === "" || candidate.lockHolder === holder);
        // Re-read after awaiting locks.query(): a successor owner may have registered while the
        // lock query was in flight. Never delete a newer registration on a stale snapshot's check.
        const current = this.#owners.get(message.db);
        if (isLive(current)) {
          const channel = new MessageChannel();
          if (
            this.#post(
              current.port,
              {
                t: "client",
                clientId: message.clientId,
                port: channel.port1,
              },
              [channel.port1],
            )
          ) {
            this.#post(
              port,
              {
                t: "port",
                nonce: message.nonce,
                ownerId: current.ownerId,
                port: channel.port2,
              },
              [channel.port2],
            );
            this.#answered.set(key, "port");
            return;
          }
          channel.port1.close();
          channel.port2.close();
          if (this.#owners.get(message.db) === current) this.#owners.delete(message.db);
        } else if (owner !== undefined && this.#owners.get(message.db) === owner) {
          this.#owners.delete(message.db);
        }
        const answer = held ? "unreachable" : "noOwner";
        this.#answered.set(key, answer);
        this.#post(port, { t: answer, nonce: message.nonce });
        return;
      }
      default:
        return;
    }
  }
}

/** The SharedWorker entry: `serveBroker(self, navigator.locks)`. */
export function serveBroker(
  scope: { onconnect: ((event: MessageEvent) => void) | null },
  locks: LockQuery,
): Broker {
  const broker = new Broker(locks);
  scope.onconnect = (event: MessageEvent) => {
    const port = event.ports[0];
    if (port !== undefined) broker.accept(port);
  };
  return broker;
}
