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
 *   1,024-entry cache. A duplicate (a client's retry of a request this instance already saw) on
 *   a port it was answered on makes no second connection: while the first is being answered, or
 *   after it got a port, it is dropped (the client keeps the port it asked on until it is
 *   answered); after `noOwner` or `unreachable` the same answer is sent again. A retry on a port
 *   no `port` answer went to is served again: the client opens a fresh port only when the answer
 *   did not reach it, and it says `bye` to a second port it did not need (connector.ts).
 * - A port the client could not be sent is not an answer: the request is forgotten, so its retry
 *   is served.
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
/**
 * A request's answer, and the ids of the client ports a `port` answer was sent on (ids, not
 * ports: the cache must not keep a closed tab's port alive).
 */
interface Answered {
  readonly answer: Answer;
  readonly portsAnswered: ReadonlySet<number>;
}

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
  readonly #answered = new Map<string, Answered>();
  /** A small id per client port, for `#answered`. */
  readonly #portIds = new WeakMap<MessagePort, number>();
  #nextPortId = 0;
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

  #portId(port: MessagePort): number {
    let id = this.#portIds.get(port);
    if (id === undefined) {
      id = ++this.#nextPortId;
      this.#portIds.set(port, id);
    }
    return id;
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

  /** Bounded cap on waiter ports held per database so closed tabs without `close` events cannot leak unboundedly. */
  static readonly #maxWaitersPerDb = 256;

  /** Holds `port` for the next `registered` announcement of `db`. */
  #wait(db: string, port: MessagePort): void {
    let waiting = this.#waiters.get(db);
    if (waiting === undefined) {
      waiting = new Set();
      this.#waiters.set(db, waiting);
    }
    if (!waiting.has(port) && waiting.size >= Broker.#maxWaitersPerDb) {
      const oldest = waiting.values().next().value;
      if (oldest !== undefined) waiting.delete(oldest);
    }
    waiting.add(port);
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
        this.#post(port, { t: "pong", nonce: message.nonce });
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
        const portId = this.#portId(port);
        const seen = this.#answered.get(key);
        if (seen !== undefined) {
          this.#duplicates++;
          if (seen.answer === "noOwner" || seen.answer === "unreachable") {
            this.#post(port, { t: seen.answer, nonce: message.nonce });
            return;
          }
          // Its port went out on other ports, and the client asks again on a fresh one: that
          // answer never reached it. Served again below; any other duplicate is dropped.
          if (seen.answer !== "port" || seen.portsAnswered.has(portId)) return;
          this.#answered.delete(key);
        }
        const portsAnswered = seen?.portsAnswered ?? new Set<number>();
        const pending: Answered = { answer: "pending", portsAnswered };
        this.#answered.set(key, pending);
        if (this.#answered.size > ANSWERED_LIMIT) {
          const oldest = this.#answered.keys().next();
          if (oldest.done !== true) this.#answered.delete(oldest.value);
        }
        // While it is answered, and after any answer but a port, the asker may wait for the next
        // owner (none yet, a successor starting, a version refusal to settle): it is told once,
        // then forgotten. An asker that got a port waits for nothing (connector.ts asks again if
        // that connection fails), so it is not held: a long-lived tab's port is not kept for an
        // announcement it never needs.
        this.#wait(message.db, port);
        const owner = this.#owners.get(message.db);
        let holder: string | null;
        try {
          holder = await this.#hostHolder(message.db);
        } catch {
          if (this.#answered.get(key) === pending) this.#answered.delete(key);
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
            if (
              this.#post(
                port,
                {
                  t: "port",
                  nonce: message.nonce,
                  ownerId: current.ownerId,
                  port: channel.port2,
                },
                [channel.port2],
              )
            ) {
              const waiting = this.#waiters.get(message.db);
              if (waiting !== undefined) {
                waiting.delete(port);
                if (waiting.size === 0) this.#waiters.delete(message.db);
              }
              this.#answered.set(key, {
                answer: "port",
                portsAnswered: new Set([...portsAnswered, portId]),
              });
              return;
            }
            // The client's port is gone: no answer reached it, so its retry (on a fresh port)
            // must be served. The owner's end is told `bye`, as a client says to a port it does
            // not need (connector.ts), so it ends the connection.
            try {
              channel.port2.postMessage({ t: "bye" });
            } catch {
              // Ignore if the port is already detached/closed.
            }
            channel.port2.close();
            if (this.#answered.get(key) === pending) {
              if (portsAnswered.size > 0)
                this.#answered.set(key, { answer: "port", portsAnswered });
              else this.#answered.delete(key);
            }
            return;
          }
          channel.port1.close();
          channel.port2.close();
          if (this.#owners.get(message.db) === current) this.#owners.delete(message.db);
        } else if (owner !== undefined && this.#owners.get(message.db) === owner) {
          this.#owners.delete(message.db);
        }
        const answer = held ? "unreachable" : "noOwner";
        this.#answered.set(key, { answer, portsAnswered });
        // Held again: another request on this port may have been answered with a port meanwhile.
        this.#wait(message.db, port);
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
