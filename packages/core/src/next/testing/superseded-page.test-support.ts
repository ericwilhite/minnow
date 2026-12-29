/** The page of a tab that a newer build may leave behind: its notes, its server and its reloads. */
import {
  BROKER_PROTOCOL,
  hostLockName,
  ownerAliveLockName,
  ownerLockName,
  skewChannelName,
} from "../owner/election.js";
import { ENGINE_VERSION } from "../owner/engine-version.js";
import type { ClientConnectionOptions } from "../owner/client-connect.js";
import { PROTOCOL_VERSION } from "../owner/protocol.js";
import { deferred, type FullStorageWorld } from "./full-storage.test-support.js";

export class Page extends EventTarget {
  readonly document = Object.assign(new EventTarget(), { visibilityState: "visible" });
  readonly notes = new Map<string, string>();
  readonly navigator = { serviceWorker: { controller: null as object | null } };
  /** How the server answers for the page's address; null while it is away. */
  server: { status: number; type?: ResponseType } | null = { status: 200 };
  /** The page's policy forbids `fetch`. */
  policy = false;
  /** How often the address was asked for. */
  asked = 0;
  reloads = 0;
  /** Whether no owner had the storage when the page reloaded last. */
  released: boolean | null = null;
  /** What loads next, in a page that loads again. */
  onreload: () => void = () => undefined;
  readonly sessionStorage = {
    getItem: (name: string) => this.notes.get(name) ?? null,
    setItem: (name: string, value: string) => void this.notes.set(name, value),
  };
  readonly location = {
    href: "https://app.test/list?page=2",
    reload: () => {
      const locks = this.world.registry.query();
      this.released = !locks.held.some(({ name }) => name === ownerLockName("db"));
      // As in a browser: the page's running code ends first.
      setTimeout(() => {
        this.reloads++;
        this.onreload();
      }, 0);
    },
  };

  constructor(readonly world: FullStorageWorld) {
    super();
  }

  fetch(): Promise<Pick<Response, "status" | "type" | "body">> {
    this.asked++;
    if (this.policy)
      setTimeout(() => {
        const violation = Object.assign(new Event("securitypolicyviolation"), {
          effectiveDirective: "connect-src",
        });
        this.document.dispatchEvent(violation);
      }, 0);
    const answer = this.policy ? null : this.server;
    return answer === null
      ? Promise.reject(new TypeError("Failed to fetch"))
      : Promise.resolve({ type: "basic", body: null, ...answer });
  }

  /** What a tab takes for its page. */
  get target(): NonNullable<ClientConnectionOptions["lifecycleTarget"]> {
    return this as unknown as NonNullable<ClientConnectionOptions["lifecycleTarget"]>;
  }
}

/** The broker of a later build, at the same URL. */
export const laterBroker = (): MessagePort => {
  const { port1, port2 } = new MessageChannel();
  const range = { v: BROKER_PROTOCOL + 1, supportedMin: BROKER_PROTOCOL + 1 };
  port1.onmessage = ({ data }: MessageEvent<{ nonce?: number }>) => {
    port1.postMessage({
      t: "versionMismatch",
      ...range,
      supportedMax: range.v,
      nonce: data.nonce,
    });
  };
  port1.postMessage({ t: "instance", ...range, instance: "ffffffffffffffff" });
  return port2;
};

/** A SharedWorker whose script does not load, or is something else: its port is silent. */
export const silentBroker = (): MessagePort => new MessageChannel().port2;

/**
 * A tab of a build that shares no protocol with this one, as the others see it: it asks the owner
 * to make way, holds the host lock, and answers who owns the database.
 */
export class NewerBuild {
  readonly #channel = new BroadcastChannel(skewChannelName("db"));
  readonly #left = deferred();
  readonly #lock: Promise<unknown>;
  readonly #versions = {
    engine: ENGINE_VERSION + 1,
    protocol: PROTOCOL_VERSION + 1,
    minProtocol: PROTOCOL_VERSION + 1,
  };

  constructor(world: FullStorageWorld) {
    this.#channel.onmessage = ({ data }: MessageEvent<{ t: string }>) => {
      if (data.t === "whoOwns")
        this.#post({
          t: "owner",
          answer: true,
          build: "newer",
          ownerId: "newer",
          epoch: 9,
          broker: null,
        });
    };
    const locks = world.registry.context();
    this.#lock = Promise.all(
      [ownerAliveLockName("db", "newer"), hostLockName("db")].map((name) =>
        locks.request(name, {}, () => this.#left.promise),
      ),
    );
    this.#post({ t: "supersede" });
  }

  #post(message: object): void {
    this.#channel.postMessage({ ...message, ...this.#versions });
  }

  async close(): Promise<void> {
    this.#channel.close();
    this.#left.resolve();
    await this.#lock;
  }
}
