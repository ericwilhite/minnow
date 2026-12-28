/**
 * This build beside the broker and the worker files of Minnow 1.0.0, and theirs beside its pages.
 * Law: election.ts "Version skew". The browser runs one SharedWorker per script URL, and a cache
 * may hand a page the worker file of another build, so neither side can choose which build it
 * talks to. `frozen-wire.test-support.ts` is the one list of their messages.
 */
import { afterEach, beforeEach, expect, it } from "vitest";
import { sleep, until } from "../async.test-support.js";
import { Broker } from "../owner/broker.js";
import { workerOwner, type OwnerHandle } from "../owner/connector.js";
import type { BrokerMessage } from "../owner/election.js";
import type { OwnerHostCommand, OwnerHostStatus } from "../owner/host.js";
import { installOwnerWorker, type OwnerWorkerScope } from "../owner/native-worker.js";
import { PROTOCOL_VERSION } from "../owner/protocol.js";
import { REASON, expectFields } from "./frozen-fields.test-support.js";
import {
  FROZEN_BROKER,
  FROZEN_BROKER_PORTS,
  FROZEN_MESSAGES,
  FROZEN_NAMES,
  FROZEN_WORKER,
  FROZEN_WORKER_STATUS,
} from "./frozen-wire.test-support.js";
import { FullStorageWorld, deferred } from "./full-storage.test-support.js";

// What 1.0.0 sends is still what this build's types say it can receive.
void (Object.values(FROZEN_BROKER) satisfies readonly BrokerMessage[]);
void ([FROZEN_WORKER.lifecycle, FROZEN_WORKER.stepDown] satisfies readonly OwnerHostCommand[]);
void (Object.values(FROZEN_WORKER_STATUS) satisfies readonly OwnerHostStatus[]);

type Message = Record<string, unknown> & { readonly t: string };

let world: FullStorageWorld;
let ends: Array<() => unknown>;
beforeEach(() => {
  world = new FullStorageWorld({ store: "OPFS", durability: "strict" });
  ends = [];
});
afterEach(async () => {
  for (const end of ends.reverse()) await end();
});

/** A port, and what it heard. */
class Raw {
  readonly heard: Message[] = [];
  constructor(
    readonly port: MessagePort,
    onmessage: (message: Message) => void = () => undefined,
  ) {
    port.onmessage = ({ data }: MessageEvent<Message>) => {
      this.heard.push(data);
      onmessage(data);
    };
    ends.push(() => {
      port.close();
    });
  }

  of(t: string): Message | undefined {
    return this.heard.filter((message) => message.t === t).at(-1);
  }

  async next(t: string): Promise<Message> {
    await until(() => this.of(t) !== undefined).catch(() => undefined);
    const message = this.of(t);
    if (message !== undefined) return message;
    const heard = JSON.stringify(this.heard.map((other) => other.t));
    throw new Error(`No ${t}, only ${heard}: ${REASON}`);
  }
}

/** Two ends of a new connection. */
function pair(onmessage?: (message: Message) => void): { raw: Raw; far: MessagePort } {
  const { port1, port2 } = new MessageChannel();
  return { raw: new Raw(port1, onmessage), far: port2 };
}

const range = {
  protocol: PROTOCOL_VERSION,
  minProtocol: PROTOCOL_VERSION,
  maxProtocol: PROTOCOL_VERSION,
};

it("the broker of this build serves tabs and owners of 1.0.0", async () => {
  const broker = new Broker({ query: () => Promise.resolve(world.registry.query()) });
  const connect = () => {
    const { raw, far } = pair();
    broker.accept(far);
    return raw;
  };
  const tab = connect();
  const owner = connect();
  const instance = await owner.next("instance");
  tab.port.postMessage(FROZEN_BROKER.connect);
  await tab.next("noOwner");
  owner.port.postMessage({ ...FROZEN_BROKER.register, instance: instance.instance });
  await owner.next("registrationAck");
  await tab.next("registered");
  // Its host lock is not held: nobody can reach it.
  const left = deferred();
  const held = world.registry.context().request("minnow:other:host", {}, () => left.promise);
  tab.port.postMessage({ ...FROZEN_BROKER.connect, db: "other", nonce: 2 });
  await tab.next("unreachable");
  const lock = world.registry.context().request(FROZEN_NAMES.hostLock, {}, () => left.promise);
  tab.port.postMessage({ ...FROZEN_BROKER.connect, nonce: 3 });
  const port = await tab.next("port");
  const client = await owner.next("client");
  const near = new Raw(port.port as MessagePort);
  (client.port as MessagePort).postMessage({ t: "through" });
  await near.next("through");
  tab.port.postMessage(FROZEN_BROKER.ping);
  await tab.next("pong");
  tab.port.postMessage({ ...FROZEN_BROKER.connect, v: 1_000 });
  await tab.next("versionMismatch");
  const sent = [...tab.heard, ...owner.heard];
  for (const [name, message] of Object.entries({ ...FROZEN_BROKER, ...FROZEN_BROKER_PORTS }))
    if (!["connect", "register", "unregister", "ping"].includes(name))
      expectFields(
        sent.find(({ t }) => t === message.t),
        message,
        name,
      );
  expect(broker.registrations.size).toBe(1);
  owner.port.postMessage(FROZEN_BROKER.unregister);
  await until(() => broker.registrations.size === 0);
  left.resolve();
  await Promise.all([held, lock]);
});

it("tabs and owners of this build use a broker of 1.0.0", async () => {
  const connected: Raw[] = [];
  let owner: Raw | null = null;
  let answers = true;
  const heard = (t: string) =>
    connected.map((raw) => raw.of(t)).find((found) => found !== undefined);
  const openBroker = () => {
    const { raw, far } = pair((message) => {
      if (message.t === "register") {
        owner = raw;
        raw.port.postMessage({
          ...FROZEN_BROKER.registrationAck,
          ownerId: message.ownerId,
        });
      }
      if (message.t !== "connect") return;
      const nonce = message.nonce;
      if (owner === null) raw.port.postMessage({ ...FROZEN_BROKER.noOwner, nonce });
      else if (!answers) raw.port.postMessage({ ...FROZEN_BROKER.unreachable, nonce });
      else {
        const { port1, port2 } = new MessageChannel();
        owner.port.postMessage({ ...FROZEN_BROKER_PORTS.client, port: port1 }, [port1]);
        const ownerId = owner.of("register")?.ownerId;
        raw.port.postMessage({ ...FROZEN_BROKER_PORTS.port, nonce, ownerId, port: port2 }, [port2]);
      }
    });
    connected.push(raw);
    raw.port.postMessage(FROZEN_BROKER.instance);
    return far;
  };
  const host = world.tab({ openBroker, announcements: false });
  ends.push(() => host.db.close());
  await host.db.execute("CREATE TABLE t (id INT PRIMARY KEY)");
  await until(() => heard("register") !== undefined);
  // Without word of the owner this tab would ask again only after a minute.
  answers = false;
  const guest = world.tab({ openBroker, announcements: false, retryMs: 60_000 });
  ends.push(() => guest.db.close());
  const read = guest.db.query("SELECT id FROM t");
  await sleep(400);
  answers = true;
  for (const raw of connected) raw.port.postMessage(FROZEN_BROKER.registered);
  expect((await read).rows()).toEqual([]);
  expect(guest.starts).toBe(0);
  await guest.db.close();
  await host.db.close();
  await until(() => heard("unregister") !== undefined);
  for (const name of ["connect", "register", "unregister"] as const)
    expectFields(heard(name), FROZEN_BROKER[name], name);
});

/** The worker file of this build, as a page of 1.0.0 drives it. */
function worker(durability: "strict" | "relaxed" = "strict") {
  const statuses: Message[] = [];
  const scope: OwnerWorkerScope = {
    onmessage: null,
    postMessage: (status) => void statuses.push(status),
  };
  const installed = installOwnerWorker(
    scope,
    () => world.backend(),
    { memoryLimitBytes: 32 * 1024 * 1024, durability },
    { locks: world.registry.context() },
  );
  ends.push(() => installed.close());
  return {
    post: (message: object) => scope.onmessage?.({ data: message }),
    next: async (t: string): Promise<Message> => {
      const of = () => statuses.find((status) => status.t === t);
      await until(() => of() !== undefined).catch(() => undefined);
      const status = of();
      if (status !== undefined) return status;
      throw new Error(`No ${t}, only ${JSON.stringify(statuses)}: ${REASON}`);
    },
  };
}

it("the worker of this build obeys a page of 1.0.0", async () => {
  const { post, next } = worker("relaxed");
  const page = pair();
  const broker = pair();
  post({ ...FROZEN_WORKER.host, clientPort: page.far, brokerPort: broker.far });
  expectFields(await next("minnow:progress"), FROZEN_WORKER_STATUS.progress, "progress");
  expectFields(await next("minnow:ready"), FROZEN_WORKER_STATUS.ready, "ready");
  page.raw.port.postMessage({ ...FROZEN_MESSAGES.hello, ...range });
  await page.raw.next("welcome");
  const second = pair();
  post({ ...FROZEN_WORKER.client, clientPort: second.far });
  second.raw.port.postMessage({ ...FROZEN_MESSAGES.hello, ...range, clientId: "e".repeat(32) });
  await second.raw.next("welcome");

  broker.raw.port.postMessage(FROZEN_BROKER.instance);
  await broker.raw.next("register");
  broker.raw.port.postMessage({ ...FROZEN_BROKER.instance, instance: "ffeeddccbbaa9988" });
  const reattach = await next("minnow:reattachBroker");
  expectFields(reattach, FROZEN_WORKER_STATUS.reattachBroker, "reattachBroker");
  const fresh = pair();
  post({ ...FROZEN_WORKER.broker, brokerPort: fresh.far });
  fresh.raw.port.postMessage({ ...FROZEN_BROKER.instance, instance: "ffeeddccbbaa9988" });
  await fresh.raw.next("register");

  post(FROZEN_WORKER.lifecycle);
  post(FROZEN_WORKER.stepDown);
  expectFields(await next("minnow:closing"), FROZEN_WORKER_STATUS.closing, "closing");
  const stopped = await next("minnow:stopped");
  expectFields(stopped, FROZEN_WORKER_STATUS.stopped, "stopped");
});

it("the worker of this build steps down as a page of 1.0.0 is hidden, and says why it fails", async () => {
  const phone = worker();
  phone.post({ ...FROZEN_WORKER.host, clientPort: pair().far, brokerPort: null });
  await phone.next("minnow:ready");
  phone.post({ ...FROZEN_WORKER.lifecycle, event: "hidden", platform: { mobile: true } });
  expect(await phone.next("minnow:stopped")).toMatchObject({ reason: "hidden" });
  const wrong = worker();
  wrong.post({ ...FROZEN_WORKER.host, database: "", clientPort: pair().far, brokerPort: null });
  const { error } = await wrong.next("minnow:failed");
  expect(error).toMatchObject({
    name: expect.any(String) as unknown,
    message: expect.any(String) as unknown,
  });
});

it("a page of this build drives a worker file of 1.0.0", async () => {
  const posted: Message[] = [];
  const start = (): { handle: OwnerHandle; say: (status: object) => void } => {
    const file = {
      onmessage: null as ((event: { readonly data: unknown }) => void) | null,
      onerror: null,
      postMessage: (message: Message) => posted.push(message),
      terminate: () => undefined,
    };
    const { settings, ...host } = FROZEN_WORKER.host;
    const { port1 } = new MessageChannel();
    const handle = workerOwner(() => file as unknown as Worker, { mobile: false })({
      database: host.database,
      build: host.build,
      settings,
      clientPort: port1,
      brokerPort: null,
    });
    ends.push(() => {
      port1.close();
    });
    return { handle, say: (data) => file.onmessage?.({ data }) };
  };
  const refused = start();
  refused.say(FROZEN_WORKER_STATUS.failed);
  await expect(refused.handle.ready).rejects.toMatchObject({ code: "MINNOW_STORE_LOCKED" });

  const { handle, say } = start();
  const heard: string[] = [];
  handle.progress?.((phase) => heard.push(phase));
  handle.onReattachBroker?.((instance) => heard.push(instance));
  say(FROZEN_WORKER_STATUS.progress);
  say(FROZEN_WORKER_STATUS.reattachBroker);
  expect(heard).toEqual([
    FROZEN_WORKER_STATUS.progress.phase,
    FROZEN_WORKER_STATUS.reattachBroker.instance,
  ]);
  say(FROZEN_WORKER_STATUS.ready);
  expect(await handle.ready).toBe(FROZEN_WORKER_STATUS.ready.ownerId);
  handle.lifecycle("visible");
  const attached = new MessageChannel();
  handle.attachClient?.(attached.port1);
  handle.reattachBroker?.(attached.port2);
  attached.port1.close();
  // It may owe commits until the worker says that it does not, or that it stopped.
  const ended = handle.stepDown?.("closing", true);
  say(FROZEN_WORKER_STATUS.closing);
  say(FROZEN_WORKER_STATUS.stopped);
  await ended;
  expect(await handle.stopped).toBe("closing");
  for (const [name, message] of Object.entries(FROZEN_WORKER))
    expectFields(
      posted.find(({ t }) => t === message.t),
      message,
      name,
    );
  const ports = (t: string) => posted.find((message) => message.t === t);
  expect(ports("minnow:host"), REASON).toMatchObject({
    clientPort: expect.any(MessagePort) as unknown,
    brokerPort: null,
  });
  expect(ports("minnow:client"), REASON).toMatchObject({
    clientPort: expect.any(MessagePort) as unknown,
  });
  expect(ports("minnow:broker"), REASON).toMatchObject({
    brokerPort: expect.any(MessagePort) as unknown,
  });
});
