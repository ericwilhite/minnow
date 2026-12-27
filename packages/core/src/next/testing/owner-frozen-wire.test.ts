/**
 * This build beside a tab of Minnow 1.0.0. Law: election.ts "Version skew": the names and messages
 * with which two builds find each other and hand the database over never change, because an open
 * tab of an older build cannot be updated. `frozen-wire.test-support.ts` is the one list of them.
 */
import { afterEach, beforeEach, expect, it, vi } from "vitest";
import { until } from "../async.test-support.js";
import type { ClientConnectionOptions } from "../owner/client-connect.js";
import {
  clientLockName,
  hostLockName,
  ownerLockName,
  skewChannelName,
  type LinkAnswer,
  type SkewSignal,
} from "../owner/election.js";
import { ENGINE_VERSION } from "../owner/engine-version.js";
import { reloadNoteName } from "../owner/superseded-page.js";
import {
  MIN_PROTOCOL_VERSION,
  type Hello,
  type OwnerMessage,
  type Refused,
  type Welcome,
} from "../owner/protocol.js";
import {
  FROZEN_LINK,
  FROZEN_MESSAGES,
  FROZEN_NAMES,
  FROZEN_SIGNALS,
} from "./frozen-wire.test-support.js";
import { FullStorageWorld, deferred, type Tab } from "./full-storage.test-support.js";

const REASON =
  "tabs of Minnow 1.0.0 are still open when this build loads and cannot be updated: without this " +
  "they and this build cannot hand the database over. Add fields; never rename, retype or drop one.";

// What 1.0.0 sends is still what this build's types say it can receive.
void (Object.values(FROZEN_SIGNALS) satisfies readonly SkewSignal[]);
void ([FROZEN_LINK.linked, FROZEN_LINK.versionMismatch] satisfies readonly LinkAnswer[]);
void (FROZEN_MESSAGES.hello satisfies Hello);
void (FROZEN_MESSAGES.welcome satisfies Welcome);
void ([
  FROZEN_MESSAGES.refusedVersion,
  FROZEN_MESSAGES.refusedSuperseded,
] satisfies readonly Refused[]);
void ([FROZEN_MESSAGES.held, FROZEN_MESSAGES.stepDown] satisfies readonly OwnerMessage[]);

type Message = Record<string, unknown> & { readonly t: string };
const newer = { ...FROZEN_SIGNALS.supersede, engine: ENGINE_VERSION + 1 };

const FROZEN_PROTOCOL: number = FROZEN_MESSAGES.hello.maxProtocol;

const NativeChannel = globalThis.BroadcastChannel;
let world: FullStorageWorld;
let tabs: Tab[];
let ends: Array<() => unknown>;
/** Every message this build posted on a BroadcastChannel. */
let posted: Message[];
beforeEach(() => {
  world = new FullStorageWorld({ store: "OPFS", durability: "strict" });
  tabs = [];
  ends = [];
  posted = [];
  vi.stubGlobal(
    "BroadcastChannel",
    class extends NativeChannel {
      override postMessage(data: unknown): void {
        posted.push(data as Message);
        super.postMessage(data);
      }
    },
  );
});
afterEach(async () => {
  await Promise.allSettled(tabs.map(({ db }) => db.close()));
  for (const end of ends) end();
  vi.unstubAllGlobals();
});

/** A tab of this build that shares no broker with any other: all it says is on BroadcastChannels. */
function open(options: Partial<ClientConnectionOptions> = {}): Tab {
  const tab = world.tab({ announcements: true, openBroker: null, ...options });
  tabs.push(tab);
  return tab;
}

/** A tab of 1.0.0's side of a BroadcastChannel: raw messages in and out. */
class Raw {
  readonly heard: Message[] = [];
  readonly #channel: BroadcastChannel;
  onmessage: (message: Message) => void = () => undefined;

  constructor(readonly name: string) {
    this.#channel = new NativeChannel(name);
    this.#channel.onmessage = ({ data }: MessageEvent<Message>) => {
      this.heard.push(data);
      this.onmessage(data);
    };
    ends.push(() => {
      this.#channel.close();
    });
  }

  post(message: object): void {
    this.#channel.postMessage(message);
  }

  /** What it heard on a link: the payload of the numbered frames. */
  get messages(): Message[] {
    return this.heard.flatMap(({ message }) => (message === undefined ? [] : [message as Message]));
  }
}

/** Each field of the frozen message is in the sent one, with the same type; null fits any. */
function expectFields(sent: object | undefined, frozen: object, what: string): void {
  expect(sent, `${what} is no longer sent: ${REASON}`).toBeDefined();
  for (const [field, value] of Object.entries(frozen) as Array<[string, unknown]>) {
    const now = (sent as Record<string, unknown>)[field];
    const same = now === null || value === null ? now !== undefined : typeof now === typeof value;
    expect(same, `${what}.${field} is ${typeof now} now: ${REASON}`).toBe(true);
    if (field === "t" || field === "reason") expect(now).toBe(value);
    if (value !== null && typeof value === "object" && !Array.isArray(value))
      expectFields(now as object, value, `${what}.${field}`);
  }
}

/** The last message of the kind that this build posted, in a frame or on its own. */
const sent = (like: { readonly t: string; readonly reason?: string }): Message | undefined =>
  posted
    .map((data) => (data.message ?? data) as Message)
    .filter(({ t, reason }) => t === like.t && (like.reason ?? reason) === reason)
    .at(-1);

it("the names under which builds find each other", () => {
  expect(
    {
      ownerLock: ownerLockName("db"),
      hostLock: hostLockName("db"),
      clientLock: clientLockName("db", FROZEN_MESSAGES.hello.clientId),
      channel: skewChannelName("db"),
      reloadNote: reloadNoteName("db"),
    },
    REASON,
  ).toEqual(FROZEN_NAMES);
});

it("this build still sends every field that 1.0.0 reads", async () => {
  const host = open();
  await host.db.execute("CREATE TABLE t (id INT PRIMARY KEY)");
  const guest = open();
  await guest.db.ready();
  // A tab with a broker that the owner is not at asks who owns the database.
  const stranger = world.tab({ announcements: true });
  tabs.push(stranger);
  await stranger.db.ready();
  const begun = deferred();
  const go = deferred();
  const transaction = guest.db.transaction(async (tx) => {
    await tx.execute("INSERT INTO t VALUES (1)");
    begun.resolve();
    await go.promise;
  });
  await begun.promise;
  const engine = ENGINE_VERSION + 1;
  open({ protocolOptions: { engine }, settings: { engine } });
  await until(() => sent(FROZEN_SIGNALS.supersede) !== undefined);
  const waiting = guest.db.query("SELECT id FROM t");
  await until(() => sent(FROZEN_MESSAGES.held) !== undefined);
  // A tab that comes while the owner makes way.
  const late = new Raw("minnow:db:late");
  const channel = new Raw(FROZEN_NAMES.channel);
  channel.post({ ...FROZEN_SIGNALS.connect, link: late.name });
  await until(() => late.heard.length > 0);
  late.post({ ...FROZEN_LINK.frame, message: FROZEN_MESSAGES.hello });
  await until(() => late.messages.length > 1);
  go.resolve();
  await transaction;
  expect((await waiting).rows()).toEqual([{ id: 1 }]);

  // One that speaks only a protocol no build has, and one whose connection request is of a later kind.
  const foreign = new Raw("minnow:db:foreign");
  channel.post({ ...FROZEN_SIGNALS.connect, link: foreign.name });
  await until(() => foreign.heard.length > 0);
  const old = { protocol: 1, minProtocol: 1, maxProtocol: 1 };
  foreign.post({ ...FROZEN_LINK.frame, message: { ...FROZEN_MESSAGES.hello, ...old } });
  await until(() => foreign.messages.length > 1);
  const unknown = new Raw("minnow:db:unknown");
  channel.post({ ...FROZEN_SIGNALS.connect, v: 1_000, link: unknown.name });
  await until(() => unknown.heard.length > 0);

  for (const [name, message] of Object.entries(FROZEN_SIGNALS))
    if (name !== "terminated") expectFields(sent(message), message, name);
  for (const [name, message] of Object.entries(FROZEN_MESSAGES))
    expectFields(sent(message), message, name);
  expectFields(late.messages[0], FROZEN_LINK.linked, "linked");
  expect(late.heard.map(({ n }) => n)).toEqual([0, 1]);
  expectFields(
    posted.find(({ n }) => n === 0),
    FROZEN_LINK.frame,
    "a frame of a link",
  );
  expectFields(unknown.messages[0], FROZEN_LINK.versionMismatch, "versionMismatch");
});

it("an owner of this build serves a tab of 1.0.0, and hands over to what 1.0.0 would ask for", async () => {
  await open().db.execute("CREATE TABLE t (id INT PRIMARY KEY)");
  const channel = new Raw(FROZEN_NAMES.channel);
  const answers = () => channel.heard.filter(({ t, answer }) => t === "owner" && answer === true);
  channel.post(FROZEN_SIGNALS.whoOwns);
  await until(() => answers().length === 1);
  const link = new Raw(FROZEN_SIGNALS.connect.link);
  channel.post(FROZEN_SIGNALS.connect);
  await until(() => link.heard.length === 1);
  link.post({ ...FROZEN_LINK.frame, message: FROZEN_MESSAGES.hello });
  await until(() => link.messages.length === 2);
  const reply = link.messages.at(-1);
  if (FROZEN_PROTOCOL < MIN_PROTOCOL_VERSION) {
    expect(reply).toMatchObject({ t: "refused", reason: "version" });
    return;
  }
  expect(reply).toMatchObject({ t: "welcome", ownerId: answers()[0]?.ownerId });

  // An equal build does not move it; a newer one does, and its clients hear for whom.
  channel.post({ ...FROZEN_SIGNALS.supersede, engine: ENGINE_VERSION });
  channel.post(FROZEN_SIGNALS.whoOwns);
  await until(() => answers().length === 2);
  expect(sent(FROZEN_MESSAGES.stepDown)).toBeUndefined();
  channel.post(newer);
  await until(() => link.messages.some(({ t }) => t === "stepDown"));
  expect(link.messages.find(({ t }) => t === "stepDown")).toMatchObject({
    reason: "superseded",
    successor: { engine: newer.engine, protocol: newer.protocol, minProtocol: newer.minProtocol },
  });
});

it("a tab of this build uses an owner of 1.0.0, and asks an older one to make way", async () => {
  const left = deferred();
  const host = world.registry.context().request(FROZEN_NAMES.hostLock, {}, () => left.promise);
  let engine: number = FROZEN_SIGNALS.owner.engine;
  const channel = new Raw(FROZEN_NAMES.channel);
  const links: Raw[] = [];
  channel.onmessage = (signal) => {
    if (signal.t === "whoOwns") channel.post({ ...FROZEN_SIGNALS.owner, engine });
    if (signal.t !== "connect") return;
    const link = new Raw(signal.link as string);
    links.push(link);
    link.post({ n: 0, message: FROZEN_LINK.linked });
    link.onmessage = ({ message }) => {
      if ((message as Message | undefined)?.t === "hello")
        link.post({ n: 1, message: { ...FROZEN_MESSAGES.welcome, engine } });
    };
  };
  const asked = () => channel.heard.some(({ t }) => t === "supersede");
  const tab = open();
  await until(() => links.length === 1 && links[0]?.messages[0]?.t === "hello");
  if (ENGINE_VERSION === FROZEN_SIGNALS.owner.engine) {
    await until(() => tab.db.status === "ready");
    expect(asked()).toBe(false);
    await tab.db.close();
    engine = ENGINE_VERSION - 1;
    open();
  }
  await until(asked);
  // It makes way, as 1.0.0 does: this build's tab hosts next.
  for (const link of links) link.post({ n: 2, message: FROZEN_MESSAGES.stepDown });
  channel.onmessage = () => undefined;
  left.resolve();
  await host;
  const next = tabs.at(-1);
  await next?.db.execute("CREATE TABLE t (id INT PRIMARY KEY)");
  expect(next?.starts).toBe(1);
});
