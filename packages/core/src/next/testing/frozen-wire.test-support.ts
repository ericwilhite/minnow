/**
 * What tabs of different builds say to each other before they agree on a protocol version, as
 * Minnow 1.0.0 says it, and the names under which they find each other.
 *
 * Do not change this file. A tab of 1.0.0 can still be open when any later release loads, and it
 * cannot be updated: a field that is renamed or dropped, or a lock with another name, makes the two
 * hang, or run the database twice. A later build may add fields and messages (1.0.0 ignores what
 * it does not know). What changes with the protocol version (requests, results) is not here.
 */
const ENGINE = 1_000_000;
const VERSIONS = { protocol: 13, minProtocol: 13, engine: ENGINE };
/** The build that a client asks the owner to make way for, and that client. */
const SUCCESSOR = { ...VERSIONS, clientId: "00112233445566778899aabbccddeeff" };

export const FROZEN_NAMES = {
  /** Web Locks of database `db`; a client's id is 32 hex digits. */
  ownerLock: "minnow:db",
  hostLock: "minnow:db:host",
  /** The owner's own, by its random id: whoever waits for the owner's end waits for this one. */
  aliveLock: "minnow:db:host:8899aabbccddeeff",
  clientLock: "minnow:db:client:00112233445566778899aabbccddeeff",
  /** The BroadcastChannel on which tabs find the owner. */
  channel: "minnow:db",
  /** The `sessionStorage` note that a page reloaded for a newer build. */
  reloadNote: "minnow:superseded-reload:db",
} as const;

/**
 * How each lock is asked for. `free`: only if nobody has it. A page never waits for a lock that
 * another one needs, as it can stop (an open `alert()`) and then keeps what it is granted; the locks
 * that are waited for are of one owner or one client, and the waiting is `shared`. The host lock is
 * stolen by the owner that has the engine open, from the page that started it, and by a page from
 * one that has it for 5 s without a lock `minnow:db:host:*`: that page stopped. While the worker
 * starts, the page has a lock `minnow:db:start:<ms>:<ownerId>:<n>` instead, where `n` grows every
 * second as long as the page runs: the 5 s count from the last new name. `ms` is how long the worker
 * has for its first word.
 */
export const FROZEN_LOCKS = {
  [FROZEN_NAMES.ownerLock]: ["wait"],
  [FROZEN_NAMES.hostLock]: ["free", "steal"],
  "minnow:db:host:*": ["wait", "wait shared"],
  "minnow:db:start:*": ["wait"],
  "minnow:db:client:*": ["wait", "wait shared"],
} as const;

/**
 * The value of that note: when the page reloaded last, and how many reloads it made since it last
 * worked. A later build may add fields; it raises `v` then, and `at` and `count` stay as they are.
 */
export const FROZEN_RELOAD_NOTES = {
  first: '{"v":1,"at":1766793600000,"count":1}',
  second: '{"v":1,"at":1766793660000,"count":2}',
};

export const FROZEN_TIMES = {
  /** So long an older tab leaves the election to the one that asked the owner to make way. */
  yieldMs: 2_000,
  /** An owner ends a connection that says nothing for so long. */
  helloMs: 10_000,
} as const;

/** On the database's BroadcastChannel. */
export const FROZEN_SIGNALS = {
  whoOwns: { t: "whoOwns", protocol: 13, broker: "0011223344556677" },
  owner: {
    t: "owner",
    ...VERSIONS,
    build: "",
    ownerId: "8899aabbccddeeff",
    epoch: 1,
    broker: "0011223344556677",
    minAppVersion: 0,
    answer: true,
  },
  supersede: { t: "supersede", ...SUCCESSOR },
  makesWay: { t: "makesWay", clientId: SUCCESSOR.clientId },
  connect: { t: "connect", v: 1, link: "minnow:db:0123456789abcdef" },
  terminated: { t: "terminated", ownerId: "8899aabbccddeeff" },
  cannotHost: { t: "cannotHost" },
} as const;

/**
 * On the channel that `connect` names, where every message is in a frame, and each side numbers its
 * own from 0. A frame may also have `owner`, the id of the connection's owner. The owner's first is `linked` or `versionMismatch`; the client's first is `hello`.
 */
export const FROZEN_LINK = {
  linked: { t: "linked", v: 1, ownerId: "8899aabbccddeeff" },
  versionMismatch: { t: "versionMismatch", v: 1, supportedMin: 1, supportedMax: 1 },
  frame: { n: 0, message: {} },
} as const;

const REGISTRATION = { db: "db", ownerId: "8899aabbccddeeff" };

/** Between a tab or an owner and the broker, whose script may be another build's at the same URL. */
export const FROZEN_BROKER = {
  instance: { t: "instance", v: 1, supportedMin: 1, instance: "0011223344556677" },
  connect: {
    t: "connect",
    v: 1,
    db: "db",
    clientId: "00112233445566778899aabbccddeeff",
    nonce: 1,
  },
  register: {
    t: "register",
    instance: "0011223344556677",
    v: 1,
    ...REGISTRATION,
    protocol: 13,
    build: "",
    lockHolder: null,
  },
  unregister: { t: "unregister", v: 1, ...REGISTRATION },
  registrationAck: { t: "registrationAck", ...REGISTRATION, instance: "0011223344556677" },
  registered: { t: "registered", ...REGISTRATION },
  noOwner: { t: "noOwner", nonce: 1 },
  unreachable: { t: "unreachable", nonce: 1 },
  versionMismatch: { t: "versionMismatch", v: 1, supportedMin: 1, supportedMax: 1, nonce: 1 },
  ping: { t: "ping", v: 1, nonce: 1 },
  pong: { t: "pong", nonce: 1 },
} as const;
/** These carry a `port` too, which is in the transfer list. */
export const FROZEN_BROKER_PORTS = {
  port: { t: "port", nonce: 1, ownerId: "8899aabbccddeeff" },
  client: { t: "client", clientId: "00112233445566778899aabbccddeeff" },
} as const;

/** Between a page and its owner worker, whose file may be another build's in a cache. */
export const FROZEN_WORKER = {
  /** With `clientPort`, and `brokerPort` or null. */
  host: {
    t: "minnow:host",
    database: "db",
    build: "",
    settings: {
      protocol: 13,
      minProtocol: 13,
      appVersion: 0,
      minAppVersion: 0,
      ownerId: "8899aabbccddeeff",
      progressBoundMs: 15_000,
      serveForMs: 0,
    },
  },
  lifecycle: { t: "minnow:lifecycle", event: "visible", platform: { mobile: false } },
  stepDown: { t: "minnow:stepDown", reason: "closing" },
  /** With `clientPort`. */
  client: { t: "minnow:client" },
  /** With `brokerPort`. */
  broker: { t: "minnow:broker" },
} as const;
export const FROZEN_WORKER_STATUS = {
  progress: { t: "minnow:progress", phase: "worker started" },
  ready: { t: "minnow:ready", ownerId: "8899aabbccddeeff", durability: "relaxed" },
  reattachBroker: { t: "minnow:reattachBroker", instance: "0011223344556677" },
  closing: { t: "minnow:closing", owes: false },
  stopped: { t: "minnow:stopped", reason: "closing", stepDownMs: 1.5 },
  failed: {
    t: "minnow:failed",
    error: {
      name: "StoreLockedError",
      message: "The store is locked",
      props: { code: "MINNOW_STORE_LOCKED", storeName: "db", waitedMs: 1 },
    },
  },
} as const;

/**
 * Why an owner refuses a `hello`. An unknown reason makes 1.0.0 connect again. `olderTabs` only
 * answers a hello that `waits`; the others answer any.
 */
export const FROZEN_REFUSALS = [
  "version",
  "superseded",
  "steppingDown",
  "staleGeneration",
  "databaseReplaced",
  "olderTabs",
] as const;

/** The successor where a client's version of the app is too old for the database's tabs. */
export const FROZEN_APP_SUCCESSOR = { ...SUCCESSOR, minAppVersion: 2 } as const;

/**
 * The part of the protocol that every version shares.
 *
 * `waits` in the hello: the owner must not make older tabs leave for `minAppVersion`, and refuses
 * with `olderTabs` while one is open. An owner takes a hello without it as `false`, and makes them
 * leave. An owner that does not know the field would do so too: the older tabs then leave for a
 * tab that may not be able to run the database, and come back when that one says `cannotHost`.
 */
export const FROZEN_MESSAGES = {
  hello: {
    t: "hello",
    databaseId: null,
    protocol: 13,
    minProtocol: 13,
    maxProtocol: 13,
    capabilities: [],
    build: "",
    engine: ENGINE,
    appVersion: 0,
    minAppVersion: 0,
    waits: true,
    clientId: "00112233445566778899aabbccddeeff",
    livenessLock: FROZEN_NAMES.clientLock,
    previousOwnerId: null,
    generation: 1,
  },
  welcome: {
    t: "welcome",
    databaseId: 1n,
    protocol: 13,
    capabilities: [],
    build: "",
    engine: ENGINE,
    ownerId: "8899aabbccddeeff",
    epoch: 1,
    durability: "strict",
    limits: {
      maxOutstanding: 256,
      retryWindowMs: 300_000,
      frameBytes: 1_048_576,
      aliveIntervalMs: 1_000,
    },
    lockHolder: "",
  },
  refusedVersion: {
    t: "refused",
    reason: "version",
    ownerProtocol: 13,
    ownerMinProtocol: 13,
    ownerBuild: "",
  },
  refusedSuperseded: {
    t: "refused",
    reason: "superseded",
    ownerProtocol: 13,
    ownerMinProtocol: 13,
    ownerBuild: "",
    successor: SUCCESSOR,
  },
  held: { t: "held", seq: 1 },
  bye: { t: "bye" },
  stepDown: {
    t: "stepDown",
    reason: "superseded",
    through: 0,
    successor: SUCCESSOR,
  },
} as const;
