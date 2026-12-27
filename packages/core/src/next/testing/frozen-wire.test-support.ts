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
const VERSIONS = { protocol: 12, minProtocol: 12, engine: ENGINE };

export const FROZEN_NAMES = {
  /** Web Locks of database `db`; a client's id is 32 hex digits. */
  ownerLock: "minnow:db",
  hostLock: "minnow:db:host",
  clientLock: "minnow:db:client:00112233445566778899aabbccddeeff",
  /** The BroadcastChannel on which tabs find the owner. */
  channel: "minnow:db",
  /** The `sessionStorage` note that a page reloaded for a newer build. */
  reloadNote: "minnow:superseded-reload:db",
} as const;

/** On the database's BroadcastChannel. */
export const FROZEN_SIGNALS = {
  whoOwns: { t: "whoOwns", protocol: 12, broker: "0011223344556677" },
  owner: {
    t: "owner",
    ...VERSIONS,
    build: "",
    ownerId: "8899aabbccddeeff",
    epoch: 1,
    broker: "0011223344556677",
    answer: true,
  },
  supersede: { t: "supersede", ...VERSIONS },
  connect: { t: "connect", v: 1, link: "minnow:db:0123456789abcdef" },
  terminated: { t: "terminated", ownerId: "8899aabbccddeeff" },
} as const;

/**
 * On the channel that `connect` names, where every message is in a frame, and each side numbers its
 * own from 0. The owner's first is `linked` or `versionMismatch`; the client's first is `hello`.
 */
export const FROZEN_LINK = {
  linked: { t: "linked", v: 1, ownerId: "8899aabbccddeeff" },
  versionMismatch: { t: "versionMismatch", v: 1, supportedMin: 1, supportedMax: 1 },
  frame: { n: 0, message: {} },
} as const;

/** The part of the protocol that every version shares. A successor may carry `minAppVersion` too. */
export const FROZEN_MESSAGES = {
  hello: {
    t: "hello",
    databaseId: null,
    protocol: 12,
    minProtocol: 12,
    maxProtocol: 12,
    capabilities: [],
    build: "",
    engine: ENGINE,
    appVersion: 0,
    minAppVersion: 0,
    clientId: "00112233445566778899aabbccddeeff",
    livenessLock: FROZEN_NAMES.clientLock,
    previousOwnerId: null,
    generation: 1,
  },
  welcome: {
    t: "welcome",
    databaseId: 1n,
    protocol: 12,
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
    ownerProtocol: 12,
    ownerMinProtocol: 12,
    ownerBuild: "",
  },
  refusedSuperseded: {
    t: "refused",
    reason: "superseded",
    ownerProtocol: 12,
    ownerMinProtocol: 12,
    ownerBuild: "",
    successor: VERSIONS,
  },
  held: { t: "held", seq: 1 },
  stepDown: {
    t: "stepDown",
    reason: "superseded",
    through: 0,
    successor: VERSIONS,
  },
} as const;
