/**
 * A context with no broker (connector.ts `openBroker: null`) can reach only an owner it starts
 * itself. Law: when another context holds the host lock, waiting for it is bounded by
 * `NO_BROKER_HOST_WAIT_MS` and ends in a typed `OwnerUnreachableError` that names the missing
 * broker, never in the 15 s whole-attempt bound; a holder that lets go within the bound (an owner
 * stepping down) hands over; and the bound never covers this context's own owner startup after
 * the grant (OPFS_OWNER_OPEN_UNREACHABLE owns that budget).
 */
import { afterEach, expect, it } from "vitest";
import { ProtocolClient } from "../owner/client.js";
import { OwnerConnector, type OwnerHandle } from "../owner/connector.js";
import { NO_BROKER_HOST_WAIT_MS, STEP_DOWN_BOUND_MS, hostLockName } from "../owner/election.js";
import { OwnerUnreachableError } from "../owner/errors.js";
import { FakeLockRegistry } from "./fake-locks.js";

const cleanups: Array<() => void> = [];
afterEach(() => {
  for (const cleanup of cleanups.splice(0).reverse()) cleanup();
});
const sleep = (ms: number) => new Promise<void>((resolve) => setTimeout(resolve, ms));

function connector(
  registry: FakeLockRegistry,
  database: string,
  started: { count: number },
  client = new ProtocolClient(),
) {
  const value = new OwnerConnector({
    database,
    client,
    locks: registry.context(),
    openBroker: null,
    context: () => ({
      kind: "page",
      visible: true,
      platform: { mobile: false },
      superseded: false,
    }),
    startOwner: (): OwnerHandle => {
      started.count++;
      // An owner whose startup never finishes: what a cold open under heavy load looks like.
      return {
        ready: new Promise(() => undefined),
        stopped: new Promise(() => undefined),
        lifecycle: () => undefined,
        terminate: () => undefined,
      };
    },
    noBrokerHostWaitMs: 300,
    brokerBoundMs: 5_000,
    unresponsiveAfterMs: 200,
  });
  cleanups.push(() => {
    value.close();
  });
  return value;
}

it("waits for a host it cannot reach no longer than the stepping-down bound", () => {
  // A stepping-down owner releases within STEP_DOWN_BOUND_MS; the wait must allow that, with
  // scheduling margin, and still end well before the 15 s whole-attempt bound.
  expect(NO_BROKER_HOST_WAIT_MS).toBeGreaterThanOrEqual(STEP_DOWN_BOUND_MS);
  expect(NO_BROKER_HOST_WAIT_MS).toBeLessThan(15_000 / 2);
});

const NO_BROKER =
  "no broker is configured and the host lock is held by an owner this context cannot reach: " +
  "another tab's, or one this context started that has not let go yet; retry once it closes, " +
  "or configure a broker";

it("refuses promptly, naming the missing broker, while another context hosts", async () => {
  const registry = new FakeLockRegistry();
  void registry
    .context()
    .request(hostLockName("held"), {}, () => new Promise<void>(() => undefined));
  const started = { count: 0 };
  const begun = Date.now();
  const error = await connector(registry, "held", started)
    .start()
    .then(
      () => null,
      (reason: unknown) => reason,
    );
  const elapsed = Date.now() - begun;
  expect(error).toBeInstanceOf(OwnerUnreachableError);
  // The holder may be this context's own owner that has not let go: the whole message, not only
  // its detail, must not claim another tab.
  expect((error as Error).message).toBe(`The database owner cannot be reached: ${NO_BROKER}`);
  expect(elapsed).toBeGreaterThanOrEqual(290);
  expect(elapsed).toBeLessThan(2_000);
  expect(started.count).toBe(0);
  // The queued request is withdrawn, not left to take the lock later.
  expect(registry.query().pending.filter((lock) => lock.name === hostLockName("held"))).toEqual([]);
});

it("hosts when the holder lets go within the bound (an owner stepping down)", async () => {
  const registry = new FakeLockRegistry();
  let release: () => void = () => undefined;
  void registry.context().request(
    hostLockName("handover"),
    {},
    () =>
      new Promise<void>((resolve) => {
        release = resolve;
      }),
  );
  const started = { count: 0 };
  const starting = connector(registry, "handover", started).start();
  starting.catch(() => undefined);
  await sleep(150);
  release();
  await sleep(400);
  expect(started.count).toBe(1);
});

it("never bounds this context's own owner startup after the grant", async () => {
  const registry = new FakeLockRegistry();
  const started = { count: 0 };
  let settled = false;
  const starting = connector(registry, "slow-start", started).start();
  starting.then(
    () => (settled = true),
    () => (settled = true),
  );
  // Granted at once; startup then outlasts the host wait several times over.
  await sleep(1_200);
  expect(started.count).toBe(1);
  expect(settled).toBe(false);
});

it("a request waiting for the owner keeps why connecting failed", async () => {
  const registry = new FakeLockRegistry();
  void registry
    .context()
    .request(hostLockName("queued"), {}, () => new Promise<void>(() => undefined));
  const client = new ProtocolClient();
  const value = connector(registry, "queued", { count: 0 }, client);
  // Issued before any connection: it fails at the unresponsive deadline, after the no-broker
  // refusal, and must still say there is no broker, not only that the deadline passed.
  const waiting = client.query("SELECT 1").then(
    () => null,
    (reason: unknown) => reason,
  );
  await value.start().catch(() => undefined);
  const error = await waiting;
  expect(error).toBeInstanceOf(OwnerUnreachableError);
  expect((error as Error).message).toBe(
    "The database owner cannot be reached: no database owner was reachable for 200 ms; " +
      `the last attempt failed: ${NO_BROKER}; request 1 was never sent, so nothing took effect`,
  );
});
