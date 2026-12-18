/**
 * The connector against a broker of another format (connector.ts `#brokerIncompatible`): a
 * `versionMismatch` answer or an unreadable `instance` announcement fails discovery at once with
 * `OwnerUnreachableError`, never after `BROKER_REQUEST_BOUND_MS` (15 s) of silent retries.
 */
import { afterEach, describe, expect, it } from "vitest";
import { ProtocolClient } from "../owner/client.js";
import { OwnerConnector } from "../owner/connector.js";
import { BROKER_PROTOCOL, hostLockName, type HostContext } from "../owner/election.js";
import { OwnerUnreachableError } from "../owner/errors.js";
import { FakeLockRegistry } from "./fake-locks.js";
import { cleanups as harnessCleanups, harness } from "./owner-harness.js";

const cleanups: Array<() => void> = [];
afterEach(() => {
  for (const cleanup of cleanups.splice(0)) cleanup();
});

const page = (): HostContext => ({
  kind: "page",
  visible: true,
  platform: { mobile: false },
  superseded: false,
});

/**
 * A connector whose broker is `serve`: called with the broker's end of each port the connector
 * opens, and with every message on it.
 */
function connector(
  serve: {
    readonly accept?: (port: MessagePort) => void;
    readonly message: (port: MessagePort, message: Record<string, unknown>) => void;
  },
  registry = new FakeLockRegistry(),
) {
  const opened: MessagePort[] = [];
  const client = new ProtocolClient();
  const instance = new OwnerConnector({
    database: "db",
    client,
    locks: registry.context(),
    openBroker: () => {
      const { port1, port2 } = new MessageChannel();
      opened.push(port1);
      port1.onmessage = (event: MessageEvent) => {
        serve.message(port1, event.data as Record<string, unknown>);
      };
      serve.accept?.(port1);
      cleanups.push(() => {
        port1.close();
        port2.close();
      });
      return port2;
    },
    startOwner: null,
    context: page,
    announcements: false,
    // Short, so a silent drop shows as a slow bound failure, not a test timeout.
    brokerTimeoutMs: 200,
    brokerBoundMs: 400,
  });
  cleanups.push(() => {
    instance.close();
    client.close();
  });
  return { client, connector: instance, opened };
}

async function timedFailure(start: () => Promise<void>) {
  const started = performance.now();
  const error = await start().then(
    () => null,
    (failure: unknown) => failure,
  );
  return { error, ms: performance.now() - started };
}

describe("connector against a broker of another format", () => {
  it("fails at once when the broker answers versionMismatch", async () => {
    let connects = 0;
    const { connector: c, opened } = connector({
      message: (port, message) => {
        if (message.t !== "connect") return;
        connects++;
        port.postMessage({
          t: "versionMismatch",
          v: BROKER_PROTOCOL + 1,
          supportedMin: BROKER_PROTOCOL + 1,
          supportedMax: BROKER_PROTOCOL + 1,
          nonce: message.nonce,
        });
      },
    });
    const { error, ms } = await timedFailure(() => c.start());
    expect(error).toBeInstanceOf(OwnerUnreachableError);
    expect((error as Error).message).toMatch(
      new RegExp(`broker protocol ${String(BROKER_PROTOCOL + 1)}`, "u"),
    );
    expect(ms).toBeLessThan(100);
    expect(connects).toBe(1);
    expect(c.status).toBe("unreachable");
    // The port to that broker was retired: the next attempt opens a fresh one (a replaced
    // SharedWorker, once the other build's tabs are gone) and fails as fast while it is not.
    const again = await timedFailure(() => c.start());
    expect(again.error).toBeInstanceOf(OwnerUnreachableError);
    expect(again.ms).toBeLessThan(100);
    expect(opened).toHaveLength(2);
  });

  it("fails at once when the broker announces a format it cannot read", async () => {
    const { connector: c } = connector({
      accept: (port) => {
        port.postMessage({
          t: "instance",
          v: BROKER_PROTOCOL + 1,
          supportedMin: BROKER_PROTOCOL + 1,
          instance: "newer",
        });
      },
      // A broker of another format that never answers: only its announcement can say so.
      message: () => undefined,
    });
    const { error, ms } = await timedFailure(() => c.start());
    expect(error).toBeInstanceOf(OwnerUnreachableError);
    expect((error as Error).message).toMatch(/another build of this app/u);
    expect(ms).toBeLessThan(100);
  });

  it("keeps a newer broker that still reads this format", async () => {
    const registry = new FakeLockRegistry();
    const { server } = harness();
    // The owner holds the host lock, as a live owner does.
    void registry
      .context()
      .request(hostLockName("db"), {}, () => new Promise<void>(() => undefined));
    const { connector: c, client } = connector(
      {
        accept: (port) => {
          port.postMessage({
            t: "instance",
            v: BROKER_PROTOCOL + 1,
            supportedMin: BROKER_PROTOCOL,
            instance: "newer",
          });
        },
        message: (port, message) => {
          if (message.t !== "connect") return;
          const channel = new MessageChannel();
          server.accept(channel.port1);
          harnessCleanups.push(() => {
            channel.port1.close();
            channel.port2.close();
          });
          port.postMessage(
            { t: "port", nonce: message.nonce, ownerId: "owner-1", port: channel.port2 },
            [channel.port2],
          );
        },
      },
      registry,
    );
    await c.start();
    expect(c.status).toBe("connected");
    expect(client.ownerId).toBe("owner-1");
  });

  it("reads an instance announcement without v (the older shape) as its own format", async () => {
    const registry = new FakeLockRegistry();
    const { server } = harness();
    void registry
      .context()
      .request(hostLockName("db"), {}, () => new Promise<void>(() => undefined));
    const { connector: c } = connector(
      {
        accept: (port) => {
          port.postMessage({ t: "instance", instance: "legacy" });
        },
        message: (port, message) => {
          if (message.t !== "connect") return;
          const channel = new MessageChannel();
          server.accept(channel.port1);
          harnessCleanups.push(() => {
            channel.port1.close();
            channel.port2.close();
          });
          port.postMessage(
            { t: "port", nonce: message.nonce, ownerId: "owner-1", port: channel.port2 },
            [channel.port2],
          );
        },
      },
      registry,
    );
    await c.start();
    expect(c.status).toBe("connected");
  });
});
